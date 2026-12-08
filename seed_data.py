# seed_data.py — наповнення MongoDB, ScyllaDB та Redis
import math
import random
import time
from datetime import datetime, timedelta, timezone

from pymongo import MongoClient
from redis import Redis
from cassandra.cluster import Cluster, NoHostAvailable
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import AddressTranslator

import config as cfg


# ---------- MongoDB ----------
def seed_mongo():
    client = MongoClient(cfg.MONGO_URI)
    db = client[cfg.MONGO_DB]

    db.sensors.delete_many({})
    db.rules.delete_many({})
    db.sensors.create_index("code", unique=True)

    sensors = [
        {
            "code": "connector_temp",
            "name": "Температура роз'єму",
            "ieee_address": "0x00158d00045b2c91",
            "vendor": "Maxim",
            "model": "DS18B20",
            "unit": "°C",
            "specs": {
                "value_min": -40,
                "value_max": 125,
                "accuracy": "±0.5C",
                "interface": "1-Wire",
                "mount_zone": "CCS2 connector",
            },
        },
        {
            "code": "current_amp",
            "name": "Струм зарядки",
            "ieee_address": "0x00158d00045b2c92",
            "vendor": "Allegro",
            "model": "ACS712-30A",
            "unit": "A",
            "specs": {
                "value_min": 0,
                "value_max": 32,
                "accuracy": "±1.5%",
                "interface": "ADC",
                "calibration_date": "2026-10-12",
            },
        },
        {
            "code": "charging_active",
            "name": "Сесія зарядки активна",
            "ieee_address": "0x00158d00045b2c93",
            "vendor": "Custom",
            "model": "CP-STATE-J1772",
            "unit": "0/1",
            "specs": {
                "states": ["idle", "charging"],
                "protocol": "IEC 61851",
                "interface": "GPIO",
            },
        },
    ]
    db.sensors.insert_many(sensors)

    db.rules.insert_one(
        {
            "object_name": cfg.OBJECT_NAME,
            "object_id": cfg.OBJECT_ID,
            "metric": cfg.MAIN_METRIC,
            "operator": cfg.OPERATOR,
            "threshold": cfg.DEFAULT_THRESHOLD,
            "active_state": cfg.ACTIVE_STATE,
            "normal_state": cfg.NORMAL_STATE,
        }
    )
    print(f"[MongoDB] sensors: {db.sensors.count_documents({})}, rules: {db.rules.count_documents({})}")


# ---------- Генерація історії ----------
def generate_history(now):
    """720 хвилинних записів: (ts, temp, amp, charging, alert)."""
    rnd = random.Random()
    total = 720

    # 6 перегрівів: початок, тривалість, цільовий пік температури
    spikes = []
    for i in range(6):
        start = 60 + i * 110 + rnd.randint(-15, 15)
        spikes.append((start, rnd.randint(10, 14), rnd.uniform(63, 72)))

    rows = []
    charging = True
    remaining = rnd.randint(50, 90)
    temp = 40.0
    spike_base = {}

    for i in range(total):
        ts = now - timedelta(minutes=total - 1 - i)

        # сесії зарядки: чергування активної та неактивної фаз
        remaining -= 1
        if remaining <= 0:
            charging = not charging
            remaining = rnd.randint(50, 90) if charging else rnd.randint(10, 25)

        active_spike = None
        for idx, (s, length, peak) in enumerate(spikes):
            if s <= i < s + length:
                active_spike = (idx, s, length, peak)
                break

        is_charging = charging or active_spike is not None

        if is_charging:
            amp = min(32.0, max(10.0, 24 + 6 * math.sin(i / 40) + rnd.gauss(0, 1.0)))
        else:
            amp = abs(rnd.gauss(0, 0.3))

        ambient = 22 + 3 * math.sin(i / 120)
        target = ambient + (0.9 * amp if is_charging else 0)
        temp += (target - temp) * 0.2 + rnd.gauss(0, 0.3)

        shown = temp
        if active_spike:
            idx, s, length, peak = active_spike
            if idx not in spike_base:
                spike_base[idx] = temp
            progress = (i - s) / length
            shown = temp + (peak - spike_base[idx]) * math.sin(math.pi * progress)

        alert = 1 if shown > cfg.DEFAULT_THRESHOLD else 0
        rows.append((ts, round(shown, 2), round(amp, 2), 1.0 if is_charging else 0.0, alert))

    return rows


# ---------- ScyllaDB ----------
class LocalTranslator(AddressTranslator):
    """Внутрішні docker-адреси вузлів Scylla перенаправляє на localhost."""

    def translate(self, addr):
        return "127.0.0.1"


def connect_scylla():
    cluster = Cluster(
        cfg.SCYLLA_HOSTS,
        port=cfg.SCYLLA_PORT,
        address_translator=LocalTranslator(),
    )
    last_error = None
    for attempt in range(1, 11):
        try:
            return cluster, cluster.connect()
        except NoHostAvailable as e:
            last_error = e
            print(f"[ScyllaDB] ще не готова, спроба {attempt}/10...")
            time.sleep(5)
    print("Справжня причина:", last_error.errors)
    raise SystemExit("ScyllaDB недоступна")


def seed_scylla(rows):
    cluster, session = connect_scylla()

    session.execute(
        f"""
        CREATE KEYSPACE IF NOT EXISTS {cfg.KEYSPACE}
        WITH replication = {{'class': 'NetworkTopologyStrategy', 'datacenter1': 1}}
        AND tablets = {{'enabled': false}}
        """
    )
    session.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {cfg.KEYSPACE}.{cfg.TABLE} (
            object_id text,
            ts timestamp,
            val1 double,
            val2 double,
            val3 double,
            alert_triggered int,
            PRIMARY KEY (object_id, ts)
        ) WITH CLUSTERING ORDER BY (ts DESC)
        """
    )
    session.execute(f"TRUNCATE {cfg.KEYSPACE}.{cfg.TABLE}")

    insert = session.prepare(
        f"""
        INSERT INTO {cfg.KEYSPACE}.{cfg.TABLE}
        (object_id, ts, val1, val2, val3, alert_triggered)
        VALUES (?, ?, ?, ?, ?, ?)
        """
    )
    params = [
        (cfg.OBJECT_ID, ts.replace(tzinfo=None), temp, amp, chg, alert)
        for (ts, temp, amp, chg, alert) in rows
    ]
    results = execute_concurrent_with_args(session, insert, params, concurrency=50)
    failed = [r for r in results if not r.success]
    if failed:
        raise SystemExit(f"[ScyllaDB] помилок вставки: {len(failed)}, перша: {failed[0].result_or_exc}")

    count = session.execute(
        f"SELECT count(*) FROM {cfg.KEYSPACE}.{cfg.TABLE} WHERE object_id = %s", (cfg.OBJECT_ID,)
    ).one()[0]
    alerts = sum(r[4] for r in rows)
    print(f"[ScyllaDB] записів: {count}, з тривогою (alert_triggered=1): {alerts}")
    cluster.shutdown()


# ---------- Redis ----------
def seed_redis(last_row):
    r = Redis(host=cfg.REDIS_HOST, port=cfg.REDIS_PORT, decode_responses=True)
    _, temp, amp, chg, _ = last_row
    status = cfg.ACTIVE_STATE if temp > cfg.DEFAULT_THRESHOLD else cfg.NORMAL_STATE

    r.delete(cfg.REDIS_STATE_KEY, cfg.CACHE_KEY)
    r.hset(
        cfg.REDIS_STATE_KEY,
        mapping={
            "connector_temp": temp,
            "current_amp": amp,
            "charging_active": int(chg),
            "actuator_status": status,
            "linkquality": random.randint(110, 255),
            "battery_mv": random.randint(2850, 3100),
            "rssi_dbm": random.randint(-70, -50),
        },
    )
    print(f"[Redis] {cfg.REDIS_STATE_KEY}: {r.hgetall(cfg.REDIS_STATE_KEY)}")


if __name__ == "__main__":
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    history = generate_history(now)
    seed_mongo()
    seed_scylla(history)
    seed_redis(history[-1])
    print("Готово.")