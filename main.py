# main.py — FastAPI бекенд: MongoDB + Redis + ScyllaDB (варіант 15, EV станція)
import json
import operator
import random
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cassandra.cluster import Cluster
from cassandra.policies import AddressTranslator
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError
from redis import Redis

import config as cfg

BASE_DIR = Path(__file__).parent
OPS = {">": operator.gt, "<": operator.lt, ">=": operator.ge, "<=": operator.le}

S = {}  # спільні з'єднання (заповнюється в lifespan)


class LocalTranslator(AddressTranslator):
    """Внутрішні docker-адреси Scylla перенаправляє на localhost."""

    def translate(self, addr):
        return "127.0.0.1"


@asynccontextmanager
async def lifespan(app: FastAPI):
    mongo = MongoClient(cfg.MONGO_URI)
    S["mongo"] = mongo[cfg.MONGO_DB]
    S["redis"] = Redis(host=cfg.REDIS_HOST, port=cfg.REDIS_PORT, decode_responses=True)

    cluster = Cluster(
        cfg.SCYLLA_HOSTS, port=cfg.SCYLLA_PORT, address_translator=LocalTranslator()
    )
    session = cluster.connect(cfg.KEYSPACE)
    S["scylla"] = session
    S["insert"] = session.prepare(
        f"INSERT INTO {cfg.TABLE} (object_id, ts, val1, val2, val3, alert_triggered) "
        f"VALUES (?, ?, ?, ?, ?, ?)"
    )
    S["select_range"] = session.prepare(
        f"SELECT ts, val1, alert_triggered FROM {cfg.TABLE} "
        f"WHERE object_id = ? AND ts >= ?"
    )
    yield
    cluster.shutdown()
    mongo.close()


app = FastAPI(title="EV Station Monitoring", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


# ---------- допоміжні ----------
def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def get_rule():
    rule = S["mongo"].rules.find_one({"object_id": cfg.OBJECT_ID}, {"_id": 0})
    if not rule:
        raise HTTPException(404, "Правило не знайдено в MongoDB. Запусти seed_data.py")
    return rule


def evaluate(value: float, rule: dict) -> str:
    """Порівнює значення з порогом правила і повертає статус виконавчого пристрою."""
    if OPS[rule["operator"]](value, rule["threshold"]):
        return rule["active_state"]
    return rule["normal_state"]


# ---------- моделі ----------
class SensorIn(BaseModel):
    code: str
    name: str
    unit: str = ""
    specs: dict = Field(default_factory=dict)


class RuleUpdate(BaseModel):
    threshold: float


# ---------- сторінка ----------
@app.get("/")
def index():
    return FileResponse(BASE_DIR / "index.html")


# ---------- MongoDB ----------
@app.get("/api/mongo/config")
def mongo_config():
    sensors = list(S["mongo"].sensors.find({}, {"_id": 0}))
    return {"sensors": sensors, "rule": get_rule()}


@app.post("/api/mongo/sensors", status_code=201)
def add_sensor(sensor: SensorIn):
    code = sensor.code.strip()
    if not code:
        raise HTTPException(400, "Код сенсора порожній")
    doc = {"code": code, "name": sensor.name, "unit": sensor.unit, "specs": sensor.specs}
    try:
        S["mongo"].sensors.insert_one(doc)
    except DuplicateKeyError:
        raise HTTPException(409, f"Сенсор '{code}' вже існує")
    S["redis"].hsetnx(cfg.REDIS_STATE_KEY, code, 0)
    doc.pop("_id", None)
    return doc


@app.delete("/api/mongo/sensors/{code}")
def delete_sensor(code: str):
    res = S["mongo"].sensors.delete_one({"code": code})
    if res.deleted_count == 0:
        raise HTTPException(404, "Сенсор не знайдено")
    if code not in cfg.METRICS:
        S["redis"].hdel(cfg.REDIS_STATE_KEY, code)
    return {"deleted": code}


@app.put("/api/mongo/rules")
def update_rule(body: RuleUpdate):
    res = S["mongo"].rules.update_one(
        {"object_id": cfg.OBJECT_ID}, {"$set": {"threshold": body.threshold}}
    )
    if res.matched_count == 0:
        raise HTTPException(404, "Правило не знайдено")
    rule = get_rule()

    # одразу перевіряємо поточне значення в Redis і перемикаємо актуатор
    r = S["redis"]
    current = float(r.hget(cfg.REDIS_STATE_KEY, cfg.MAIN_METRIC) or 0)
    status = evaluate(current, rule)
    r.hset(cfg.REDIS_STATE_KEY, "actuator_status", status)
    return {"rule": rule, "current_value": current, "actuator_status": status}


# ---------- Redis ----------
@app.get("/api/redis/state")
def redis_state():
    return S["redis"].hgetall(cfg.REDIS_STATE_KEY)


@app.post("/api/redis/simulate-tick")
def simulate_tick():
    r = S["redis"]
    rule = get_rule()
    state = r.hgetall(cfg.REDIS_STATE_KEY)

    prev_temp = float(state.get(cfg.MAIN_METRIC, 30))
    prev_chg = int(float(state.get("charging_active", 1)))

    # сесія зарядки: з імовірністю 10% змінює стан
    charging = prev_chg if random.random() > 0.10 else 1 - prev_chg

    if random.random() < 0.25:
        # перегрів роз'єму: завжди вище поточного порогу
        temp = rule["threshold"] + random.uniform(1, 10)
        charging = 1
    else:
        target = 22 + (0.9 * 24 if charging else 0)
        temp = prev_temp + (target - prev_temp) * 0.3 + random.gauss(0, 0.5)

    status = evaluate(temp, rule)
    alert = 1 if status == rule["active_state"] else 0

    amp = random.uniform(18, 30) if charging else abs(random.gauss(0, 0.3))
    if status == "HALF_POWER":
        amp /= 2  # обмеження струму до половини потужності

    temp, amp = round(temp, 2), round(amp, 2)

    S["scylla"].execute(S["insert"], (cfg.OBJECT_ID, utc_now(), temp, amp, float(charging), alert))
    r.hset(
        cfg.REDIS_STATE_KEY,
        mapping={
            cfg.MAIN_METRIC: temp,
            "current_amp": amp,
            "charging_active": charging,
            "actuator_status": status,
            "linkquality": random.randint(110, 255),
            "battery_mv": random.randint(2850, 3100),
            "rssi_dbm": random.randint(-70, -50),
        },
    )
    return {"state": r.hgetall(cfg.REDIS_STATE_KEY), "alert_triggered": alert}


# ---------- ScyllaDB + кеш ----------
def build_analytics():
    now = utc_now()
    since = now - timedelta(hours=12)
    rows = S["scylla"].execute(S["select_range"], (cfg.OBJECT_ID, since))

    values = [[] for _ in range(12)]
    alerts = [0] * 12
    total = 0
    for row in rows:
        age = max(0.0, (now - row.ts).total_seconds())
        idx = 11 - int(age // 3600)  # 0 = найстарша година, 11 = остання
        if 0 <= idx < 12:
            values[idx].append(row.val1)
            alerts[idx] += row.alert_triggered or 0
            total += 1

    hours = []
    for i in range(12):
        start = (since + timedelta(hours=i)).replace(tzinfo=timezone.utc).astimezone()
        v = values[i]
        hours.append(
            {
                "label": start.strftime("%H:%M"),
                "min_val": round(min(v), 2) if v else None,
                "avg_val": round(sum(v) / len(v), 2) if v else None,
                "max_val": round(max(v), 2) if v else None,
                "alerts_count": alerts[i],
                "samples": len(v),
            }
        )
    return {"metric": cfg.MAIN_METRIC, "records": total, "hours": hours}


@app.get("/api/analytics")
def analytics():
    r = S["redis"]
    cached = r.get(cfg.CACHE_KEY)
    if cached:
        data = json.loads(cached)
        data.update(source="REDIS_CACHE_HIT", ttl=r.ttl(cfg.CACHE_KEY))
        return data

    data = build_analytics()
    r.setex(cfg.CACHE_KEY, cfg.CACHE_TTL, json.dumps(data, ensure_ascii=False))
    data.update(source="SCYLLADB_AGGREGATED_MISS", ttl=cfg.CACHE_TTL)
    return data


@app.post("/api/cache/clear")
def clear_cache():
    deleted = S["redis"].delete(cfg.CACHE_KEY)
    return {"deleted": deleted}