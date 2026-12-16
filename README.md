# ⚡ Зарядна EV Станція: моніторинг на MongoDB + Redis + ScyllaDB

Проєкт, **варіант 15**. Локальний веб-додаток (FastAPI + Chart.js), у якому три бази даних виконують три різні ролі.

**Автор:** Прудкун Олександр

## Варіант 15

| Параметр | Значення |
|---|---|
| Об'єкт | Зарядна EV станція |
| Сенсори | `connector_temp` (°C), `current_amp` (A), `charging_active` (0/1) |
| Правило | Якщо `connector_temp > 60`, то струм обмежується до `HALF_POWER` у Redis |

## Архітектура

```
Браузер (index.html, Chart.js)
        │  fetch
        ▼
   FastAPI (main.py)
   ┌──────┼──────────────┐
   ▼      ▼              ▼
MongoDB  Redis        ScyllaDB
реєстр   live-стан    історія
сенсорів + кеш        вимірів
+ правило графіків    (time-series)
```

| База | Роль | Що зберігає |
|---|---|---|
| **MongoDB** | Реєстр і правила | Колекція `sensors` (поліморфне поле `specs`), колекція `rules` (поріг, редагується з UI) |
| **Redis** | Швидкий стан і кеш | Hash `device:state` (показники, `actuator_status`), String `cache:dashboard:analytics` з TTL 60 с |
| **ScyllaDB** | Часові ряди | Таблиця `sensor_history`, 720 хвилинних записів за 12 годин |

### Схема ScyllaDB

```sql
CREATE TABLE smart_monitoring.sensor_history (
  object_id text, ts timestamp,
  val1 double,  -- connector_temp
  val2 double,  -- current_amp
  val3 double,  -- charging_active
  alert_triggered int,
  PRIMARY KEY (object_id, ts)
) WITH CLUSTERING ORDER BY (ts DESC);
```
Partition key `object_id` дає вибірку одного об'єкта без сканування таблиці, clustering key `ts DESC` зберігає записи від нових до старих, тому діапазонний запит за час читає безперервний шматок.

## Як це працює

1. **Зміна порогу.** `PUT /api/mongo/rules` оновлює `threshold` у MongoDB (`$set`), читає поточний `connector_temp` з Redis і відразу перемикає `actuator_status` (`NORMAL` ↔ `HALF_POWER`).
2. **Новий вимір.** `POST /api/redis/simulate-tick` бере актуальне правило з MongoDB, генерує вимір, оновлює Redis Hash і додає рядок у ScyllaDB (`alert_triggered`). При `HALF_POWER` струм зменшується вдвічі.
3. **Аналітика (Cache-Aside).** `GET /api/analytics` спочатку питає Redis. Є ключ: `REDIS_CACHE_HIT` із TTL. Немає ключа: бекенд читає 720 записів зі ScyllaDB, агрегує по годинах (Min/Avg/Max та сума тривог), зберігає в Redis через `SETEX` на 60 с і повертає `SCYLLADB_AGGREGATED_MISS`.

## Структура проєкту

```
ev_station/
├── docker-compose.yml   # MongoDB, Redis, ScyllaDB
├── requirements.txt     # залежності Python
├── config.py            # константи варіанта
├── seed_data.py         # наповнення баз
├── main.py              # FastAPI бекенд
├── index.html           # фронтенд-дашборд
└── README.md
```

## Запуск

Потрібні: Docker Desktop, Python 3.10+.

```bash
# 1. Бази даних
docker compose up -d
docker exec -it database_lab_scylla nodetool status   # чекати рядок UN (1-2 хв)

# 2. Залежності
python -m venv venv
venv\Scripts\activate          # Linux/Mac: source venv/bin/activate
pip install -r requirements.txt

# 3. Наповнення баз (720 записів, правило, стан Redis)
python seed_data.py

# 4. Сервер
uvicorn main:app --reload
```

Відкрити: **http://localhost:8000/** (інтерактивна документація API: `/docs`).

> Redis зберігає стан у пам'яті. Якщо після перезапуску дашборд порожній, запусти `python seed_data.py` ще раз.

> Для ScyllaDB у Docker із Windows у коді використано `AddressTranslator`, який перенаправляє внутрішні адреси контейнера на `127.0.0.1`.

## API

| Метод | Маршрут | Призначення |
|---|---|---|
| GET | `/api/mongo/config` | Сенсори та правило з MongoDB |
| POST | `/api/mongo/sensors` | Додати сенсор |
| DELETE | `/api/mongo/sensors/{code}` | Видалити сенсор |
| PUT | `/api/mongo/rules` | Змінити поріг, перерахувати `actuator_status` |
| GET | `/api/redis/state` | Поточний стан (Redis Hash) |
| POST | `/api/redis/simulate-tick` | Новий вимір (Redis + ScyllaDB) |
| GET | `/api/analytics` | Дані двох графіків (Cache-Aside) |
| POST | `/api/cache/clear` | Скинути кеш Redis |

## Відповідність вимогам лабораторної

| Вимога | Реалізація |
|---|---|
| MongoDB: CRUD сенсорів і поріг з UI | `sensors` + `rules`, форми в секції 1 |
| Redis: live state і `actuator_status` | Hash `device:state`, функція `evaluate()` |
| ScyllaDB: 720+ записів, 2 графіки | `seed_data.py`, Min/Avg/Max по годинах і гістограма тривог |
| Кеш Cache-Aside з TTL | `cache:dashboard:analytics`, 60 с, бейджі `REDIS_CACHE_HIT` / `SCYLLADB_AGGREGATED_MISS`, кнопка скидання |

## Стек

Python · FastAPI · MongoDB · Redis · ScyllaDB · Chart.js · Tailwind CSS · Docker

## Скріншоти

### Підняті бази даних
![docker ps](docs/01-docker-ps.png)

### Дані в базах
**MongoDB:** колекції `sensors` та `rules`
![MongoDB](docs/02-mongodb.png) 
![MongoDB](docs/03-mongodb.png) 

**Redis:** Hash `device:state` і ключ кешу
![Redis](docs/04-redis.png)

**ScyllaDB:** таблиця `sensor_history`
![ScyllaDB](docs/05-scylladb.png)

### Інтерфейс
**1. MongoDB: реєстр сенсорів і правило**
![UI MongoDB](docs/06-ui-mongodb.png)

**2. Redis: live-стан і `actuator_status`**
![UI Redis](docs/07-ui-redis.png)

**3. ScyllaDB: графіки, кеш `SCYLLADB_AGGREGATED_MISS`**
![UI cache miss](docs/08-ui-cache-miss.png)