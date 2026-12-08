# MongoDB
MONGO_URI = "mongodb://localhost:27017"
MONGO_DB = "app_db"

# Redis
REDIS_HOST = "localhost"
REDIS_PORT = 6379
REDIS_STATE_KEY = "device:state"
CACHE_KEY = "cache:dashboard:analytics"
CACHE_TTL = 60

# ScyllaDB
SCYLLA_HOSTS = ["127.0.0.1"]
SCYLLA_PORT = 9042
KEYSPACE = "smart_monitoring"
TABLE = "sensor_history"

# Об'єкт і правило
OBJECT_ID = "variant_15_ev_station"
OBJECT_NAME = "Зарядна EV Станція"

# Порядок фіксований: val1, val2, val3
METRICS = ["connector_temp", "current_amp", "charging_active"]
MAIN_METRIC = "connector_temp"

OPERATOR = ">"
DEFAULT_THRESHOLD = 60.0
ACTIVE_STATE = "HALF_POWER"
NORMAL_STATE = "NORMAL"