import os

def _get_int(name: str, default: int) -> int:
    try: return int(os.getenv(name, default))
    except (TypeError, ValueError): return default

def _get_float(name: str, default: float) -> float:
    try: return float(os.getenv(name, default))
    except (TypeError, ValueError): return default

def _get_bool(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val is None: return default
    return val.strip().lower() in {"1", "true", "yes", "on"}

# --- Kafka ---
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "taxi_trips") # Adaptado a tu topic
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "taxi-trips-consumer")
KAFKA_AUTO_OFFSET_RESET = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")
KAFKA_ENABLE_AUTO_COMMIT = _get_bool("KAFKA_ENABLE_AUTO_COMMIT", False)

STARTUP_MAX_RETRIES = _get_int("STARTUP_MAX_RETRIES", 30)
STARTUP_RETRY_SECONDS = _get_float("STARTUP_RETRY_SECONDS", 3.0)

# --- RENDIMIENTO PARA 100M ROWS ---
# Batching masivo para MongoDB
BATCH_SIZE = _get_int("BATCH_SIZE", 5000) 
BATCH_MAX_WAIT_SECONDS = _get_float("BATCH_MAX_WAIT_SECONDS", 5.0)

# --- MongoDB ---
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017/")
MONGO_DB = os.getenv("MONGO_DB", "tlc_data")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "taxi_trips")

# --- Dead Letter ---
DEAD_LETTER_DIR = os.getenv("DEAD_LETTER_DIR", "/app/dead_letter")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
LOG_EVERY = _get_int("LOG_EVERY", 10000) # Avisar cada 10k procesados