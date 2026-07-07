import os

def _get_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, default))
    except (TypeError, ValueError):
        return default

def _get_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, default))
    except (TypeError, ValueError):
        return default

# --- Conexión a Kafka -------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "taxi_events")
KAFKA_TOPIC_PARTITIONS = _get_int("KAFKA_TOPIC_PARTITIONS", 3)
KAFKA_TOPIC_REPLICATION = _get_int("KAFKA_TOPIC_REPLICATION", 1)
KAFKA_CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "taxi-tripata-parquet-producer")

# --- Generador desde Parquet ------------------------------------------------
# Ruta por defecto asumiendo que montas un volumen en /app/data
PARQUET_FILE_PATH = os.getenv("PARQUET_FILE_PATH", "data/yellow_tripdata_2023-01.parquet") 
# PARQUET_DIR_PATH = os.getenv("PARQUET_DIR_PATH", "/app/data")
EVENT_INTERVAL_SECONDS = _get_float("EVENT_INTERVAL_SECONDS", 0.5)

# --- Operación del productor ------------------------------------------------
FLUSH_EVERY = _get_int("FLUSH_EVERY", 25)
LOG_EVERY = _get_int("LOG_EVERY", 50)
STARTUP_MAX_RETRIES = _get_int("STARTUP_MAX_RETRIES", 30)
STARTUP_RETRY_SECONDS = _get_float("STARTUP_RETRY_SECONDS", 3.0)
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()