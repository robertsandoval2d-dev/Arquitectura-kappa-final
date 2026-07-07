import logging
import time
from pymongo import MongoClient
from pymongo.errors import BulkWriteError
from pymongo.collection import Collection

import config

log = logging.getLogger("event-consumer.db")

_client: MongoClient | None = None
_collection: Collection | None = None

def init_pool() -> None:
    """Conecta a MongoDB."""
    global _client, _collection
    for attempt in range(1, config.STARTUP_MAX_RETRIES + 1):
        try:
            _client = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=5000)
            _client.admin.command('ping') # Verificar conexión
            
            db = _client[config.MONGO_DB]
            _collection = db[config.MONGO_COLLECTION]
            
            log.info("Conectado a MongoDB en %s (BD: %s, Col: %s)", 
                     config.MONGO_URI, config.MONGO_DB, config.MONGO_COLLECTION)
            return
        except Exception as exc:
            log.warning("MongoDB no disponible (intento %d/%d): %s",
                        attempt, config.STARTUP_MAX_RETRIES, exc)
            time.sleep(config.STARTUP_RETRY_SECONDS)
            
    raise RuntimeError(f"No se pudo conectar a MongoDB tras {config.STARTUP_MAX_RETRIES} intentos.")

def insert_batch(events: list[dict]) -> int:
    """Inserta miles de eventos en un solo viaje a la base de datos."""
    if not events:
        return 0

    assert _collection is not None, "init_pool() no fue llamado"
    
    docs_to_insert = []
    for ev in events:
        doc = ev.copy()
        # El ID único combina partición y offset. Si Kafka se cae y repite el mensaje, 
        # Mongo rechazará el insert por ID duplicado, garantizando EXACTLY ONCE.
        doc["_id"] = f"{ev['kafka_partition']}-{ev['kafka_offset']}"
        docs_to_insert.append(doc)

    try:
        # ordered=False hace que si un doc es duplicado, Mongo lo ignore 
        # y siga insertando los demás sin detenerse.
        result = _collection.insert_many(docs_to_insert, ordered=False)
        return len(result.inserted_ids)
    except BulkWriteError as bwe:
        # Esto es normal si hay duplicados (replays de Kafka)
        inserted = bwe.details['nInserted']
        return inserted

def close_pool() -> None:
    if _client is not None:
        _client.close()
        log.info("Conexión a MongoDB cerrada.")