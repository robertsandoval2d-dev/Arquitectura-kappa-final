"""
producer.py
===========
Productor Kafka del pipeline Kappa (Fase 1 - TLC Taxi Data) con Auditoría.

Flujo:
    ParquetEventGenerator  ->  AuditorContext  ->  Kafka Producer  ->  topic configurado
"""
from __future__ import annotations

import json
import logging
import signal
import sys
import time
import uuid

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.error import KafkaException

import config
from parquet_generator import ParquetEventGenerator

# --- NUEVAS IMPORTACIONES DE AUDITORÍA ---
from auditing import (
    AuditorContext,
    TimestampAuditStrategy,
    SourceFileAuditStrategy,
    BatchIdAuditStrategy
)

logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
log = logging.getLogger("event-producer")

# Bandera de parada controlada por las señales del sistema.
_running = True

def _handle_signal(signum, _frame) -> None:
    global _running
    log.info("Señal %s recibida: iniciando apagado limpio...", signum)
    _running = False

def wait_for_kafka() -> AdminClient:
    """Bloquea hasta que el broker responde o se agotan los reintentos."""
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS})
    for attempt in range(1, config.STARTUP_MAX_RETRIES + 1):
        try:
            md = admin.list_topics(timeout=5)
            log.info(
                "Conectado a Kafka en %s (%d broker[s] visibles).",
                config.KAFKA_BOOTSTRAP_SERVERS,
                len(md.brokers),
            )
            return admin
        except KafkaException as exc:
            log.warning(
                "Kafka no disponible (intento %d/%d): %s",
                attempt,
                config.STARTUP_MAX_RETRIES,
                exc,
            )
            time.sleep(config.STARTUP_RETRY_SECONDS)
    log.error("No se pudo conectar a Kafka tras %d intentos.", config.STARTUP_MAX_RETRIES)
    sys.exit(1)

def ensure_topic(admin: AdminClient) -> None:
    """Crea el topic si no existe (idempotente)."""
    existing = admin.list_topics(timeout=10).topics
    if config.KAFKA_TOPIC in existing:
        log.info("El topic '%s' ya existe.", config.KAFKA_TOPIC)
        return

    new_topic = NewTopic(
        config.KAFKA_TOPIC,
        num_partitions=config.KAFKA_TOPIC_PARTITIONS,
        replication_factor=config.KAFKA_TOPIC_REPLICATION,
    )
    futures = admin.create_topics([new_topic])
    for topic, future in futures.items():
        try:
            future.result()
            log.info(
                "Topic '%s' creado (%d particiones, RF=%d).",
                topic,
                config.KAFKA_TOPIC_PARTITIONS,
                config.KAFKA_TOPIC_REPLICATION,
            )
        except KafkaException as exc:
            if "already exists" in str(exc).lower():
                log.info("El topic '%s' ya existía (creación concurrente).", topic)
            else:
                raise

def build_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "client.id": config.KAFKA_CLIENT_ID,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 50,
            "compression.type": "snappy",
        }
    )

def delivery_report(err, msg) -> None:
    """Callback por mensaje: registra fallos de entrega."""
    if err is not None:
        log.error("Fallo al entregar mensaje: %s", err)
    elif log.isEnabledFor(logging.DEBUG):
        log.debug(
            "Entregado a %s [partición %d] offset %d",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )

def main() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    log.info("Arrancando productor de viajes de taxi (TLC)...")
    admin = wait_for_kafka()
    ensure_topic(admin)

    producer = build_producer()
    generator = ParquetEventGenerator(
        file_path=config.PARQUET_FILE_PATH,
        interval_seconds=config.EVENT_INTERVAL_SECONDS,
    )

    # --- INICIO DE CONFIGURACIÓN DE AUDITORÍA ---
    # 1. Instanciar el orquestador con las estrategias definidas
    auditor = AuditorContext(strategies=[
        TimestampAuditStrategy(),
        SourceFileAuditStrategy(),
        BatchIdAuditStrategy()
    ])

    # 2. Definir el contexto general para este lote de ejecución
    batch_context = {
        "file_name": generator._file_path.name,
        "batch_id": str(uuid.uuid4())
    }
    # --- FIN DE CONFIGURACIÓN DE AUDITORÍA ---

    sent = 0
    start = time.monotonic()
    log.info("Publicando en topic '%s'. Ctrl+C para detener.", config.KAFKA_TOPIC)

    try:
        for event in generator.stream():
            if not _running:
                break

            # --- APLICAR LA AUDITORÍA ANTES DE ENVIAR ---
            # 3. Enriquecer el evento con el objeto estructurado "_audit"
            audited_event = auditor.audit_event(event, context_info=batch_context)

            # 4. Serializar el evento ya auditado
            payload = json.dumps(audited_event).encode("utf-8")
            
            # 5. Obtener la clave (PULocationID) del evento auditado
            raw_key = audited_event.get("PULocationID")
            if pd.isna(raw_key) or raw_key is None:
                raw_key = str(uuid.uuid4())
                
            key = str(raw_key).encode("utf-8")

            try:
                producer.produce(
                    topic=config.KAFKA_TOPIC,
                    key=key,
                    value=payload,
                    on_delivery=delivery_report,
                )
            except BufferError:
                producer.poll(1)
                producer.produce(
                    topic=config.KAFKA_TOPIC,
                    key=key,
                    value=payload,
                    on_delivery=delivery_report,
                )

            sent += 1
            if sent % config.FLUSH_EVERY == 0:
                producer.poll(0)

            if sent % config.LOG_EVERY == 0:
                elapsed = time.monotonic() - start
                rate = sent / elapsed if elapsed else 0.0
                log.info("Viajes enviados: %d (~%.2f viajes/s)", sent, rate)
    finally:
        log.info("Drenando mensajes pendientes (flush)...")
        producer.flush(30)
        log.info("Apagado completo. Total de viajes enviados: %d", sent)

if __name__ == "__main__":
    main()