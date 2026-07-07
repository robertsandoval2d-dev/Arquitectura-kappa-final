"""
consumer.py
===========
Consumidor Kafka del pipeline Kappa (Fase 2).

Flujo:
    Kafka topic 'sales_events'  -->  Consumer / Stream Processor  -->  PostgreSQL
                                          (este servicio)

Decisiones de diseño relevantes para la filosofía Kappa:

1. Manejo de offsets — "al menos una vez", nunca "como mucho una vez":
   - `enable.auto.commit = False`. El consumidor confirma offsets
     MANUALMENTE, y solo DESPUÉS de que el batch quedó persistido con éxito
     en PostgreSQL (commit de la transacción SQL). Si el proceso muere entre
     la escritura en Postgres y el commit del offset, al reiniciar Kafka
     reentrega esos mensajes — pero `ingest_sale_event` es idempotente por
     `event_id` (UNIQUE + ON CONFLICT DO NOTHING), así que reprocesarlos no
     duplica datos ni vuelve a sumar las agregaciones. Esto da semántica
     efectivamente "exactly once" a nivel de negocio, aunque a nivel de
     transporte sea "at least once" (la combinación más robusta y simple
     de operar sin transacciones distribuidas Kafka-Postgres).

2. Micro-batching:
   - Se acumulan hasta BATCH_SIZE mensajes (o hasta BATCH_MAX_WAIT_SECONDS,
     lo que ocurra primero) y se insertan en una sola transacción SQL. Esto
     reduce drásticamente el número de round-trips a Postgres sin sacrificar
     la frecuencia de commit de offsets (cada pocos segundos como máximo).

3. Validación + dead-letter:
   - Los eventos que no pasan `validate_event` no se insertan ni se
     reintenta su procesamiento: se archivan en disco (dead_letter.py) y se
     continúa. Así un evento malformado no bloquea el consumo del topic.

4. Kafka como fuente de verdad / replay:
   - PostgreSQL es una proyección de Kafka, no al revés. Si se necesita
     reconstruir el estado completo, basta con resetear el consumer group
     (`--group sales-events-consumer --reset-offsets --to-earliest`) y dejar
     correr este mismo consumidor de nuevo — ver README.md.
"""
from __future__ import annotations

import json
import logging
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaException, TopicPartition

import config
import db
from dead_letter import write_invalid_event
from validation import transform_event, validate_event

logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
log = logging.getLogger("event-consumer")

_running = True


def _handle_signal(signum, _frame) -> None:
    global _running
    log.info("Señal %s recibida: iniciando apagado limpio...", signum)
    _running = False


def wait_for_kafka(consumer: Consumer) -> None:
    """Bloquea hasta que el broker responda a list_topics."""
    for attempt in range(1, config.STARTUP_MAX_RETRIES + 1):
        try:
            consumer.list_topics(timeout=5)
            log.info("Conectado a Kafka en %s.", config.KAFKA_BOOTSTRAP_SERVERS)
            return
        except KafkaException as exc:
            log.warning(
                "Kafka no disponible (intento %d/%d): %s",
                attempt, config.STARTUP_MAX_RETRIES, exc,
            )
            time.sleep(config.STARTUP_RETRY_SECONDS)
    log.error("No se pudo conectar a Kafka tras %d intentos.", config.STARTUP_MAX_RETRIES)
    sys.exit(1)


def build_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.KAFKA_GROUP_ID,
            "auto.offset.reset": config.KAFKA_AUTO_OFFSET_RESET,
            "enable.auto.commit": config.KAFKA_ENABLE_AUTO_COMMIT,
            # Desactivamos también el auto-commit "en background" del store
            # interno: el commit se dispara explícitamente desde el código.
            "enable.auto.offset.store": False,
        }
    )


def _on_assign(consumer: Consumer, partitions: list[TopicPartition]) -> None:
    log.info(
        "Particiones asignadas: %s",
        [(p.topic, p.partition) for p in partitions],
    )


def _on_revoke(consumer: Consumer, partitions: list[TopicPartition]) -> None:
    log.info(
        "Particiones revocadas (rebalance): %s",
        [(p.topic, p.partition) for p in partitions],
    )


def process_batch(consumer: Consumer, messages: list) -> int:
    """
    Valida, transforma y persiste un lote de mensajes Kafka. Devuelve el
    número de eventos efectivamente nuevos insertados. Si la escritura en
    Postgres falla, la excepción se propaga SIN hacer commit de offsets
    (el siguiente poll() volverá a entregar estos mismos mensajes).
    """
    valid_events: list[dict] = []

    for msg in messages:
        try:
            raw = json.loads(msg.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError, AttributeError) as exc:
            write_invalid_event({"_raw_bytes": repr(msg.value())}, [f"JSON inválido: {exc}"])
            continue

        errors = validate_event(raw)
        if errors:
            write_invalid_event(raw, errors)
            continue

        event = transform_event(raw)
        event["kafka_partition"] = msg.partition()
        event["kafka_offset"] = msg.offset()
        valid_events.append(event)

    inserted = db.insert_batch(valid_events)  # propaga excepción si falla

    # Solo si la escritura en Postgres tuvo éxito confirmamos los offsets.
    consumer.commit(message=messages[-1], asynchronous=False)
    return inserted


def main() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    log.info("Arrancando consumidor de eventos de ventas...")
    db.init_pool()

    consumer = build_consumer()
    wait_for_kafka(consumer)
    consumer.subscribe(
        [config.KAFKA_TOPIC],
        on_assign=_on_assign,
        on_revoke=_on_revoke,
    )

    log.info(
        "Suscrito al topic '%s' (group_id=%s, auto_offset_reset=%s).",
        config.KAFKA_TOPIC, config.KAFKA_GROUP_ID, config.KAFKA_AUTO_OFFSET_RESET,
    )

    buffer: list = []
    last_flush = time.monotonic()
    total_processed = 0
    total_inserted = 0

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)

            now = time.monotonic()
            should_flush_by_time = buffer and (now - last_flush >= config.BATCH_MAX_WAIT_SECONDS)

            if msg is not None:
                if msg.error():
                    log.error("Error del consumidor Kafka: %s", msg.error())
                else:
                    buffer.append(msg)

            should_flush_by_size = len(buffer) >= config.BATCH_SIZE

            if buffer and (should_flush_by_size or should_flush_by_time):
                try:
                    inserted = process_batch(consumer, buffer)
                except Exception:  # noqa: BLE001 — queremos loggear y seguir vivo
                    log.exception(
                        "Fallo al persistir batch de %d mensajes; NO se confirman offsets. "
                        "Se reintentará en el próximo ciclo.",
                        len(buffer),
                    )
                    time.sleep(config.STARTUP_RETRY_SECONDS)
                    continue  # no limpiamos buffer: reintentamos el mismo lote

                total_processed += len(buffer)
                total_inserted += inserted
                buffer.clear()
                last_flush = now

                if total_processed % config.LOG_EVERY == 0 or total_processed < config.LOG_EVERY:
                    log.info(
                        "Procesados=%d | Nuevos insertados=%d | Duplicados/replay ignorados=%d",
                        total_processed, total_inserted, total_processed - total_inserted,
                    )
    finally:
        if buffer:
            log.info("Drenando %d mensajes pendientes antes de cerrar...", len(buffer))
            try:
                process_batch(consumer, buffer)
            except Exception:  # noqa: BLE001
                log.exception("No se pudo drenar el último batch; se reprocesará al reiniciar.")

        consumer.close()
        db.close_pool()
        log.info(
            "Apagado completo. Total procesados=%d, nuevos insertados=%d.",
            total_processed, total_inserted,
        )


if __name__ == "__main__":
    main()
