"""
dead_letter.py
==============
Eventos que fallan la validación no se descartan en silencio: se escriben
a un archivo JSON Lines en disco (uno por día) para poder inspeccionarlos
o reprocesarlos manualmente más adelante. Esto evita perder información
sobre "ruido" en el productor o cambios de esquema no anunciados.
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

import config

log = logging.getLogger("event-consumer.dead_letter")


def write_invalid_event(raw: dict, errors: list[str]) -> None:
    os.makedirs(config.DEAD_LETTER_DIR, exist_ok=True)
    filename = datetime.now(timezone.utc).strftime("invalid_events_%Y-%m-%d.jsonl")
    path = os.path.join(config.DEAD_LETTER_DIR, filename)

    record = {
        "received_at": datetime.now(timezone.utc).isoformat(),
        "errors": errors,
        "raw_event": raw,
    }
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
    except OSError as exc:
        log.error("No se pudo escribir en dead-letter (%s): %s", path, exc)

    log.warning("Evento inválido descartado (%d errores): %s", len(errors), errors)
