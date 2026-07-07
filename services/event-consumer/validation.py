import logging

log = logging.getLogger("event-consumer.validation")

def validate_event(raw: dict) -> list[str]:
    """Validación mínima: solo aseguramos que traiga el tipo de taxi."""
    errors = []
    if "taxi_type" not in raw:
        errors.append("Falta el campo 'taxi_type'")
    return errors

def transform_event(raw: dict) -> dict:
    """Retorna el evento tal cual, Mongo aceptará el esquema flexible."""
    return raw.copy()