from abc import ABC, abstractmethod
from datetime import datetime, timezone
from .models import EventAuditRecord

class AuditStrategy(ABC):
    """Interfaz base para las estrategias de auditoría."""
    @abstractmethod
    def apply(self, event: dict, audit_record: EventAuditRecord, context_info: dict) -> None:
        pass

class TimestampAuditStrategy(AuditStrategy):
    """Inyecta la marca de tiempo exacta de la ingesta."""
    def apply(self, event: dict, audit_record: EventAuditRecord, context_info: dict) -> None:
        audit_record.ingestion_time = datetime.now(timezone.utc).isoformat()

class SourceFileAuditStrategy(AuditStrategy):
    """Inyecta el nombre del archivo de origen detectado."""
    def apply(self, event: dict, audit_record: EventAuditRecord, context_info: dict) -> None:
        audit_record.source_file = context_info.get("file_name", "unknown_source")

class BatchIdAuditStrategy(AuditStrategy):
    """Inyecta el identificador único del lote de procesamiento."""
    def apply(self, event: dict, audit_record: EventAuditRecord, context_info: dict) -> None:
        audit_record.batch_id = context_info.get("batch_id", "unknown_batch")