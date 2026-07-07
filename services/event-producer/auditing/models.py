from dataclasses import dataclass, asdict
from typing import Optional

@dataclass
class EventAuditRecord:
    """Esquema estructurado para los metadatos de auditoría de un evento."""
    ingestion_time: Optional[str] = None
    source_file: Optional[str] = None
    batch_id: Optional[str] = None
    producer_version: str = "1.0.0"

    def to_dict(self) -> dict:
        return asdict(self)