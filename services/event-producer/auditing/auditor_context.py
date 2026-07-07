from typing import List
from .strategies import AuditStrategy
from .models import EventAuditRecord

class AuditorContext:
    """Aplica una secuencia de estrategias de auditoría y empaqueta el resultado."""
    
    def __init__(self, strategies: List[AuditStrategy]):
        self._strategies = strategies

    def audit_event(self, event: dict, context_info: dict = None) -> dict:
        if context_info is None:
            context_info = {}
            
        audited_event = event.copy()
        
        # 1. Inicializar el esquema estructurado
        audit_record = EventAuditRecord()
        
        # 2. Aplicar todas las estrategias para poblar el esquema
        for strategy in self._strategies:
            strategy.apply(audited_event, audit_record, context_info)
            
        # 3. Anidar la auditoría limpiamente en el evento
        audited_event["_audit"] = audit_record.to_dict()
        
        return audited_event