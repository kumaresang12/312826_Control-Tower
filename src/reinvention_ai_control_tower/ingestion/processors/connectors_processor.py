"""
Connectors Event Processor
"""

from typing import Dict, Any
from .base_processor import BaseProcessor
from reinvention_ai_control_tower.integration.connectors.connectors_client import ConnectorsClient
import logging

logger = logging.getLogger(__name__)


class ConnectorsProcessor(BaseProcessor):
    """Processes Connectors events"""
    
    def __init__(self):
        self.connectors_client = ConnectorsClient()
    
    async def normalize(
        self,
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Normalize Connectors event to Ops Event Model.
        """
        payload = event.get("payload", {})
        
        summary_fields = [
            "connector_id", "status", "latency_ms", 
            "error_code", "error_message", "byte_count"
        ]
        summary = self._build_payload_summary(event, summary_fields)

        normalized = self._extract_common_fields(event)
        normalized.update({
            "event_category": "connectors",
            
            # Correlation/Entity refs
            "connector_id": event.get("connector_id") or payload.get("connector_id"),
            
            # Outcome
            "status": event.get("status") or self._extract_status(event),
            "latency_ms": event.get("latency_ms") or payload.get("latency_ms"),
            "error_code": event.get("error_code") or payload.get("error_code"),
            "error_message": event.get("error_message") or payload.get("error_message"),
            "byte_count": event.get("byte_count") or payload.get("byte_count"),
            
            "payload_summary": summary,
        })

        return normalized

