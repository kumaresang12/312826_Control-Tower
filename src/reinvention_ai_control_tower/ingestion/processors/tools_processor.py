"""
Tools Event Processor
"""

from typing import Dict, Any
from .base_processor import BaseProcessor
from reinvention_ai_control_tower.integration.tools.tools_client import ToolsClient
import logging

logger = logging.getLogger(__name__)


class ToolsProcessor(BaseProcessor):
    """Processes Tools events"""
    
    def __init__(self):
        self.tools_client = ToolsClient()
    
    async def normalize(
        self,
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Normalize Tools event to Ops Event Model.
        """
        payload = event.get("payload", {})
        
        summary_fields = [
            "tool_id", "artifact_id", "status", "latency_ms", 
            "error_code", "error_message", "byte_count", "artifact_size_bytes"
        ]
        summary = self._build_payload_summary(event, summary_fields)

        normalized = self._extract_common_fields(event)
        normalized.update({
            "event_category": "tools",
            
            # Correlation/Entity refs
            "tool_id": event.get("tool_id") or payload.get("tool_id"),
            "artifact_id": event.get("artifact_id") or payload.get("artifact_id") or normalized.get("artifact_id"),
            
            # Outcome
            "status": event.get("status") or self._extract_status(event),
            "latency_ms": event.get("latency_ms") or payload.get("latency_ms"),
            "error_code": event.get("error_code") or payload.get("error_code"),
            "error_message": event.get("error_message") or payload.get("error_message"),
            "byte_count": event.get("byte_count") or payload.get("byte_count"),
            
            "payload_summary": summary,
        })
        
        # --- REACTIVE LOGIC ---
        try:
            event_type = event.get("event_type", "")
            if event_type == "tools.export.denied":
                 logger.warning(f"Tool export denied for tenant: {normalized['tenant_id']}")
                 # TODO: Implement deny_export integration later
                 # Trigger an alert via ToolsClient
                 # await self.tools_client.deny_export(
                 #    tenant_id=normalized["tenant_id"],
                 #    reason="Compliance Check Failed",
                 #    requested_by="control-tower",
                 #    action_id=normalized["event_id"]
                 # )
        except Exception as e:
            logger.error(f"Failed to execute reactive logic for event {normalized['event_id']}: {e}")

        return normalized

    # Removed _extract_status override as base logic handles success/failure extraction correctly

