"""
Hub Event Processor
"""

from typing import Dict, Any
from .base_processor import BaseProcessor
from reinvention_ai_control_tower.integration.hub.hub_client import HubClient
import logging

logger = logging.getLogger(__name__)


class HubProcessor(BaseProcessor):
    """Processes Hub events"""
    
    def __init__(self):
        self.hub_client = HubClient()
    
    async def normalize(
        self,
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Normalize Hub event to Ops Event Model.
        Also triggers reactive logic via HubClient.
        """
        payload = event.get("payload", {})
        normalized = self._extract_common_fields(event)
        
        # Build payload summary for search indexing
        summary_fields = [
            "run_id", "step_id", "workflow_id", "status", 
            "model_name", "input_tokens", "output_tokens",
            "error_code", "error_message", "byte_count", "token_count"
        ]
        summary = self._build_payload_summary(event, summary_fields)
        
        # Flatten token usage if present (Hub-specific structure)
        if "token_usage" in payload:
            summary.update(payload["token_usage"])
            
        normalized.update({
            "event_category": "hub",
            
            # Hub specific correlation/references
            "workflow_id": payload.get("workflow_id") or normalized.get("workflow_id"),
            
            # Outcome
            "status": self._extract_status(event),
            "error_code": payload.get("error_code"),
            "error_message": payload.get("error_message"),
            
            # Metrics
            "latency_ms": payload.get("latency_ms"),
            "token_count": (
                payload.get("token_usage", {}).get("total_tokens") 
                or payload.get("total_tokens")
                or ((payload.get("input_tokens", 0) + payload.get("output_tokens", 0)) if (payload.get("input_tokens") or payload.get("output_tokens")) else None)
            ),
            "byte_count": payload.get("byte_count"),
            
            # Summary
            "payload_summary": summary,
        })
        
        # --- REACTIVE LOGIC ---
        try:
            event_type = event.get("event_type", "")
            if event_type == "hub.budget.exceeded":
                logger.info(f"Triggering budget control for tenant: {normalized['tenant_id']}")
                # Example reaction: Pause workflows
                await self.hub_client.pause_scheduled_workflows(
                    tenant_id=normalized["tenant_id"],
                    reason="Budget Exceeded",
                    requested_by="control-tower",
                    action_id=normalized["event_id"]
                )
        except Exception as e:
            logger.error(f"Failed to execute reactive logic for event {normalized['event_id']}: {e}")
            
        return normalized
