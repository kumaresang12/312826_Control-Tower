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
        normalized = self._extract_common_fields(event)
        normalized["event_category"] = "hub"

        payload = event.get("payload", {}) or {}

        # Root-level entity refs (flattened event shape — see canvas_processor pattern).
        normalized["workflow_id"] = event.get("workflow_id") or payload.get("workflow_id")
        normalized["tool_id"] = event.get("tool_id") or payload.get("tool_id")
        normalized["asset_id"] = event.get("asset_id")

        # Outcome
        normalized["status"] = self._extract_status(event)
        normalized["error_code"] = event.get("error_code") or payload.get("error_code")
        normalized["error_message"] = event.get("error_message") or payload.get("error_message")

        # Metrics
        normalized["latency_ms"] = event.get("latency_ms") or payload.get("latency_ms")
        normalized["byte_count"] = event.get("byte_count") or payload.get("byte_count")

        # token_count: prefer root, then aggregate from payload.token_usage if available.
        token_usage = payload.get("token_usage", {}) or {}
        normalized["token_count"] = (
            event.get("token_count")
            or token_usage.get("total_tokens")
            or payload.get("total_tokens")
            or (
                (payload.get("input_tokens", 0) + payload.get("output_tokens", 0))
                if (payload.get("input_tokens") or payload.get("output_tokens"))
                else None
            )
        )

        # Build payload_summary from hub-specific payload fields.
        summary = {
            k: v
            for k, v in {
                "model_name":     payload.get("model_name"),
                "input_tokens":   payload.get("input_tokens"),
                "output_tokens":  payload.get("output_tokens"),
                "policy_id":      payload.get("policy_id"),
                "denial_reason":  payload.get("denial_reason"),
                "budget_limit":   payload.get("budget_limit"),
                "budget_used":    payload.get("budget_used"),
                "error_message": payload.get("error_message"),
            }.items()
            if v is not None and v != ""
        }
        # Flatten token usage if present (Hub-specific structure).
        if isinstance(token_usage, dict):
            summary.update({k: v for k, v in token_usage.items() if v is not None})

        normalized["payload_summary"] = summary

        # Attach cost_usd to payload_summary for token-usage / llm.usage.recorded events.
        self._enrich_with_token_cost(event, normalized)

        # --- REACTIVE LOGIC ---
        try:
            event_type = event.get("event_type", "")
            if event_type == "hub.budget.exceeded":
                logger.info(f"Triggering budget control for tenant: {normalized['tenant_id']}")
                await self.hub_client.pause_scheduled_workflows(
                    tenant_id=normalized["tenant_id"],
                    reason="Budget Exceeded",
                    requested_by="control-tower",
                    action_id=normalized["event_id"],
                )
        except Exception as e:
            logger.error(f"Failed to execute reactive logic for event {normalized['event_id']}: {e}")

        return normalized
