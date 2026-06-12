"""
Hub Event Processor
"""

import logging
from typing import Any, Dict

from reinvention_ai_control_tower.integration.hub.hub_client import HubClient

from .base_processor import BaseProcessor

logger = logging.getLogger(__name__)


class HubProcessor(BaseProcessor):
    """Processes Hub events"""

    def __init__(self):
        self.hub_client = HubClient()

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Normalize a hub.* event into fact_fields + detail_fields.
        Also triggers reactive logic via HubClient.
        """
        payload = self._event_payload(event)

        fact_fields = self._extract_fact_fields(event, "hub")

        # Token usage (may be nested or flat)
        token_usage = payload.get("token_usage") if isinstance(payload.get("token_usage"), dict) else {}
        input_tokens = self._first_present(
            self._mapping_value(token_usage, "input_tokens"),
            self._mapping_value(payload, "input_tokens"),
        )
        output_tokens = self._first_present(
            self._mapping_value(token_usage, "output_tokens"),
            self._mapping_value(payload, "output_tokens"),
        )
        total_tokens = self._first_present(
            self._mapping_value(token_usage, "total_tokens"),
            self._mapping_value(payload, "total_tokens"),
        )

        # Summary used by downstream query and analytics surfaces.
        payload_summary = {
            k: v
            for k, v in {
                "model_name":     payload.get("model_name"),
                "input_tokens":   payload.get("input_tokens"),
                "output_tokens":  payload.get("output_tokens"),
                "policy_id":      payload.get("policy_id"),
                "denial_reason":  payload.get("denial_reason"),
                "budget_limit":   payload.get("budget_limit"),
                "budget_used":    payload.get("budget_used"),
                "error_message":  payload.get("error_message"),
            }.items()
            if v is not None and v != ""
        }
        if isinstance(token_usage, dict):
            payload_summary.update({k: v for k, v in token_usage.items() if v is not None})

        # token_count from any nested/flat source
        if fact_fields.get("token_count") is None and total_tokens is not None:
            fact_fields["token_count"] = total_tokens

        # Cost enrichment for llm.usage.recorded events emitted via hub.
        cost_carrier = {
            "token_count": fact_fields.get("token_count"),
            "payload_summary": payload_summary,
        }
        self._enrich_with_token_cost(event, cost_carrier)
        payload_summary = cost_carrier.get("payload_summary", payload_summary)

        detail_fields = {
            "event_time": fact_fields["event_time"],
            "event_id": fact_fields["event_id"],
            "tenant_id": fact_fields["tenant_id"],
            "region": fact_fields["region"],
            "event_type": fact_fields.get("event_type"),
            # Hub-specific
            "workflow_id": self._first_present(
                self._mapping_value(payload, "workflow_id"),
                self._mapping_value(event, "workflow_id"),
            ),
            "model_name": payload.get("model_name"),
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "total_tokens": total_tokens,
            "byte_count": self._first_present(
                self._mapping_value(event, "byte_count"),
                self._mapping_value(payload, "byte_count"),
            ),
            "error_code": fact_fields.get("error_code"),
            "error_message": self._first_present(
                self._mapping_value(event, "error_message"),
                self._mapping_value(payload, "error_message"),
            ),
            "payload": self._stored_payload(event),
            "payload_summary": payload_summary,
        }

        # --- REACTIVE LOGIC ---
        try:
            if event.get("event_type") == "hub.budget.exceeded":
                logger.info(
                    "Triggering budget control for tenant: %s",
                    fact_fields["tenant_id"],
                )
                await self.hub_client.pause_scheduled_workflows(
                    tenant_id=fact_fields["tenant_id"],
                    reason="Budget Exceeded",
                    requested_by="control-tower",
                    action_id=fact_fields["event_id"],
                )
        except Exception as exc:
            logger.error(
                "Failed to execute reactive logic for event %s: %s",
                fact_fields["event_id"],
                exc,
            )

        return {"fact_fields": fact_fields, "detail_fields": detail_fields}
