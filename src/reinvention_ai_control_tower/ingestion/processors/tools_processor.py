"""
Tools Event Processor

Maps every tools.* event into:
  fact_fields   → event_fact (envelope + sub_topic/description/severity)
  detail_fields → tools_event_details (tool/artifact/version/classification + tail payload)
"""

import logging
from typing import Any, Dict

from reinvention_ai_control_tower.integration.tools.tools_client import ToolsClient

from .base_processor import BaseProcessor

logger = logging.getLogger(__name__)


class ToolsProcessor(BaseProcessor):
    """Processes Tools events"""

    def __init__(self):
        self.tools_client = ToolsClient()

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        payload = self._event_payload(event)

        fact_fields = self._extract_fact_fields(event, "tools")

        tool_id = self._first_present(
            self._mapping_value(event, "tool_id"),
            self._mapping_value(payload, "tool_id"),
        )
        artifact_id = self._first_present(
            self._mapping_value(event, "artifact_id"),
            self._mapping_value(payload, "artifact_id"),
        )

        size_bytes = self._first_present(
            self._mapping_value(payload, "size_bytes"),
            self._mapping_value(payload, "artifact_size_bytes"),
        )

        # Build payload_summary for normalized_events backward-compat (preserves
        # existing token-cost enrichment behaviour).
        payload_summary = {
            k: v
            for k, v in {
                "version":              payload.get("version"),
                "registration_type":    payload.get("registration_type"),
                "registered_by":        payload.get("registered_by"),
                "schema_uri":           payload.get("schema_uri"),
                "classification":       payload.get("classification"),
                "artifact_type":        payload.get("artifact_type"),
                "artifact_size_bytes":  payload.get("artifact_size_bytes"),
                "deprecation_reason":   payload.get("deprecation_reason"),
                "retirement_reason":    payload.get("retirement_reason"),
                "replacement_version":  payload.get("replacement_version"),
                "kill_switch_enabled":  payload.get("kill_switch_enabled"),
                "denial_reason":        payload.get("denial_reason"),
                "policy_id":            payload.get("policy_id"),
                "deletion_type":        payload.get("deletion_type"),
                "access_type":          payload.get("access_type"),
                "export_format":        payload.get("export_format"),
                "error_message":        payload.get("error_message"),
                "model_name":           payload.get("model_name"),
                "total_tokens":         payload.get("total_tokens"),
                "input_tokens":         payload.get("input_tokens"),
                "output_tokens":        payload.get("output_tokens"),
            }.items()
            if v is not None and v != ""
        }

        # Token-cost enrichment for llm.usage.recorded events emitted via tools.
        if fact_fields.get("token_count") is None:
            fact_fields["token_count"] = self._first_present(
                self._mapping_value(payload, "total_tokens"),
            )
        # _enrich_with_token_cost expects a dict with token_count and writes
        # cost_usd into payload_summary. Operate on a temp dict that mirrors
        # the legacy structure.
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

            # Identity / correlation
            "tool_id": tool_id,
            "invocation_id": self._first_present(
                self._mapping_value(event, "invocation_id"),
                self._mapping_value(payload, "invocation_id"),
            ),
            "artifact_id": artifact_id,

            # Promoted from payload — useful Prometheus labels
            "version": payload.get("version"),
            "artifact_type": (payload.get("artifact_type") or "").lower() or None,
            "classification": payload.get("classification"),
            "lineage_record_id": payload.get("lineage_record_id"),

            # Metrics
            "size_bytes": size_bytes,
            "byte_count": self._first_present(
                self._mapping_value(event, "byte_count"),
                self._mapping_value(payload, "byte_count"),
            ),

            # Outcome detail
            "error_code": fact_fields.get("error_code"),
            "error_message": self._first_present(
                self._mapping_value(event, "error_message"),
                self._mapping_value(payload, "error_message"),
            ),

            # Tail payload — registration metadata, deprecation reasons, kill switch state, tags…
            "payload": self._stored_payload(event),
            # Backward-compat summary consumed by NormalizedEventsDB
            "payload_summary": payload_summary,
        }

        # --- REACTIVE LOGIC ---
        try:
            if event.get("event_type") == "tools.export.denied":
                logger.warning(
                    "Tool export denied for tenant: %s",
                    fact_fields["tenant_id"],
                )
        except Exception as exc:
            logger.error(
                "Failed to execute reactive logic for event %s: %s",
                fact_fields["event_id"],
                exc,
            )

        return {"fact_fields": fact_fields, "detail_fields": detail_fields}
