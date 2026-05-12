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
        normalized = self._extract_common_fields(event)
        normalized["event_category"] = "tools"

        payload = event.get("payload", {}) or {}

        # Root-level entity refs (flattened event shape — see canvas_processor pattern).
        normalized["tool_id"] = event.get("tool_id") or payload.get("tool_id")
        normalized["artifact_id"] = event.get("artifact_id") or payload.get("artifact_id")
        normalized["workflow_id"] = event.get("workflow_id")
        normalized["asset_id"] = event.get("asset_id")

        # error_code and token_count are at root level — base processor does not extract these
        normalized["error_code"] = event.get("error_code") or payload.get("error_code")
        normalized["token_count"] = event.get("token_count") or payload.get("token_count")

        # Metrics
        normalized["latency_ms"] = event.get("latency_ms") or payload.get("latency_ms")
        normalized["byte_count"] = event.get("byte_count") or payload.get("byte_count")
        normalized["error_message"] = event.get("error_message") or payload.get("error_message")

        # Status — base processor already prioritises root → payload → infer.
        normalized["status"] = self._extract_status(event)

        # Token-usage attribution (LLM call costs surfacing through tools module).
        # _enrich_with_token_cost no-ops for non-token events.

        # Build payload_summary from tools-specific payload fields.
        normalized["payload_summary"] = {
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

        # Compute cost_usd for llm.usage.recorded events emitted via tools module.
        if normalized.get("token_count") is None:
            normalized["token_count"] = (
                payload.get("total_tokens")
                or (
                    (payload.get("input_tokens") or 0) + (payload.get("output_tokens") or 0)
                    if (payload.get("input_tokens") or payload.get("output_tokens"))
                    else None
                )
            )
        self._enrich_with_token_cost(event, normalized)

        # --- REACTIVE LOGIC ---
        try:
            event_type = event.get("event_type", "")
            if event_type == "tools.export.denied":
                logger.warning(f"Tool export denied for tenant: {normalized['tenant_id']}")
                # TODO: Implement deny_export integration later
        except Exception as e:
            logger.error(f"Failed to execute reactive logic for event {normalized['event_id']}: {e}")

        return normalized
