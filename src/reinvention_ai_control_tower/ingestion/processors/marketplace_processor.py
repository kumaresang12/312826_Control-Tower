"""
Marketplace Event Processor
"""

from typing import Dict, Any
from reinvention_ai_control_tower.ingestion.processors.base_processor import BaseProcessor


class MarketplaceProcessor(BaseProcessor):
    """Processes Marketplace events"""

    async def normalize(
        self,
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Normalize Marketplace event to Ops Event Model.
        """
        normalized = self._extract_common_fields(event)
        normalized["event_category"] = "marketplace"

        payload = event.get("payload", {}) or {}

        # Root-level entity refs (flattened event shape — see canvas_processor pattern).
        normalized["asset_id"] = event.get("asset_id") or payload.get("asset_id")
        normalized["tool_id"] = event.get("tool_id") or payload.get("tool_id")
        normalized["workflow_id"] = event.get("workflow_id")

        # error_code and token_count are at root level — base processor does not extract these
        normalized["error_code"] = event.get("error_code") or payload.get("error_code")
        normalized["token_count"] = event.get("token_count") or payload.get("token_count")

        # Outcome / Metrics
        normalized["status"] = self._extract_status(event)
        normalized["latency_ms"] = event.get("latency_ms") or payload.get("latency_ms")
        normalized["byte_count"] = event.get("byte_count") or payload.get("byte_count")
        normalized["error_message"] = event.get("error_message") or payload.get("error_message")

        # Build payload_summary from marketplace-specific payload fields.
        normalized["payload_summary"] = {
            k: v
            for k, v in {
                "operation":          payload.get("operation"),
                "version":            payload.get("version"),
                "asset_type":         payload.get("asset_type"),
                "publisher":          payload.get("publisher"),
                "approval_status":    payload.get("approval_status"),
                "deprecation_reason": payload.get("deprecation_reason"),
                "rollback_reason":    payload.get("rollback_reason"),
                "previous_version":   payload.get("previous_version"),
                "error_message":      payload.get("error_message"),
            }.items()
            if v is not None and v != ""
        }

        return normalized
