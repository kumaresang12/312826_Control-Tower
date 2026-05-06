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
        normalized = self._extract_common_fields(event)
        normalized["event_category"] = "connectors"

        payload = event.get("payload", {}) or {}

        # Root-level entity refs (flattened event shape — see canvas_processor pattern).
        normalized["connector_id"] = event.get("connector_id") or payload.get("connector_id")
        normalized["tool_id"] = event.get("tool_id") or payload.get("tool_id")
        normalized["workflow_id"] = event.get("workflow_id")
        normalized["asset_id"] = event.get("asset_id")

        # error_code and token_count are at root level — base processor does not extract these
        normalized["error_code"] = event.get("error_code") or payload.get("error_code")
        normalized["token_count"] = event.get("token_count") or payload.get("token_count")

        # Outcome / Metrics
        normalized["status"] = self._extract_status(event)
        normalized["latency_ms"] = event.get("latency_ms") or payload.get("latency_ms")
        normalized["byte_count"] = event.get("byte_count") or payload.get("byte_count")
        normalized["error_message"] = event.get("error_message") or payload.get("error_message")

        # Build payload_summary from connectors-specific payload fields.
        normalized["payload_summary"] = {
            k: v
            for k, v in {
                "operation":        payload.get("operation"),
                "endpoint":         payload.get("endpoint"),
                "http_method":      payload.get("http_method"),
                "status_code":      payload.get("status_code"),
                "residency_region": payload.get("residency_region"),
                "denial_reason":    payload.get("denial_reason"),
                "filter_reason":    payload.get("filter_reason"),
                "rate_limit_key":   payload.get("rate_limit_key"),
                "error_message":    payload.get("error_message"),
            }.items()
            if v is not None and v != ""
        }

        return normalized
