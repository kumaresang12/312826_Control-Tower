from typing import Dict, Any
from reinvention_ai_control_tower.ingestion.processors.base_processor import BaseProcessor

class MemoryProcessor(BaseProcessor):
    """Processes Enterprise Memory events"""

    async def normalize(
        self,
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Normalize Memory event to Ops Event Model.
        """
        normalized = self._extract_common_fields(event)

        normalized["event_category"] = "memory"

        payload = event.get("payload", {}) or {}

        # Root-level entity refs (flattened event shape — see canvas_processor pattern).
        normalized["memory_id"] = event.get("memory_id") or payload.get("memory_id")
        normalized["workflow_id"] = event.get("workflow_id") or payload.get("workflow_id")
        normalized["asset_id"] = event.get("asset_id")

        # error_code and token_count are at root level — base processor does not extract these
        normalized["error_code"] = event.get("error_code") or payload.get("error_code")
        normalized["token_count"] = event.get("token_count") or payload.get("token_count")

        # Metrics
        normalized["latency_ms"] = event.get("latency_ms") or payload.get("latency_ms")
        normalized["byte_count"] = event.get("byte_count") or payload.get("byte_count")
        normalized["error_message"] = event.get("error_message") or payload.get("error_message")

        normalized["status"] = self._extract_status(event)

        # Build payload_summary from memory-specific payload fields.
        normalized["payload_summary"] = {
            k: v
            for k, v in {
                "operation":        payload.get("operation"),
                "query":            payload.get("query"),
                "http_method":      payload.get("http_method"),
                "path":             payload.get("path"),
                "status_code":      payload.get("status_code"),
                "duration_ms":      payload.get("duration_ms"),
                "product_caller":   payload.get("product_caller"),
                "transaction_id":   payload.get("transaction_id"),
                "version":          payload.get("version"),
                "error_message":    payload.get("error_message"),
            }.items()
            if v is not None and v != ""
        }

        return normalized
