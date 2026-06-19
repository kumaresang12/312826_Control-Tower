"""
Memory Event Processor
"""

from typing import Any, Dict

from reinvention_ai_control_tower.ingestion.processors.base_processor import BaseProcessor


class MemoryProcessor(BaseProcessor):
    """Processes Enterprise Memory events"""

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Normalize a memory.* event into fact_fields + detail_fields.
        """
        payload = self._event_payload(event)

        fact_fields = self._extract_fact_fields(event, "memory")

        # Build payload_summary for downstream query and analytics surfaces.
        payload_summary = {
            k: v
            for k, v in {
                "operation":         payload.get("operation"),
                "query":             payload.get("query"),
                "http_method":       payload.get("http_method"),
                "path":              payload.get("path"),
                "status_code":       payload.get("status_code"),
                "duration_ms":       payload.get("duration_ms"),
                "product_caller":    payload.get("product_caller"),
                "transaction_id":    payload.get("transaction_id"),
                "version":           payload.get("version"),
                "error_message":     payload.get("error_message"),
                "llm_model":         payload.get("llm_model"),
                "embedding_model":   payload.get("embedding_model"),
                "purpose":           payload.get("purpose"),
                "total_tokens":      payload.get("total_tokens"),
                "prompt_tokens":     payload.get("prompt_tokens"),
                "completion_tokens": payload.get("completion_tokens"),
            }.items()
            if v is not None and v != ""
        }

        # Token-cost enrichment for memory token_usage events.
        if fact_fields.get("token_count") is None:
            fact_fields["token_count"] = payload.get("total_tokens")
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
            # Memory-specific
            "operation": payload.get("operation"),
            "memory_id": self._first_present(
                self._mapping_value(event, "memory_id"),
                self._mapping_value(payload, "memory_id"),
            ),
            "query_text": payload.get("query"),
            "result_count": payload.get("result_count"),
            "latency_ms": self._first_present(
                self._mapping_value(event, "latency_ms"),
                self._mapping_value(payload, "latency_ms"),
            ),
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

        return {"fact_fields": fact_fields, "detail_fields": detail_fields}
