"""
Marketplace Event Processor
"""

from typing import Any, Dict

from reinvention_ai_control_tower.ingestion.processors.base_processor import BaseProcessor


class MarketplaceProcessor(BaseProcessor):
    """Processes Marketplace events"""

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Normalize a marketplace.* event into fact_fields + detail_fields.
        """
        payload = self._event_payload(event)

        fact_fields = self._extract_fact_fields(event, "marketplace")

        payload_summary = {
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

        detail_fields = {
            "event_time": fact_fields["event_time"],
            "event_id": fact_fields["event_id"],
            "tenant_id": fact_fields["tenant_id"],
            "region": fact_fields["region"],
            "event_type": fact_fields.get("event_type"),
            # Marketplace-specific
            "asset_id": self._first_present(
                self._mapping_value(event, "asset_id"),
                self._mapping_value(payload, "asset_id"),
            ),
            "operation": payload.get("operation"),
            "version": payload.get("version"),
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
