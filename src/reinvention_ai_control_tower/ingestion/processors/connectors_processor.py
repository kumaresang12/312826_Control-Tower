"""
Connectors Event Processor
"""

import logging
from typing import Any, Dict

from reinvention_ai_control_tower.integration.connectors.connectors_client import ConnectorsClient

from .base_processor import BaseProcessor

logger = logging.getLogger(__name__)


class ConnectorsProcessor(BaseProcessor):
    """Processes Connectors events"""

    def __init__(self):
        self.connectors_client = ConnectorsClient()

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Normalize a connectors.* event into fact_fields + detail_fields.
        """
        payload = self._event_payload(event)

        fact_fields = self._extract_fact_fields(event, "connectors")

        # Summary used by downstream query and analytics surfaces.
        payload_summary = {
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

        detail_fields = {
            "event_time": fact_fields["event_time"],
            "event_id": fact_fields["event_id"],
            "tenant_id": fact_fields["tenant_id"],
            "region": fact_fields["region"],
            "event_type": fact_fields.get("event_type"),
            # Connectors-specific
            "connector_id": self._first_present(
                self._mapping_value(event, "connector_id"),
                self._mapping_value(payload, "connector_id"),
            ),
            "operation": payload.get("operation"),
            "auth_method": payload.get("auth_method"),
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
