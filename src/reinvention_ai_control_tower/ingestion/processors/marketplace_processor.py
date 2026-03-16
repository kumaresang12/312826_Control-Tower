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
        
        # Add category
        normalized["event_category"] = "marketplace"
        
        # Add marketplace-specific fields
        payload = event.get("payload", {})
        normalized["asset_id"] = payload.get("asset_id")
        
        # Outcome
        normalized["status"] = self._extract_status(event)
        normalized["error_code"] = payload.get("error_code")
        normalized["error_message"] = payload.get("error_message")
        
        # Metrics
        normalized["latency_ms"] = payload.get("latency_ms")
        normalized["byte_count"] = payload.get("byte_count")
        
        # Payload Summary
        summary_fields = [
            "asset_id", "operation", "version", 
            "status", "latency_ms", "error_code", "error_message", "byte_count"
        ]
        summary = self._build_payload_summary(event, summary_fields)
        
        normalized["payload_summary"] = summary
        
        return normalized
