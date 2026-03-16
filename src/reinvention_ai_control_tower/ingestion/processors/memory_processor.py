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
        
        # Add category
        normalized["event_category"] = "memory"
        
        # Add memory-specific fields
        payload = event.get("payload", {})
        normalized["memory_id"] = payload.get("memory_id")
        normalized["latency_ms"] = payload.get("latency_ms")
        normalized["byte_count"] = payload.get("byte_count")
        normalized["error_message"] = payload.get("error_message")
        
        # Status
        normalized["status"] = self._extract_status(event)
        
        # Payload Summary
        summary_fields = [
            "memory_id", "operation", "query", 
            "status", "latency_ms", "error_code", "error_message", "byte_count"
        ]
        summary = self._build_payload_summary(event, summary_fields)
        
        normalized["payload_summary"] = summary
        
        return normalized

