"""
Base Event Processor
"""

from typing import Dict, Any, List, Optional
import abc

class BaseProcessor(abc.ABC):
    """Base class for all event processors"""

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize event to Ops Event Model. Must be implemented by subclasses."""
        raise NotImplementedError



    def _extract_status(self, event: Dict[str, Any]) -> str:
        """Extract status from event payload or infer from event type"""
        payload = event.get("payload", {})
        status_in_payload = payload.get("status", "").lower() if isinstance(payload.get("status"), str) else ""
        
        # Priority 1: Explicit status in payload
        if status_in_payload:
            if status_in_payload in ["success", "completed"]:
                return "completed"
            if status_in_payload in ["failure", "failed", "error"]:
                return "failure"
            if status_in_payload == "denied":
                return "denied"
            if status_in_payload == "pending":
                return "pending"
            return status_in_payload # Fallback for unknown statuses
            
        # Priority 2: Infer from event type
        event_type = event.get("event_type", "").lower()
        if "failed" in event_type or "error" in event_type:
            return "failure"
        if "completed" in event_type or "success" in event_type:
            return "completed"
        
        return "pending"

    def _extract_actor(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Extract actor information"""
        actor = event.get("actor", {})
        return {
            "user_id": actor.get("user_id"),
            "actor_type": actor.get("actor_type", "system")
        }

    def _extract_common_fields(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Extract standard fields common to all events"""
        actor = self._extract_actor(event)
        
        # Correlation IDs can be at root (ADR-005) or in 'correlation' block (ADR-002)
        correlation = event.get("correlation", {})
        
        return {
            "event_id": event.get("event_id"),
            "event_type": event.get("event_type"),
            "event_time": event.get("event_time"),
            "tenant_id": event.get("tenant_id"),
            "region": event.get("region"),
            "schema_version": event.get("schema_version"),
            
            # Correlation
            "trace_id": event.get("trace_id") or correlation.get("trace_id"),
            "run_id": event.get("run_id") or correlation.get("run_id"),
            "step_id": event.get("step_id") or correlation.get("step_id"),
            "invocation_id": event.get("invocation_id") or correlation.get("invocation_id"),
            
            # Actor
            "user_id": actor["user_id"],
            "actor_type": actor["actor_type"],
        }

    def _build_payload_summary(self, event: Dict[str, Any], fields: List[str]) -> Dict[str, Any]:
        """Build payload summary from specific fields"""
        payload = event.get("payload", {})
        summary = {}
        for field in fields:
            if field in payload:
                summary[field] = payload[field]
        return summary
