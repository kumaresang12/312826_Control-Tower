"""
Base Event Processor
"""

from typing import Dict, Any, List, Optional
import abc

from reinvention_ai_control_tower.ingestion.processors.token_pricing import (
    calculate_token_cost_usd,
    is_token_usage_event,
)

class BaseProcessor(abc.ABC):
    """Base class for all event processors"""

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize event to Ops Event Model. Must be implemented by subclasses."""
        raise NotImplementedError



    def _extract_status(self, event: Dict[str, Any]) -> str:
        """Extract status from event - checks root level first, then payload, then infers from event type"""

        def _normalise(s: str) -> str:
            s = s.lower().strip()
            if s in ("success",):
                return "success"
            if s in ("completed",):
                return "completed"
            if s in ("failure", "failed", "error"):
                return "failure"
            if s == "denied":
                return "denied"
            if s == "pending":
                return "pending"
            return s

        # Priority 1: root-level status (producers set this directly on the event)
        root_status = event.get("status")
        if isinstance(root_status, str) and root_status.strip():
            return _normalise(root_status)

        # Priority 2: status inside payload
        payload = event.get("payload", {})
        payload_status = payload.get("status") if isinstance(payload, dict) else None
        if isinstance(payload_status, str) and payload_status.strip():
            return _normalise(payload_status)

        # Priority 3: infer from event type suffix
        event_type = event.get("event_type", "").lower()
        if "failed" in event_type or "error" in event_type:
            return "failure"
        if "completed" in event_type or "success" in event_type:
            return "completed"

        return "pending"

    def _extract_actor(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Extract actor information — checks nested 'actor' block first, then root level"""
        actor = event.get("actor", {}) or {}
        return {
            "user_id": actor.get("user_id") or event.get("user_id"),
            "actor_type": actor.get("actor_type") or event.get("actor_type") or "system",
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

    def _enrich_with_token_cost(self, event: Dict[str, Any], normalized: Dict[str, Any]) -> None:
        """
        For token-usage events, compute `cost_usd = total_tokens * rate_per_token`
        and merge model_name / total_tokens / cost_usd into normalized['payload_summary'].
        No-op for non-token events.
        """
        event_type = event.get("event_type", "")
        if not is_token_usage_event(event_type):
            return

        payload = event.get("payload", {}) or {}
        model_name = (
            payload.get("model_name")
            or payload.get("llm_model")
            or payload.get("embedding_model")
        )
        total_tokens = (
            normalized.get("token_count")
            or payload.get("total_tokens")
            or (
                (payload.get("input_tokens") or 0) + (payload.get("output_tokens") or 0)
                if (payload.get("input_tokens") or payload.get("output_tokens"))
                else None
            )
        )

        cost_usd = calculate_token_cost_usd(total_tokens, model_name)
        if cost_usd is None:
            return

        summary = normalized.setdefault("payload_summary", {})
        if model_name and "model_name" not in summary:
            summary["model_name"] = model_name
        if total_tokens is not None and "total_tokens" not in summary:
            summary["total_tokens"] = int(total_tokens)
        summary["cost_usd"] = cost_usd
