"""
LiteLLM Spend Processor

Normalizes litellm.spend.recorded events into the standard
fact_fields / detail_fields structure consumed by the committer.
"""

from typing import Any, Dict

from .base_processor import BaseProcessor


class LiteLLMProcessor(BaseProcessor):
    """Passes litellm.spend.recorded events through to the llm_usage table."""

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        fact_fields = self._extract_fact_fields(event, "litellm")

        payload = self._event_payload(event)

        detail_fields = {
            "payload": payload,
            "tool_id": event.get("tool_id"),
        }

        return {"fact_fields": fact_fields, "detail_fields": detail_fields}
