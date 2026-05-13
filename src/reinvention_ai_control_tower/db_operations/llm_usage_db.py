"""
LLM Usage Database Operations

Writes one row per token-usage event to the cross-cutting `llm_usage`
hypertable, regardless of originating module.

Cost computation:
  - If the event provides a numeric, non-zero cost_usd → use it directly.
  - If cost_usd is missing, "NA", 0, or null → compute from token counts
    and the per-model rate in token_pricing.py.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import LlmUsageDetail
from reinvention_ai_control_tower.ingestion.processors.token_pricing import (
    calculate_token_cost_usd,
    is_token_usage_event,
)

logger = logging.getLogger(__name__)


def _resolve_cost(raw_cost: Any, total_tokens: int | None, model_name: str | None) -> float | None:
    """Return a valid USD cost float, falling back to computed value when raw is missing/NA/0."""
    if raw_cost is not None and raw_cost != "NA" and raw_cost != "":
        try:
            val = float(raw_cost)
            if val > 0:
                return val
        except (TypeError, ValueError):
            pass
    return calculate_token_cost_usd(total_tokens, model_name)


class LlmUsageDB:
    """Insert rows into the llm_usage hypertable for every token-usage event."""

    async def store(
        self,
        session: AsyncSession,
        fact_fields: dict[str, Any],
        detail_fields: dict[str, Any],
    ) -> None:
        """
        Persist one LLM usage row.

        Called for any event where `is_token_usage_event(event_type)` is True.
        Receives the already-processed fact_fields and detail_fields from the
        processor so no re-parsing of the original event is needed.

        Handles both payload formats:
          - tools.llm.usage.recorded  (model_name, input_tokens, output_tokens)
          - memory.*.token_usage      (llm_model, prompt_tokens, completion_tokens)
        """
        event_type = fact_fields.get("event_type", "")
        if not is_token_usage_event(event_type):
            return

        payload = detail_fields.get("payload") or {}

        model_name = (
            payload.get("model_name")
            or payload.get("llm_model")
            or payload.get("embedding_model")
        )
        provider = payload.get("provider")

        input_tokens = (
            payload.get("input_tokens")
            or payload.get("prompt_tokens")
        )
        output_tokens = (
            payload.get("output_tokens")
            or payload.get("completion_tokens")
        )
        total_tokens = payload.get("total_tokens")
        if total_tokens is None and (input_tokens or output_tokens):
            total_tokens = (input_tokens or 0) + (output_tokens or 0)

        total_cost_usd = _resolve_cost(
            payload.get("cost_usd"), total_tokens, model_name
        )

        # Safely parse event_time
        event_time = fact_fields.get("event_time")
        if isinstance(event_time, str):
            try:
                event_time = datetime.fromisoformat(event_time)
            except ValueError:
                pass

        # module_name: derive from event_type prefix
        module_name = fact_fields.get("module_name") or payload.get("module_name")
        if not module_name and "." in event_type:
            module_name = event_type.split(".")[0]

        row = LlmUsageDetail(
            event_time=event_time,
            event_id=fact_fields.get("event_id"),
            tenant_id=fact_fields.get("tenant_id"),
            region=fact_fields.get("region"),
            event_type=event_type,
            model_name=model_name,
            provider=provider,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            total_tokens=total_tokens,
            total_cost_usd=total_cost_usd,
            module_name=module_name,
            operation_name=payload.get("operation_name"),
            tool_id=detail_fields.get("tool_id") or payload.get("tool_id"),
        )
        session.add(row)
        logger.debug(
            "llm_usage: stored event_type=%s model=%s tokens=%s cost_usd=%s",
            event_type, model_name, total_tokens, total_cost_usd,
        )
