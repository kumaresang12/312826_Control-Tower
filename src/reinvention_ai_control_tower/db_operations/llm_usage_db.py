"""
LLM Usage Database Operations

Writes one row per token-usage event to the cross-cutting `llm_usage`
hypertable, regardless of originating module.

Cost computation:
  - If the event provides a numeric, non-zero cost_usd → use it directly.
  - If cost_usd is missing, "NA", 0, or null → compute from token counts
    and the per-model rate in token_pricing.py.

Read methods (added for module-routing migration) power the new
GET /v1/telemetry/llm-usage and GET /v1/telemetry/llm-usage/summary endpoints
plus the llm_usage section of GET /summary.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from sqlalchemy import and_, desc, func, select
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
    """Insert + query the llm_usage hypertable."""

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
            payload.get("cost_usd") or payload.get("spend_usd"), total_tokens, model_name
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

    # ------------------------------------------------------------------ #
    # Read paths (added for module-routing migration).                   #
    # ------------------------------------------------------------------ #

    async def query(
        self,
        session: AsyncSession,
        tenant_id: str,
        time_window: tuple[datetime, datetime],
        filters: dict[str, Any] | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """
        List llm_usage rows for a tenant in a time window with optional filters.
        Filter keys: model_name, module_name, event_type, tool_id, operation_name.
        """
        filters = filters or {}
        start_time, end_time = time_window

        stmt = select(LlmUsageDetail).where(
            and_(
                LlmUsageDetail.tenant_id == tenant_id,
                LlmUsageDetail.event_time >= start_time,
                LlmUsageDetail.event_time <= end_time,
            )
        )

        for key in ("model_name", "module_name", "event_type", "tool_id", "operation_name"):
            val = filters.get(key)
            if val:
                stmt = stmt.where(getattr(LlmUsageDetail, key) == val)

        count_stmt = select(func.count()).select_from(stmt.subquery())
        total_count = (await session.execute(count_stmt)).scalar() or 0

        stmt = stmt.order_by(desc(LlmUsageDetail.event_time)).limit(limit).offset(offset)
        result = await session.execute(stmt)
        rows = result.scalars().all()

        events = [_llm_row_to_dict(row) for row in rows]
        return events, total_count

    async def aggregate_by_model(
        self,
        session: AsyncSession,
        tenant_id: str,
        time_window: tuple[datetime, datetime],
    ) -> list[dict[str, Any]]:
        """Sum cost + tokens grouped by model_name."""
        start_time, end_time = time_window
        stmt = (
            select(
                LlmUsageDetail.model_name,
                func.sum(LlmUsageDetail.total_tokens).label("total_tokens"),
                func.sum(LlmUsageDetail.total_cost_usd).label("total_cost_usd"),
                func.count().label("event_count"),
            )
            .where(
                and_(
                    LlmUsageDetail.tenant_id == tenant_id,
                    LlmUsageDetail.event_time >= start_time,
                    LlmUsageDetail.event_time <= end_time,
                )
            )
            .group_by(LlmUsageDetail.model_name)
        )

        result = await session.execute(stmt)
        return [
            {
                "model_name": row.model_name or "unknown",
                "total_tokens": int(row.total_tokens or 0),
                "total_cost_usd": float(row.total_cost_usd or 0),
                "event_count": int(row.event_count or 0),
            }
            for row in result.all()
        ]

    async def aggregate_by_module(
        self,
        session: AsyncSession,
        tenant_id: str,
        time_window: tuple[datetime, datetime],
    ) -> list[dict[str, Any]]:
        """Sum cost + tokens grouped by module_name."""
        start_time, end_time = time_window
        stmt = (
            select(
                LlmUsageDetail.module_name,
                func.sum(LlmUsageDetail.total_tokens).label("total_tokens"),
                func.sum(LlmUsageDetail.total_cost_usd).label("total_cost_usd"),
                func.count().label("event_count"),
            )
            .where(
                and_(
                    LlmUsageDetail.tenant_id == tenant_id,
                    LlmUsageDetail.event_time >= start_time,
                    LlmUsageDetail.event_time <= end_time,
                )
            )
            .group_by(LlmUsageDetail.module_name)
        )

        result = await session.execute(stmt)
        return [
            {
                "module_name": row.module_name or "unknown",
                "total_tokens": int(row.total_tokens or 0),
                "total_cost_usd": float(row.total_cost_usd or 0),
                "event_count": int(row.event_count or 0),
            }
            for row in result.all()
        ]

    async def total_cost(
        self,
        session: AsyncSession,
        tenant_id: str,
        time_window: tuple[datetime, datetime],
    ) -> dict[str, Any]:
        """Sum total cost + tokens + event count for a tenant in a window."""
        start_time, end_time = time_window
        stmt = select(
            func.sum(LlmUsageDetail.total_cost_usd).label("total_cost_usd"),
            func.sum(LlmUsageDetail.total_tokens).label("total_tokens"),
            func.count().label("event_count"),
        ).where(
            and_(
                LlmUsageDetail.tenant_id == tenant_id,
                LlmUsageDetail.event_time >= start_time,
                LlmUsageDetail.event_time <= end_time,
            )
        )

        result = await session.execute(stmt)
        row = result.one_or_none()
        return {
            "total_cost_usd": float(row.total_cost_usd or 0) if row else 0.0,
            "total_tokens": int(row.total_tokens or 0) if row else 0,
            "event_count": int(row.event_count or 0) if row else 0,
        }


def _llm_row_to_dict(row: LlmUsageDetail) -> dict[str, Any]:
    return {
        "event_id": str(row.event_id),
        "event_time": row.event_time.isoformat() if row.event_time else None,
        "event_type": row.event_type,
        "tenant_id": row.tenant_id,
        "region": row.region,
        "model_name": row.model_name,
        "provider": row.provider,
        "input_tokens": row.input_tokens,
        "output_tokens": row.output_tokens,
        "total_tokens": row.total_tokens,
        "total_cost_usd": (
            float(row.total_cost_usd) if row.total_cost_usd is not None else None
        ),
        "module_name": row.module_name,
        "operation_name": row.operation_name,
        "tool_id": row.tool_id,
    }
