"""
LLM Usage Query Service

Powers:
  - GET /v1/telemetry/llm-usage           (paginated event list)
  - GET /v1/telemetry/llm-usage/summary   (cost/token roll-up)
  - GET /v1/telemetry/summary             (llm_usage block)

Added as part of the module-routing migration. Reads only from the
`llm_usage` table via LlmUsageDB; no normalized_events dependency.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.llm_usage_db import LlmUsageDB


_WINDOW_HOURS = {"1h": 1, "6h": 6, "24h": 24, "7d": 168}


class LlmUsageQueryService:
    """Read-side service for the `llm_usage` hypertable."""

    def __init__(self) -> None:
        self.llm_usage_db = LlmUsageDB()

    async def query(
        self,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
        session: AsyncSession,
        model_name: str | None = None,
        module_name: str | None = None,
        event_type: str | None = None,
        tool_id: str | None = None,
        operation_name: str | None = None,
        limit: int = 100,
        offset: int = 0,
        include_aggregations: bool = False,
    ) -> dict[str, Any]:
        """List llm_usage rows with optional aggregations."""
        filters = {
            "model_name": model_name,
            "module_name": module_name,
            "event_type": event_type,
            "tool_id": tool_id,
            "operation_name": operation_name,
        }
        events, total_count = await self.llm_usage_db.query(
            session=session,
            tenant_id=tenant_id,
            time_window=(start_time, end_time),
            filters=filters,
            limit=limit,
            offset=offset,
        )

        aggregations: dict[str, Any] | None = None
        if include_aggregations:
            totals = await self.llm_usage_db.total_cost(
                session=session,
                tenant_id=tenant_id,
                time_window=(start_time, end_time),
            )
            by_model = await self.llm_usage_db.aggregate_by_model(
                session=session,
                tenant_id=tenant_id,
                time_window=(start_time, end_time),
            )
            by_module = await self.llm_usage_db.aggregate_by_module(
                session=session,
                tenant_id=tenant_id,
                time_window=(start_time, end_time),
            )
            aggregations = {
                "cost_by_model": by_model,
                "cost_by_module": by_module,
                "total_cost_usd": totals["total_cost_usd"],
                "total_tokens": totals["total_tokens"],
            }

        return {
            "query_id": str(uuid.uuid4()),
            "executed_at": datetime.now(UTC),
            "total_count": total_count,
            "returned_count": len(events),
            "events": events,
            "aggregations": aggregations,
        }

    async def get_summary(
        self,
        tenant_id: str,
        window: str,
        session: AsyncSession,
    ) -> dict[str, Any]:
        """Cost/token summary for the dashboard `/llm-usage/summary` view."""
        now = datetime.now(UTC)
        hours = _WINDOW_HOURS.get(window, 24)
        start_time = now - timedelta(hours=hours)

        totals = await self.llm_usage_db.total_cost(
            session=session,
            tenant_id=tenant_id,
            time_window=(start_time, now),
        )
        by_model = await self.llm_usage_db.aggregate_by_model(
            session=session,
            tenant_id=tenant_id,
            time_window=(start_time, now),
        )
        by_module = await self.llm_usage_db.aggregate_by_module(
            session=session,
            tenant_id=tenant_id,
            time_window=(start_time, now),
        )

        return {
            "total_cost_usd": totals["total_cost_usd"],
            "total_tokens": totals["total_tokens"],
            "event_count": totals["event_count"],
            "by_model": by_model,
            "by_module": by_module,
        }
