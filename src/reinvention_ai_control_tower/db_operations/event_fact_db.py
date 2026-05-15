"""
EventFact Database Operations

Writes the shared-ledger row (event_fact) for every incoming event.
One EventFact row is produced per event regardless of module.

Also provides read paths that replace the legacy NormalizedEventsDB read paths
as part of the module-routing migration. Module-specific filter columns
(connector_id, tool_id, workflow_id, etc.) require JOIN to the appropriate
{module}_event_details table — done inline in the query helpers below.
"""

import re
from datetime import datetime
from typing import Any

from sqlalchemy import and_, case, desc, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import (
    ConnectorsEventDetail,
    EventFact,
    HubEventDetail,
    ToolsEventDetail,
)


# module_name -> detail-table model, used for optional JOINs when a query
# filters by a module-specific typed column (connector_id, tool_id, ...).
_MODULE_DETAIL_MODEL = {
    "tools": ToolsEventDetail,
    "connectors": ConnectorsEventDetail,
    "hub": HubEventDetail,
}


class EventFactDB:
    """Insert + query the event_fact hypertable."""

    async def store(
        self,
        session: AsyncSession,
        fact_fields: dict[str, Any],
    ) -> None:
        """
        Persist one event_fact row.

        *fact_fields* is the dict returned by the processor's normalize() under
        the "fact_fields" key.  event_time is coerced from ISO-string if needed.
        """
        data = dict(fact_fields)

        if isinstance(data.get("event_time"), str):
            try:
                data["event_time"] = datetime.fromisoformat(data["event_time"])
            except ValueError:
                pass

        session.add(EventFact(**data))

    # ------------------------------------------------------------------ #
    # Read paths (added for module-routing migration — replace legacy    #
    # NormalizedEventsDB.* methods).                                     #
    # ------------------------------------------------------------------ #

    async def query_events_with_filters(
        self,
        session: AsyncSession,
        tenant_id: str,
        time_window: tuple[datetime, datetime],
        filters: dict[str, Any],
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """
        Query events from event_fact with optional module-detail JOIN.

        Recognised filter keys:
          - event_categories  -> EventFact.module_name IN (...)
          - event_types       -> EventFact.event_type IN (...)
          - status            -> EventFact.status IN (...)
          - run_id            -> EventFact.run_id
          - trace_id          -> EventFact.trace_id
          - connector_id      -> JOIN ConnectorsEventDetail
          - tool_id           -> JOIN ToolsEventDetail

        Returns (events, total_count). Pagination uses offset/limit.
        """
        start_time, end_time = time_window

        stmt = select(EventFact).where(
            and_(
                EventFact.tenant_id == tenant_id,
                EventFact.event_time >= start_time,
                EventFact.event_time <= end_time,
            )
        )

        # Category in legacy land == module_name in module-routed land.
        if filters.get("event_categories"):
            stmt = stmt.where(
                EventFact.module_name.in_(filters["event_categories"])
            )

        if filters.get("event_types"):
            stmt = stmt.where(
                EventFact.event_type.in_(filters["event_types"])
            )

        if filters.get("status"):
            stmt = stmt.where(EventFact.status.in_(filters["status"]))

        if filters.get("run_id"):
            stmt = stmt.where(EventFact.run_id == filters["run_id"])

        if filters.get("trace_id"):
            stmt = stmt.where(EventFact.trace_id == filters["trace_id"])

        # Module-specific JOINs (only when filter present)
        if filters.get("connector_id"):
            stmt = stmt.join(
                ConnectorsEventDetail,
                and_(
                    EventFact.event_id == ConnectorsEventDetail.event_id,
                    EventFact.event_time == ConnectorsEventDetail.event_time,
                ),
            ).where(
                ConnectorsEventDetail.connector_id == filters["connector_id"]
            )

        if filters.get("tool_id"):
            stmt = stmt.join(
                ToolsEventDetail,
                and_(
                    EventFact.event_id == ToolsEventDetail.event_id,
                    EventFact.event_time == ToolsEventDetail.event_time,
                ),
            ).where(ToolsEventDetail.tool_id == filters["tool_id"])

        # Total count over the same predicate set
        count_stmt = select(func.count()).select_from(stmt.subquery())
        count_result = await session.execute(count_stmt)
        total_count = count_result.scalar() or 0

        # Page + order
        stmt = stmt.order_by(desc(EventFact.event_time))
        stmt = stmt.limit(limit).offset(offset)

        result = await session.execute(stmt)
        rows = result.scalars().all()

        events = []
        for row in rows:
            events.append(
                {
                    "event_id": str(row.event_id),
                    "event_type": row.event_type,
                    # Surface module_name under both keys for back-compat with
                    # API consumers that still read "event_category".
                    "event_category": row.module_name,
                    "module_name": row.module_name,
                    "event_time": row.event_time,
                    "tenant_id": row.tenant_id,
                    "region": row.region,
                    "trace_id": row.trace_id,
                    "run_id": str(row.run_id) if row.run_id else None,
                    "step_id": str(row.step_id) if row.step_id else None,
                    "invocation_id": (
                        str(row.invocation_id)
                        if row.invocation_id
                        else None
                    ),
                    "status": row.status,
                    "latency_ms": row.latency_ms,
                    "error_code": row.error_code,
                    # event_fact has no payload_summary; kept as None for shape parity.
                    "payload_summary": None,
                }
            )

        return events, total_count

    async def get_events_by_run_id(
        self,
        session: AsyncSession,
        run_id: str,
        tenant_id: str,
    ) -> list[dict[str, Any]]:
        """
        All event_fact rows for a run_id, ordered by event_time ASC.

        LEFT JOINs hub_event_details so legacy callers (CorrelationService)
        still see workflow_id populated for hub events.
        """
        stmt = (
            select(EventFact, HubEventDetail.workflow_id)
            .select_from(EventFact)
            .outerjoin(
                HubEventDetail,
                and_(
                    EventFact.event_id == HubEventDetail.event_id,
                    EventFact.event_time == HubEventDetail.event_time,
                ),
            )
            .where(
                and_(
                    EventFact.run_id == run_id,
                    EventFact.tenant_id == tenant_id,
                )
            )
            .order_by(EventFact.event_time.asc())
        )

        result = await session.execute(stmt)
        rows = result.all()

        return [
            {
                "event_time": row.EventFact.event_time.isoformat(),
                "event_type": row.EventFact.event_type,
                # legacy key name preserved for response-model compat
                "event_category": row.EventFact.module_name,
                "module_name": row.EventFact.module_name,
                "event_id": str(row.EventFact.event_id),
                "tenant_id": row.EventFact.tenant_id,
                "region": row.EventFact.region,
                "trace_id": row.EventFact.trace_id,
                "status": row.EventFact.status,
                "latency_ms": row.EventFact.latency_ms,
                "error_code": row.EventFact.error_code,
                "run_id": (
                    str(row.EventFact.run_id) if row.EventFact.run_id else None
                ),
                "step_id": (
                    str(row.EventFact.step_id) if row.EventFact.step_id else None
                ),
                "invocation_id": (
                    str(row.EventFact.invocation_id)
                    if row.EventFact.invocation_id
                    else None
                ),
                "user_id": row.EventFact.user_id,
                "actor_type": row.EventFact.actor_type,
                # workflow_id sourced from LEFT JOIN; tool_id / connector_id
                # require their own module detail table and are returned None
                # here. Callers that need those should hit ModuleDetailDB.query()
                # or get_events_by_run_id_with_module_details (future work).
                "workflow_id": (
                    str(row.workflow_id) if row.workflow_id else None
                ),
                "tool_id": None,
                "connector_id": None,
                "payload_summary": None,
            }
            for row in rows
        ]

    async def get_events_by_trace_id(
        self,
        session: AsyncSession,
        trace_id: str,
        tenant_id: str,
    ) -> list[dict[str, Any]]:
        """All event_fact rows for a trace_id, ordered by event_time ASC."""
        stmt = (
            select(EventFact)
            .where(
                and_(
                    EventFact.trace_id == trace_id,
                    EventFact.tenant_id == tenant_id,
                )
            )
            .order_by(EventFact.event_time.asc())
        )

        result = await session.execute(stmt)
        rows = result.scalars().all()

        return [
            {
                "event_time": row.event_time.isoformat(),
                "event_type": row.event_type,
                "event_category": row.module_name,
                "module_name": row.module_name,
                "event_id": str(row.event_id),
                "tenant_id": row.tenant_id,
                "region": row.region,
                "trace_id": row.trace_id,
                "status": row.status,
                "latency_ms": row.latency_ms,
                "error_code": row.error_code,
                "run_id": str(row.run_id) if row.run_id else None,
                "step_id": str(row.step_id) if row.step_id else None,
                "invocation_id": (
                    str(row.invocation_id) if row.invocation_id else None
                ),
                "user_id": row.user_id,
                "actor_type": row.actor_type,
                "payload_summary": None,
            }
            for row in rows
        ]

    async def get_category_summary(
        self,
        session: AsyncSession,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """
        Event counts grouped by module_name and status.

        Replaces NormalizedEventsDB.get_category_summary(): legacy 'event_category'
        is sourced from event_fact.module_name post-migration.
        """
        stmt = (
            select(
                EventFact.module_name,
                EventFact.status,
                func.count().label("count"),
            )
            .where(
                and_(
                    EventFact.tenant_id == tenant_id,
                    EventFact.event_time >= start_time,
                    EventFact.event_time <= end_time,
                )
            )
            .group_by(EventFact.module_name, EventFact.status)
        )

        result = await session.execute(stmt)
        rows = result.all()

        return [
            {
                "event_category": row.module_name,
                "status": row.status or "unknown",
                "count": row.count,
            }
            for row in rows
        ]

    async def get_run_metrics(
        self,
        session: AsyncSession,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """Distinct (run_id, status) for hub runs in the window."""
        stmt = (
            select(EventFact.run_id, EventFact.status)
            .where(
                and_(
                    EventFact.tenant_id == tenant_id,
                    EventFact.module_name == "hub",
                    EventFact.event_type.like("hub.run.%"),
                    EventFact.event_time >= start_time,
                    EventFact.event_time <= end_time,
                )
            )
            .distinct()
        )

        result = await session.execute(stmt)
        rows = result.all()

        return [
            {
                "run_id": str(row.run_id) if row.run_id else None,
                "status": row.status,
            }
            for row in rows
        ]

    async def get_memory_health_metrics(
        self,
        session: AsyncSession,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> dict[str, Any]:
        """
        Aggregate memory-module health from event_fact.

        For richer breakdowns (operation, memory_id) join MemoryEventDetail via
        ModuleDetailDB.get_memory_health_metrics() instead.
        """
        stmt = select(
            func.count().label("total_searches"),
            func.percentile_cont(0.5)
            .within_group(EventFact.latency_ms)
            .label("p50"),
            func.percentile_cont(0.95)
            .within_group(EventFact.latency_ms)
            .label("p95"),
            func.percentile_cont(0.99)
            .within_group(EventFact.latency_ms)
            .label("p99"),
        ).where(
            and_(
                EventFact.tenant_id == tenant_id,
                EventFact.module_name == "memory",
                EventFact.event_time >= start_time,
                EventFact.event_time <= end_time,
            )
        )

        result = await session.execute(stmt)
        row = result.one_or_none()

        return {
            "total_searches": row.total_searches if row else 0,
            "p50": int(row.p50) if row and row.p50 else 0,
            "p95": int(row.p95) if row and row.p95 else 0,
            "p99": int(row.p99) if row and row.p99 else 0,
        }

    async def get_connector_health_metrics(
        self,
        session: AsyncSession,
        connector_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> dict[str, Any] | None:
        """
        Connector health metrics. JOINs event_fact with connectors_event_details
        so we get status/latency from the fact row and connector_id filter from
        the detail row.
        """
        stmt = (
            select(
                func.count().label("total_calls"),
                func.sum(
                    case((EventFact.status == "success", 1), else_=0)
                ).label("success_count"),
                func.sum(
                    case((EventFact.status == "failure", 1), else_=0)
                ).label("failure_count"),
                func.sum(
                    case((EventFact.status == "denied", 1), else_=0)
                ).label("deny_count"),
                func.avg(EventFact.latency_ms).label("avg_latency"),
                func.percentile_cont(0.5)
                .within_group(EventFact.latency_ms)
                .label("p50"),
                func.percentile_cont(0.95)
                .within_group(EventFact.latency_ms)
                .label("p95"),
                func.percentile_cont(0.99)
                .within_group(EventFact.latency_ms)
                .label("p99"),
            )
            .select_from(EventFact)
            .join(
                ConnectorsEventDetail,
                and_(
                    EventFact.event_id == ConnectorsEventDetail.event_id,
                    EventFact.event_time == ConnectorsEventDetail.event_time,
                ),
            )
            .where(
                and_(
                    EventFact.tenant_id == tenant_id,
                    EventFact.module_name == "connectors",
                    EventFact.event_time >= start_time,
                    EventFact.event_time <= end_time,
                    ConnectorsEventDetail.connector_id == connector_id,
                )
            )
        )

        result = await session.execute(stmt)
        row = result.one_or_none()

        if not row or row.total_calls == 0:
            return None

        return {
            "total_calls": row.total_calls or 0,
            "success_count": row.success_count or 0,
            "failure_count": row.failure_count or 0,
            "deny_count": row.deny_count or 0,
            "avg_latency": row.avg_latency,
            "p50": int(row.p50) if row.p50 else 0,
            "p95": int(row.p95) if row.p95 else 0,
            "p99": int(row.p99) if row.p99 else 0,
        }

    async def get_tool_health_metrics(
        self,
        session: AsyncSession,
        tool_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> dict[str, Any] | None:
        """
        Tool health metrics. JOINs event_fact with tools_event_details for the
        tool_id filter; also counts distinct artifacts produced.
        """
        stmt = (
            select(
                func.count().label("total_invocations"),
                func.sum(
                    case((EventFact.status == "success", 1), else_=0)
                ).label("success_count"),
                func.sum(
                    case((EventFact.status == "failure", 1), else_=0)
                ).label("failure_count"),
                func.percentile_cont(0.5)
                .within_group(EventFact.latency_ms)
                .label("p50"),
                func.percentile_cont(0.95)
                .within_group(EventFact.latency_ms)
                .label("p95"),
                func.percentile_cont(0.99)
                .within_group(EventFact.latency_ms)
                .label("p99"),
            )
            .select_from(EventFact)
            .join(
                ToolsEventDetail,
                and_(
                    EventFact.event_id == ToolsEventDetail.event_id,
                    EventFact.event_time == ToolsEventDetail.event_time,
                ),
            )
            .where(
                and_(
                    EventFact.tenant_id == tenant_id,
                    EventFact.module_name == "tools",
                    EventFact.event_time >= start_time,
                    EventFact.event_time <= end_time,
                    ToolsEventDetail.tool_id == tool_id,
                )
            )
        )

        result = await session.execute(stmt)
        row = result.one_or_none()

        if not row or row.total_invocations == 0:
            return None

        artifact_stmt = select(
            func.count(ToolsEventDetail.artifact_id.distinct())
        ).where(
            and_(
                ToolsEventDetail.tenant_id == tenant_id,
                ToolsEventDetail.tool_id == tool_id,
                ToolsEventDetail.artifact_id.isnot(None),
                ToolsEventDetail.event_time >= start_time,
                ToolsEventDetail.event_time <= end_time,
            )
        )
        artifact_result = await session.execute(artifact_stmt)
        artifacts_created = artifact_result.scalar() or 0

        return {
            "total_invocations": row.total_invocations or 0,
            "success_count": row.success_count or 0,
            "failure_count": row.failure_count or 0,
            "artifacts_created": artifacts_created,
            "p50": int(row.p50) if row.p50 else 0,
            "p95": int(row.p95) if row.p95 else 0,
            "p99": int(row.p99) if row.p99 else 0,
        }

    async def execute_llm_sql_query(
        self,
        session: AsyncSession,
        tenant_id: str,
        sql_query: str,
        limit: int | None = None,
        offset: int = 0,
    ) -> dict[str, Any]:
        """
        Execute a raw LLM-generated SELECT against event_fact /
        {module}_event_details / llm_usage with tenant isolation and pagination.

        Strips any LLM-appended LIMIT/OFFSET so the API controls pagination.
        """
        base_sql = sql_query.strip().rstrip(";")

        base_sql = re.sub(
            r"\s+LIMIT\s+\d+(\s+OFFSET\s+\d+)?\s*$", "", base_sql, flags=re.IGNORECASE
        )
        base_sql = re.sub(
            r"\s+OFFSET\s+\d+\s*$", "", base_sql, flags=re.IGNORECASE
        )

        params: dict[str, Any] = {"caller_tenant_id": tenant_id}

        count_sql = f"SELECT COUNT(*) AS total_count FROM ({base_sql}) AS paged_base"
        count_result = await session.execute(text(count_sql), {"caller_tenant_id": tenant_id})
        total_count = int(count_result.scalar() or 0)

        if limit is None:
            query_sql = f"{base_sql} OFFSET :offset" if offset > 0 else base_sql
            if offset > 0:
                params["offset"] = offset
        else:
            params["limit"] = limit
            params["offset"] = offset
            query_sql = f"{base_sql} LIMIT :limit OFFSET :offset"

        result = await session.execute(text(query_sql), params)
        records = [dict(row) for row in result.mappings().all()]

        return {
            "results": records,
            "pagination": {
                "limit": limit,
                "offset": offset,
                "returned": len(records),
                "total": total_count,
                "has_more": (limit is not None) and ((offset + len(records)) < total_count),
            },
        }
