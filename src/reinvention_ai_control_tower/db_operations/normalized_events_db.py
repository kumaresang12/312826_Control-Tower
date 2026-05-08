"""
Normalized Events Database Operations
"""

from datetime import datetime
from typing import Any
import re

from sqlalchemy import and_, case, desc, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import (
    NormalizedEvent,
)


class NormalizedEventsDB:
    """Database operations for normalized events"""

    def __init__(self):
        # TODO: Initialize with database session
        pass

    async def store_event(
        self,
        session: AsyncSession,
        event_data: dict[str, Any],
    ) -> str:
        """
        Store normalized event in TimescaleDB.

        Note: The Pydantic validator converts most types automatically.
        We only handle datetime parsing as a fallback for edge cases.
        """
        from datetime import datetime

        # Parse event_time if string (fallback handling)
        if isinstance(event_data.get("event_time"), str):
            try:
                event_data["event_time"] = datetime.fromisoformat(
                    event_data["event_time"]
                )
            except ValueError:
                pass  # Let SQLAlchemy/DB handle invalid format or raise later

        # Create model instance using dict unpacking
        event = NormalizedEvent(**event_data)

        # Add to session
        session.add(event)

        # Return event_id as string
        return str(event_data.get("event_id"))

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
        Query normalized events with filters, pagination, and time window.

        Returns:
            Tuple of (events list, total count)
        """
        start_time, end_time = time_window

        # Build base query
        stmt = select(NormalizedEvent).where(
            and_(
                NormalizedEvent.tenant_id == tenant_id,
                NormalizedEvent.event_time >= start_time,
                NormalizedEvent.event_time <= end_time,
            )
        )

        # Apply filters
        if filters.get("event_categories"):
            stmt = stmt.where(
                NormalizedEvent.event_category.in_(
                    filters["event_categories"]
                )
            )

        if filters.get("event_types"):
            stmt = stmt.where(
                NormalizedEvent.event_type.in_(filters["event_types"])
            )

        if filters.get("status"):
            stmt = stmt.where(
                NormalizedEvent.status.in_(filters["status"])
            )

        if filters.get("run_id"):
            stmt = stmt.where(NormalizedEvent.run_id == filters["run_id"])

        if filters.get("trace_id"):
            stmt = stmt.where(
                NormalizedEvent.trace_id == filters["trace_id"]
            )

        if filters.get("connector_id"):
            stmt = stmt.where(
                NormalizedEvent.connector_id == filters["connector_id"]
            )

        if filters.get("tool_id"):
            stmt = stmt.where(
                NormalizedEvent.tool_id == filters["tool_id"]
            )

        # Get total count
        count_stmt = select(func.count()).select_from(stmt.subquery())
        count_result = await session.execute(count_stmt)
        total_count = count_result.scalar() or 0

        # Apply pagination and ordering
        stmt = stmt.order_by(desc(NormalizedEvent.event_time))
        stmt = stmt.limit(limit).offset(offset)

        # Execute query
        result = await session.execute(stmt)
        rows = result.scalars().all()

        # Convert to dict format
        events = []
        for row in rows:
            events.append(
                {
                    "event_id": str(row.event_id),
                    "event_type": row.event_type,
                    "event_category": row.event_category,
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
                    "payload_summary": row.payload_summary,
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
        Get all events for a run_id.

        TODO: Implement run_id query
        """
        stmt = (
            select(
                NormalizedEvent.event_time,
                NormalizedEvent.event_type,
                NormalizedEvent.event_category,
                NormalizedEvent.event_id,
                NormalizedEvent.tenant_id,
                NormalizedEvent.region,
                NormalizedEvent.trace_id,
                NormalizedEvent.status,
                NormalizedEvent.latency_ms,
                NormalizedEvent.error_code,
                NormalizedEvent.run_id,
                NormalizedEvent.step_id,
                NormalizedEvent.invocation_id,
                NormalizedEvent.user_id,
                NormalizedEvent.actor_type,
                NormalizedEvent.workflow_id,
                NormalizedEvent.tool_id,
                NormalizedEvent.connector_id,
                NormalizedEvent.payload_summary,
            )
            .where(
                and_(
                    NormalizedEvent.run_id == run_id,
                    NormalizedEvent.tenant_id == tenant_id,
                )
            )
            .order_by(NormalizedEvent.event_time.asc())
        )

        result = await session.execute(stmt)
        rows = result.all()

        return [
            {
                "event_time": row.event_time.isoformat(),
                "event_type": row.event_type,
                "event_category": row.event_category,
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
                "workflow_id": (
                    str(row.workflow_id) if row.workflow_id else None
                ),
                "tool_id": row.tool_id,
                "connector_id": row.connector_id,
                "payload_summary": row.payload_summary,
            }
            for row in rows
        ]

    async def get_events_by_trace_id(
        self,
        session: AsyncSession,
        trace_id: str,
        tenant_id: str,
    ) -> list[dict[str, Any]]:
        """
        Get all events for a trace_id.

        TODO: Implement trace_id query
        """
        stmt = (
            select(
                NormalizedEvent.event_time,
                NormalizedEvent.event_type,
                NormalizedEvent.event_category,
                NormalizedEvent.event_id,
                NormalizedEvent.tenant_id,
                NormalizedEvent.region,
                NormalizedEvent.trace_id,
                NormalizedEvent.status,
                NormalizedEvent.latency_ms,
                NormalizedEvent.error_code,
                NormalizedEvent.run_id,
                NormalizedEvent.step_id,
                NormalizedEvent.invocation_id,
                NormalizedEvent.user_id,
                NormalizedEvent.actor_type,
                NormalizedEvent.payload_summary,
            )
            .where(
                and_(
                    NormalizedEvent.trace_id == trace_id,
                    NormalizedEvent.tenant_id == tenant_id,
                )
            )
            .order_by(NormalizedEvent.event_time.asc())
        )

        result = await session.execute(stmt)
        rows = result.all()

        return [
            {
                "event_time": row.event_time.isoformat(),
                "event_type": row.event_type,
                "event_category": row.event_category,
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
                "payload_summary": row.payload_summary,
            }
            for row in rows
        ]

    async def get_connector_events(
        self,
        session: AsyncSession,
        connector_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """
        Get events for a connector in time window.
        """
        stmt = (
            select(NormalizedEvent)
            .where(
                and_(
                    NormalizedEvent.tenant_id == tenant_id,
                    NormalizedEvent.connector_id == connector_id,
                    NormalizedEvent.event_category == "connectors",
                    NormalizedEvent.event_time >= start_time,
                    NormalizedEvent.event_time <= end_time,
                )
            )
            .order_by(NormalizedEvent.event_time.asc())
        )

        result = await session.execute(stmt)
        rows = result.scalars().all()

        return [
            {
                "event_id": str(row.event_id),
                "event_type": row.event_type,
                "event_time": row.event_time.isoformat(),
                "status": row.status,
                "latency_ms": row.latency_ms,
                "error_code": row.error_code,
            }
            for row in rows
        ]

    async def get_connector_health_metrics(
        self,
        session: AsyncSession,
        connector_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> dict[str, Any] | None:
        """
        Get aggregated health metrics for a connector.

        Returns metrics dict or None if no data found.
        """
        stmt = select(
            func.count().label("total_calls"),
            func.sum(
                case((NormalizedEvent.status == "success", 1), else_=0)
            ).label("success_count"),
            func.sum(
                case((NormalizedEvent.status == "failure", 1), else_=0)
            ).label("failure_count"),
            func.sum(
                case((NormalizedEvent.status == "denied", 1), else_=0)
            ).label("deny_count"),
            func.avg(NormalizedEvent.latency_ms).label("avg_latency"),
            func.percentile_cont(0.5)
            .within_group(NormalizedEvent.latency_ms)
            .label("p50"),
            func.percentile_cont(0.95)
            .within_group(NormalizedEvent.latency_ms)
            .label("p95"),
            func.percentile_cont(0.99)
            .within_group(NormalizedEvent.latency_ms)
            .label("p99"),
        ).where(
            and_(
                NormalizedEvent.tenant_id == tenant_id,
                NormalizedEvent.connector_id == connector_id,
                NormalizedEvent.event_category == "connectors",
                NormalizedEvent.event_time >= start_time,
                NormalizedEvent.event_time <= end_time,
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

    async def get_tool_events(
        self,
        session: AsyncSession,
        tool_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """
        Get events for a tool in time window.
        """
        stmt = (
            select(NormalizedEvent)
            .where(
                and_(
                    NormalizedEvent.tenant_id == tenant_id,
                    NormalizedEvent.tool_id == tool_id,
                    NormalizedEvent.event_category == "tools",
                    NormalizedEvent.event_time >= start_time,
                    NormalizedEvent.event_time <= end_time,
                )
            )
            .order_by(NormalizedEvent.event_time.asc())
        )

        result = await session.execute(stmt)
        rows = result.scalars().all()

        return [
            {
                "event_id": str(row.event_id),
                "event_type": row.event_type,
                "event_time": row.event_time.isoformat(),
                "status": row.status,
                "latency_ms": row.latency_ms,
                "error_code": row.error_code,
            }
            for row in rows
        ]

    async def get_tool_health_metrics(
        self,
        session: AsyncSession,
        tool_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> dict[str, Any] | None:
        """
        Get aggregated health metrics for a tool.

        Returns metrics dict or None if no data found.
        """
        stmt = select(
            func.count().label("total_invocations"),
            func.sum(
                case((NormalizedEvent.status == "success", 1), else_=0)
            ).label("success_count"),
            func.sum(
                case((NormalizedEvent.status == "failure", 1), else_=0)
            ).label("failure_count"),
            func.percentile_cont(0.5)
            .within_group(NormalizedEvent.latency_ms)
            .label("p50"),
            func.percentile_cont(0.95)
            .within_group(NormalizedEvent.latency_ms)
            .label("p95"),
            func.percentile_cont(0.99)
            .within_group(NormalizedEvent.latency_ms)
            .label("p99"),
        ).where(
            and_(
                NormalizedEvent.tenant_id == tenant_id,
                NormalizedEvent.tool_id == tool_id,
                NormalizedEvent.event_category == "tools",
                NormalizedEvent.event_time >= start_time,
                NormalizedEvent.event_time <= end_time,
            )
        )

        result = await session.execute(stmt)
        row = result.one_or_none()

        if not row or row.total_invocations == 0:
            return None

        # Count artifacts created
        artifact_stmt = select(
            func.count(NormalizedEvent.artifact_id.distinct())
        ).where(
            and_(
                NormalizedEvent.tenant_id == tenant_id,
                NormalizedEvent.tool_id == tool_id,
                NormalizedEvent.artifact_id.isnot(None),
                NormalizedEvent.event_time >= start_time,
                NormalizedEvent.event_time <= end_time,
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

    async def get_memory_health_metrics(
        self,
        session: AsyncSession,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> dict[str, Any]:
        """
        Get aggregated health metrics for Enterprise Memory.

        Always returns a metrics dict (with zeros if no data).
        """
        stmt = select(
            func.count().label("total_searches"),
            func.percentile_cont(0.5)
            .within_group(NormalizedEvent.latency_ms)
            .label("p50"),
            func.percentile_cont(0.95)
            .within_group(NormalizedEvent.latency_ms)
            .label("p95"),
            func.percentile_cont(0.99)
            .within_group(NormalizedEvent.latency_ms)
            .label("p99"),
        ).where(
            and_(
                NormalizedEvent.tenant_id == tenant_id,
                NormalizedEvent.event_category == "memory",
                NormalizedEvent.event_time >= start_time,
                NormalizedEvent.event_time <= end_time,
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

    async def get_category_summary(
        self,
        session: AsyncSession,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """
        Get event counts grouped by category and status.
        """
        stmt = (
            select(
                NormalizedEvent.event_category,
                NormalizedEvent.status,
                func.count().label("count"),
            )
            .where(
                and_(
                    NormalizedEvent.tenant_id == tenant_id,
                    NormalizedEvent.event_time >= start_time,
                    NormalizedEvent.event_time <= end_time,
                )
            )
            .group_by(
                NormalizedEvent.event_category,
                NormalizedEvent.status,
            )
        )

        result = await session.execute(stmt)
        rows = result.all()

        return [
            {
                "event_category": row.event_category,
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
        """
        Get distinct run_id and status for Hub runs.
        """
        stmt = (
            select(
                NormalizedEvent.run_id,
                NormalizedEvent.status,
            )
            .where(
                and_(
                    NormalizedEvent.tenant_id == tenant_id,
                    NormalizedEvent.event_category == "hub",
                    NormalizedEvent.event_type.like("hub.run.%"),
                    NormalizedEvent.event_time >= start_time,
                    NormalizedEvent.event_time <= end_time,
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

    async def execute_llm_sql_query(
        self,
        session: AsyncSession,
        tenant_id: str,
        sql_query: str,
        limit: int | None = None,
        offset: int = 0,
    ) -> dict[str, Any]:
        """
        Execute a raw SQL query with tenant isolation and pagination metadata.
        """
        base_sql = sql_query.strip().rstrip(";")

        # Remove any pre-existing LIMIT/OFFSET from model output so API controls pagination.
        base_sql = re.sub(
            r"\s+LIMIT\s+\d+(\s+OFFSET\s+\d+)?\s*$",
            "",
            base_sql,
            flags=re.IGNORECASE,
        )
        base_sql = re.sub(
            r"\s+OFFSET\s+\d+\s*$", "", base_sql, flags=re.IGNORECASE
        )

        params = {"caller_tenant_id": tenant_id}

        count_sql = f"SELECT COUNT(*) AS total_count FROM ({base_sql}) AS paged_base"
        count_result = await session.execute(
            text(count_sql), {"caller_tenant_id": tenant_id}
        )
        total_count = int(count_result.scalar() or 0)

        if limit is None:
            if offset > 0:
                params["offset"] = offset
                query_sql = f"{base_sql} OFFSET :offset"
            else:
                query_sql = base_sql
        else:
            params["limit"] = limit
            params["offset"] = offset
            query_sql = f"{base_sql} LIMIT :limit OFFSET :offset"

        result = await session.execute(text(query_sql), params)
        rows = result.mappings().all()
        records = [dict(row) for row in rows]

        return {
            "results": records,
            "pagination": {
                "limit": limit,
                "offset": offset,
                "returned": len(records),
                "total": total_count,
                "has_more": (limit is not None)
                and ((offset + len(records)) < total_count),
            },
        }
