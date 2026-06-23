"""
Module Detail Database Operations

Routes each event's module-specific fields to the matching
{module}_event_details hypertable.

Also provides per-module query helpers used by the new
GET /v1/telemetry/{module}/events endpoint and by HealthService for
richer breakdowns (by_operation, by_version, by_artifact_type, etc.).
Added as part of the module-routing migration.
"""

from datetime import datetime
from typing import Any

from sqlalchemy import and_, case, desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import (
    CanvasEventDetail,
    ConnectorsEventDetail,
    EventFact,
    HubEventDetail,
    MarketplaceEventDetail,
    MemoryEventDetail,
    ToolsEventDetail,
)

# Maps module_name → ORM model class
_MODULE_MODEL_MAP = {
    "tools": ToolsEventDetail,
    "memory": MemoryEventDetail,
    "canvas": CanvasEventDetail,
    "hub": HubEventDetail,
    "connectors": ConnectorsEventDetail,
    "marketplace": MarketplaceEventDetail,
}

# Allow-listed per-module filter columns surfaced by ModuleDetailDB.query().
# Mirrors Table 4 of the migration spec (ct_modulewise.xlsx → Changes sheet).
_MODULE_FILTERS: dict[str, set[str]] = {
    "tools": {
        "tool_id",
        "invocation_id",
        "artifact_id",
        "artifact_type",
        "classification",
        "version",
    },
    "memory": {"operation", "memory_id"},
    "canvas": {
        "project_id",
        "task_id",
        "journey_id",
        "owner_user_id",
        "target_user_id",
        "task_status",
        "task_type",
    },
    "hub": {"workflow_id", "model_name"},
    "connectors": {"connector_id", "operation", "auth_method"},
    "marketplace": {"asset_id", "operation", "version"},
}

# payload_summary is produced for NormalizedEvent backward-compat; strip it
# before inserting into module detail tables (they store raw `payload` instead).
_STRIP_KEYS = frozenset({"payload_summary"})


class ModuleDetailDB:
    """Insert + query the module-specific event detail hypertables."""

    @staticmethod
    def supports_module(module_name: str) -> bool:
        """Return True when module has a dedicated detail table mapping."""
        return module_name in _MODULE_MODEL_MAP

    async def store(
        self,
        session: AsyncSession,
        module_name: str,
        detail_fields: dict[str, Any],
    ) -> None:
        """
        Persist one row in the {module_name}_event_details table.

        *detail_fields* is the dict returned by the processor's normalize()
        under the "detail_fields" key.
        """
        model_class = _MODULE_MODEL_MAP.get(module_name)
        if model_class is None:
            raise ValueError(
                f"No detail table registered for module: {module_name!r}"
            )

        data = {k: v for k, v in detail_fields.items() if k not in _STRIP_KEYS}

        if isinstance(data.get("event_time"), str):
            try:
                data["event_time"] = datetime.fromisoformat(data["event_time"])
            except ValueError:
                pass

        session.add(model_class(**data))

    # ------------------------------------------------------------------ #
    # Read paths (added for module-routing migration).                   #
    # ------------------------------------------------------------------ #

    async def query(
        self,
        session: AsyncSession,
        module_name: str,
        tenant_id: str,
        time_window: tuple[datetime, datetime] | None = None,
        filters: dict[str, Any] | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """
        Generic per-module event listing.

        Powers GET /v1/telemetry/{module}/events. Only filter keys allow-listed
        in _MODULE_FILTERS for the chosen module are applied; unknown keys are
        ignored (defensive — keeps callers from probing arbitrary columns).
        """
        model_class = _MODULE_MODEL_MAP.get(module_name)
        if model_class is None:
            raise ValueError(
                f"No detail table registered for module: {module_name!r}"
            )

        allowed = _MODULE_FILTERS.get(module_name, set())
        filters = filters or {}

        stmt = select(model_class).where(model_class.tenant_id == tenant_id)

        if time_window:
            start_time, end_time = time_window
            stmt = stmt.where(
                and_(
                    model_class.event_time >= start_time,
                    model_class.event_time <= end_time,
                )
            )

        if filters.get("event_type"):
            stmt = stmt.where(model_class.event_type == filters["event_type"])

        for key, value in filters.items():
            if key in {"event_type"} or key not in allowed or value is None:
                continue
            stmt = stmt.where(getattr(model_class, key) == value)

        count_stmt = select(func.count()).select_from(stmt.subquery())
        count_result = await session.execute(count_stmt)
        total_count = count_result.scalar() or 0

        stmt = stmt.order_by(desc(model_class.event_time)).limit(limit).offset(offset)
        result = await session.execute(stmt)
        rows = result.scalars().all()

        # Render rows as plain dicts. JSONB payload is passed through as-is.
        return [_row_to_dict(row) for row in rows], total_count

    async def get_connector_events(
        self,
        session: AsyncSession,
        connector_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """
        Per-connector event list with status/latency from event_fact.
        Replaces NormalizedEventsDB.get_connector_events.
        """
        stmt = (
            select(
                ConnectorsEventDetail.event_id,
                ConnectorsEventDetail.event_type,
                ConnectorsEventDetail.event_time,
                EventFact.status,
                EventFact.latency_ms,
                ConnectorsEventDetail.error_code,
            )
            .select_from(ConnectorsEventDetail)
            .join(
                EventFact,
                and_(
                    EventFact.event_id == ConnectorsEventDetail.event_id,
                    EventFact.event_time == ConnectorsEventDetail.event_time,
                ),
            )
            .where(
                and_(
                    ConnectorsEventDetail.tenant_id == tenant_id,
                    ConnectorsEventDetail.connector_id == connector_id,
                    ConnectorsEventDetail.event_time >= start_time,
                    ConnectorsEventDetail.event_time <= end_time,
                )
            )
            .order_by(ConnectorsEventDetail.event_time.asc())
        )

        result = await session.execute(stmt)
        rows = result.all()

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

    async def get_tool_events(
        self,
        session: AsyncSession,
        tool_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """
        Per-tool event list with status/latency from event_fact.
        Replaces NormalizedEventsDB.get_tool_events.
        """
        stmt = (
            select(
                ToolsEventDetail.event_id,
                ToolsEventDetail.event_type,
                ToolsEventDetail.event_time,
                EventFact.status,
                EventFact.latency_ms,
                ToolsEventDetail.error_code,
            )
            .select_from(ToolsEventDetail)
            .join(
                EventFact,
                and_(
                    EventFact.event_id == ToolsEventDetail.event_id,
                    EventFact.event_time == ToolsEventDetail.event_time,
                ),
            )
            .where(
                and_(
                    ToolsEventDetail.tenant_id == tenant_id,
                    ToolsEventDetail.tool_id == tool_id,
                    ToolsEventDetail.event_time >= start_time,
                    ToolsEventDetail.event_time <= end_time,
                )
            )
            .order_by(ToolsEventDetail.event_time.asc())
        )

        result = await session.execute(stmt)
        rows = result.all()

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

    async def get_connector_breakdown_by_operation(
        self,
        session: AsyncSession,
        connector_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """
        For ConnectorHealthResponse.metrics.by_operation — count + success_rate
        + avg_latency grouped by operation.
        """
        stmt = (
            select(
                ConnectorsEventDetail.operation,
                func.count().label("count"),
                func.sum(
                    case((EventFact.status == "success", 1), else_=0)
                ).label("success_count"),
                func.avg(EventFact.latency_ms).label("avg_latency_ms"),
            )
            .select_from(ConnectorsEventDetail)
            .join(
                EventFact,
                and_(
                    EventFact.event_id == ConnectorsEventDetail.event_id,
                    EventFact.event_time == ConnectorsEventDetail.event_time,
                ),
            )
            .where(
                and_(
                    ConnectorsEventDetail.tenant_id == tenant_id,
                    ConnectorsEventDetail.connector_id == connector_id,
                    ConnectorsEventDetail.event_time >= start_time,
                    ConnectorsEventDetail.event_time <= end_time,
                )
            )
            .group_by(ConnectorsEventDetail.operation)
        )

        result = await session.execute(stmt)
        rows = result.all()

        breakdown = []
        for row in rows:
            count = row.count or 0
            success = row.success_count or 0
            breakdown.append(
                {
                    "operation": row.operation or "unknown",
                    "count": count,
                    "success_rate": (success / count) if count else 0.0,
                    "avg_latency_ms": (
                        float(row.avg_latency_ms) if row.avg_latency_ms else 0.0
                    ),
                }
            )
        return breakdown

    async def get_tool_breakdown_by_version(
        self,
        session: AsyncSession,
        tool_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """For ToolHealthResponse.by_version — count grouped by tool version."""
        stmt = (
            select(
                ToolsEventDetail.version,
                func.count().label("count"),
            )
            .where(
                and_(
                    ToolsEventDetail.tenant_id == tenant_id,
                    ToolsEventDetail.tool_id == tool_id,
                    ToolsEventDetail.event_time >= start_time,
                    ToolsEventDetail.event_time <= end_time,
                )
            )
            .group_by(ToolsEventDetail.version)
        )

        result = await session.execute(stmt)
        return [
            {"version": row.version or "unknown", "count": row.count}
            for row in result.all()
        ]

    async def get_tool_breakdown_by_artifact_type(
        self,
        session: AsyncSession,
        tool_id: str,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """For ToolHealthResponse.by_artifact_type — count grouped by artifact_type."""
        stmt = (
            select(
                ToolsEventDetail.artifact_type,
                func.count().label("count"),
            )
            .where(
                and_(
                    ToolsEventDetail.tenant_id == tenant_id,
                    ToolsEventDetail.tool_id == tool_id,
                    ToolsEventDetail.event_time >= start_time,
                    ToolsEventDetail.event_time <= end_time,
                )
            )
            .group_by(ToolsEventDetail.artifact_type)
        )

        result = await session.execute(stmt)
        return [
            {"artifact_type": row.artifact_type or "unknown", "count": row.count}
            for row in result.all()
        ]

    async def get_memory_breakdown_by_operation(
        self,
        session: AsyncSession,
        tenant_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        """For MemoryHealthResponse.by_operation — count grouped by memory operation."""
        stmt = (
            select(
                MemoryEventDetail.operation,
                func.count().label("count"),
                func.avg(MemoryEventDetail.latency_ms).label("avg_latency_ms"),
            )
            .where(
                and_(
                    MemoryEventDetail.tenant_id == tenant_id,
                    MemoryEventDetail.event_time >= start_time,
                    MemoryEventDetail.event_time <= end_time,
                )
            )
            .group_by(MemoryEventDetail.operation)
        )

        result = await session.execute(stmt)
        rows = result.all()
        return [
            {
                "operation": row.operation or "unknown",
                "count": row.count,
                "avg_latency_ms": (
                    float(row.avg_latency_ms) if row.avg_latency_ms else 0.0
                ),
            }
            for row in rows
        ]


def _row_to_dict(row: Any) -> dict[str, Any]:
    """ORM row -> serialisable dict (UUIDs, datetimes stringified)."""
    out: dict[str, Any] = {}
    for col in row.__table__.columns:
        val = getattr(row, col.name)
        if isinstance(val, datetime):
            out[col.name] = val.isoformat()
        elif hasattr(val, "hex") and not isinstance(val, (bytes, bytearray)):
            # UUID -> str
            out[col.name] = str(val)
        else:
            out[col.name] = val
    return out
