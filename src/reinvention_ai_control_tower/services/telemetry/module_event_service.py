"""
Module Event Query Service

Powers GET /v1/telemetry/{module}/events — per-module event listing with
module-specific typed filters (tool_id, connector_id, project_id, etc.).

Added as part of the module-routing migration. Reads only from
{module}_event_details tables via ModuleDetailDB; no normalized_events
dependency.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.module_detail_db import (
    ModuleDetailDB,
    _MODULE_FILTERS,
    _MODULE_MODEL_MAP,
)


VALID_MODULES = frozenset(_MODULE_MODEL_MAP.keys())


class ModuleEventQueryService:
    """Read-side service for {module}_event_details tables."""

    def __init__(self) -> None:
        self.module_detail_db = ModuleDetailDB()

    async def query(
        self,
        module: str,
        tenant_id: str,
        session: AsyncSession,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        event_type: str | None = None,
        limit: int = 100,
        offset: int = 0,
        **module_filters: Any,
    ) -> dict[str, Any]:
        """
        List events for one module's detail table.

        `module_filters` accepts the same keys as Table 4's allow-list per
        module; unknown keys are silently dropped by ModuleDetailDB.query().
        """
        if module not in VALID_MODULES:
            raise ValueError(
                f"Unknown module {module!r}; valid: {sorted(VALID_MODULES)}"
            )

        time_window: tuple[datetime, datetime] | None = None
        if start_time and end_time:
            time_window = (start_time, end_time)

        # Surface the module's allow-listed filter columns for API doc / 400 builders.
        allowed_filters = _MODULE_FILTERS.get(module, set())

        filters: dict[str, Any] = {"event_type": event_type}
        for key, value in module_filters.items():
            if value is None:
                continue
            filters[key] = value

        events, total_count = await self.module_detail_db.query(
            session=session,
            module_name=module,
            tenant_id=tenant_id,
            time_window=time_window,
            filters=filters,
            limit=limit,
            offset=offset,
        )

        return {
            "module": module,
            "query_id": str(uuid.uuid4()),
            "executed_at": datetime.now(UTC),
            "total_count": total_count,
            "returned_count": len(events),
            "events": events,
            "pagination": {
                "limit": limit,
                "offset": offset,
                "returned": len(events),
                "total": total_count,
                "has_more": (offset + len(events)) < total_count,
            },
            "allowed_filters": sorted(allowed_filters),
        }
