"""
Module Detail Database Operations

Routes each event's module-specific fields to the matching
{module}_event_details hypertable.
"""

from datetime import datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import (
    CanvasEventDetail,
    ConnectorsEventDetail,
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

# payload_summary is produced for NormalizedEvent backward-compat; strip it
# before inserting into module detail tables (they store raw `payload` instead).
_STRIP_KEYS = frozenset({"payload_summary"})


class ModuleDetailDB:
    """Insert rows into the module-specific event detail hypertables."""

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
