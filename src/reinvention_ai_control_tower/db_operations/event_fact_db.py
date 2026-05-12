"""
EventFact Database Operations

Writes the shared-ledger row (event_fact) for every incoming event.
One EventFact row is produced per event regardless of module.
"""

from datetime import datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import EventFact


class EventFactDB:
    """Insert rows into the event_fact hypertable."""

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
