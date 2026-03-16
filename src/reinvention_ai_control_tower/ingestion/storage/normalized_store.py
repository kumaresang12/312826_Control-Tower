"""
Normalized Store - TimescaleDB writer
"""

from typing import Any

from reinvention_ai_control_tower.db_operations.database import get_db
from reinvention_ai_control_tower.db_operations.normalized_events_db import (
    NormalizedEventsDB,
)


class NormalizedStore:
    """Stores normalized events in TimescaleDB"""

    def __init__(self):
        self.events_db = NormalizedEventsDB()

    async def store(
        self,
        normalized_event: dict[str, Any],
    ) -> str:
        """
        Store normalized event in TimescaleDB.

        TODO: Implement storage:
        1. Get database session
        2. Set tenant context for RLS
        3. Insert normalized event
        4. Return event_id
        """
        # TODO: Implement storage
        import logging

        logger = logging.getLogger(__name__)
        logger.info(
            f"Attempting to store event: {normalized_event.get('event_id')}"
        )

        async for session in get_db():
            try:
                event_id = await self.events_db.store_event(
                    session=session,
                    event_data=normalized_event,
                )
                logger.info(f"Stored event with ID: {event_id}")
                return event_id
            except Exception as e:
                logger.error(f"Error storing event: {e}", exc_info=True)
                raise
