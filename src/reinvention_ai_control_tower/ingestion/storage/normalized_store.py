"""
Normalized Store - TimescaleDB writer
"""

from typing import Any

from reinvention_ai_control_tower.db_operations.database import get_db
from reinvention_ai_control_tower.db_operations.event_fact_db import EventFactDB
from reinvention_ai_control_tower.db_operations.module_detail_db import ModuleDetailDB


_FACT_KEYS = {
    "event_time",
    "event_id",
    "tenant_id",
    "region",
    "module_name",
    "event_type",
    "sub_topic",
    "schema_version",
    "description",
    "severity",
    "trace_id",
    "run_id",
    "step_id",
    "invocation_id",
    "user_id",
    "actor_type",
    "status",
    "error_code",
    "latency_ms",
    "token_count",
}


class NormalizedStore:
    """Stores normalized events in TimescaleDB"""

    def __init__(self):
        # === LEGACY normalized_events write path (commented, table retained) ===
        # self.events_db = NormalizedEventsDB()
        # === END LEGACY ===
        self.event_fact_db = EventFactDB()
        self.module_detail_db = ModuleDetailDB()

    async def store(
        self,
        normalized_event: dict[str, Any],
    ) -> str:
        """
        Store normalized event in TimescaleDB.

        Post-migration write path:
        1. Derive fact row + module detail row from incoming dict
        2. Write event_fact + {module}_event_details
        3. Keep normalized_events path commented (table retained)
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
                module_name = normalized_event.get(
                    "module_name", normalized_event.get("event_category", "")
                )
                fact_fields = {
                    k: v
                    for k, v in normalized_event.items()
                    if k in _FACT_KEYS
                }
                fact_fields["module_name"] = module_name

                await self.event_fact_db.store(
                    session=session,
                    fact_fields=fact_fields,
                )
                await self.module_detail_db.store(
                    session=session,
                    module_name=module_name,
                    detail_fields=normalized_event,
                )

                # === LEGACY normalized_events write path (commented, table retained) ===
                # event_id = await self.events_db.store_event(
                #     session=session,
                #     event_data=normalized_event,
                # )
                # === END LEGACY ===
                event_id = str(normalized_event.get("event_id", ""))
                logger.info(f"Stored event with ID: {event_id}")
                return event_id
            except Exception as e:
                logger.error(f"Error storing event: {e}", exc_info=True)
                raise
