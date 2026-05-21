"""
Correlation Service - Cross-product event correlation
"""

from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.data_models.telemetry import (
    RunTimelineResponse,
    TraceTimelineResponse,
)
# === LEGACY normalized_events (commented for module-routing migration) ===
# from reinvention_ai_control_tower.db_operations.normalized_events_db import (
#     NormalizedEventsDB,
# )
# === END LEGACY ===
from reinvention_ai_control_tower.db_operations.event_fact_db import (
    EventFactDB,
)


class CorrelationService:
    """Service for correlating events across products"""

    def __init__(self):
        # === LEGACY normalized_events (commented for module-routing migration) ===
        # self.events_db = NormalizedEventsDB()
        # === END LEGACY ===
        self.events_db = EventFactDB()

    async def get_run_timeline(
        self,
        run_id: str,
        tenant_id: str,
        session: AsyncSession,
        include_raw_refs: bool = False,
    ) -> RunTimelineResponse | None:
        """
        Get full timeline for a run with cross-product correlation.

        Business logic:
        1. Fetch raw events from repository
        2. Group events by step_id
        3. Calculate timeline metadata (start, end, duration)
        4. Determine run status based on event statuses
        5. Build and return RunTimelineResponse
        """
        events_data = await self.events_db.get_events_by_run_id(
            session=session,
            run_id=run_id,
            tenant_id=tenant_id,
        )

        if not events_data:
            return None

        # Optionally remove raw_event_ref
        if not include_raw_refs:
            for event in events_data:
                event.pop("raw_event_ref", None)

        # Calculate timeline metadata
        event_times = [
            datetime.fromisoformat(e["event_time"]) for e in events_data
        ]
        start_time_calc = min(event_times)
        end_time_calc = max(event_times)
        duration_ms = (
            int((end_time_calc - start_time_calc).total_seconds() * 1000)
            if start_time_calc and end_time_calc
            else None
        )

        # Extract metadata from first event
        first_event = events_data[0]
        workflow_id = first_event.get("workflow_id")
        tenant_id_val = first_event.get("tenant_id")
        region = first_event.get("region")

        # Determine run status based on events
        has_errors = any(e.get("status") == "failure" for e in events_data)
        run_status = "failure" if has_errors else "success"

        # Group events by step_id to build step hierarchy
        steps_dict = {}
        for event in events_data:
            step_id = event.get("step_id")
            if step_id:
                if step_id not in steps_dict:
                    steps_dict[step_id] = {
                        "step_id": step_id,
                        "start_time": event["event_time"],
                        "end_time": event["event_time"],
                        "event_count": 0,
                    }
                steps_dict[step_id]["end_time"] = event["event_time"]
                steps_dict[step_id]["event_count"] += 1

        steps = list(steps_dict.values())

        return RunTimelineResponse(
            run_id=run_id,
            workflow_id=workflow_id,
            tenant_id=tenant_id_val,
            region=region,
            status=run_status,
            start_time=start_time_calc,
            end_time=end_time_calc,
            duration_ms=duration_ms,
            event_count=len(events_data),
            events=events_data,
            steps=steps,
        )

    async def get_trace_timeline(
        self,
        trace_id: str,
        tenant_id: str,
        session: AsyncSession,
    ) -> TraceTimelineResponse | None:
        """
        Get timeline for a trace (W3C TraceContext).

        Business logic:
        1. Fetch raw events from repository
        2. Calculate span count and timeline metadata
        3. Build and return TraceTimelineResponse
        """
        events = await self.events_db.get_events_by_trace_id(
            session=session,
            trace_id=trace_id,
            tenant_id=tenant_id,
        )

        if not events:
            return None

        # Calculate timeline metadata
        event_times = [datetime.fromisoformat(e["event_time"]) for e in events]
        start_time_calc = min(event_times)
        end_time_calc = max(event_times)
        duration_ms = int(
            (end_time_calc - start_time_calc).total_seconds() * 1000
        )

        return TraceTimelineResponse(
            trace_id=trace_id,
            span_count=len(events),
            start_time=start_time_calc,
            end_time=end_time_calc,
            duration_ms=duration_ms,
            events=events,
        )
