"""
Telemetry Query Service
"""

import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.data_models.telemetry import (
    NormalizedEvent,
    TelemetryQueryRequest,
    TelemetryQueryResponse,
    TelemetrySummaryResponse,
)
# === LEGACY normalized_events (commented for module-routing migration) ===
# from reinvention_ai_control_tower.db_operations.normalized_events_db import (
#     NormalizedEventsDB,
# )
# === END LEGACY ===
from reinvention_ai_control_tower.db_operations.event_fact_db import (
    EventFactDB,
)
from reinvention_ai_control_tower.db_operations.module_detail_db import (
    ModuleDetailDB,
)


class TelemetryQueryService:
    """Service for querying telemetry events.

    Post module-routing migration: queries are routed to event_fact (with
    optional JOIN to {module}_event_details). If the request's filters set
    `module`, results come back as module-specific typed dicts via
    ModuleDetailDB.query(); otherwise the cross-module event_fact path is used.
    """

    def __init__(self):
        # === LEGACY normalized_events (commented for module-routing migration) ===
        # self.events_db = NormalizedEventsDB()
        # === END LEGACY ===
        self.event_fact_db = EventFactDB()
        self.module_detail_db = ModuleDetailDB()

    async def query_telemetry(
        self,
        request: TelemetryQueryRequest,
        tenant_id: str,
        session: AsyncSession,
    ) -> TelemetryQueryResponse:
        """
        Query events with filters, aggregations, and pagination.

        Routing rules:
          - filters.module set -> ModuleDetailDB.query(module=...) over the
            chosen {module}_event_details table, returning typed module dicts.
          - otherwise -> EventFactDB.query_events_with_filters() over event_fact
            with JOINs added on-demand for connector_id / tool_id filters.
        """
        query_id = str(uuid.uuid4())
        executed_at = datetime.now(UTC)

        filters = request.filters or {}
        pagination = request.pagination or {"limit": 100, "offset": 0}
        limit = pagination.get("limit", 100)
        offset = pagination.get("offset", 0)
        time_window = (request.time_window.start, request.time_window.end)

        module = (
            filters.get("module") if isinstance(filters, dict) else None
        )

        if module:
            # Module-routed path: query {module}_event_details directly.
            events_data, total_count = await self.module_detail_db.query(
                session=session,
                module_name=module,
                tenant_id=tenant_id,
                time_window=time_window,
                filters=filters,
                limit=limit,
                offset=offset,
            )

            # Module rows do not fit NormalizedEvent's shape — surface them
            # via the generic events list (caller can use ModuleEventQueryResponse).
            return TelemetryQueryResponse(
                query_id=query_id,
                executed_at=executed_at,
                total_count=total_count,
                returned_count=len(events_data),
                events=events_data,
                aggregations={},  # TODO: Implement aggregations
            )

        # === LEGACY normalized_events (commented for module-routing migration) ===
        # events_data, total_count = (
        #     await self.events_db.query_events_with_filters(
        #         session=session,
        #         tenant_id=tenant_id,
        #         time_window=time_window,
        #         filters=filters,
        #         limit=limit,
        #         offset=offset,
        #     )
        # )
        # === END LEGACY ===
        events_data, total_count = (
            await self.event_fact_db.query_events_with_filters(
                session=session,
                tenant_id=tenant_id,
                time_window=time_window,
                filters=filters,
                limit=limit,
                offset=offset,
            )
        )

        events = [
            NormalizedEvent(
                event_id=event_data["event_id"],
                event_type=event_data["event_type"],
                event_category=event_data["event_category"],
                event_time=event_data["event_time"],
                tenant_id=event_data["tenant_id"],
                region=event_data["region"],
                trace_id=event_data["trace_id"],
                run_id=event_data["run_id"],
                step_id=event_data["step_id"],
                invocation_id=event_data["invocation_id"],
                status=event_data["status"],
                latency_ms=event_data["latency_ms"],
                error_code=event_data["error_code"],
                payload_summary=event_data["payload_summary"],
            )
            for event_data in events_data
        ]

        return TelemetryQueryResponse(
            query_id=query_id,
            executed_at=executed_at,
            total_count=total_count,
            returned_count=len(events),
            events=events,
            aggregations={},  # TODO: Implement aggregations
        )

    async def get_telemetry_summary(
        self,
        tenant_id: str,
        window: str,
        session: AsyncSession,
    ) -> TelemetrySummaryResponse:
        """
        Aggregated summary: event counts by category, run metrics, and LLM
        cost/token usage (Table 8: GET /summary update).
        """
        now = datetime.now(UTC)
        window_hours = {
            "1h": 1,
            "6h": 6,
            "24h": 24,
            "7d": 168,
        }

        hours = window_hours.get(window, 24)
        start_time = now - timedelta(hours=hours)

        # === LEGACY normalized_events (commented for module-routing migration) ===
        # category_data = await self.events_db.get_category_summary(
        #     session=session,
        #     tenant_id=tenant_id,
        #     start_time=start_time,
        #     end_time=now,
        # )
        # === END LEGACY ===
        category_data = await self.event_fact_db.get_category_summary(
            session=session,
            tenant_id=tenant_id,
            start_time=start_time,
            end_time=now,
        )

        by_category = {}
        for row in category_data:
            category = row["event_category"]
            status_val = row["status"]
            count = row["count"]

            if category not in by_category:
                by_category[category] = {
                    "total": 0,
                    "success": 0,
                    "failure": 0,
                    "denied": 0,
                }

            by_category[category]["total"] += count
            if status_val in by_category[category]:
                by_category[category][status_val] += count

        # === LEGACY normalized_events (commented for module-routing migration) ===
        # run_data = await self.events_db.get_run_metrics(
        #     session=session,
        #     tenant_id=tenant_id,
        #     start_time=start_time,
        #     end_time=now,
        # )
        # === END LEGACY ===
        run_data = await self.event_fact_db.get_run_metrics(
            session=session,
            tenant_id=tenant_id,
            start_time=start_time,
            end_time=now,
        )

        total_runs = len(
            set(row["run_id"] for row in run_data if row["run_id"])
        )
        completed_runs = len(
            [r for r in run_data if r["status"] == "completed"]
        )
        failed_runs = len(
            [r for r in run_data if r["status"] == "failure"]
        )

        run_metrics = {
            "total_runs": total_runs,
            "completed": completed_runs,
            "failed": failed_runs,
            "success_rate": (
                round(completed_runs / total_runs, 2)
                if total_runs > 0
                else 0.0
            ),
        }

        # Anomalies (placeholder)
        # TODO: Integrate with anomaly detection service
        anomalies = {
            "open": 0,
            "resolved_24h": 0,
        }

        return TelemetrySummaryResponse(
            window=window,
            by_category=by_category,
            run_metrics=run_metrics,
            anomalies=anomalies,
        )
