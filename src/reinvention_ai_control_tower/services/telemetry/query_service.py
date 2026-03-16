"""
Telemetry Query Service
"""

import uuid
from datetime import UTC, datetime, timedelta

from reinvention_ai_control_tower.data_models.telemetry import (
    NormalizedEvent,
    TelemetryQueryRequest,
    TelemetryQueryResponse,
    TelemetrySummaryResponse,
)
from reinvention_ai_control_tower.db_operations.database import (
    AsyncSessionLocal,
)
from reinvention_ai_control_tower.db_operations.normalized_events_db import (
    NormalizedEventsDB,
)


class TelemetryQueryService:
    """Service for querying normalized telemetry events"""

    def __init__(self):
        self.events_db = NormalizedEventsDB()

    async def query_telemetry(
        self,
        request: TelemetryQueryRequest,
        tenant_id: str,
    ) -> TelemetryQueryResponse:
        """
        Query normalized events with filters, aggregations, and pagination.

        Business logic:
        1. Extract filters and pagination from request
        2. Call repository to fetch filtered events
        3. Transform raw data into response format
        4. Return TelemetryQueryResponse
        """
        query_id = str(uuid.uuid4())
        executed_at = datetime.now(UTC)

        # Extract filters and pagination
        filters = request.filters or {}
        pagination = request.pagination or {"limit": 100, "offset": 0}
        limit = pagination.get("limit", 100)
        offset = pagination.get("offset", 0)

        # Call repository to fetch data
        async with AsyncSessionLocal() as session:
            events_data, total_count = (
                await self.events_db.query_events_with_filters(
                    session=session,
                    tenant_id=tenant_id,
                    time_window=(
                        request.time_window.start,
                        request.time_window.end,
                    ),
                    filters=filters,
                    limit=limit,
                    offset=offset,
                )
            )

        # Transform to response format
        events = []
        for event_data in events_data:
            events.append(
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
            )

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
    ) -> TelemetrySummaryResponse:
        """
        Get aggregated telemetry summary metrics.

        Business logic:
        1. Calculate time window
        2. Fetch category summary from repository
        3. Fetch run metrics from repository
        4. Build aggregated response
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

        async with AsyncSessionLocal() as session:
            # Get category summary from repository
            category_data = await self.events_db.get_category_summary(
                session=session,
                tenant_id=tenant_id,
                start_time=start_time,
                end_time=now,
            )

            # Build by_category summary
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

            # Get run metrics from repository
            run_data = await self.events_db.get_run_metrics(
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
