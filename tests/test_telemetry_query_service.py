"""
Unit tests for telemetry TelemetryQueryService.
"""

from datetime import UTC, datetime
from uuid import uuid4
from unittest.mock import AsyncMock, patch

import pytest

from reinvention_ai_control_tower.data_models.telemetry import (
    TelemetryQueryRequest,
    TimeWindow,
)
from reinvention_ai_control_tower.services.telemetry.query_service import (
    TelemetryQueryService,
)


class TestTelemetryQueryService:
    """Tests for query_telemetry."""

    @pytest.mark.asyncio
    async def test_query_telemetry_transforms_raw_events(self):
        """Transforms repository rows into normalized event models."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()

        start_time = datetime(2024, 1, 15, 0, 0, 0, tzinfo=UTC)
        end_time = datetime(2024, 1, 16, 0, 0, 0, tzinfo=UTC)

        raw_events = [
            {
                "event_id": "evt-1",
                "event_type": "hub.run.created",
                "event_category": "hub",
                "event_time": datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
                "tenant_id": "tenant-1",
                "region": "us-east-1",
                "trace_id": str(uuid4()),
                "run_id": str(uuid4()),
                "step_id": None,
                "invocation_id": None,
                "status": "success",
                "latency_ms": 150,
                "error_code": None,
                "payload_summary": {"action": "created"},
            }
        ]
        service.events_db.query_events_with_filters.return_value = (raw_events, 1)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            request = TelemetryQueryRequest(
                time_window=TimeWindow(start=start_time, end=end_time),
                filters={},
                pagination={"limit": 100, "offset": 0},
            )
            result = await service.query_telemetry(request, "tenant-1")

        assert result.total_count == 1
        assert result.returned_count == 1
        assert len(result.events) == 1
        assert result.events[0].event_id == "evt-1"
        assert result.events[0].status == "success"
        assert result.events[0].latency_ms == 150

    @pytest.mark.asyncio
    async def test_query_telemetry_explicit_pagination(self):
        """Passes explicit pagination to repository."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.query_events_with_filters.return_value = ([], 500)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            request = TelemetryQueryRequest(
                time_window=TimeWindow(
                    start=datetime(2024, 1, 15, tzinfo=UTC),
                    end=datetime(2024, 1, 16, tzinfo=UTC),
                ),
                pagination={"limit": 50, "offset": 100},
            )
            result = await service.query_telemetry(request, "tenant-1")

        call_kwargs = service.events_db.query_events_with_filters.call_args.kwargs
        assert call_kwargs["limit"] == 50
        assert call_kwargs["offset"] == 100
        assert result.total_count == 500
        assert result.returned_count == 0

    @pytest.mark.asyncio
    async def test_query_telemetry_default_pagination(self):
        """Uses default limit and offset when pagination is omitted."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.query_events_with_filters.return_value = ([], 0)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            request = TelemetryQueryRequest(
                time_window=TimeWindow(
                    start=datetime(2024, 1, 15, tzinfo=UTC),
                    end=datetime(2024, 1, 16, tzinfo=UTC),
                ),
            )
            await service.query_telemetry(request, "tenant-1")

        call_kwargs = service.events_db.query_events_with_filters.call_args.kwargs
        assert call_kwargs["limit"] == 100
        assert call_kwargs["offset"] == 0

    @pytest.mark.asyncio
    async def test_query_telemetry_applies_filters(self):
        """Passes request filters to repository unchanged."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.query_events_with_filters.return_value = ([], 0)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            filters = {"event_category": "tools", "status": "failure"}
            request = TelemetryQueryRequest(
                time_window=TimeWindow(
                    start=datetime(2024, 1, 15, tzinfo=UTC),
                    end=datetime(2024, 1, 16, tzinfo=UTC),
                ),
                filters=filters,
            )
            await service.query_telemetry(request, "tenant-1")

        call_kwargs = service.events_db.query_events_with_filters.call_args.kwargs
        assert call_kwargs["filters"] == filters

    @pytest.mark.asyncio
    async def test_query_telemetry_response_has_query_id_and_timestamp(self):
        """Response includes query id and execution timestamp."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.query_events_with_filters.return_value = ([], 0)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            request = TelemetryQueryRequest(
                time_window=TimeWindow(
                    start=datetime(2024, 1, 15, tzinfo=UTC),
                    end=datetime(2024, 1, 16, tzinfo=UTC),
                ),
            )
            result = await service.query_telemetry(request, "tenant-1")

        assert result.query_id
        assert isinstance(result.executed_at, datetime)


class TestTelemetrySummary:
    """Tests for get_telemetry_summary."""

    @pytest.mark.asyncio
    async def test_get_telemetry_summary_aggregates_by_category(self):
        """Rolls up category totals by status."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.get_category_summary.return_value = [
            {"event_category": "hub", "status": "success", "count": 80},
            {"event_category": "hub", "status": "failure", "count": 20},
            {"event_category": "tools", "status": "success", "count": 150},
            {"event_category": "tools", "status": "denied", "count": 5},
        ]
        service.events_db.get_run_metrics.return_value = []

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_telemetry_summary(
                tenant_id="tenant-1",
                window="24h",
            )

        assert "hub" in result.by_category
        assert "tools" in result.by_category
        assert result.by_category["hub"]["total"] == 100
        assert result.by_category["hub"]["success"] == 80
        assert result.by_category["tools"]["denied"] == 5

    @pytest.mark.asyncio
    async def test_get_telemetry_summary_calculates_run_metrics(self):
        """Computes run totals and success rate."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.get_category_summary.return_value = []
        service.events_db.get_run_metrics.return_value = [
            {"run_id": "run-1", "status": "completed"},
            {"run_id": "run-2", "status": "completed"},
            {"run_id": "run-3", "status": "failure"},
            {"run_id": None, "status": "pending"},
        ]

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_telemetry_summary(
                tenant_id="tenant-1",
                window="24h",
            )

        assert result.run_metrics["total_runs"] == 3
        assert result.run_metrics["completed"] == 2
        assert result.run_metrics["failed"] == 1
        assert result.run_metrics["success_rate"] == pytest.approx(0.67, abs=0.01)

    @pytest.mark.asyncio
    async def test_get_telemetry_summary_success_rate_zero_runs(self):
        """Returns zero success rate when no runs exist."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.get_category_summary.return_value = []
        service.events_db.get_run_metrics.return_value = []

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_telemetry_summary(
                tenant_id="tenant-1",
                window="24h",
            )

        assert result.run_metrics["total_runs"] == 0
        assert result.run_metrics["success_rate"] == 0.0

    @pytest.mark.asyncio
    async def test_get_telemetry_summary_window_passthrough(self):
        """Preserves requested window in response."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.get_category_summary.return_value = []
        service.events_db.get_run_metrics.return_value = []

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            for window in ["1h", "6h", "24h", "7d", "invalid"]:
                result = await service.get_telemetry_summary(
                    tenant_id="tenant-1",
                    window=window,
                )
                assert result.window == window

    @pytest.mark.asyncio
    async def test_get_telemetry_summary_anomalies_placeholder(self):
        """Ensures anomalies response keys are always present."""
        service = TelemetryQueryService()
        service.events_db = AsyncMock()
        service.events_db.get_category_summary.return_value = []
        service.events_db.get_run_metrics.return_value = []

        with patch(
            "reinvention_ai_control_tower.services.telemetry.query_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_telemetry_summary(
                tenant_id="tenant-1",
                window="24h",
            )

        assert result.anomalies["open"] == 0
        assert result.anomalies["resolved_24h"] == 0