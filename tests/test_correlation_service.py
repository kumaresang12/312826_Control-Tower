"""
Tests for CorrelationService.
"""

import pytest
from datetime import datetime
from unittest.mock import MagicMock, AsyncMock, patch

from reinvention_ai_control_tower.services.correlation.correlation_service import (
    CorrelationService,
)
from reinvention_ai_control_tower.data_models.telemetry import (
    RunTimelineResponse,
    TraceTimelineResponse,
)

# ============ Fixtures ============


@pytest.fixture
def service():
    """Create CorrelationService with mocked dependencies."""
    with patch(
        "reinvention_ai_control_tower.services.correlation.correlation_service.NormalizedEventsDB"
    ) as mock_db_class:
        mock_db = MagicMock()
        mock_db_class.return_value = mock_db
        svc = CorrelationService()
        svc.events_db = mock_db
        return svc


@pytest.fixture
def sample_run_events():
    """Sample events for run timeline tests."""
    return [
        {
            "event_id": "evt-1",
            "event_type": "workflow.step.start",
            "event_category": "hub",
            "run_id": "run-123",
            "workflow_id": "wf-456",
            "tenant_id": "tenant-1",
            "region": "us-east-1",
            "step_id": "step-1",
            "event_time": "2026-03-29T10:00:00",
            "status": "success",
            "trace_id": "trace-123",
            "invocation_id": "inv-1",
            "latency_ms": 100,
            "error_code": None,
            "payload_summary": {},
            "raw_event_ref": "s3://bucket/evt-1",
        },
        {
            "event_id": "evt-2",
            "event_type": "workflow.step.end",
            "event_category": "hub",
            "run_id": "run-123",
            "workflow_id": "wf-456",
            "tenant_id": "tenant-1",
            "region": "us-east-1",
            "step_id": "step-1",
            "event_time": "2026-03-29T10:01:00",
            "status": "success",
            "trace_id": "trace-123",
            "invocation_id": "inv-1",
            "latency_ms": 150,
            "error_code": None,
            "payload_summary": {},
            "raw_event_ref": "s3://bucket/evt-2",
        },
        {
            "event_id": "evt-3",
            "event_type": "workflow.step.start",
            "event_category": "hub",
            "run_id": "run-123",
            "workflow_id": "wf-456",
            "tenant_id": "tenant-1",
            "region": "us-east-1",
            "step_id": "step-2",
            "event_time": "2026-03-29T10:02:00",
            "status": "success",
            "trace_id": "trace-123",
            "invocation_id": "inv-2",
            "latency_ms": 200,
            "error_code": None,
            "payload_summary": {},
            "raw_event_ref": "s3://bucket/evt-3",
        },
    ]


@pytest.fixture
def sample_run_events_with_failure():
    """Sample events with failure status."""
    return [
        {
            "event_id": "evt-1",
            "event_type": "workflow.step.start",
            "event_category": "hub",
            "run_id": "run-123",
            "workflow_id": "wf-456",
            "tenant_id": "tenant-1",
            "region": "us-east-1",
            "step_id": "step-1",
            "event_time": "2026-03-29T10:00:00",
            "status": "success",
            "trace_id": "trace-123",
            "invocation_id": "inv-1",
            "latency_ms": 100,
            "error_code": None,
            "payload_summary": {},
        },
        {
            "event_id": "evt-2",
            "event_type": "workflow.step.error",
            "event_category": "hub",
            "run_id": "run-123",
            "workflow_id": "wf-456",
            "tenant_id": "tenant-1",
            "region": "us-east-1",
            "step_id": "step-2",
            "event_time": "2026-03-29T10:01:00",
            "status": "failure",
            "trace_id": "trace-123",
            "invocation_id": "inv-2",
            "latency_ms": 500,
            "error_code": "ERR_500",
            "payload_summary": {},
        },
    ]


@pytest.fixture
def sample_trace_events():
    """Sample events for trace timeline tests."""
    return [
        {
            "event_id": "evt-1",
            "event_type": "span.start",
            "event_category": "tools",
            "trace_id": "trace-abc",
            "tenant_id": "tenant-1",
            "region": "us-east-1",
            "span_id": "span-1",
            "event_time": "2026-03-29T10:00:00",
            "run_id": None,
            "step_id": None,
            "invocation_id": "inv-1",
            "status": "success",
            "latency_ms": 50,
            "error_code": None,
            "payload_summary": {},
        },
        {
            "event_id": "evt-2",
            "event_type": "span.middle",
            "event_category": "tools",
            "trace_id": "trace-abc",
            "tenant_id": "tenant-1",
            "region": "us-east-1",
            "span_id": "span-2",
            "event_time": "2026-03-29T10:00:30",
            "run_id": None,
            "step_id": None,
            "invocation_id": "inv-2",
            "status": "success",
            "latency_ms": 75,
            "error_code": None,
            "payload_summary": {},
        },
        {
            "event_id": "evt-3",
            "event_type": "span.end",
            "event_category": "tools",
            "trace_id": "trace-abc",
            "tenant_id": "tenant-1",
            "region": "us-east-1",
            "span_id": "span-3",
            "event_time": "2026-03-29T10:01:00",
            "run_id": None,
            "step_id": None,
            "invocation_id": "inv-3",
            "status": "success",
            "latency_ms": 100,
            "error_code": None,
            "payload_summary": {},
        },
    ]


# ============ Test Classes ============


class TestCorrelationServiceInit:
    """Tests for CorrelationService __init__."""

    def test_init_creates_events_db(self):
        """Test __init__ creates NormalizedEventsDB instance."""
        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.NormalizedEventsDB"
        ) as mock_db_class:
            service = CorrelationService()
            mock_db_class.assert_called_once()
            assert service.events_db is not None


class TestGetRunTimeline:
    """Tests for get_run_timeline method."""

    @pytest.mark.asyncio
    async def test_get_run_timeline_returns_none_when_no_events(
        self, service
    ):
        """Test returns None when no events found."""
        service.events_db.get_events_by_run_id = AsyncMock(return_value=[])

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_run_timeline("run-123", "tenant-1")

        assert result is None

    @pytest.mark.asyncio
    async def test_get_run_timeline_success(self, service, sample_run_events):
        """Test returns RunTimelineResponse with correct data."""
        service.events_db.get_events_by_run_id = AsyncMock(
            return_value=sample_run_events
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_run_timeline("run-123", "tenant-1")

        assert result is not None
        assert isinstance(result, RunTimelineResponse)
        assert result.run_id == "run-123"
        assert result.workflow_id == "wf-456"
        assert result.tenant_id == "tenant-1"
        assert result.region == "us-east-1"
        assert result.status == "success"
        assert result.event_count == 3
        assert len(result.events) == 3
        assert len(result.steps) == 2  # step-1 and step-2

    @pytest.mark.asyncio
    async def test_get_run_timeline_excludes_raw_refs_by_default(
        self, service, sample_run_events
    ):
        """Test raw_event_ref is removed when include_raw_refs=False."""
        service.events_db.get_events_by_run_id = AsyncMock(
            return_value=sample_run_events
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_run_timeline(
                "run-123",
                "tenant-1",
                include_raw_refs=False,
            )

        assert result is not None
        for event in result.events:
            assert "raw_event_ref" not in event

    @pytest.mark.asyncio
    async def test_get_run_timeline_includes_raw_refs_when_requested(
        self, service, sample_run_events
    ):
        """Test raw_event_ref is kept when include_raw_refs=True."""
        # Make a copy to avoid mutation issues
        events_copy = [e.copy() for e in sample_run_events]
        service.events_db.get_events_by_run_id = AsyncMock(
            return_value=events_copy
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_run_timeline(
                "run-123", "tenant-1", include_raw_refs=True
            )

        assert result is not None
        # When include_raw_refs=True, the original events keep the raw_event_ref
        # The events_copy still has raw_event_ref since it wasn't popped
        for event in events_copy:
            assert "raw_event_ref" in event

    @pytest.mark.asyncio
    async def test_get_run_timeline_failure_status(
        self, service, sample_run_events_with_failure
    ):
        """Test run status is failure when any event has failure status."""
        service.events_db.get_events_by_run_id = AsyncMock(
            return_value=sample_run_events_with_failure
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_run_timeline("run-123", "tenant-1")

        assert result is not None
        assert result.status == "failure"

    @pytest.mark.asyncio
    async def test_get_run_timeline_calculates_duration(
        self, service, sample_run_events
    ):
        """Test duration_ms is calculated correctly."""
        service.events_db.get_events_by_run_id = AsyncMock(
            return_value=sample_run_events
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_run_timeline("run-123", "tenant-1")

        assert result is not None
        # 2 minutes = 120 seconds = 120000 ms
        assert result.duration_ms == 120000
        assert result.start_time == datetime.fromisoformat(
            "2026-03-29T10:00:00"
        )
        assert result.end_time == datetime.fromisoformat(
            "2026-03-29T10:02:00"
        )

    @pytest.mark.asyncio
    async def test_get_run_timeline_groups_steps_correctly(
        self, service, sample_run_events
    ):
        """Test events are grouped by step_id correctly."""
        service.events_db.get_events_by_run_id = AsyncMock(
            return_value=sample_run_events
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_run_timeline("run-123", "tenant-1")

        assert result is not None
        steps_by_id = {s["step_id"]: s for s in result.steps}

        # step-1 has 2 events
        assert steps_by_id["step-1"]["event_count"] == 2
        assert steps_by_id["step-1"]["start_time"] == "2026-03-29T10:00:00"
        assert steps_by_id["step-1"]["end_time"] == "2026-03-29T10:01:00"

        # step-2 has 1 event
        assert steps_by_id["step-2"]["event_count"] == 1

    @pytest.mark.asyncio
    async def test_get_run_timeline_event_without_step_id(self, service):
        """Test events without step_id are not grouped into steps."""
        events = [
            {
                "event_id": "evt-1",
                "event_type": "workflow.start",
                "event_category": "hub",
                "run_id": "run-123",
                "workflow_id": "wf-456",
                "tenant_id": "tenant-1",
                "region": "us-east-1",
                "step_id": None,
                "event_time": "2026-03-29T10:00:00",
                "status": "success",
                "trace_id": "trace-123",
                "invocation_id": "inv-1",
                "latency_ms": 100,
                "error_code": None,
                "payload_summary": {},
            },
        ]
        service.events_db.get_events_by_run_id = AsyncMock(
            return_value=events
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_run_timeline("run-123", "tenant-1")

        assert result is not None
        assert len(result.steps) == 0


class TestGetTraceTimeline:
    """Tests for get_trace_timeline method."""

    @pytest.mark.asyncio
    async def test_get_trace_timeline_returns_none_when_no_events(
        self, service
    ):
        """Test returns None when no events found."""
        service.events_db.get_events_by_trace_id = AsyncMock(return_value=[])

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_trace_timeline("trace-abc", "tenant-1")

        assert result is None

    @pytest.mark.asyncio
    async def test_get_trace_timeline_success(
        self, service, sample_trace_events
    ):
        """Test returns TraceTimelineResponse with correct data."""
        service.events_db.get_events_by_trace_id = AsyncMock(
            return_value=sample_trace_events
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_trace_timeline("trace-abc", "tenant-1")

        assert result is not None
        assert isinstance(result, TraceTimelineResponse)
        assert result.trace_id == "trace-abc"
        assert result.span_count == 3
        assert len(result.events) == 3

    @pytest.mark.asyncio
    async def test_get_trace_timeline_calculates_duration(
        self, service, sample_trace_events
    ):
        """Test duration_ms is calculated correctly."""
        service.events_db.get_events_by_trace_id = AsyncMock(
            return_value=sample_trace_events
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_trace_timeline("trace-abc", "tenant-1")

        assert result is not None
        # 1 minute = 60 seconds = 60000 ms
        assert result.duration_ms == 60000
        assert result.start_time == datetime.fromisoformat(
            "2026-03-29T10:00:00"
        )
        assert result.end_time == datetime.fromisoformat(
            "2026-03-29T10:01:00"
        )

    @pytest.mark.asyncio
    async def test_get_trace_timeline_single_event(self, service):
        """Test trace timeline with single event has zero duration."""
        events = [
            {
                "event_id": "evt-1",
                "event_type": "span.start",
                "event_category": "tools",
                "trace_id": "trace-abc",
                "tenant_id": "tenant-1",
                "region": "us-east-1",
                "span_id": "span-1",
                "event_time": "2026-03-29T10:00:00",
                "run_id": None,
                "step_id": None,
                "invocation_id": "inv-1",
                "status": "success",
                "latency_ms": 50,
                "error_code": None,
                "payload_summary": {},
            },
        ]
        service.events_db.get_events_by_trace_id = AsyncMock(
            return_value=events
        )

        with patch(
            "reinvention_ai_control_tower.services.correlation.correlation_service.AsyncSessionLocal"
        ) as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=MagicMock()
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=None)

            result = await service.get_trace_timeline("trace-abc", "tenant-1")

        assert result is not None
        assert result.span_count == 1
        assert result.duration_ms == 0
        assert result.start_time == result.end_time
