"""
Unit tests for telemetry HealthService.
"""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest

from reinvention_ai_control_tower.services.telemetry.health_service import HealthService


class TestHealthServiceTimeWindow:
    """Tests for private window calculation helper."""

    def test_get_time_window_1h(self):
        """Returns now minus 1 hour."""
        service = HealthService()
        mock_now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.datetime"
        ) as mock_dt:
            mock_dt.now.return_value = mock_now
            result = service._get_time_window("1h")

        assert result == mock_now - timedelta(hours=1)

    def test_get_time_window_6h(self):
        """Returns now minus 6 hours."""
        service = HealthService()
        mock_now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.datetime"
        ) as mock_dt:
            mock_dt.now.return_value = mock_now
            result = service._get_time_window("6h")

        assert result == mock_now - timedelta(hours=6)

    def test_get_time_window_24h(self):
        """Returns now minus 24 hours."""
        service = HealthService()
        mock_now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.datetime"
        ) as mock_dt:
            mock_dt.now.return_value = mock_now
            result = service._get_time_window("24h")

        assert result == mock_now - timedelta(hours=24)

    def test_get_time_window_7d(self):
        """Returns now minus 7 days."""
        service = HealthService()
        mock_now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.datetime"
        ) as mock_dt:
            mock_dt.now.return_value = mock_now
            result = service._get_time_window("7d")

        assert result == mock_now - timedelta(hours=168)

    def test_get_time_window_invalid_defaults_to_24h(self):
        """Unknown window values default to 24h."""
        service = HealthService()
        mock_now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.datetime"
        ) as mock_dt:
            mock_dt.now.return_value = mock_now
            result = service._get_time_window("invalid")

        assert result == mock_now - timedelta(hours=24)


class TestHealthServiceConnectorHealth:
    """Tests for connector health response calculations."""

    @pytest.mark.asyncio
    async def test_get_connector_health_success(self):
        """Builds expected connector metrics from repository payload."""
        service = HealthService()
        service.events_db = AsyncMock()
        service.events_db.get_connector_health_metrics.return_value = {
            "total_calls": 100,
            "success_count": 90,
            "failure_count": 10,
            "deny_count": 0,
            "p50": 50,
            "p95": 250,
            "p99": 500,
        }

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_connector_health(
                connector_id="conn-123",
                tenant_id="tenant-1",
                window="24h",
            )

        assert result is not None
        assert result.connector_id == "conn-123"
        assert result.window == "24h"
        assert result.metrics["total_calls"] == 100
        assert result.metrics["success_rate"] == 0.9
        assert result.metrics["error_rate"] == 0.1
        assert result.metrics["latency"]["p50"] == 50
        assert result.metrics["latency"]["p95"] == 250
        assert result.metrics["latency"]["p99"] == 500

    @pytest.mark.asyncio
    async def test_get_connector_health_returns_none_when_no_data(self):
        """Returns None when no connector metrics are found."""
        service = HealthService()
        service.events_db = AsyncMock()
        service.events_db.get_connector_health_metrics.return_value = None

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_connector_health(
                connector_id="conn-missing",
                tenant_id="tenant-1",
                window="24h",
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_get_connector_health_zero_total_calls_safe_division(self):
        """Avoids division errors when total call count is zero."""
        service = HealthService()
        service.events_db = AsyncMock()
        service.events_db.get_connector_health_metrics.return_value = {
            "total_calls": 0,
            "success_count": 0,
            "failure_count": 0,
            "deny_count": 0,
            "p50": None,
            "p95": None,
            "p99": None,
        }

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_connector_health(
                connector_id="conn-123",
                tenant_id="tenant-1",
                window="24h",
            )

        assert result is not None
        assert result.metrics["success_rate"] == 0.0
        assert result.metrics["error_rate"] == 0.0


class TestHealthServiceToolHealth:
    """Tests for tool health response calculations."""

    @pytest.mark.asyncio
    async def test_get_tool_health_success(self):
        """Builds expected tool metrics from repository payload."""
        service = HealthService()
        service.events_db = AsyncMock()
        service.events_db.get_tool_health_metrics.return_value = {
            "total_invocations": 50,
            "success_count": 45,
            "failure_count": 5,
            "artifacts_created": 120,
            "p50": 100,
            "p95": 300,
            "p99": 600,
        }

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_tool_health(
                tool_id="tool-456",
                tenant_id="tenant-1",
                window="6h",
            )

        assert result is not None
        assert result.tool_id == "tool-456"
        assert result.metrics["total_invocations"] == 50
        assert result.metrics["success_rate"] == 0.9
        assert result.metrics["artifacts_created"] == 120
        assert result.metrics["latency"]["p95"] == 300

    @pytest.mark.asyncio
    async def test_get_tool_health_returns_none_when_no_data(self):
        """Returns None when no tool metrics are found."""
        service = HealthService()
        service.events_db = AsyncMock()
        service.events_db.get_tool_health_metrics.return_value = None

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_tool_health(
                tool_id="tool-missing",
                tenant_id="tenant-1",
                window="24h",
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_get_tool_health_zero_invocations_safe_division(self):
        """Avoids division errors when total invocation count is zero."""
        service = HealthService()
        service.events_db = AsyncMock()
        service.events_db.get_tool_health_metrics.return_value = {
            "total_invocations": 0,
            "success_count": 0,
            "failure_count": 0,
            "artifacts_created": 0,
            "p50": None,
            "p95": None,
            "p99": None,
        }

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_tool_health(
                tool_id="tool-456",
                tenant_id="tenant-1",
                window="6h",
            )

        assert result is not None
        assert result.metrics["success_rate"] == 0.0


class TestHealthServiceMemoryHealth:
    """Tests for memory health response calculations."""

    @pytest.mark.asyncio
    async def test_get_memory_health_success(self):
        """Builds expected memory metrics from repository payload."""
        service = HealthService()
        service.events_db = AsyncMock()
        service.events_db.get_memory_health_metrics.return_value = {
            "total_searches": 1000,
            "p50": 25,
            "p95": 150,
            "p99": 400,
        }

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_memory_health(
                tenant_id="tenant-1",
                window="24h",
            )

        assert result is not None
        assert result.window == "24h"
        assert result.metrics["total_searches"] == 1000
        assert result.metrics["cache_hit_rate"] == 0.0
        assert result.metrics["latency"]["p99"] == 400
        assert result.model_versions == []
        assert result.index_versions == []

    @pytest.mark.asyncio
    async def test_get_memory_health_zero_searches(self):
        """Handles empty or zero memory search metrics."""
        service = HealthService()
        service.events_db = AsyncMock()
        service.events_db.get_memory_health_metrics.return_value = {
            "total_searches": 0,
            "p50": None,
            "p95": None,
            "p99": None,
        }

        with patch(
            "reinvention_ai_control_tower.services.telemetry.health_service.AsyncSessionLocal"
        ) as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = AsyncMock()

            result = await service.get_memory_health(
                tenant_id="tenant-1",
                window="1h",
            )

        assert result is not None
        assert result.metrics["total_searches"] == 0