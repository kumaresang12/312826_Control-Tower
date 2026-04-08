"""
Unit tests for Pattern Detector Service.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from reinvention_ai_control_tower.scheduler_service.pattern_detector_service import (
    PatternDetectorService,
    main,
)


class TestPatternDetectorServiceInit:
    """Tests for PatternDetectorService initialization."""

    def test_initialization_default_tenant(self):
        """Initializes with default 'all' tenant."""
        service = PatternDetectorService()

        assert service.tenant_id == "all"
        assert service.running is False
        assert service.detector is None

    def test_initialization_specific_tenant(self):
        """Initializes with specific tenant ID."""
        service = PatternDetectorService(tenant_id="tenant123")

        assert service.tenant_id == "tenant123"
        assert service.running is False


class TestPatternDetectorServiceParseInterval:
    """Tests for interval parsing."""

    def test_parse_interval_minutes(self):
        """Parses minute intervals correctly."""
        service = PatternDetectorService()

        assert service._parse_interval("5m") == 300
        assert service._parse_interval("15m") == 900
        assert service._parse_interval("30m") == 1800

    def test_parse_interval_hours(self):
        """Parses hour intervals correctly."""
        service = PatternDetectorService()

        assert service._parse_interval("1h") == 3600
        assert service._parse_interval("2h") == 7200
        assert service._parse_interval("24h") == 86400

    def test_parse_interval_days(self):
        """Parses day intervals correctly."""
        service = PatternDetectorService()

        assert service._parse_interval("1d") == 86400
        assert service._parse_interval("2d") == 172800
        assert service._parse_interval("7d") == 604800

    def test_parse_interval_seconds(self):
        """Parses second intervals correctly."""
        service = PatternDetectorService()

        assert service._parse_interval("30s") == 30
        assert service._parse_interval("60s") == 60
        assert service._parse_interval("120s") == 120

    def test_parse_interval_no_unit(self):
        """Assumes minutes when no unit specified."""
        service = PatternDetectorService()

        assert service._parse_interval("5") == 300
        assert service._parse_interval("15") == 900

    def test_parse_interval_with_whitespace(self):
        """Handles whitespace in interval string."""
        service = PatternDetectorService()

        assert service._parse_interval("  5m  ") == 300
        assert service._parse_interval(" 1h ") == 3600

    def test_parse_interval_invalid_format(self):
        """Returns default 15m (900s) for invalid formats."""
        service = PatternDetectorService()

        assert service._parse_interval("invalid") == 900
        assert service._parse_interval("abc") == 900
        assert service._parse_interval("") == 900


class TestPatternDetectorServiceInitialize:
    """Tests for service initialization."""

    @pytest.mark.asyncio
    async def test_initialize_with_rules(self):
        """Initializes and schedules rules successfully."""
        service = PatternDetectorService()

        mock_detector = MagicMock()
        mock_detector.get_rules.return_value = [
            {
                "id": "rule1",
                "name": "Test Rule 1",
                "enabled": True,
                "check_interval": "5m",
            },
            {
                "id": "rule2",
                "name": "Test Rule 2",
                "enabled": True,
                "check_interval": "15m",
            },
        ]

        with patch(
            "reinvention_ai_control_tower.scheduler_service.pattern_detector_service.get_pattern_detector",
            new_callable=AsyncMock,
        ) as mock_get_detector:
            mock_get_detector.return_value = mock_detector
            service.scheduler = MagicMock()

            await service.initialize()

        assert service.detector is mock_detector
        assert service.scheduler.add_job.call_count == 2

    @pytest.mark.asyncio
    async def test_initialize_with_no_rules(self):
        """Handles case with no rules loaded."""
        service = PatternDetectorService()

        mock_detector = MagicMock()
        mock_detector.get_rules.return_value = []

        with patch(
            "reinvention_ai_control_tower.scheduler_service.pattern_detector_service.get_pattern_detector",
            new_callable=AsyncMock,
        ) as mock_get_detector:
            mock_get_detector.return_value = mock_detector
            service.scheduler = MagicMock()

            await service.initialize()

        assert service.detector is mock_detector
        service.scheduler.add_job.assert_not_called()

    @pytest.mark.asyncio
    async def test_initialize_skips_disabled_rules(self):
        """Skips disabled rules during initialization."""
        service = PatternDetectorService()

        mock_detector = MagicMock()
        mock_detector.get_rules.return_value = [
            {
                "id": "rule1",
                "name": "Enabled Rule",
                "enabled": True,
                "check_interval": "5m",
            },
            {
                "id": "rule2",
                "name": "Disabled Rule",
                "enabled": False,
                "check_interval": "15m",
            },
        ]

        with patch(
            "reinvention_ai_control_tower.scheduler_service.pattern_detector_service.get_pattern_detector",
            new_callable=AsyncMock,
        ) as mock_get_detector:
            mock_get_detector.return_value = mock_detector
            service.scheduler = MagicMock()

            await service.initialize()

        # Only enabled rule should be scheduled
        assert service.scheduler.add_job.call_count == 1

    @pytest.mark.asyncio
    async def test_initialize_uses_default_interval(self):
        """Uses default 15m interval when not specified."""
        service = PatternDetectorService()

        mock_detector = MagicMock()
        mock_detector.get_rules.return_value = [
            {
                "id": "rule1",
                "name": "Rule Without Interval",
                "enabled": True,
                # No check_interval specified
            },
        ]

        with patch(
            "reinvention_ai_control_tower.scheduler_service.pattern_detector_service.get_pattern_detector",
            new_callable=AsyncMock,
        ) as mock_get_detector:
            mock_get_detector.return_value = mock_detector
            service.scheduler = MagicMock()

            await service.initialize()

        service.scheduler.add_job.assert_called_once()


class TestPatternDetectorServiceGetTenantIds:
    """Tests for tenant ID retrieval."""

    @pytest.mark.asyncio
    async def test_get_tenant_ids_specific_tenant(self):
        """Returns specific tenant when configured."""
        service = PatternDetectorService(tenant_id="tenant123")

        result = await service._get_tenant_ids()

        assert result == ["tenant123"]

    @pytest.mark.asyncio
    async def test_get_tenant_ids_all_tenants_found(self):
        """Returns tenants from database query."""
        service = PatternDetectorService(tenant_id="all")

        mock_result = MagicMock()
        mock_result.fetchall.return_value = [
            MagicMock(tenant_id="tenant1"),
            MagicMock(tenant_id="tenant2"),
            MagicMock(tenant_id="tenant3"),
        ]

        with patch(
            "reinvention_ai_control_tower.scheduler_service.pattern_detector_service.AsyncSessionLocal"
        ) as MockSession:
            mock_session = AsyncMock()
            mock_session.execute.return_value = mock_result
            MockSession.return_value.__aenter__.return_value = mock_session

            result = await service._get_tenant_ids()

        assert result == ["tenant1", "tenant2", "tenant3"]

    @pytest.mark.asyncio
    async def test_get_tenant_ids_no_tenants_found(self):
        """Returns default tenant when no tenants found."""
        service = PatternDetectorService(tenant_id="all")

        mock_result = MagicMock()
        mock_result.fetchall.return_value = []

        with patch(
            "reinvention_ai_control_tower.scheduler_service.pattern_detector_service.AsyncSessionLocal"
        ) as MockSession:
            mock_session = AsyncMock()
            mock_session.execute.return_value = mock_result
            MockSession.return_value.__aenter__.return_value = mock_session

            result = await service._get_tenant_ids()

        assert result == ["testTenant"]

    @pytest.mark.asyncio
    async def test_get_tenant_ids_database_error(self):
        """Returns default tenant on database error."""
        service = PatternDetectorService(tenant_id="all")

        with patch(
            "reinvention_ai_control_tower.scheduler_service.pattern_detector_service.AsyncSessionLocal"
        ) as MockSession:
            mock_session = AsyncMock()
            mock_session.execute.side_effect = Exception("Database error")
            MockSession.return_value.__aenter__.return_value = mock_session

            result = await service._get_tenant_ids()

        assert result == ["testTenant"]


class TestPatternDetectorServiceCheckRuleWrapper:
    """Tests for rule checking wrapper."""

    @pytest.mark.asyncio
    async def test_check_rule_wrapper_no_anomalies(self):
        """Handles case with no anomalies detected."""
        service = PatternDetectorService(tenant_id="tenant1")
        service.detector = AsyncMock()
        service.detector.check_rule.return_value = []

        rule = {"id": "rule1", "name": "Test Rule"}

        await service._check_rule_wrapper(rule)

        service.detector.check_rule.assert_called_once_with(rule, "tenant1")

    @pytest.mark.asyncio
    async def test_check_rule_wrapper_with_anomalies(self):
        """Persists anomalies when detected."""
        service = PatternDetectorService(tenant_id="tenant1")
        service.detector = AsyncMock()
        service.detector.check_rule.return_value = [
            {"anomaly_id": "a1", "rule_id": "rule1"},
            {"anomaly_id": "a2", "rule_id": "rule1"},
        ]
        service.anomalies_db = AsyncMock()

        with patch(
            "reinvention_ai_control_tower.scheduler_service.pattern_detector_service.AsyncSessionLocal"
        ) as MockSession:
            mock_session = AsyncMock()
            MockSession.return_value.__aenter__.return_value = mock_session

            rule = {"id": "rule1", "name": "Test Rule"}
            await service._check_rule_wrapper(rule)

        service.anomalies_db.batch_create_anomalies.assert_called_once()

    @pytest.mark.asyncio
    async def test_check_rule_wrapper_handles_tenant_error(self):
        """Continues processing other tenants on error."""
        service = PatternDetectorService(tenant_id="all")
        service.detector = AsyncMock()

        # First tenant fails, second succeeds
        service.detector.check_rule.side_effect = [
            Exception("Tenant error"),
            [],
        ]

        with patch.object(
            service, "_get_tenant_ids", new_callable=AsyncMock
        ) as mock_get_tenants:
            mock_get_tenants.return_value = ["tenant1", "tenant2"]

            rule = {"id": "rule1", "name": "Test Rule"}
            await service._check_rule_wrapper(rule)

        # Should have tried both tenants
        assert service.detector.check_rule.call_count == 2

    @pytest.mark.asyncio
    async def test_check_rule_wrapper_handles_complete_failure(self):
        """Handles complete rule execution failure gracefully."""
        service = PatternDetectorService(tenant_id="tenant1")

        with patch.object(
            service, "_get_tenant_ids", new_callable=AsyncMock
        ) as mock_get_tenants:
            mock_get_tenants.side_effect = Exception("Fatal error")

            rule = {"id": "rule1", "name": "Test Rule"}
            # Should not raise
            await service._check_rule_wrapper(rule)


class TestPatternDetectorServiceStartStop:
    """Tests for service start and stop."""

    @pytest.mark.asyncio
    async def test_stop_service(self):
        """Stops service cleanly."""
        service = PatternDetectorService()
        service.running = True
        service.scheduler = MagicMock()

        await service.stop()

        assert service.running is False
        service.scheduler.shutdown.assert_called_once_with(wait=True)

    @pytest.mark.asyncio
    async def test_start_sets_running_flag(self):
        """Start sets running flag and starts scheduler."""
        service = PatternDetectorService()
        service.scheduler = MagicMock()
        service.scheduler.get_jobs.return_value = []

        # Create a task that stops the service after a short delay
        async def stop_after_delay():
            await asyncio.sleep(0.1)
            service.running = False

        asyncio.create_task(stop_after_delay())

        await service.start()

        service.scheduler.start.assert_called_once()


class TestPatternDetectorServiceMain:
    """Tests for main entry point."""

    @pytest.mark.asyncio
    async def test_main_starts_service(self):
        """Main function initializes and starts service."""
        with patch.object(
            PatternDetectorService, "initialize", new_callable=AsyncMock
        ) as mock_init:
            with patch.object(
                PatternDetectorService, "start", new_callable=AsyncMock
            ) as mock_start:
                mock_start.return_value = None

                await main()

                mock_init.assert_called_once()
                mock_start.assert_called_once()

    @pytest.mark.asyncio
    async def test_main_handles_exception(self):
        """Main function handles exceptions and stops service."""
        with patch.object(
            PatternDetectorService, "initialize", new_callable=AsyncMock
        ) as mock_init:
            with patch.object(
                PatternDetectorService, "start", new_callable=AsyncMock
            ) as mock_start:
                with patch.object(
                    PatternDetectorService, "stop", new_callable=AsyncMock
                ) as mock_stop:
                    mock_init.side_effect = Exception("Init error")

                    with pytest.raises(Exception, match="Init error"):
                        await main()

                    mock_stop.assert_called_once()

    @pytest.mark.asyncio
    async def test_main_uses_env_tenant_id(self):
        """Main function reads tenant ID from environment."""
        with patch.dict("os.environ", {"TENANT_ID": "env_tenant"}):
            with patch.object(
                PatternDetectorService, "__init__", return_value=None
            ) as mock_init:
                with patch.object(
                    PatternDetectorService, "initialize", new_callable=AsyncMock
                ):
                    with patch.object(
                        PatternDetectorService, "start", new_callable=AsyncMock
                    ):
                        await main()

                        mock_init.assert_called_once()
                        args, kwargs = mock_init.call_args
                        tenant_id = kwargs.get("tenant_id")
                        if tenant_id is None and len(args) > 1:
                            tenant_id = args[1]

                        assert tenant_id == "env_tenant"
class TestPatternDetectorServiceCheckRuleMultipleTenants:
    """Tests for rule checking across multiple tenants."""

    @pytest.mark.asyncio
    async def test_check_rule_all_tenants(self):
        """Checks rule for all tenants when configured."""
        service = PatternDetectorService(tenant_id="all")
        service.detector = AsyncMock()
        service.detector.check_rule.return_value = []

        with patch.object(
            service, "_get_tenant_ids", new_callable=AsyncMock
        ) as mock_get_tenants:
            mock_get_tenants.return_value = ["tenant1", "tenant2", "tenant3"]

            rule = {"id": "rule1", "name": "Test Rule"}
            await service._check_rule_wrapper(rule)

        # Should check rule for each tenant
        assert service.detector.check_rule.call_count == 3
