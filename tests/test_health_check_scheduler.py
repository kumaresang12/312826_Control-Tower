"""
Unit tests for Health Check Scheduler Service.
"""

import asyncio
import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from reinvention_ai_control_tower.scheduler_service.health_check_scheduler import (
    ApiHealth,
    CONSECUTIVE_FAILURES_FOR_UNREACHABLE,
    HEALTH_CACHE_KEY_PREFIX,
    HealthCache,
    HealthChecker,
    HealthMonitorService,
    HealthStatus,
    HealthStatusCalculator,
    ModuleConfig,
    ModuleHealthData,
    SubServiceHealth,
    get_module_configs,
    main,
)


class TestHealthStatus:
    """Tests for HealthStatus enum."""

    def test_health_status_values(self):
        """Verifies all expected status values exist."""
        assert HealthStatus.HEALTHY.value == "healthy"
        assert HealthStatus.DEGRADED.value == "degraded"
        assert HealthStatus.UNREACHABLE.value == "unreachable"
        assert HealthStatus.UNKNOWN.value == "unknown"


class TestModuleConfig:
    """Tests for ModuleConfig model."""

    def test_module_config_defaults(self):
        """Verifies default endpoint values."""
        config = ModuleConfig(name="test", base_url="http://localhost:8000")
        assert config.health_endpoint == "/health"
        assert config.ready_endpoint == "/health/ready"

    def test_module_config_custom_endpoints(self):
        """Verifies custom endpoint values."""
        config = ModuleConfig(
            name="test",
            base_url="http://localhost:8000",
            health_endpoint="/custom/health",
            ready_endpoint="/custom/ready",
        )
        assert config.health_endpoint == "/custom/health"
        assert config.ready_endpoint == "/custom/ready"


class TestGetModuleConfigs:
    """Tests for get_module_configs function."""

    def test_returns_all_modules(self):
        """Verifies all expected modules are returned."""
        configs = get_module_configs()
        module_names = [c.name for c in configs]

        assert "hub" in module_names
        assert "tools" in module_names
        assert "connectors" in module_names
        assert "memory" in module_names
        assert "marketplace" in module_names
        assert "canvas" in module_names
        assert len(configs) == 6


class TestHealthChecker:
    """Tests for HealthChecker class."""

    @pytest.mark.asyncio
    async def test_check_module_health_success(self):
        """Returns healthy status on 200 response."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "status": "healthy",
            "sub_services": {
                "database": {"healthy": True, "critical": True},
                "redis": {"healthy": True, "critical": True},
            },
            "critical_all_healthy": True,
            "non_critical_failures": [],
        }

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.return_value = mock_response
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is True
        assert api_health.http_code == 200
        assert api_health.critical_all_healthy is True
        assert api_health.non_critical_failures is None or api_health.non_critical_failures == []

    @pytest.mark.asyncio
    async def test_check_module_health_timeout(self):
        """Returns error on timeout."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.side_effect = httpx.TimeoutException("timeout")
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is False
        assert api_health.error == "timeout"
        assert api_health.http_code is None

    @pytest.mark.asyncio
    async def test_check_module_health_connection_error(self):
        """Returns error on connection failure."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.side_effect = httpx.ConnectError("connection refused")
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is False
        assert "connection_error" in api_health.error
        assert api_health.http_code is None

    @pytest.mark.asyncio
    async def test_check_module_health_non_200_response(self):
        """Returns failure on non-200 response."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 503
        mock_response.json.return_value = {"status": "unhealthy"}

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.return_value = mock_response
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is False
        assert api_health.http_code == 503

    @pytest.mark.asyncio
    async def test_check_module_health_with_sub_service_failures(self):
        """Parses sub-service health information correctly."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "status": "degraded",
            "sub_services": {
                "database": {"healthy": True, "critical": True},
                "redis": {"healthy": True, "critical": True},
                "vault": {"healthy": False, "critical": False},
            },
            "critical_all_healthy": True,
            "non_critical_failures": ["vault"],
        }

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.return_value = mock_response
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is True
        assert api_health.critical_all_healthy is True
        assert api_health.non_critical_failures == ["vault"]
        assert api_health.sub_services["vault"].healthy is False
        assert api_health.sub_services["vault"].critical is False

    @pytest.mark.asyncio
    async def test_check_module_health_critical_failure(self):
        """Detects critical sub-service failures."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "status": "unhealthy",
            "sub_services": {
                "database": {"healthy": False, "critical": True},
                "redis": {"healthy": True, "critical": True},
            },
            "critical_all_healthy": False,
            "non_critical_failures": [],
        }

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.return_value = mock_response
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is True
        assert api_health.critical_all_healthy is False

    @pytest.mark.asyncio
    async def test_check_module_health_non_json_response(self):
        """Handles non-JSON responses gracefully."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.side_effect = json.JSONDecodeError("error", "doc", 0)

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.return_value = mock_response
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is True
        assert api_health.http_code == 200
        # Non-JSON 200 response assumes healthy
        assert api_health.critical_all_healthy is True

    @pytest.mark.asyncio
    async def test_check_module_health_unexpected_exception(self):
        """Returns error on unexpected exception."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.side_effect = RuntimeError("Unexpected error")
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is False
        assert "unexpected_error" in api_health.error
        assert api_health.http_code is None

    @pytest.mark.asyncio
    async def test_check_module_health_timeout_falls_back_to_health_endpoint(self):
        """Falls back to /health endpoint when /health/ready times out."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "status": "healthy",
            "sub_services": {},
            "critical_all_healthy": True,
            "non_critical_failures": [],
        }

        call_count = 0

        async def side_effect(url, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise httpx.TimeoutException("timeout")
            return mock_response

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.side_effect = side_effect
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is True
        assert api_health.http_code == 200
        assert api_health.endpoint == config.health_endpoint

    @pytest.mark.asyncio
    async def test_check_module_health_connection_error_falls_back_to_health_endpoint(self):
        """Falls back to /health endpoint when /health/ready has a connection error."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "status": "healthy",
            "sub_services": {},
            "critical_all_healthy": True,
            "non_critical_failures": [],
        }

        call_count = 0

        async def side_effect(url, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise httpx.ConnectError("connection refused")
            return mock_response

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.side_effect = side_effect
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is True
        assert api_health.http_code == 200
        assert api_health.endpoint == config.health_endpoint

    @pytest.mark.asyncio
    async def test_check_module_health_all_endpoints_fail_returns_last_error(self):
        """Returns error from the last endpoint tried when all endpoints fail."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.side_effect = httpx.TimeoutException("timeout")
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is False
        assert api_health.error == "timeout"
        # The last endpoint tried is the fallback /health endpoint
        assert api_health.endpoint == config.health_endpoint

    @pytest.mark.asyncio
    async def test_check_module_health_non_json_non_200_response(self):
        """Handles non-JSON non-200 responses as unhealthy."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.json.side_effect = json.JSONDecodeError("error", "doc", 0)

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.return_value = mock_response
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is False
        assert api_health.http_code == 500
        # Non-JSON non-200 response is unhealthy
        assert api_health.critical_all_healthy is False

    @pytest.mark.asyncio
    async def test_check_module_health_parses_sub_services_without_provided_flags(self):
        """Calculates critical_all_healthy from sub_services when not provided."""
        checker = HealthChecker(timeout_seconds=5)
        config = ModuleConfig(name="test", base_url="http://test.local")

        mock_response = MagicMock()
        mock_response.status_code = 200
        # Response without critical_all_healthy or non_critical_failures
        mock_response.json.return_value = {
            "status": "degraded",
            "sub_services": {
                "database": {"healthy": True, "critical": True},
                "redis": {"healthy": True, "critical": True},
                "external_api": {"healthy": False, "critical": False},
            },
        }

        with patch("httpx.AsyncClient") as MockClient:
            mock_client_instance = AsyncMock()
            mock_client_instance.get.return_value = mock_response
            MockClient.return_value.__aenter__.return_value = mock_client_instance

            api_health, success = await checker.check_module_health(config)

        assert success is True
        # Should calculate critical_all_healthy as True since only non-critical failed
        assert api_health.critical_all_healthy is True
        # Should detect non-critical failures
        assert "external_api" in api_health.non_critical_failures


class TestHealthStatusCalculator:
    """Tests for HealthStatusCalculator class."""

    def test_calculate_status_healthy(self):
        """Returns healthy when all checks pass."""
        calculator = HealthStatusCalculator()
        api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=200,
            latency_ms=50,
            critical_all_healthy=True,
            non_critical_failures=[],
        )

        status, failures = calculator.calculate_status(
            api_health=api_health,
            check_success=True,
            previous_consecutive_failures=0,
        )

        assert status == HealthStatus.HEALTHY
        assert failures == 0

    def test_calculate_status_degraded_non_critical_failure(self):
        """Returns degraded when only non-critical services fail."""
        calculator = HealthStatusCalculator()
        api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=200,
            latency_ms=50,
            critical_all_healthy=True,
            non_critical_failures=["vault"],
        )

        status, failures = calculator.calculate_status(
            api_health=api_health,
            check_success=True,
            previous_consecutive_failures=0,
        )

        assert status == HealthStatus.DEGRADED
        assert failures == 0

    def test_calculate_status_unreachable_critical_failure(self):
        """Returns unreachable when critical service fails."""
        calculator = HealthStatusCalculator()
        api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=200,
            latency_ms=50,
            critical_all_healthy=False,
        )

        status, failures = calculator.calculate_status(
            api_health=api_health,
            check_success=True,
            previous_consecutive_failures=0,
        )

        assert status == HealthStatus.UNREACHABLE
        assert failures == 0

    def test_calculate_status_degraded_first_failure(self):
        """Returns degraded on first HTTP failure."""
        calculator = HealthStatusCalculator()
        api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=None,
            latency_ms=5000,
            error="timeout",
        )

        status, failures = calculator.calculate_status(
            api_health=api_health,
            check_success=False,
            previous_consecutive_failures=0,
        )

        assert status == HealthStatus.DEGRADED
        assert failures == 1

    def test_calculate_status_degraded_second_failure(self):
        """Returns degraded on second consecutive failure."""
        calculator = HealthStatusCalculator()
        api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=None,
            latency_ms=5000,
            error="timeout",
        )

        status, failures = calculator.calculate_status(
            api_health=api_health,
            check_success=False,
            previous_consecutive_failures=1,
        )

        assert status == HealthStatus.DEGRADED
        assert failures == 2

    def test_calculate_status_unreachable_after_threshold(self):
        """Returns unreachable after consecutive failure threshold."""
        calculator = HealthStatusCalculator()
        api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=None,
            latency_ms=5000,
            error="timeout",
        )

        # Threshold is 3, so with 2 previous failures, this makes 3
        status, failures = calculator.calculate_status(
            api_health=api_health,
            check_success=False,
            previous_consecutive_failures=CONSECUTIVE_FAILURES_FOR_UNREACHABLE - 1,
        )

        assert status == HealthStatus.UNREACHABLE
        assert failures == CONSECUTIVE_FAILURES_FOR_UNREACHABLE

    def test_calculate_status_resets_failures_on_success(self):
        """Resets consecutive failures on successful check."""
        calculator = HealthStatusCalculator()
        api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=200,
            latency_ms=50,
            critical_all_healthy=True,
        )

        status, failures = calculator.calculate_status(
            api_health=api_health,
            check_success=True,
            previous_consecutive_failures=5,
        )

        assert status == HealthStatus.HEALTHY
        assert failures == 0


class TestHealthCache:
    """Tests for HealthCache class."""

    @pytest.mark.asyncio
    async def test_connect_success(self):
        """Connects to Redis successfully."""
        cache = HealthCache(redis_url="redis://localhost:6379")

        with patch("redis.asyncio.from_url") as mock_from_url:
            mock_redis = AsyncMock()
            mock_redis.ping.return_value = True
            mock_from_url.return_value = mock_redis

            await cache.connect()

        assert cache._connected is True
        mock_redis.ping.assert_called_once()

    @pytest.mark.asyncio
    async def test_connect_already_connected(self):
        """Returns early when already connected."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._connected = True

        with patch("redis.asyncio.from_url") as mock_from_url:
            await cache.connect()

        # Should not attempt to connect again
        mock_from_url.assert_not_called()

    @pytest.mark.asyncio
    async def test_connect_failure(self):
        """Raises exception when Redis connection fails."""
        cache = HealthCache(redis_url="redis://localhost:6379")

        with patch("redis.asyncio.from_url") as mock_from_url:
            mock_redis = AsyncMock()
            mock_redis.ping.side_effect = Exception("Connection refused")
            mock_from_url.return_value = mock_redis

            with pytest.raises(Exception, match="Connection refused"):
                await cache.connect()

        assert cache._connected is False

    @pytest.mark.asyncio
    async def test_disconnect(self):
        """Disconnects from Redis."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._redis = AsyncMock()
        cache._connected = True

        await cache.disconnect()

        assert cache._connected is False
        assert cache._redis is None

    @pytest.mark.asyncio
    async def test_store_health_success(self):
        """Stores health data in Redis."""
        cache = HealthCache(redis_url="redis://localhost:6379", ttl_seconds=120)
        cache._redis = AsyncMock()
        cache._connected = True

        health_data = ModuleHealthData(
            module="hub",
            status=HealthStatus.HEALTHY,
            checked_at=datetime.now(UTC).isoformat(),
            latency_ms=50,
            consecutive_failures=0,
            api_health=ApiHealth(
                endpoint="/health/ready",
                http_code=200,
                latency_ms=50,
            ),
        )

        result = await cache.store_health(health_data)

        assert result is True
        cache._redis.set.assert_called_once()
        call_args = cache._redis.set.call_args
        assert call_args[0][0] == f"{HEALTH_CACHE_KEY_PREFIX}hub"
        assert call_args[1]["ex"] == 120

    @pytest.mark.asyncio
    async def test_store_health_not_connected(self):
        """Returns False when not connected to Redis."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._connected = False

        health_data = ModuleHealthData(
            module="hub",
            status=HealthStatus.HEALTHY,
            checked_at=datetime.now(UTC).isoformat(),
            latency_ms=50,
            consecutive_failures=0,
            api_health=ApiHealth(
                endpoint="/health/ready",
                http_code=200,
                latency_ms=50,
            ),
        )

        result = await cache.store_health(health_data)

        assert result is False

    @pytest.mark.asyncio
    async def test_get_previous_state_exists(self):
        """Returns previous state from Redis."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._redis = AsyncMock()
        cache._connected = True

        stored_data = {
            "module": "hub",
            "status": "healthy",
            "checked_at": "2024-01-15T12:00:00+00:00",
            "latency_ms": 50,
            "consecutive_failures": 0,
            "api_health": {
                "endpoint": "/health/ready",
                "http_code": 200,
                "latency_ms": 50,
            },
        }
        cache._redis.get.return_value = json.dumps(stored_data)

        result = await cache.get_previous_state("hub")

        assert result is not None
        assert result.module == "hub"
        assert result.status == HealthStatus.HEALTHY
        assert result.consecutive_failures == 0

    @pytest.mark.asyncio
    async def test_get_previous_state_not_found(self):
        """Returns None when no previous state exists."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._redis = AsyncMock()
        cache._connected = True
        cache._redis.get.return_value = None

        result = await cache.get_previous_state("hub")

        assert result is None

    @pytest.mark.asyncio
    async def test_get_previous_state_not_connected(self):
        """Returns None when not connected."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._connected = False

        result = await cache.get_previous_state("hub")

        assert result is None

    @pytest.mark.asyncio
    async def test_get_previous_state_exception(self):
        """Returns None when exception occurs during get."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._redis = AsyncMock()
        cache._connected = True
        cache._redis.get.side_effect = Exception("Redis error")

        result = await cache.get_previous_state("hub")

        assert result is None

    @pytest.mark.asyncio
    async def test_store_health_exception(self):
        """Returns False when exception occurs during store."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._redis = AsyncMock()
        cache._connected = True
        cache._redis.set.side_effect = Exception("Redis write error")

        health_data = ModuleHealthData(
            module="hub",
            status=HealthStatus.HEALTHY,
            checked_at=datetime.now(UTC).isoformat(),
            latency_ms=50,
            consecutive_failures=0,
            api_health=ApiHealth(
                endpoint="/health/ready",
                http_code=200,
                latency_ms=50,
            ),
        )

        result = await cache.store_health(health_data)

        assert result is False

    @pytest.mark.asyncio
    async def test_get_all_health(self):
        """Returns health for all modules."""
        cache = HealthCache(redis_url="redis://localhost:6379")
        cache._redis = AsyncMock()
        cache._connected = True

        stored_data = {
            "module": "hub",
            "status": "healthy",
            "checked_at": "2024-01-15T12:00:00+00:00",
            "latency_ms": 50,
            "consecutive_failures": 0,
            "api_health": {
                "endpoint": "/health/ready",
                "http_code": 200,
                "latency_ms": 50,
            },
        }

        async def mock_get(key):
            if "hub" in key:
                return json.dumps(stored_data)
            return None

        cache._redis.get = mock_get

        result = await cache.get_all_health(["hub", "tools"])

        assert "hub" in result
        assert "tools" in result
        assert result["hub"] is not None
        assert result["tools"] is None


class TestHealthMonitorService:
    """Tests for HealthMonitorService class."""

    def test_initialization(self):
        """Initializes with default configuration."""
        service = HealthMonitorService(poll_interval_seconds=30)

        assert service.poll_interval_seconds == 30
        assert len(service.module_configs) == 6
        assert service._running is False

    def test_initialization_custom_configs(self):
        """Initializes with custom module configurations."""
        custom_configs = [
            ModuleConfig(name="custom", base_url="http://custom.local"),
        ]
        service = HealthMonitorService(
            poll_interval_seconds=60,
            module_configs=custom_configs,
        )

        assert len(service.module_configs) == 1
        assert service.module_configs[0].name == "custom"

    def test_get_module_names(self):
        """Returns list of monitored module names."""
        service = HealthMonitorService()
        names = service.get_module_names()

        assert "hub" in names
        assert "tools" in names
        assert "connectors" in names
        assert len(names) == 6

    @pytest.mark.asyncio
    async def test_poll_module_success(self):
        """Successfully polls a module and stores health."""
        service = HealthMonitorService()
        service.health_cache = AsyncMock()
        service.health_cache.get_previous_state.return_value = None
        service.health_cache.store_health.return_value = True

        mock_api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=200,
            latency_ms=50,
            critical_all_healthy=True,
        )
        service.health_checker = AsyncMock()
        service.health_checker.check_module_health.return_value = (mock_api_health, True)

        config = ModuleConfig(name="hub", base_url="http://hub.local")
        result = await service._poll_module(config)

        assert result is True
        service.health_cache.store_health.assert_called_once()
        stored_health = service.health_cache.store_health.call_args[0][0]
        assert stored_health.module == "hub"
        assert stored_health.status == HealthStatus.HEALTHY

    @pytest.mark.asyncio
    async def test_poll_module_with_previous_failures(self):
        """Tracks consecutive failures across polls."""
        service = HealthMonitorService()
        service.health_cache = AsyncMock()

        # Previous state with 1 failure
        previous_state = ModuleHealthData(
            module="hub",
            status=HealthStatus.DEGRADED,
            checked_at="2024-01-15T12:00:00+00:00",
            latency_ms=50,
            consecutive_failures=1,
            api_health=ApiHealth(
                endpoint="/health/ready",
                http_code=None,
                latency_ms=5000,
                error="timeout",
            ),
        )
        service.health_cache.get_previous_state.return_value = previous_state
        service.health_cache.store_health.return_value = True

        # Another failure
        mock_api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=None,
            latency_ms=5000,
            error="timeout",
        )
        service.health_checker = AsyncMock()
        service.health_checker.check_module_health.return_value = (mock_api_health, False)

        config = ModuleConfig(name="hub", base_url="http://hub.local")
        result = await service._poll_module(config)

        assert result is True
        stored_health = service.health_cache.store_health.call_args[0][0]
        assert stored_health.consecutive_failures == 2
        assert stored_health.status == HealthStatus.DEGRADED

    @pytest.mark.asyncio
    async def test_poll_module_exception(self):
        """Returns False when polling raises exception."""
        service = HealthMonitorService()
        service.health_cache = AsyncMock()
        service.health_cache.get_previous_state.side_effect = Exception("Redis error")

        config = ModuleConfig(name="hub", base_url="http://hub.local")
        result = await service._poll_module(config)

        assert result is False

    @pytest.mark.asyncio
    async def test_poll_all_modules(self):
        """Polls all configured modules."""
        custom_configs = [
            ModuleConfig(name="hub", base_url="http://hub.local"),
            ModuleConfig(name="tools", base_url="http://tools.local"),
        ]
        service = HealthMonitorService(module_configs=custom_configs)
        service.health_cache = AsyncMock()
        service.health_cache.get_previous_state.return_value = None
        service.health_cache.store_health.return_value = True

        mock_api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=200,
            latency_ms=50,
            critical_all_healthy=True,
        )
        service.health_checker = AsyncMock()
        service.health_checker.check_module_health.return_value = (mock_api_health, True)

        await service._poll_all_modules()

        # Should poll both modules
        assert service.health_checker.check_module_health.call_count == 2

    @pytest.mark.asyncio
    async def test_stop_service(self):
        """Stops the service cleanly."""
        service = HealthMonitorService()
        service._running = True
        service.scheduler = MagicMock()
        service.health_cache = AsyncMock()

        await service.stop()

        assert service._running is False
        service.scheduler.shutdown.assert_called_once_with(wait=False)
        service.health_cache.disconnect.assert_called_once()

    @pytest.mark.asyncio
    async def test_stop_service_not_running(self):
        """Stop does nothing when not running."""
        service = HealthMonitorService()
        service._running = False
        service.scheduler = MagicMock()

        await service.stop()

        # Should return early without calling shutdown
        service.scheduler.shutdown.assert_not_called()

    def test_running_property(self):
        """Returns current running state."""
        service = HealthMonitorService()
        assert service.running is False

        service._running = True
        assert service.running is True

    @pytest.mark.asyncio
    async def test_start_scheduler(self):
        """Starts the scheduler and initializes Redis cache."""
        service = HealthMonitorService(poll_interval_seconds=60)
        service.scheduler = MagicMock()

        with patch.object(HealthCache, "connect", new_callable=AsyncMock) as mock_connect:
            with patch("asyncio.create_task") as mock_create_task:
                await service._start_scheduler()

        assert service._running is True
        mock_connect.assert_called_once()
        service.scheduler.start.assert_called_once()
        service.scheduler.add_job.assert_called_once()
        mock_create_task.assert_called_once()

    @pytest.mark.asyncio
    async def test_start_scheduler_already_running(self):
        """Returns early when already running."""
        service = HealthMonitorService()
        service._running = True
        service.scheduler = MagicMock()

        with patch.object(HealthCache, "connect", new_callable=AsyncMock) as mock_connect:
            await service._start_scheduler()

        # Should not attempt to start again
        mock_connect.assert_not_called()
        service.scheduler.start.assert_not_called()

    @pytest.mark.asyncio
    async def test_poll_module_updates_last_success_on_success(self):
        """Updates last_success_at when check succeeds."""
        service = HealthMonitorService()
        service.health_cache = AsyncMock()
        service.health_cache.get_previous_state.return_value = None
        service.health_cache.store_health.return_value = True

        mock_api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=200,
            latency_ms=50,
            critical_all_healthy=True,
        )
        service.health_checker = AsyncMock()
        service.health_checker.check_module_health.return_value = (mock_api_health, True)

        config = ModuleConfig(name="hub", base_url="http://hub.local")
        await service._poll_module(config)

        stored_health = service.health_cache.store_health.call_args[0][0]
        assert stored_health.last_success_at is not None

    @pytest.mark.asyncio
    async def test_poll_module_preserves_last_success_on_failure(self):
        """Preserves previous last_success_at when check fails."""
        service = HealthMonitorService()
        service.health_cache = AsyncMock()

        previous_state = ModuleHealthData(
            module="hub",
            status=HealthStatus.HEALTHY,
            checked_at="2024-01-15T12:00:00+00:00",
            latency_ms=50,
            consecutive_failures=0,
            last_success_at="2024-01-15T12:00:00+00:00",
            api_health=ApiHealth(
                endpoint="/health/ready",
                http_code=200,
                latency_ms=50,
            ),
        )
        service.health_cache.get_previous_state.return_value = previous_state
        service.health_cache.store_health.return_value = True

        mock_api_health = ApiHealth(
            endpoint="/health/ready",
            http_code=None,
            latency_ms=5000,
            error="timeout",
        )
        service.health_checker = AsyncMock()
        service.health_checker.check_module_health.return_value = (mock_api_health, False)

        config = ModuleConfig(name="hub", base_url="http://hub.local")
        await service._poll_module(config)

        stored_health = service.health_cache.store_health.call_args[0][0]
        assert stored_health.last_success_at == "2024-01-15T12:00:00+00:00"


class TestMainFunction:
    """Tests for main entry point function."""

    @pytest.mark.asyncio
    async def test_main_starts_service(self):
        """Main function starts the health monitor service."""
        with patch.object(
            HealthMonitorService, "start", new_callable=AsyncMock
        ) as mock_start:
            # Make start return immediately instead of blocking
            mock_start.return_value = None

            await main()

            mock_start.assert_called_once()

    @pytest.mark.asyncio
    async def test_main_handles_exception(self):
        """Main function handles exceptions and stops service."""
        with patch.object(
            HealthMonitorService, "start", new_callable=AsyncMock
        ) as mock_start:
            with patch.object(
                HealthMonitorService, "stop", new_callable=AsyncMock
            ) as mock_stop:
                mock_start.side_effect = Exception("Fatal error")

                with pytest.raises(Exception, match="Fatal error"):
                    await main()

                mock_stop.assert_called_once()


class TestSubServiceHealth:
    """Tests for SubServiceHealth model."""

    def test_sub_service_health_creation(self):
        """Creates SubServiceHealth with correct values."""
        health = SubServiceHealth(healthy=True, critical=True)
        assert health.healthy is True
        assert health.critical is True

    def test_sub_service_health_unhealthy(self):
        """Creates unhealthy SubServiceHealth."""
        health = SubServiceHealth(healthy=False, critical=False)
        assert health.healthy is False
        assert health.critical is False


class TestApiHealth:
    """Tests for ApiHealth model."""

    def test_api_health_minimal(self):
        """Creates ApiHealth with minimal fields."""
        health = ApiHealth(endpoint="/health", latency_ms=100)
        assert health.endpoint == "/health"
        assert health.latency_ms == 100
        assert health.http_code is None
        assert health.error is None

    def test_api_health_full(self):
        """Creates ApiHealth with all fields."""
        health = ApiHealth(
            endpoint="/health/ready",
            http_code=200,
            latency_ms=50,
            sub_services={
                "database": SubServiceHealth(healthy=True, critical=True),
            },
            critical_all_healthy=True,
            non_critical_failures=[],
        )
        assert health.http_code == 200
        assert health.sub_services["database"].healthy is True


class TestModuleHealthData:
    """Tests for ModuleHealthData model."""

    def test_module_health_data_creation(self):
        """Creates ModuleHealthData correctly."""
        health_data = ModuleHealthData(
            module="hub",
            status=HealthStatus.HEALTHY,
            checked_at="2024-01-15T12:00:00+00:00",
            latency_ms=50,
            consecutive_failures=0,
            last_success_at="2024-01-15T12:00:00+00:00",
            api_health=ApiHealth(
                endpoint="/health/ready",
                http_code=200,
                latency_ms=50,
            ),
        )
        assert health_data.module == "hub"
        assert health_data.status == HealthStatus.HEALTHY
        assert health_data.consecutive_failures == 0
