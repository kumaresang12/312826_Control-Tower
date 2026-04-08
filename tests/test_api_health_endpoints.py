"""
Unit tests for Health API endpoints.
"""

from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from reinvention_ai_control_tower.api_endpoints.health.health import router
from reinvention_ai_control_tower.data_models.health import (
    ModuleHealthItem,
    ModulesHealthResponse,
    ModuleApiHealth,
    SubServiceHealth,
)


# Create test app
app = FastAPI()
app.include_router(router, prefix="/health")


class TestGetModulesHealth:
    """Tests for GET /health/modules/health endpoint."""

    @pytest.mark.asyncio
    async def test_get_modules_health_success(self):
        """Returns all modules health when service responds successfully."""
        mock_response = ModulesHealthResponse(
            modules=[
                ModuleHealthItem(
                    module="hub",
                    status="healthy",
                    checked_at=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
                    latency_ms=50,
                    consecutive_failures=0,
                    last_success_at=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
                    api_health=ModuleApiHealth(
                        endpoint="/health/ready",
                        http_code=200,
                        latency_ms=50,
                        sub_services={
                            "database": SubServiceHealth(healthy=True, critical=True),
                            "redis": SubServiceHealth(healthy=True, critical=True),
                        },
                        critical_all_healthy=True,
                        non_critical_failures=[],
                    ),
                ),
                ModuleHealthItem(
                    module="connectors",
                    status="healthy",
                    checked_at=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
                    latency_ms=45,
                    consecutive_failures=0,
                    api_health=ModuleApiHealth(
                        endpoint="/health/ready",
                        http_code=200,
                        latency_ms=45,
                    ),
                ),
            ]
        )

        with patch(
            "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
        ) as MockHealthService:
            mock_service = AsyncMock()
            mock_service.get_modules_health.return_value = mock_response
            MockHealthService.return_value = mock_service

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get("/health/modules/health")

            assert response.status_code == 200
            data = response.json()
            assert "modules" in data
            assert len(data["modules"]) == 2
            assert data["modules"][0]["module"] == "hub"
            assert data["modules"][0]["status"] == "healthy"
            assert data["modules"][1]["module"] == "connectors"

    @pytest.mark.asyncio
    async def test_get_modules_health_with_unknown_status(self):
        """Returns modules with unknown status when Redis has no data."""
        mock_response = ModulesHealthResponse(
            modules=[
                ModuleHealthItem(
                    module="hub",
                    status="unknown",
                    api_health=ModuleApiHealth(endpoint="/health/ready"),
                ),
                ModuleHealthItem(
                    module="connectors",
                    status="unknown",
                    api_health=ModuleApiHealth(endpoint="/health/ready"),
                ),
            ]
        )

        with patch(
            "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
        ) as MockHealthService:
            mock_service = AsyncMock()
            mock_service.get_modules_health.return_value = mock_response
            MockHealthService.return_value = mock_service

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get("/health/modules/health")

            assert response.status_code == 200
            data = response.json()
            assert data["modules"][0]["status"] == "unknown"
            assert data["modules"][1]["status"] == "unknown"

    @pytest.mark.asyncio
    async def test_get_modules_health_service_error(self):
        """Returns 500 when health service raises exception."""
        with patch(
            "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
        ) as MockHealthService:
            mock_service = AsyncMock()
            mock_service.get_modules_health.side_effect = Exception(
                "Redis connection failed"
            )
            MockHealthService.return_value = mock_service

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get("/health/modules/health")

            assert response.status_code == 500
            assert "Redis connection failed" in response.json()["detail"]


class TestGetModuleHealth:
    """Tests for GET /health/module/{module_name}/health endpoint."""

    @pytest.mark.asyncio
    async def test_get_module_health_success(self):
        """Returns single module health when service responds successfully."""
        mock_response = ModuleHealthItem(
            module="hub",
            status="healthy",
            checked_at=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
            latency_ms=50,
            consecutive_failures=0,
            last_success_at=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
            api_health=ModuleApiHealth(
                endpoint="/health/ready",
                http_code=200,
                latency_ms=50,
                sub_services={
                    "database": SubServiceHealth(healthy=True, critical=True),
                    "redis": SubServiceHealth(healthy=True, critical=True),
                },
                critical_all_healthy=True,
                non_critical_failures=[],
            ),
        )

        with patch(
            "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
        ) as MockHealthService:
            mock_service = AsyncMock()
            mock_service.get_module_health.return_value = mock_response
            MockHealthService.return_value = mock_service

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get("/health/module/hub/health")

            assert response.status_code == 200
            data = response.json()
            assert data["module"] == "hub"
            assert data["status"] == "healthy"
            assert data["latency_ms"] == 50
            assert data["api_health"]["http_code"] == 200
            assert data["api_health"]["critical_all_healthy"] is True

    @pytest.mark.asyncio
    async def test_get_module_health_unknown_status(self):
        """Returns module with unknown status when Redis has no data."""
        mock_response = ModuleHealthItem(
            module="tools",
            status="unknown",
            api_health=ModuleApiHealth(endpoint="/health/ready"),
        )

        with patch(
            "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
        ) as MockHealthService:
            mock_service = AsyncMock()
            mock_service.get_module_health.return_value = mock_response
            MockHealthService.return_value = mock_service

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get("/health/module/tools/health")

            assert response.status_code == 200
            data = response.json()
            assert data["module"] == "tools"
            assert data["status"] == "unknown"

    @pytest.mark.asyncio
    async def test_get_module_health_invalid_module_name(self):
        """Returns 404 for invalid module name."""
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get("/health/module/invalid_module/health")

        assert response.status_code == 404
        data = response.json()
        assert "not found" in data["detail"].lower()
        assert "invalid_module" in data["detail"]
        # Verify valid modules are listed in error message
        assert "hub" in data["detail"]
        assert "connectors" in data["detail"]
        assert "tools" in data["detail"]

    @pytest.mark.asyncio
    async def test_get_module_health_all_valid_modules(self):
        """Verifies all valid module names are accepted."""
        valid_modules = ["hub", "connectors", "tools", "memory", "marketplace", "canvas"]

        mock_response = ModuleHealthItem(
            module="test",
            status="healthy",
            api_health=ModuleApiHealth(endpoint="/health/ready"),
        )

        for module_name in valid_modules:
            with patch(
                "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
            ) as MockHealthService:
                mock_service = AsyncMock()
                mock_response.module = module_name
                mock_service.get_module_health.return_value = mock_response
                MockHealthService.return_value = mock_service

                async with AsyncClient(
                    transport=ASGITransport(app=app), base_url="http://test"
                ) as client:
                    response = await client.get(f"/health/module/{module_name}/health")

                assert response.status_code == 200, f"Failed for module: {module_name}"

    @pytest.mark.asyncio
    async def test_get_module_health_service_error(self):
        """Returns 500 when health service raises exception."""
        with patch(
            "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
        ) as MockHealthService:
            mock_service = AsyncMock()
            mock_service.get_module_health.side_effect = Exception(
                "Redis connection timeout"
            )
            MockHealthService.return_value = mock_service

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get("/health/module/hub/health")

            assert response.status_code == 500
            assert "Redis connection timeout" in response.json()["detail"]

    @pytest.mark.asyncio
    async def test_get_module_health_with_degraded_status(self):
        """Returns module with degraded status and partial sub-service failures."""
        mock_response = ModuleHealthItem(
            module="connectors",
            status="degraded",
            checked_at=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
            latency_ms=150,
            consecutive_failures=2,
            api_health=ModuleApiHealth(
                endpoint="/health/ready",
                http_code=200,
                latency_ms=150,
                sub_services={
                    "database": SubServiceHealth(healthy=True, critical=True),
                    "redis": SubServiceHealth(healthy=True, critical=True),
                    "external_api": SubServiceHealth(healthy=False, critical=False),
                },
                critical_all_healthy=True,
                non_critical_failures=["external_api"],
            ),
        )

        with patch(
            "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
        ) as MockHealthService:
            mock_service = AsyncMock()
            mock_service.get_module_health.return_value = mock_response
            MockHealthService.return_value = mock_service

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get("/health/module/connectors/health")

            assert response.status_code == 200
            data = response.json()
            assert data["status"] == "degraded"
            assert data["consecutive_failures"] == 2
            assert data["api_health"]["non_critical_failures"] == ["external_api"]

    @pytest.mark.asyncio
    async def test_get_module_health_with_unhealthy_status(self):
        """Returns module with unhealthy status and critical failures."""
        mock_response = ModuleHealthItem(
            module="memory",
            status="unhealthy",
            checked_at=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
            latency_ms=None,
            consecutive_failures=5,
            api_health=ModuleApiHealth(
                endpoint="/health/ready",
                http_code=503,
                latency_ms=None,
                error="Service unavailable",
                sub_services={
                    "database": SubServiceHealth(healthy=False, critical=True),
                    "redis": SubServiceHealth(healthy=True, critical=True),
                },
                critical_all_healthy=False,
            ),
        )

        with patch(
            "reinvention_ai_control_tower.api_endpoints.health.health.HealthService"
        ) as MockHealthService:
            mock_service = AsyncMock()
            mock_service.get_module_health.return_value = mock_response
            MockHealthService.return_value = mock_service

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get("/health/module/memory/health")

            assert response.status_code == 200
            data = response.json()
            assert data["status"] == "unhealthy"
            assert data["consecutive_failures"] == 5
            assert data["api_health"]["http_code"] == 503
            assert data["api_health"]["error"] == "Service unavailable"
            assert data["api_health"]["critical_all_healthy"] is False
