import pytest
from fastapi import HTTPException, status

from reinvention_ai_control_tower.api_endpoints.telemetry import telemetry as telemetry_api


@pytest.mark.asyncio
async def test_query_telemetry_success(monkeypatch):
    class FakeQueryService:
        async def query_telemetry(self, request, tenant_id):
            return {"items": [], "total": 0, "tenant_id": tenant_id}

    monkeypatch.setattr(telemetry_api, "TelemetryQueryService", FakeQueryService)

    result = await telemetry_api.query_telemetry(
        request={"filters": {}},
        tenant_id="tenant-1",
    )
    assert result["tenant_id"] == "tenant-1"
    assert result["total"] == 0


@pytest.mark.asyncio
async def test_query_telemetry_wraps_exception(monkeypatch):
    class FakeQueryService:
        async def query_telemetry(self, request, tenant_id):
            raise RuntimeError("query failed")

    monkeypatch.setattr(telemetry_api, "TelemetryQueryService", FakeQueryService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.query_telemetry(
            request={"filters": {}},
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "query failed" in str(exc.value.detail)


@pytest.mark.asyncio
async def test_get_run_timeline_404_when_missing(monkeypatch):
    class FakeCorrelationService:
        async def get_run_timeline(self, run_id, tenant_id, include_raw_refs):
            return None

    monkeypatch.setattr(telemetry_api, "CorrelationService", FakeCorrelationService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_run_timeline(
            run_id="run-1",
            include_raw_refs=False,
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.asyncio
async def test_get_trace_timeline_success(monkeypatch):
    class FakeCorrelationService:
        async def get_trace_timeline(self, trace_id, tenant_id):
            return {"trace_id": trace_id, "events": []}

    monkeypatch.setattr(telemetry_api, "CorrelationService", FakeCorrelationService)

    result = await telemetry_api.get_trace_timeline(
        trace_id="trace-1",
        tenant_id="tenant-1",
    )
    assert result["trace_id"] == "trace-1"


@pytest.mark.asyncio
async def test_get_connector_health_404_when_missing(monkeypatch):
    class FakeHealthService:
        async def get_connector_health(self, connector_id, tenant_id, window):
            return None

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_connector_health(
            connector_id="c-1",
            window="24h",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.asyncio
async def test_get_tool_health_success(monkeypatch):
    class FakeHealthService:
        async def get_tool_health(self, tool_id, tenant_id, window):
            return {"tool_id": tool_id, "window": window}

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    result = await telemetry_api.get_tool_health(
        tool_id="tool-1",
        window="24h",
        tenant_id="tenant-1",
    )
    assert result["tool_id"] == "tool-1"


@pytest.mark.asyncio
async def test_get_memory_health_wraps_exception(monkeypatch):
    class FakeHealthService:
        async def get_memory_health(self, tenant_id, window):
            raise RuntimeError("memory down")

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_memory_health(
            window="24h",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "memory down" in str(exc.value.detail)


@pytest.mark.asyncio
async def test_get_telemetry_summary_success(monkeypatch):
    class FakeQueryService:
        async def get_telemetry_summary(self, tenant_id, window):
            return {"tenant_id": tenant_id, "window": window, "summary": {}}

    monkeypatch.setattr(telemetry_api, "TelemetryQueryService", FakeQueryService)

    result = await telemetry_api.get_telemetry_summary(
        window="24h",
        tenant_id="tenant-1",
    )
    assert result["tenant_id"] == "tenant-1"
    assert result["window"] == "24h"