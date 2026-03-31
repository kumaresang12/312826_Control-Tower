import pytest
from fastapi import HTTPException, status

from reinvention_ai_control_tower.api_endpoints.telemetry import telemetry as telemetry_api
from reinvention_ai_control_tower.db_operations import database as database_module
from fastapi import FastAPI
from fastapi.testclient import TestClient

@pytest.mark.asyncio
async def test_ingest_events_success_with_accepted_rejected_mix(monkeypatch):
    class FakeSession:
        def __init__(self):
            self.committed = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def commit(self):
            self.committed = True

    class FakeValidator:
        async def validate(self, raw_event):
            if raw_event.get("fail"):
                raise ValueError("invalid event")
            return {"validated": raw_event["id"]}

    class FakeNormalizer:
        async def normalize(self, validated_event):
            return {"normalized": validated_event["validated"]}

    class FakeNormalizedEventsDB:
        def __init__(self):
            self.stored = []

        async def store_event(self, session, normalized_event):
            self.stored.append(normalized_event)

    fake_session = FakeSession()
    fake_store = FakeNormalizedEventsDB()

    monkeypatch.setattr(database_module, "AsyncSessionLocal", lambda: fake_session)
    monkeypatch.setattr(telemetry_api, "EventValidator", FakeValidator)
    monkeypatch.setattr(telemetry_api, "EventNormalizer", FakeNormalizer)
    monkeypatch.setattr(telemetry_api, "NormalizedEventsDB", lambda: fake_store)

    result = await telemetry_api.ingest_events(
        request={
            "events": [
                {"id": "e1"},
                {"id": "e2", "fail": True},
                {"id": "e3"},
            ]
        },
        tenant_id="tenant-1",
    )

    assert result["accepted"] == 2
    assert result["rejected"] == 1
    assert result["errors"] == [{"index": 1, "error": "invalid event"}]
    assert fake_store.stored == [{"normalized": "e1"}, {"normalized": "e3"}]
    assert fake_session.committed is True


@pytest.mark.asyncio
async def test_ingest_events_http_exception_passthrough():
    class FakeRequest:
        def get(self, key, default=None):
            raise HTTPException(status_code=status.HTTP_418_IM_A_TEAPOT, detail="teapot")

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.ingest_events(request=FakeRequest(), tenant_id="tenant-1")

    assert exc.value.status_code == status.HTTP_418_IM_A_TEAPOT
    assert exc.value.detail == "teapot"


@pytest.mark.asyncio
async def test_ingest_events_wraps_generic_exception():
    class FakeRequest:
        def get(self, key, default=None):
            raise RuntimeError("request parsing failed")

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.ingest_events(request=FakeRequest(), tenant_id="tenant-1")

    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "request parsing failed" in str(exc.value.detail)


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
async def test_get_run_timeline_success(monkeypatch):
    class FakeCorrelationService:
        async def get_run_timeline(self, run_id, tenant_id, include_raw_refs):
            return {"run_id": run_id, "tenant_id": tenant_id, "include_raw_refs": include_raw_refs}

    monkeypatch.setattr(telemetry_api, "CorrelationService", FakeCorrelationService)

    result = await telemetry_api.get_run_timeline(
        run_id="run-1",
        include_raw_refs=True,
        tenant_id="tenant-1",
    )
    assert result["run_id"] == "run-1"
    assert result["include_raw_refs"] is True


@pytest.mark.asyncio
async def test_get_run_timeline_http_exception_passthrough(monkeypatch):
    class FakeCorrelationService:
        async def get_run_timeline(self, run_id, tenant_id, include_raw_refs):
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="forbidden")

    monkeypatch.setattr(telemetry_api, "CorrelationService", FakeCorrelationService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_run_timeline(
            run_id="run-1",
            include_raw_refs=False,
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_403_FORBIDDEN


@pytest.mark.asyncio
async def test_get_run_timeline_wraps_generic_exception(monkeypatch):
    class FakeCorrelationService:
        async def get_run_timeline(self, run_id, tenant_id, include_raw_refs):
            raise RuntimeError("timeline failed")

    monkeypatch.setattr(telemetry_api, "CorrelationService", FakeCorrelationService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_run_timeline(
            run_id="run-1",
            include_raw_refs=False,
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "timeline failed" in str(exc.value.detail)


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
async def test_get_trace_timeline_404_when_missing(monkeypatch):
    class FakeCorrelationService:
        async def get_trace_timeline(self, trace_id, tenant_id):
            return None

    monkeypatch.setattr(telemetry_api, "CorrelationService", FakeCorrelationService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_trace_timeline(
            trace_id="trace-1",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.asyncio
async def test_get_trace_timeline_http_exception_passthrough(monkeypatch):
    class FakeCorrelationService:
        async def get_trace_timeline(self, trace_id, tenant_id):
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="unauthorized")

    monkeypatch.setattr(telemetry_api, "CorrelationService", FakeCorrelationService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_trace_timeline(
            trace_id="trace-1",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_401_UNAUTHORIZED


@pytest.mark.asyncio
async def test_get_trace_timeline_wraps_generic_exception(monkeypatch):
    class FakeCorrelationService:
        async def get_trace_timeline(self, trace_id, tenant_id):
            raise RuntimeError("trace failed")

    monkeypatch.setattr(telemetry_api, "CorrelationService", FakeCorrelationService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_trace_timeline(
            trace_id="trace-1",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "trace failed" in str(exc.value.detail)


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
async def test_get_connector_health_success(monkeypatch):
    class FakeHealthService:
        async def get_connector_health(self, connector_id, tenant_id, window):
            return {"connector_id": connector_id, "tenant_id": tenant_id, "window": window}

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    result = await telemetry_api.get_connector_health(
        connector_id="c-1",
        window="6h",
        tenant_id="tenant-1",
    )
    assert result["connector_id"] == "c-1"
    assert result["window"] == "6h"


@pytest.mark.asyncio
async def test_get_connector_health_http_exception_passthrough(monkeypatch):
    class FakeHealthService:
        async def get_connector_health(self, connector_id, tenant_id, window):
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="conflict")

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_connector_health(
            connector_id="c-1",
            window="24h",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_409_CONFLICT


@pytest.mark.asyncio
async def test_get_connector_health_wraps_generic_exception(monkeypatch):
    class FakeHealthService:
        async def get_connector_health(self, connector_id, tenant_id, window):
            raise RuntimeError("connector failure")

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_connector_health(
            connector_id="c-1",
            window="24h",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "connector failure" in str(exc.value.detail)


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
async def test_get_tool_health_404_when_missing(monkeypatch):
    class FakeHealthService:
        async def get_tool_health(self, tool_id, tenant_id, window):
            return None

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_tool_health(
            tool_id="tool-1",
            window="24h",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.asyncio
async def test_get_tool_health_http_exception_passthrough(monkeypatch):
    class FakeHealthService:
        async def get_tool_health(self, tool_id, tenant_id, window):
            raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail="throttled")

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_tool_health(
            tool_id="tool-1",
            window="24h",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_429_TOO_MANY_REQUESTS


@pytest.mark.asyncio
async def test_get_tool_health_wraps_generic_exception(monkeypatch):
    class FakeHealthService:
        async def get_tool_health(self, tool_id, tenant_id, window):
            raise RuntimeError("tool failure")

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_tool_health(
            tool_id="tool-1",
            window="24h",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "tool failure" in str(exc.value.detail)


@pytest.mark.asyncio
async def test_get_memory_health_success(monkeypatch):
    class FakeHealthService:
        async def get_memory_health(self, tenant_id, window):
            return {"tenant_id": tenant_id, "window": window, "status": "ok"}

    monkeypatch.setattr(telemetry_api, "HealthService", FakeHealthService)

    result = await telemetry_api.get_memory_health(
        window="1h",
        tenant_id="tenant-1",
    )
    assert result["tenant_id"] == "tenant-1"
    assert result["window"] == "1h"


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


@pytest.mark.asyncio
async def test_get_telemetry_summary_wraps_exception(monkeypatch):
    class FakeQueryService:
        async def get_telemetry_summary(self, tenant_id, window):
            raise RuntimeError("summary failed")

    monkeypatch.setattr(telemetry_api, "TelemetryQueryService", FakeQueryService)

    with pytest.raises(HTTPException) as exc:
        await telemetry_api.get_telemetry_summary(
            window="24h",
            tenant_id="tenant-1",
        )
    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "summary failed" in str(exc.value.detail)


@pytest.mark.asyncio
async def test_ingest_events_empty_list_commits(monkeypatch):
    class FakeSession:
        def __init__(self):
            self.committed = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def commit(self):
            self.committed = True

    fake_session = FakeSession()
    monkeypatch.setattr(database_module, "AsyncSessionLocal", lambda: fake_session)

    result = await telemetry_api.ingest_events(
        request={"events": []},
        tenant_id="tenant-1",
    )

    assert result == {"accepted": 0, "rejected": 0, "errors": []}
    assert fake_session.committed is True


def test_get_connector_health_invalid_window_returns_500():
    app = FastAPI()
    app.include_router(telemetry_api.router, prefix="/v1/telemetry")
    client = TestClient(app)

    response = client.get("/v1/telemetry/connectors/c-1/health?window=2h")
    assert response.status_code == 500


def test_get_tool_health_invalid_window_returns_500():
    app = FastAPI()
    app.include_router(telemetry_api.router, prefix="/v1/telemetry")
    client = TestClient(app)

    response = client.get("/v1/telemetry/tools/t-1/health?window=2h")
    assert response.status_code == 500