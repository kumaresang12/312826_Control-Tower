import pytest

from reinvention_ai_control_tower.api_endpoints.events import events as events_api


@pytest.mark.asyncio
async def test_ingest_events_returns_stub_response():
    result = await events_api.ingest_events(request={"events": []}, tenant_id="tenant-a")
    assert result == {"accepted": 0, "rejected": 0, "errors": []}


@pytest.mark.asyncio
async def test_ingest_events_response_shape():
    result = await events_api.ingest_events(request={}, tenant_id="tenant-a")
    assert set(result.keys()) == {"accepted", "rejected", "errors"}
    assert isinstance(result["accepted"], int)
    assert isinstance(result["rejected"], int)
    assert isinstance(result["errors"], list)


def test_events_router_has_ingest_post_route():
    routes = {(r.path, tuple(sorted(r.methods))) for r in events_api.router.routes}
    assert ("/ingest", ("POST",)) in routes


@pytest.mark.asyncio
async def test_ingest_events_is_tenant_independent_for_stub():
    a = await events_api.ingest_events(request={"events": [1]}, tenant_id="t1")
    b = await events_api.ingest_events(request={"events": [1]}, tenant_id="t2")
    assert a == b == {"accepted": 0, "rejected": 0, "errors": []}