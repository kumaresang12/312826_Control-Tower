"""Tests for the monitor-screen History tab (GET /v1/monitors/{id}/history)
and the config-diff helper that records CONFIG rows on monitor edits."""
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from reinvention_ai_control_tower.api_endpoints.monitors import routes as monitors_api
from reinvention_ai_control_tower.api_endpoints.monitors.models import MonitorUpsertRequest
from reinvention_ai_control_tower.services.auth_service import (
    get_current_user,
    get_tenant_db,
)


app = FastAPI()
app.include_router(monitors_api.router, prefix="/v1/monitors")


async def _override_current_user():
    return {"tenant_id": "tenant-a", "user_id": "user-a", "roles": ["control_tower_viewer"]}


async def _override_db():
    yield AsyncMock()


app.dependency_overrides[get_current_user] = _override_current_user
app.dependency_overrides[get_tenant_db] = _override_db


def _row(**kw):
    """A stand-in for a MonitorHistory ORM row."""
    base = dict(
        history_id="11111111-1111-1111-1111-111111111111",
        rule_id="MemoryRetrievalFailuresCritical",
        kind="STATE",
        summary="State → firing",
        actor=None,
        source="prometheus",
        occurred_at=datetime(2026, 6, 5, 11, 32, tzinfo=timezone.utc),
        details_json={"status": "firing"},
    )
    base.update(kw)
    return SimpleNamespace(**base)


@pytest.mark.asyncio
async def test_get_monitor_history_returns_timeline_newest_first():
    rows = [
        _row(kind="STATE", summary="State → firing"),
        _row(history_id="22222222-2222-2222-2222-222222222222", kind="CONFIG", summary="Threshold tuned"),
    ]
    with patch.object(monitors_api, "_sync_deploys_to_history", new=AsyncMock(return_value=None)), \
         patch.object(monitors_api.monitor_history_db, "list_for_monitor", new=AsyncMock(return_value=rows)):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/monitors/MemoryRetrievalFailuresCritical/history")

    assert response.status_code == 200
    body = response.json()
    assert body["id"] == "MemoryRetrievalFailuresCritical"
    assert body["total"] == 2
    assert body["items"][0]["kind"] == "STATE"
    assert body["items"][1]["summary"] == "Threshold tuned"


def test_diff_monitor_config_detects_threshold_and_routing_changes():
    old = SimpleNamespace(
        threshold_value=10.0, threshold_comparator=">",
        expr="up", evaluated_every_ms=60_000, priority="P1",
        title="Mem failures", runbook_url=None,
        notification_channels=["PagerDuty · AI Platform"],
        escalation_policy={"summary": "oncall (15m)"},
    )
    body = MonitorUpsertRequest(
        id="m1", title="Mem failures", expr="up",
        threshold_value=12.0, threshold_comparator=">",
        priority="P1", evaluated_every_ms=60_000,
        notification_channels=["PagerDuty · AI Platform", "Slack #alerts-mlops"],
        escalation_policy={"summary": "oncall → secondary → manager (5m steps)"},
    )
    changes = monitors_api._diff_monitor_config(old, body)
    summaries = {s for s, _ in changes}
    assert "Threshold tuned" in summaries
    assert "Notification routing changed" in summaries
    assert "Escalation policy changed" in summaries
    # Title/expr/priority unchanged → not reported.
    assert "Query (PromQL) changed" not in summaries


@pytest.mark.asyncio
async def test_history_uses_authenticated_dependencies():
    with patch.object(monitors_api, "_sync_deploys_to_history", new=AsyncMock(return_value=None)), \
         patch.object(monitors_api.monitor_history_db, "list_for_monitor", new=AsyncMock(return_value=[])):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/monitors/MemoryRetrievalFailuresCritical/history")
    assert response.status_code == 200
    assert response.json()["id"] == "MemoryRetrievalFailuresCritical"


def test_diff_monitor_config_ignores_omitted_policy_fields():
    """A PUT that omits routing/escalation (None) must not look like a clear."""
    old = SimpleNamespace(
        threshold_value=10.0, threshold_comparator=">",
        expr="up", evaluated_every_ms=60_000, priority="P1",
        title="Mem failures", runbook_url=None,
        notification_channels=["PagerDuty · AI Platform"],
        escalation_policy={"summary": "oncall (15m)"},
    )
    body = MonitorUpsertRequest(
        id="m1", title="Mem failures", expr="up",
        threshold_value=10.0, threshold_comparator=">",
        priority="P1", evaluated_every_ms=60_000,
    )
    changes = monitors_api._diff_monitor_config(old, body)
    assert changes == []
