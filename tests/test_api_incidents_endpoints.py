from unittest.mock import AsyncMock, patch

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from reinvention_ai_control_tower.api_endpoints import incidents as incidents_api
from reinvention_ai_control_tower.api_endpoints.monitors import routes as monitors_api
from reinvention_ai_control_tower.services.auth_service import (
    get_current_user,
    get_tenant_db,
)


app = FastAPI()
app.include_router(incidents_api.router, prefix="/v1")
# The incident history/notifications endpoints live under the monitor screen.
app.include_router(monitors_api.router, prefix="/v1/monitors")


async def _override_current_user():
    return {
        "tenant_id": "tenant-a",
        "user_id": "user-a",
        "region": "ap-south-1",
        "roles": ["control_tower_viewer"],
    }


async def _override_db():
    yield AsyncMock()


app.dependency_overrides[get_current_user] = _override_current_user
app.dependency_overrides[get_tenant_db] = _override_db


@pytest.mark.asyncio
async def test_list_incidents_returns_service_response():
    mock_result = {
        "items": [
            {
                "incident_id": "11111111-1111-1111-1111-111111111111",
                "incident_number": "INC-20260603-ABC12345",
                "title": "Handoff loop detector",
                "status": "open",
                "priority": "P1",
                "severity": "critical",
                "source": "monitor",
                "service_name": "bedrock-prod",
                "team_name": "AI Platform",
                "environment": "staging",
                "region": "ap-south-1",
                "monitor_name": "handoff-loop-detector",
                "owner_name": "Adaeze Bello",
                "incident_commander_name": None,
                "pagerduty_incident_id": None,
                "pagerduty_dedup_key": "rule:service:env:region:tenant",
                "opened_at": "2026-06-03T10:00:00Z",
                "acknowledged_at": None,
                "resolved_at": None,
                "context": {},
            }
        ],
        "total": 1,
    }

    with patch("reinvention_ai_control_tower.api_endpoints.incidents.IncidentService") as MockService:
        mock_service = AsyncMock()
        mock_service.list_incidents.return_value = mock_result
        MockService.return_value = mock_service

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/incidents")

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["items"][0]["title"] == "Handoff loop detector"


@pytest.mark.asyncio
async def test_create_incident_manual_returns_201_and_links_monitor():
    created = {
        "incident_id": "44444444-4444-4444-4444-444444444444",
        "incident_number": "INC-20260608-DEADBEEF",
        "title": "API Gateway — p99 Latency breach on api-gateway",
        "status": "open",
        "priority": "P1",
        "severity": "critical",
        "source": "manual",
        "service_name": "api-gateway",
        "team_name": "Platform",
        "region": "us-east-1",
        "monitor_name": "API Gateway — p99 Latency",
        "context": {"created_via": "ui", "linked_monitor": {"monitor_id": "api-gateway-p99-latency"}},
    }
    with patch("reinvention_ai_control_tower.api_endpoints.incidents.IncidentService") as MockService:
        mock_service = AsyncMock()
        mock_service.create_incident_manual.return_value = created
        MockService.return_value = mock_service

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/v1/incidents", json={
                "title": "API Gateway — p99 Latency breach on api-gateway",
                "severity": "P1",
                "status": "Active",
                "service": "api-gateway",
                "team": "Platform",
                "incident_commander": "Priya Shah",
                "summary": 'Monitor "API Gateway — p99 Latency" reported 847ms (threshold 500ms).',
                "tags": ["latency", "eu-west"],
                "notify_channels": ["Slack"],
                "monitor_id": "api-gateway-p99-latency",
                "monitor_name": "API Gateway — p99 Latency",
                "observed_value": "847ms",
                "threshold_value": "500ms",
            })

    assert response.status_code == 201
    body = response.json()
    assert body["incident_id"] == created["incident_id"]
    assert body["source"] == "manual"
    # The linked monitor id was forwarded to the service for history linkage.
    kwargs = mock_service.create_incident_manual.call_args.kwargs
    assert kwargs["payload"].monitor_id == "api-gateway-p99-latency"


@pytest.mark.asyncio
async def test_get_incident_returns_404_when_missing():
    with patch("reinvention_ai_control_tower.api_endpoints.incidents.IncidentService") as MockService:
        mock_service = AsyncMock()
        mock_service.get_incident.return_value = None
        MockService.return_value = mock_service

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/incidents/missing-id")

    assert response.status_code == 404
    assert "not found" in response.json()["detail"].lower()


@pytest.mark.asyncio
async def test_get_monitor_notifications_returns_channels_deliveries_and_escalation():
    with patch("reinvention_ai_control_tower.api_endpoints.monitors.routes.IncidentService") as MockService:
        mock_service = AsyncMock()
        mock_service.monitor_notifications.return_value = {
            "id": "api-gateway-p99-latency",
            "channels": [
                {
                    "channel_type": "slack",
                    "channel_target": "Slack #alerts-platform",
                    "provider_name": "Slack",
                    "recipient_count": 1,
                    "recipients": ["Platform On-call"],
                    "configured": False,
                }
            ],
            "deliveries": [
                {
                    "channel_type": "slack",
                    "channel_target": "Slack #alerts-platform",
                    "delivery_status": "queued",
                    "delivery_message": "Notification queued for Slack",
                    "occurred_at": "2026-06-08T11:22:00Z",
                    "details": {},
                }
            ],
            "escalation": {"summary": "oncall (15m)"},
            "message_preview": "[P2] API Gateway — p99 Latency on api-gateway\nstatus: Firing",
        }
        MockService.return_value = mock_service

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/monitors/api-gateway-p99-latency/notifications")

    assert response.status_code == 200
    body = response.json()
    assert body["id"] == "api-gateway-p99-latency"
    assert body["channels"][0]["provider_name"] == "Slack"
    assert body["channels"][0]["recipients"] == ["Platform On-call"]
    assert body["deliveries"][0]["delivery_status"] == "queued"
    assert body["escalation"]["summary"] == "oncall (15m)"


@pytest.mark.asyncio
async def test_pagerduty_webhook_accepts_valid_payload():
    with patch("reinvention_ai_control_tower.api_endpoints.incidents.AsyncSessionLocal") as MockSessionFactory:
        mock_session = AsyncMock()
        MockSessionFactory.return_value.__aenter__.return_value = mock_session

        with patch("reinvention_ai_control_tower.api_endpoints.incidents.IncidentService") as MockService:
            mock_service = AsyncMock()
            mock_service.process_pagerduty_webhook.return_value = {
                "accepted": True,
                "processing_status": "processed",
                "incident_id": "11111111-1111-1111-1111-111111111111",
            }
            MockService.return_value = mock_service

            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                response = await client.post(
                    "/v1/webhooks/pagerduty",
                    json={"event": {"event_type": "incident.triggered"}},
                )

    assert response.status_code == 200
    assert response.json()["processing_status"] == "processed"


@pytest.mark.asyncio
async def test_alertmanager_webhook_accepts_valid_payload():
    with patch("reinvention_ai_control_tower.api_endpoints.incidents.AsyncSessionLocal") as MockSessionFactory:
        mock_session = AsyncMock()
        MockSessionFactory.return_value.__aenter__.return_value = mock_session

        with patch("reinvention_ai_control_tower.api_endpoints.incidents.IncidentService") as MockService:
            mock_service = AsyncMock()
            mock_service.process_alertmanager_webhook.return_value = {
                "accepted": True,
                "processed": 1,
                "created": 1,
                "resolved": 0,
                "warnings": 0,
            }
            MockService.return_value = mock_service

            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                response = await client.post(
                    "/v1/internal/alerts/prometheus",
                    json={"alerts": [{"status": "firing", "labels": {"severity": "critical", "alertname": "Test"}}]},
                )

    assert response.status_code == 200
    assert response.json()["created"] == 1


@pytest.mark.asyncio
async def test_reconcile_incident_endpoint_returns_service_response():
    with patch("reinvention_ai_control_tower.api_endpoints.incidents.IncidentService") as MockService:
        mock_service = AsyncMock()
        mock_service.reconcile_incident_from_pagerduty.return_value = {
            "accepted": True,
            "incident_id": "11111111-1111-1111-1111-111111111111",
            "activity_events": 4,
            "notification_events": 2,
        }
        MockService.return_value = mock_service

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/v1/internal/incidents/11111111-1111-1111-1111-111111111111/reconcile")

    assert response.status_code == 200
    assert response.json()["notification_events"] == 2


@pytest.mark.asyncio
async def test_monitor_notifications_filters_pagerduty_when_disabled():
    from types import SimpleNamespace

    from reinvention_ai_control_tower.services.incident_service import IncidentService

    service = IncidentService()
    session = AsyncMock()
    service.incidents_db.list_notifications_for_rule = AsyncMock(
        return_value={
            "channels": [
                {
                    "channel_type": "pagerduty",
                    "channel_target": "AI Platform",
                    "provider_name": "PagerDuty",
                    "recipient_count": 2,
                    "recipients": ["A", "B"],
                },
                {
                    "channel_type": "slack",
                    "channel_target": "Slack #alerts-platform",
                    "provider_name": "Slack",
                    "recipient_count": 1,
                    "recipients": ["Platform On-call"],
                },
            ],
            "deliveries": [
                {
                    "channel_type": "pagerduty",
                    "channel_target": "AI Platform",
                    "delivery_status": "delivered",
                    "delivery_message": "PagerDuty trigger",
                    "occurred_at": "2026-06-08T11:22:00Z",
                    "details": {},
                },
                {
                    "channel_type": "slack",
                    "channel_target": "Slack #alerts-platform",
                    "delivery_status": "queued",
                    "delivery_message": "Notification queued for Slack",
                    "occurred_at": "2026-06-08T11:23:00Z",
                    "details": {},
                },
            ],
        }
    )
    service._build_message_preview = AsyncMock(return_value="preview")

    with patch(
        "reinvention_ai_control_tower.services.incident_service.monitor_metadata_db.get",
        new=AsyncMock(
            return_value=SimpleNamespace(
                escalation_policy={"summary": "oncall (15m)"},
                notification_channels=[
                    "PagerDuty · AI Platform",
                    "Slack #alerts-platform",
                ],
            )
        ),
    ), patch(
        "reinvention_ai_control_tower.services.incident_service.settings.PAGERDUTY_ENABLED",
        False,
    ):
        result = await service.monitor_notifications(
            session,
            "tenant-a",
            "api-gateway-p99-latency",
        )

    assert result["channels"] == [
        {
            "channel_type": "slack",
            "channel_target": "Slack #alerts-platform",
            "provider_name": "Slack",
            "recipient_count": 1,
            "recipients": ["Platform On-call"],
            "configured": False,
        }
    ]
    assert result["deliveries"] == [
        {
            "channel_type": "slack",
            "channel_target": "Slack #alerts-platform",
            "delivery_status": "queued",
            "delivery_message": "Notification queued for Slack",
            "occurred_at": "2026-06-08T11:23:00Z",
            "details": {},
        }
    ]


def test_incidents_router_has_expected_routes():
    routes = {(route.path, tuple(sorted(route.methods))) for route in incidents_api.router.routes}
    assert ("/incidents", ("GET",)) in routes
    assert ("/incidents", ("POST",)) in routes
    assert ("/incidents/{incident_id}", ("GET",)) in routes
    assert ("/incidents/{incident_id}/activity", ("GET",)) in routes
    assert ("/webhooks/pagerduty", ("POST",)) in routes
    assert ("/internal/alerts/prometheus", ("POST",)) in routes
    assert ("/internal/incidents/{incident_id}/reconcile", ("POST",)) in routes


def test_monitors_router_owns_history_and_notifications():
    # The monitor-screen History tab is monitor-scoped (keyed by monitor id),
    # while notifications stays incident-scoped. Both live on the monitors router.
    routes = {(route.path, tuple(sorted(route.methods))) for route in monitors_api.router.routes}
    assert ("/{monitor_id}/history", ("GET",)) in routes
    assert ("/{monitor_id}/notifications", ("GET",)) in routes