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
async def test_get_incident_notifications_returns_channels_and_deliveries():
    with patch("reinvention_ai_control_tower.api_endpoints.monitors.routes.IncidentService") as MockService:
        mock_service = AsyncMock()
        mock_service.get_incident.return_value = {
            "incident_id": "11111111-1111-1111-1111-111111111111",
            "incident_number": "INC-20260603-ABC12345",
            "title": "incident",
            "status": "open",
            "priority": "P1",
            "severity": "critical",
            "source": "monitor",
            "region": "ap-south-1",
            "context": {},
        }
        mock_service.list_notifications.return_value = {
            "channels": [
                {
                    "target_id": "22222222-2222-2222-2222-222222222222",
                    "incident_id": "11111111-1111-1111-1111-111111111111",
                    "channel_type": "pagerduty",
                    "channel_target": "AI Platform",
                    "provider_name": "PagerDuty",
                    "recipient_count": 3,
                    "recipients": ["Priya R.", "Tomás C.", "Sara R."],
                    "config": {},
                }
            ],
            "deliveries": [
                {
                    "notification_event_id": "33333333-3333-3333-3333-333333333333",
                    "incident_id": "11111111-1111-1111-1111-111111111111",
                    "target_id": "22222222-2222-2222-2222-222222222222",
                    "channel_type": "pagerduty",
                    "channel_target": "AI Platform",
                    "delivery_status": "delivered",
                    "delivery_message": "Delivered",
                    "occurred_at": "2026-06-03T13:00:00Z",
                    "details": {},
                }
            ],
        }
        MockService.return_value = mock_service

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/monitors/11111111-1111-1111-1111-111111111111/notifications")

    assert response.status_code == 200
    body = response.json()
    assert body["channels"][0]["provider_name"] == "PagerDuty"
    assert body["deliveries"][0]["delivery_status"] == "delivered"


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


def test_incidents_router_has_expected_routes():
    routes = {(route.path, tuple(sorted(route.methods))) for route in incidents_api.router.routes}
    assert ("/incidents", ("GET",)) in routes
    assert ("/incidents/{incident_id}", ("GET",)) in routes
    assert ("/incidents/{incident_id}/activity", ("GET",)) in routes
    assert ("/webhooks/pagerduty", ("POST",)) in routes
    assert ("/internal/alerts/prometheus", ("POST",)) in routes
    assert ("/internal/incidents/{incident_id}/reconcile", ("POST",)) in routes


def test_monitors_router_owns_incident_history_and_notifications():
    # The incident history + notifications endpoints belong to the monitor
    # screen, so they are mounted on the monitors router under /v1/monitors.
    routes = {(route.path, tuple(sorted(route.methods))) for route in monitors_api.router.routes}
    assert ("/{incident_id}/history", ("GET",)) in routes
    assert ("/{incident_id}/notifications", ("GET",)) in routes