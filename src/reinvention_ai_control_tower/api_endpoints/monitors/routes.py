"""
FastAPI routes for the SRE monitor dashboard.

Endpoints:
  GET    /v1/monitors                → list view (grid)
  GET    /v1/monitors/facets         → filter dropdown options with counts
  POST   /v1/monitors                → create a monitor (409 if id exists)
  PUT    /v1/monitors/{id}           → create or update a monitor
  DELETE /v1/monitors/{id}           → delete a monitor
  GET    /v1/monitors/{id}           → detail view (main chart + history)
  GET    /v1/monitors/{id}/insights  → correlations + deploys + AI summary,
                                       streamed as SSE by default;
                                       ?format=json returns one bundled body

Monitors are stored in the Postgres `monitor_metadata` table (Option A) and
read through `catalog_store`. The write endpoints validate the PromQL `expr`
against Prometheus before persisting and invalidate the catalog cache so the
change is visible on the next read.

The insights endpoint streams so the frontend can paint correlated_monitors
+ recent_changes within ~150ms while the LLM-generated ai_summary trails by
~3s. Pass `?format=json` to get the legacy bundled response (useful for
Postman test scripts that assert on the full payload at once).

NOTE on route order: FastAPI matches routes in declaration order. `/facets`
MUST be declared before `/{monitor_id}` — otherwise the dynamic path param
would swallow `facets` as a monitor_id and return 404.
"""
from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Query, status
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.api_endpoints.monitors import (
    assembler,
    catalog_store,
    prometheus_client as prom,
)
from reinvention_ai_control_tower.api_endpoints.monitors.models import (
    FacetsResponse,
    MonitorDetailResponse,
    MonitorListResponse,
    MonitorUpsertRequest,
    MonitorWriteResult,
)
from reinvention_ai_control_tower.data_models.incident import (
    IncidentNotificationsResponse,
    IncidentStatusHistoryResponse,
)
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal
from reinvention_ai_control_tower.db_operations.monitors_db import monitor_metadata_db
from reinvention_ai_control_tower.security.rbac.rbac_service import require_permission
from reinvention_ai_control_tower.services.auth_service import (
    get_current_user,
    get_tenant_db,
)
from reinvention_ai_control_tower.services.incident_service import IncidentService

logger = logging.getLogger(__name__)
router = APIRouter()


def _upsert_kwargs(body: MonitorUpsertRequest) -> dict:
    """Map the request body to MonitorMetadataDB.upsert keyword arguments."""
    return {
        "rule_id": body.id,
        "title": body.title,
        "description": body.description,
        "team": body.team,
        "priority": body.priority,
        "category": body.category,
        "owner_user_id": body.owner_user_id,
        "owner_name": body.owner_name,
        "owner_short": body.owner_short,
        "runbook_url": body.runbook_url,
        "expr": body.expr,
        "unit": body.unit,
        "service": body.service,
        "env": body.env,
        "region": body.region,
        "cluster": body.cluster,
        "threshold_value": body.threshold_value,
        "threshold_comparator": body.threshold_comparator,
        "evaluated_every_ms": body.evaluated_every_ms,
        "show_on_dashboard": body.show_on_dashboard,
        # related_monitor_ids intentionally omitted — defaults to [] in the DB.
        # Correlation is computed dynamically at read time, not stored per-row.
    }


async def _validate_body(body: MonitorUpsertRequest) -> None:
    """
    Pre-persist validation shared by create + update:
      - threshold value and comparator must be set together (or neither);
      - expr must be PromQL that Prometheus accepts (rejected here rather
        than failing on every dashboard load later).
    Raises HTTPException(400) on failure.
    """
    if (body.threshold_value is None) != (body.threshold_comparator is None):
        raise HTTPException(
            status_code=400,
            detail="threshold_value and threshold_comparator must be set together",
        )
    ok, err = await prom.validate_promql(body.expr)
    if not ok:
        raise HTTPException(status_code=400, detail=f"invalid PromQL expr: {err}")


@router.get("", response_model=MonitorListResponse, summary="List all monitors")
async def list_monitors() -> MonitorListResponse:
    return await assembler.assemble_list()


@router.get(
    "/facets",
    response_model=FacetsResponse,
    summary="Filter dropdown options for the grid (with per-value counts)",
)
async def get_facets() -> FacetsResponse:
    """
    Populates the Service / Team / Env / Region / Status / Priority /
    Category dropdowns above the monitor grid. Each option carries a count
    so the UI can render "(N)" badges next to each value, letting users
    preview how many monitors will be visible after a selection.
    """
    return await assembler.assemble_facets()


@router.post(
    "",
    response_model=MonitorWriteResult,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new monitor",
)
async def create_monitor(body: MonitorUpsertRequest) -> MonitorWriteResult:
    """
    Add a monitor at runtime — no code deploy. The PromQL `expr` is validated
    against Prometheus first; returns 409 if a monitor with this id already
    exists (use PUT to edit).
    """
    await _validate_body(body)
    async with AsyncSessionLocal() as session:
        created = await monitor_metadata_db.insert_if_absent(
            session, **_upsert_kwargs(body)
        )
        await session.commit()
    if not created:
        raise HTTPException(
            status_code=409, detail=f"monitor already exists: {body.id}"
        )
    catalog_store.invalidate()
    return MonitorWriteResult(id=body.id, action="created")


@router.put(
    "/{monitor_id}",
    response_model=MonitorWriteResult,
    summary="Create or update a monitor",
)
async def update_monitor(
    monitor_id: str, body: MonitorUpsertRequest
) -> MonitorWriteResult:
    """Upsert a monitor by id. The path id wins over any `id` in the body."""
    if body.id != monitor_id:
        body = body.model_copy(update={"id": monitor_id})
    await _validate_body(body)
    async with AsyncSessionLocal() as session:
        existed = await monitor_metadata_db.get(session, monitor_id) is not None
        await monitor_metadata_db.upsert(session, **_upsert_kwargs(body))
        await session.commit()
    catalog_store.invalidate()
    return MonitorWriteResult(
        id=monitor_id, action="updated" if existed else "created"
    )


@router.delete(
    "/{monitor_id}",
    response_model=MonitorWriteResult,
    summary="Delete a monitor",
)
async def delete_monitor(monitor_id: str) -> MonitorWriteResult:
    async with AsyncSessionLocal() as session:
        deleted = await monitor_metadata_db.delete(session, monitor_id)
        await session.commit()
    if not deleted:
        raise HTTPException(
            status_code=404, detail=f"monitor not found: {monitor_id}"
        )
    catalog_store.invalidate()
    return MonitorWriteResult(id=monitor_id, action="deleted")


@router.get(
    "/{monitor_id}",
    response_model=MonitorDetailResponse,
    summary="Get a single monitor's detail view",
)
async def get_monitor(
    monitor_id: str,
    range_seconds: int = Query(
        3600,
        ge=300,
        le=7 * 24 * 60 * 60,
        description="Time range for the main chart, in seconds (5min..7d).",
    ),
) -> MonitorDetailResponse:
    detail = await assembler.assemble_detail(monitor_id, range_seconds=range_seconds)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")
    return detail


@router.get(
    "/{monitor_id}/insights",
    summary="Correlated monitors, recent deploys, and AI summary for a monitor",
)
async def get_monitor_insights(
    monitor_id: str,
    format: str = Query(
        "sse",
        pattern="^(sse|json)$",
        description=(
            "Response format. `sse` (default) streams one event per field as "
            "it becomes ready — frontend paints correlated_monitors + "
            "recent_changes within ~150ms while ai_summary trails ~3s. "
            "`json` returns the legacy bundled body once all three are ready."
        ),
    ),
):
    if monitor_id not in list(await assembler.all_monitor_ids()):
        raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")

    if format == "json":
        return await assembler.assemble_insights(monitor_id)

    return StreamingResponse(
        assembler.stream_insights(monitor_id),
        media_type="text/event-stream",
        headers={
            # Prevent intermediary buffering (Nginx, proxies, browsers) so
            # each `event: ...` line is flushed the moment we yield it.
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@router.get(
    "/{incident_id}/history",
    response_model=list[IncidentStatusHistoryResponse],
    summary="Status-change timeline for an incident (newest first)",
)
async def get_incident_history(
    incident_id: str,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_tenant_db),
):
    """Get the status-change timeline for an incident (newest first)."""
    require_permission(current_user, "control_tower:viewer")
    service_layer = IncidentService()
    incident = await service_layer.get_incident(db, current_user.get("tenant_id"), incident_id)
    if not incident:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Incident {incident_id} not found")
    return await service_layer.list_status_history(db, current_user.get("tenant_id"), incident_id)


@router.get(
    "/{incident_id}/notifications",
    response_model=IncidentNotificationsResponse,
    summary="Notification channels and delivery history for an incident",
)
async def get_incident_notifications(
    incident_id: str,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_tenant_db),
):
    """Get channels and delivery history for an incident."""
    require_permission(current_user, "control_tower:viewer")
    service_layer = IncidentService()
    incident = await service_layer.get_incident(db, current_user.get("tenant_id"), incident_id)
    if not incident:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Incident {incident_id} not found")
    return await service_layer.list_notifications(db, current_user.get("tenant_id"), incident_id)
