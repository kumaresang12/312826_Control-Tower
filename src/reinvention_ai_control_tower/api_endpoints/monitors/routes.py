"""
FastAPI routes for the SRE monitor dashboard.

Four endpoints today:
  GET /v1/monitors                  → list view (grid)
  GET /v1/monitors/facets           → filter dropdown options with counts
  GET /v1/monitors/{id}             → detail view (main chart + history)
  GET /v1/monitors/{id}/insights    → correlations + deploys + AI summary,
                                       streamed as SSE by default;
                                       ?format=json returns one bundled body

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

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import StreamingResponse

from reinvention_ai_control_tower.api_endpoints.monitors import assembler
from reinvention_ai_control_tower.api_endpoints.monitors.models import (
    FacetsResponse,
    MonitorDetailResponse,
    MonitorListResponse,
)

logger = logging.getLogger(__name__)
router = APIRouter()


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
    if monitor_id not in list(assembler.all_monitor_ids()):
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
