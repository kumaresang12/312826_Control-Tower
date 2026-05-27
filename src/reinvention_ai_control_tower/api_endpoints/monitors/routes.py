"""
FastAPI routes for the SRE monitor dashboard.

Four endpoints today:
  GET /v1/monitors                  → list view (grid)
  GET /v1/monitors/facets           → filter dropdown options with counts
  GET /v1/monitors/{id}             → detail view (main chart + history)
  GET /v1/monitors/{id}/insights    → correlations + deploys + AI summary

The insights endpoint is split because correlation + AI summary take
~200ms–1.5s; we don't want them blocking the main detail render.

NOTE on route order: FastAPI matches routes in declaration order. `/facets`
MUST be declared before `/{monitor_id}` — otherwise the dynamic path param
would swallow `facets` as a monitor_id and return 404.
"""
from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException, Query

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
async def get_monitor_insights(monitor_id: str) -> dict:
    if monitor_id not in list(assembler.all_monitor_ids()):
        raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")
    return await assembler.assemble_insights(monitor_id)
