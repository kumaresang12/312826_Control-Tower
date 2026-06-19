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
  GET    /v1/monitors/{id}/history       → unified monitor history timeline
  GET    /v1/monitors/{id}/notifications → routed channels + recipients, escalation,
                                           delivery log (all monitor-scoped)

Both /history and /notifications are monitor-scoped (`{id}` is the monitor id /
rule_id). /history reads the write-through `monitor_history` table. /notifications
aggregates the monitor's incidents' notification targets + delivery events (and the
monitor's configured routing/escalation as a fallback). Both are header-optional
(dev-tenant fallback), unlike the strict monitor catalog endpoints above.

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
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, status
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from fastapi.responses import PlainTextResponse

from reinvention_ai_control_tower.api_endpoints.monitors import (
    assembler,
    catalog_store,
    conditions as conditions_mod,
    prometheus_client as prom,
)
from reinvention_ai_control_tower.api_endpoints.monitors.models import (
    ConditionsResponse,
    FacetsResponse,
    MonitorDetailResponse,
    MonitorHistoryItem,
    MonitorHistoryResponse,
    MonitorListResponse,
    MaintenanceWindowList,
    MaintenanceWindowRequest,
    MaintenanceWindowView,
    MonitorNotificationsResponse,
    MonitorUpsertRequest,
    MonitorWriteResult,
    MuteRequest,
    MuteResponse,
)
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal
from reinvention_ai_control_tower.db_operations.monitors_db import (
    maintenance_windows_db,
    monitor_history_db,
    monitor_metadata_db,
)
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
        "notification_channels": body.notification_channels,
        "escalation_policy": body.escalation_policy,
        # related_monitor_ids intentionally omitted — defaults to [] in the DB.
        # Correlation is computed dynamically at read time, not stored per-row.
    }


# Fields whose change records a CONFIG row on the monitor history timeline.
# (rule_id/timestamps are excluded; threshold is handled specially as a pair.)
_TRACKED_CONFIG_FIELDS: list[tuple[str, str]] = [
    ("expr", "Query (PromQL) changed"),
    ("evaluated_every_ms", "Evaluation interval changed"),
    ("priority", "Priority changed"),
    ("title", "Title renamed"),
    ("runbook_url", "Runbook URL changed"),
    ("notification_channels", "Notification routing changed"),
    ("escalation_policy", "Escalation policy changed"),
]


def _diff_monitor_config(old, body: MonitorUpsertRequest) -> list[tuple[str, dict]]:
    """
    Compare the persisted monitor (`old`, a MonitorMetadata ORM row) against the
    incoming `body` and return one (summary, details) pair per changed field, so
    each becomes a CONFIG row on the history timeline with before→after detail.
    Threshold value+comparator are reported together as a single "Threshold
    tuned" entry. The two JSON policy fields are only diffed when the request
    actually carries them (None == "not provided", so a partial PUT that omits
    them is never mistaken for a clear).
    """
    changes: list[tuple[str, dict]] = []

    if (old.threshold_value != body.threshold_value) or (
        old.threshold_comparator != body.threshold_comparator
    ):
        changes.append((
            "Threshold tuned",
            {
                "field": "threshold",
                "before": {"value": old.threshold_value, "comparator": old.threshold_comparator},
                "after": {"value": body.threshold_value, "comparator": body.threshold_comparator},
            },
        ))

    for attr, summary in _TRACKED_CONFIG_FIELDS:
        new_val = getattr(body, attr)
        if attr in ("notification_channels", "escalation_policy") and new_val is None:
            continue  # not provided on this request → don't treat as a change
        old_val = getattr(old, attr, None)
        if old_val != new_val:
            changes.append((summary, {"field": attr, "before": old_val, "after": new_val}))

    return changes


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
async def list_monitors(
    dashboard_only: bool = Query(
        False,
        description="When true, return only monitors flagged show_on_dashboard "
        "(the default-view set). Default false returns the full catalog.",
    ),
    current_user: dict = Depends(get_current_user),
) -> MonitorListResponse:
    return await assembler.assemble_list(dashboard_only=dashboard_only)


@router.get(
    "/facets",
    response_model=FacetsResponse,
    summary="Filter dropdown options for the grid (with per-value counts)",
)
async def get_facets(
    current_user: dict = Depends(get_current_user),
) -> FacetsResponse:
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
async def create_monitor(
    body: MonitorUpsertRequest,
    current_user: dict = Depends(get_current_user),
) -> MonitorWriteResult:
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
        if created:
            await monitor_history_db.record(
                session,
                rule_id=body.id,
                kind="CREATE",
                summary=f"Monitor created: {body.title}",
                actor=body.owner_name or None,
                source="control_tower",
                occurred_at=datetime.now(timezone.utc),
                details={
                    "threshold": {"value": body.threshold_value, "comparator": body.threshold_comparator},
                    "notification_channels": body.notification_channels,
                    "escalation_policy": body.escalation_policy,
                },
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
    monitor_id: str,
    body: MonitorUpsertRequest,
    current_user: dict = Depends(get_current_user),
) -> MonitorWriteResult:
    """Upsert a monitor by id. The path id wins over any `id` in the body."""
    if body.id != monitor_id:
        body = body.model_copy(update={"id": monitor_id})
    await _validate_body(body)
    async with AsyncSessionLocal() as session:
        old = await monitor_metadata_db.get(session, monitor_id)
        existed = old is not None
        # Diff before the upsert overwrites the row, then record one CONFIG row
        # per changed field on the history timeline (before→after in details).
        config_changes = _diff_monitor_config(old, body) if existed else []
        await monitor_metadata_db.upsert(session, **_upsert_kwargs(body))
        now = datetime.now(timezone.utc)
        for summary, details in config_changes:
            await monitor_history_db.record(
                session,
                rule_id=monitor_id,
                kind="CONFIG",
                summary=summary,
                actor=body.owner_name or None,
                source="control_tower",
                occurred_at=now,
                details=details,
            )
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
async def delete_monitor(
    monitor_id: str,
    current_user: dict = Depends(get_current_user),
) -> MonitorWriteResult:
    async with AsyncSessionLocal() as session:
        deleted = await monitor_metadata_db.delete(session, monitor_id)
        if deleted:
            await monitor_history_db.record(
                session,
                rule_id=monitor_id,
                kind="CONFIG",
                summary="Monitor deleted",
                source="control_tower",
                occurred_at=datetime.now(timezone.utc),
            )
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
    current_user: dict = Depends(get_current_user),
) -> MonitorDetailResponse:
    detail = await assembler.assemble_detail(monitor_id, range_seconds=range_seconds)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")
    return detail


@router.post(
    "/{monitor_id}/mute",
    response_model=MuteResponse,
    summary="Mute a monitor for a duration (renders as 'muted', suppresses firing)",
)
async def mute_monitor(
    monitor_id: str,
    body: MuteRequest,
    current_user: dict = Depends(get_current_user),
) -> MuteResponse:
    muted_until = datetime.now(timezone.utc) + timedelta(minutes=body.duration_minutes)
    async with AsyncSessionLocal() as session:
        ok = await monitor_metadata_db.set_mute(
            session, rule_id=monitor_id, muted_until=muted_until,
            muted_by=body.actor, reason=body.reason,
        )
        if ok:
            await monitor_history_db.record(
                session,
                rule_id=monitor_id,
                kind="MUTE",
                summary=f"Muted for {body.duration_minutes}m"
                + (f" — {body.reason}" if body.reason else ""),
                actor=body.actor,
                source="control_tower",
                occurred_at=datetime.now(timezone.utc),
                details={"muted_until": muted_until.isoformat(), "reason": body.reason},
            )
        await session.commit()
    if not ok:
        raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")
    catalog_store.invalidate()
    return MuteResponse(
        id=monitor_id, muted=True, muted_until=muted_until.isoformat(),
        muted_by=body.actor, reason=body.reason,
    )


@router.delete(
    "/{monitor_id}/mute",
    response_model=MuteResponse,
    summary="Un-mute a monitor",
)
async def unmute_monitor(
    monitor_id: str,
    current_user: dict = Depends(get_current_user),
) -> MuteResponse:
    async with AsyncSessionLocal() as session:
        ok = await monitor_metadata_db.clear_mute(session, monitor_id)
        if ok:
            await monitor_history_db.record(
                session,
                rule_id=monitor_id,
                kind="MUTE",
                summary="Un-muted",
                source="control_tower",
                occurred_at=datetime.now(timezone.utc),
            )
        await session.commit()
    if not ok:
        raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")
    catalog_store.invalidate()
    return MuteResponse(id=monitor_id, muted=False)


def _aware(dt):
    """Treat a naive datetime as UTC so TIMESTAMPTZ compares cleanly."""
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _window_view(w) -> MaintenanceWindowView:
    now = datetime.now(timezone.utc)
    return MaintenanceWindowView(
        id=w.id, rule_id=w.rule_id,
        starts_at=w.starts_at.isoformat(), ends_at=w.ends_at.isoformat(),
        reason=w.reason, created_by=w.created_by,
        active=(w.starts_at <= now <= w.ends_at),
    )


@router.post(
    "/{monitor_id}/maintenance",
    response_model=MaintenanceWindowView,
    status_code=status.HTTP_201_CREATED,
    summary="Schedule a maintenance window (auto-mutes the monitor during it)",
)
async def schedule_maintenance(
    monitor_id: str,
    body: MaintenanceWindowRequest,
    current_user: dict = Depends(get_current_user),
) -> MaintenanceWindowView:
    starts_at, ends_at = _aware(body.starts_at), _aware(body.ends_at)
    if ends_at <= starts_at:
        raise HTTPException(status_code=400, detail="ends_at must be after starts_at")
    async with AsyncSessionLocal() as session:
        if await monitor_metadata_db.get(session, monitor_id) is None:
            raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")
        win = await maintenance_windows_db.create(
            session, rule_id=monitor_id, starts_at=starts_at, ends_at=ends_at,
            reason=body.reason, created_by=body.actor,
        )
        await monitor_history_db.record(
            session,
            rule_id=monitor_id,
            kind="MAINTENANCE",
            summary=f"Maintenance scheduled {starts_at.isoformat()} → {ends_at.isoformat()}"
            + (f" — {body.reason}" if body.reason else ""),
            actor=body.actor,
            source="control_tower",
            occurred_at=datetime.now(timezone.utc),
            details={"starts_at": starts_at.isoformat(), "ends_at": ends_at.isoformat(), "reason": body.reason},
        )
        await session.commit()
        view = _window_view(win)
    catalog_store.invalidate()
    return view


@router.get(
    "/{monitor_id}/maintenance",
    response_model=MaintenanceWindowList,
    summary="List active + upcoming maintenance windows for a monitor",
)
async def list_maintenance(
    monitor_id: str,
    current_user: dict = Depends(get_current_user),
) -> MaintenanceWindowList:
    async with AsyncSessionLocal() as session:
        wins = await maintenance_windows_db.list_for_monitor(session, monitor_id)
    return MaintenanceWindowList(windows=[_window_view(w) for w in wins])


@router.delete(
    "/{monitor_id}/maintenance/{window_id}",
    summary="Cancel a scheduled maintenance window",
)
async def cancel_maintenance(
    monitor_id: str,
    window_id: int,
    current_user: dict = Depends(get_current_user),
):
    async with AsyncSessionLocal() as session:
        ok = await maintenance_windows_db.delete(session, window_id)
        if ok:
            await monitor_history_db.record(
                session,
                rule_id=monitor_id,
                kind="MAINTENANCE",
                summary="Maintenance window cancelled",
                source="control_tower",
                occurred_at=datetime.now(timezone.utc),
                details={"window_id": window_id},
            )
        await session.commit()
    if not ok:
        raise HTTPException(status_code=404, detail=f"maintenance window not found: {window_id}")
    catalog_store.invalidate()
    return {"window_id": window_id, "cancelled": True}


@router.get(
    "/{monitor_id}/conditions",
    response_model=ConditionsResponse,
    summary="Monitor conditions: type, aggregation, thresholds, policy, permissions, links",
)
async def get_monitor_conditions(
    monitor_id: str,
    current_user: dict = Depends(get_current_user),
) -> ConditionsResponse:
    result = await conditions_mod.assemble_conditions(monitor_id)
    if result is None:
        raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")
    return result


@router.get(
    "/{monitor_id}/yaml",
    response_class=PlainTextResponse,
    summary="Monitor-as-code YAML export",
)
async def get_monitor_yaml(
    monitor_id: str,
    current_user: dict = Depends(get_current_user),
) -> PlainTextResponse:
    doc = await conditions_mod.assemble_yaml(monitor_id)
    if doc is None:
        raise HTTPException(status_code=404, detail=f"monitor not found: {monitor_id}")
    return PlainTextResponse(content=doc, media_type="text/yaml")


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
    current_user: dict = Depends(get_current_user),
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


async def _sync_deploys_to_history(monitor_id: str) -> None:
    """
    Best-effort: pull recent deploys for this monitor's service (the same source
    the insights panel uses) and idempotently record them as DEPLOY rows, so they
    appear inline on the history timeline. The deploy id is the dedup key, so
    re-syncing never duplicates. Never raises — the history tab must still render
    when Prometheus/Loki are unavailable (e.g. local dev).
    """
    try:
        m = await catalog_store.get_monitor(monitor_id)
        if not m or not m.service:
            return
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        changes = await assembler._build_recent_changes(m.service, now_ms)
        if not changes:
            return
        async with AsyncSessionLocal() as session:
            for rc in changes:
                await monitor_history_db.record(
                    session,
                    rule_id=monitor_id,
                    kind="DEPLOY",
                    summary=f"Deploy {rc.id} on {rc.service}",
                    actor=rc.by,
                    source="ci",
                    external_id=rc.id,
                    occurred_at=datetime.fromtimestamp(rc.at_ms / 1000, tz=timezone.utc),
                    details={"service": rc.service, "type": rc.type},
                )
            await session.commit()
    except Exception as exc:
        logger.debug("deploy→history sync failed for %s: %s", monitor_id, exc)


@router.get(
    "/{monitor_id}/history",
    response_model=MonitorHistoryResponse,
    summary="Unified monitor history timeline (config, state, ack, pagerduty, deploys)",
)
async def get_monitor_history(
    monitor_id: str,
    limit: int = Query(200, ge=1, le=1000, description="Max rows, newest first."),
    current_user: dict = Depends(get_current_user),
) -> MonitorHistoryResponse:
    """
    The monitor screen's History tab. Returns every recorded change for this
    monitor — config edits (created, threshold tuned, routing/escalation
    changed), mute/maintenance, state/ack/pagerduty events mirrored from its
    incidents, and recent deploys — newest first. Keyed by the monitor id
    (rule_id), not an incident id.

    Tenant scoping for incident-derived rows comes from the authenticated user.
    """
    tenant_id = current_user.get("tenant_id")
    await _sync_deploys_to_history(monitor_id)
    async with AsyncSessionLocal() as session:
        rows = await monitor_history_db.list_for_monitor(
            session, monitor_id, tenant_id=tenant_id, limit=limit,
        )
    items = [
        MonitorHistoryItem(
            id=str(r.history_id),
            rule_id=r.rule_id,
            kind=r.kind,
            summary=r.summary,
            actor=r.actor,
            source=r.source,
            occurred_at=r.occurred_at,
            details=r.details_json or {},
        )
        for r in rows
    ]
    return MonitorHistoryResponse(id=monitor_id, total=len(items), items=items)


@router.get(
    "/{monitor_id}/notifications",
    response_model=MonitorNotificationsResponse,
    summary="Routed channels, recipients, escalation + delivery log for a monitor",
)
async def get_monitor_notifications(
    monitor_id: str,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_tenant_db),
) -> MonitorNotificationsResponse:
    """
    The monitor screen's Notifications tab. Returns routed channels + recipients,
    the escalation policy, and the delivery log (delivered / deduplicated /
    suppressed / failed) aggregated across this monitor's incidents — keyed by the
    monitor id (rule_id), not an incident id. Recipients + delivery rows are
    populated from PagerDuty when enabled (see reconcile); the monitor's
    configured routing is shown as a fallback.
    """
    service_layer = IncidentService()
    return await service_layer.monitor_notifications(db, current_user.get("tenant_id"), monitor_id)
