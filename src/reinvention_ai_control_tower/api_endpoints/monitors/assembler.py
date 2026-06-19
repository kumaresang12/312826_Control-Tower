"""
Monitor object assembler.

Takes a `Monitor` from the catalog + the current time, fans out parallel
Prometheus queries, and shapes the results into the JSON contract that the
SRE dashboard consumes (see models.py).

Input sources:
  - Prometheus  (current value, sparkline/main chart, eval history, forecast,
                 time-series for Pearson correlation)
  - Catalog     (static metadata: owner, team, priority, related_monitor_ids)
  - Postgres    (deploys table → recent_changes)
  - LiteLLM     (likely-cause + suggested actions → ai_summary)
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
from datetime import datetime, timedelta, timezone
from typing import AsyncIterator, Iterable

import httpx

from reinvention_ai_control_tower.api_endpoints.monitors import prometheus_client as prom
from reinvention_ai_control_tower.api_endpoints.monitors import catalog_store
from reinvention_ai_control_tower.api_endpoints.monitors.catalog import (
    Monitor,
    Threshold,
)
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal
from reinvention_ai_control_tower.db_operations.monitors_db import maintenance_windows_db
from reinvention_ai_control_tower.api_endpoints.monitors.models import (
    AiSummary,
    CorrelatedMonitor,
    Definition,
    EvalHistory24h,
    FacetOption,
    FacetsResponse,
    FiringInfo,
    Forecast,
    MainChart,
    MonitorDetailResponse,
    MonitorListItem,
    MonitorListResponse,
    MonitorListSummary,
    Owner,
    Range,
    RecentChange,
    Series,
    Sparkline,
    SuggestedAction,
    Tags,
    ThresholdBand,
    ThresholdView,
    Value,
)
# deploys_db / AsyncSessionLocal no longer used here — recent_changes is now
# computed dynamically from Prometheus kube-state-metrics + Loki.

logger = logging.getLogger(__name__)

# Limit concurrent Prometheus round-trips during list assembly.
# 173 monitors × 3 calls = 519 connections without this; 20 × 3 = 60 with it.
# Prevents Redis "Too many connections" and Prometheus connection-storm.
_LIST_CONCURRENCY = asyncio.Semaphore(20)

EVAL_HISTORY_BUCKET_SECONDS = 300        # 5-min cells → 288 cells in 24h

CORRELATION_WINDOW_SECONDS = 60 * 60     # 1h of points for Pearson computation
CORRELATION_STEP_MS = 60_000             # 1-min cadence → 60 samples in 1h

LITELLM_API_BASE = os.getenv("LITELLM_API_BASE", "http://litellm:4000")
LITELLM_API_KEY = os.getenv("LITELLM_API_KEY")
LITELLM_MODEL = os.getenv(
    "MONITORS_AI_MODEL", "us.anthropic.claude-sonnet-4-5-20250929-v1:0"
)
AI_SUMMARY_TIMEOUT_SECONDS = float(os.getenv("MONITORS_AI_TIMEOUT", "12"))


def _visible_monitors(catalog: dict[str, Monitor]) -> list[Monitor]:
    """Return only monitors intended to appear on the dashboard."""
    return [monitor for monitor in catalog.values() if monitor.show_on_dashboard]


# ─── Helpers ──────────────────────────────────────────────────────────────

def _is_missing(value: float | None) -> bool:
    """True for None or NaN — both should render as 'no data' to the user."""
    return value is None or (isinstance(value, float) and math.isnan(value))


def _mute_state(
    m: Monitor,
    window_end: datetime | None = None,
    window_by: str | None = None,
    window_reason: str | None = None,
) -> tuple[bool, datetime | None, str | None, str | None]:
    """
    Resolve effective mute → (muted, until, by, reason). A monitor is muted if
    its manual `muted_until` is in the future, OR an active maintenance window
    covers now. Manual mute takes precedence when both apply.
    """
    now = datetime.now(timezone.utc)
    if m.muted_until is not None and m.muted_until > now:
        return True, m.muted_until, m.muted_by, m.mute_reason
    if window_end is not None and window_end > now:
        return True, window_end, window_by, window_reason or "maintenance window"
    return False, None, None, None


def _format_value(value: float | None, unit: str) -> str:
    if _is_missing(value):
        return "—"
    if unit == "rps":
        return f"{value:,.0f}rps"
    if unit == "ms":
        return f"{value:,.0f}ms"
    if unit == "percent":
        return f"{value:.1f}%"
    if unit == "ops":
        return f"{value:.1f}/s"
    if unit == "days":
        return f"{value:.0f}d"
    if unit == "bytes":
        return _humanize_bytes(value)
    return f"{value:g}"


def _humanize_bytes(n: float) -> str:
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if abs(n) < 1024.0:
            return f"{n:.1f}{unit}"
        n /= 1024.0
    return f"{n:.1f}PB"


def _threshold_breached(value: float | None, t: Threshold | None) -> bool:
    if value is None or t is None:
        return False
    cmp_map = {
        ">":  lambda a, b: a > b,
        ">=": lambda a, b: a >= b,
        "<":  lambda a, b: a < b,
        "<=": lambda a, b: a <= b,
        "==": lambda a, b: a == b,
        "!=": lambda a, b: a != b,
    }
    return cmp_map.get(t.comparator, lambda a, b: False)(value, t.value)


def _status_from_value(value: float | None, threshold: Threshold | None) -> str:
    if _is_missing(value):
        return "no_data"
    if _threshold_breached(value, threshold):
        return "firing"
    # Soft warn band: 80% of threshold for "greater than" rules.
    if threshold and threshold.comparator in (">", ">=") and value >= 0.8 * threshold.value:
        return "degraded"
    if threshold and threshold.comparator in ("<", "<=") and value <= 1.2 * threshold.value:
        return "degraded"
    return "ok"


def _cells_from_series(
    points: list[tuple[int, float]],
    bucket_seconds: int,
    end_ms: int,
    threshold: Threshold | None,
) -> str:
    """Discretize a 24h time series into one O/W/F/N character per bucket."""
    num_buckets = (24 * 60 * 60) // bucket_seconds
    bucket_state: list[str] = ["N"] * num_buckets
    start_ms = end_ms - num_buckets * bucket_seconds * 1000
    for ts_ms, val in points:
        if ts_ms < start_ms:
            continue
        idx = (ts_ms - start_ms) // (bucket_seconds * 1000)
        if 0 <= idx < num_buckets:
            state = _status_from_value(val, threshold)
            # Compress 5 statuses to 4 chars; treat muted same as no-data here.
            bucket_state[idx] = {
                "ok": "O",
                "degraded": "W",
                "firing": "F",
                "no_data": "N",
                "muted": "M",
            }[state]
    return "".join(bucket_state)


def _firing_info_from_cells(cells: str, bucket_seconds: int, now_ms: int) -> FiringInfo:
    """Estimate 'firing since' by walking the cells string from the right."""
    if not cells or cells[-1] != "F":
        return FiringInfo()
    duration = 0
    for ch in reversed(cells):
        if ch != "F":
            break
        duration += 1
    return FiringInfo(
        since_ms=now_ms - duration * bucket_seconds * 1000,
        duration_ms=duration * bucket_seconds * 1000,
        alert_count=duration,
    )


# ─── List view ────────────────────────────────────────────────────────────

async def assemble_list(dashboard_only: bool = False) -> MonitorListResponse:
    now_ms = int(time.time() * 1000)
    range_ms = 60 * 60 * 1000               # sparkline = last 1h
    history_ms = 24 * 60 * 60 * 1000        # eval history = last 24h
    catalog = await catalog_store.get_catalog()
    monitors = [
        m for m in catalog.values()
        if (m.show_on_dashboard or not dashboard_only)
    ]
    # One query for all monitors currently inside a maintenance window.
    async with AsyncSessionLocal() as session:
        active_windows = await maintenance_windows_db.active_map(session)
    results = await asyncio.gather(
        *[_assemble_list_item(m, now_ms, range_ms, history_ms, active_windows) for m in monitors],
        return_exceptions=True,
    )
    items = [r for r in results if not isinstance(r, Exception)]
    if len(items) < len(results):
        logger.warning(
            "assemble_list: %d of %d monitors failed assembly",
            len(results) - len(items), len(results),
        )
    summary = MonitorListSummary()
    for item in items:
        setattr(summary, item.status, getattr(summary, item.status) + 1)
    return MonitorListResponse(total=len(items), summary=summary, monitors=items)


async def _assemble_list_item(
    m: Monitor, now_ms: int, range_ms: int, history_ms: int,
    active_windows: dict | None = None,
) -> MonitorListItem:
    async with _LIST_CONCURRENCY:
        try:
            current_value, spark_points, history_points = await asyncio.gather(
                prom.scalar(m.expr),
                prom.first_series_points(
                    m.expr, now_ms - range_ms, now_ms, step_ms=60_000,
                ),
                prom.first_series_points(
                    m.expr, now_ms - history_ms, now_ms, step_ms=EVAL_HISTORY_BUCKET_SECONDS * 1000,
                ),
            )
        except Exception as exc:
            logger.warning("Prometheus unavailable for monitor %s: %s", m.id, exc)
            current_value, spark_points, history_points = None, [], []
    window_end = (active_windows or {}).get(m.id)
    muted, muted_until, _, _ = _mute_state(m, window_end)
    status_str = "muted" if muted else _status_from_value(current_value, m.threshold)
    cells = _cells_from_series(history_points, EVAL_HISTORY_BUCKET_SECONDS, now_ms, m.threshold)
    return MonitorListItem(
        id=m.id,
        title=m.title,
        muted_until=muted_until.isoformat() if muted else None,
        tags=Tags(
            service=m.service, env=m.env, region=m.region, cluster=m.cluster,
            team=m.team, priority=m.priority, category=m.category,
        ),
        status=status_str,                                                # type: ignore[arg-type]
        value=Value(raw=current_value, display=_format_value(current_value, m.unit)),
        threshold=(
            ThresholdView(raw=m.threshold.value, display=m.threshold.display, comparator=m.threshold.comparator)
            if m.threshold else None
        ),
        firing=_firing_info_from_cells(cells, EVAL_HISTORY_BUCKET_SECONDS, now_ms),
        owner=Owner(name=m.owner_name, short=m.owner_short),
        sparkline=Sparkline(
            range=Range(from_ms=now_ms - range_ms, to_ms=now_ms, step_ms=60_000),
            points=spark_points,
        ),
        eval_history_24h=EvalHistory24h(bucket_seconds=EVAL_HISTORY_BUCKET_SECONDS, cells=cells),
        show_on_dashboard=m.show_on_dashboard,
    )


# ─── Detail view ──────────────────────────────────────────────────────────

async def assemble_detail(monitor_id: str, range_seconds: int = 3600) -> MonitorDetailResponse | None:
    m = await catalog_store.get_monitor(monitor_id)
    if not m:
        return None
    async with AsyncSessionLocal() as session:
        win = await maintenance_windows_db.active_for_monitor(session, monitor_id)
    now_ms = int(time.time() * 1000)
    chart_step_ms = max(range_seconds * 1000 // 240, 15_000)   # ~240 points per chart
    main_start_ms = now_ms - range_seconds * 1000
    history_ms = 24 * 60 * 60 * 1000

    current_value, main_points, history_points = await asyncio.gather(
        prom.scalar(m.expr),
        prom.first_series_points(m.expr, main_start_ms, now_ms, step_ms=chart_step_ms),
        prom.first_series_points(
            m.expr, now_ms - history_ms, now_ms, step_ms=EVAL_HISTORY_BUCKET_SECONDS * 1000,
        ),
    )

    # Forecast — naive linear regression on the last 12 points.
    forecast = _linear_forecast(main_points, evaluations=8, step_ms=chart_step_ms)

    cells = _cells_from_series(history_points, EVAL_HISTORY_BUCKET_SECONDS, now_ms, m.threshold)
    muted, muted_until, muted_by, mute_reason = _mute_state(
        m,
        win.ends_at if win else None,
        win.created_by if win else None,
        win.reason if win else None,
    )
    status_str = "muted" if muted else _status_from_value(current_value, m.threshold)
    firing = _firing_info_from_cells(cells, EVAL_HISTORY_BUCKET_SECONDS, now_ms)

    return MonitorDetailResponse(
        id=m.id,
        title=m.title,
        description=m.description,
        tags=Tags(
            service=m.service, env=m.env, region=m.region, cluster=m.cluster,
            team=m.team, priority=m.priority, category=m.category,
        ),
        status=status_str,                                              # type: ignore[arg-type]
        owner=Owner(name=m.owner_name, short=m.owner_short),
        firing=firing,
        muted_until=muted_until.isoformat() if muted else None,
        muted_by=muted_by,
        mute_reason=mute_reason,
        definition=Definition(
            expr=m.expr,
            threshold=(
                ThresholdView(raw=m.threshold.value, display=m.threshold.display, comparator=m.threshold.comparator)
                if m.threshold else None
            ),
            evaluated_every_ms=m.evaluated_every_ms,
            last_evaluated_at_ms=now_ms,
        ),
        current=Value(raw=current_value, display=_format_value(current_value, m.unit)),
        main_chart=MainChart(
            range=Range(from_ms=main_start_ms, to_ms=now_ms, step_ms=chart_step_ms),
            series=[Series(name="actual", points=main_points)],
            forecast=forecast,
            threshold_band=(
                ThresholdBand(value=m.threshold.value)
                if m.threshold else None
            ),
        ),
        eval_history_24h=EvalHistory24h(bucket_seconds=EVAL_HISTORY_BUCKET_SECONDS, cells=cells),
        # Insights computed lazily — see assemble_insights below.
        correlated_monitors=None,
        recent_changes=None,
        ai_summary=None,
    )


def _linear_forecast(
    points: list[tuple[int, float]], *, evaluations: int, step_ms: int,
) -> Forecast | None:
    """Project the last 12 points forward by `evaluations` steps via OLS."""
    if len(points) < 4:
        return None
    tail = points[-12:]
    n = len(tail)
    xs = [p[0] for p in tail]
    ys = [p[1] for p in tail]
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    num = sum((xs[i] - mean_x) * (ys[i] - mean_y) for i in range(n))
    den = sum((xs[i] - mean_x) ** 2 for i in range(n)) or 1.0
    slope = num / den
    intercept = mean_y - slope * mean_x
    last_ts = xs[-1]
    forecast_points: list[tuple[int, float]] = []
    for i in range(1, evaluations + 1):
        ts = last_ts + i * step_ms
        forecast_points.append((ts, slope * ts + intercept))
    return Forecast(model="predict_linear", next_evaluations=evaluations, points=forecast_points)


# ─── Insights: correlated monitors + deploys + AI summary ─────────────────

async def assemble_insights(monitor_id: str) -> dict:
    """
    Insights bundle returned by `GET /v1/monitors/{id}/insights`.

    Fans out three independent calls in parallel:
      - correlated_monitors: pull a 1h time-series for the primary monitor
        and each related monitor, compute Pearson correlation between them
      - recent_changes: read the deploys table, filter to last 24h on this
        monitor's service
      - ai_summary: send monitor context + correlations + deploys to LiteLLM,
        ask for a likely-cause string and a list of suggested actions
    """
    catalog = await catalog_store.get_catalog()
    m = catalog.get(monitor_id)
    if not m:
        return {"correlated_monitors": [], "recent_changes": [], "ai_summary": None}

    now_ms = int(time.time() * 1000)
    window_start_ms = now_ms - CORRELATION_WINDOW_SECONDS * 1000

    primary_points = await prom.first_series_points(
        m.expr, window_start_ms, now_ms, step_ms=CORRELATION_STEP_MS,
    )

    correlated, recent_changes = await asyncio.gather(
        _build_correlated_monitors(m, catalog, primary_points, window_start_ms, now_ms),
        _build_recent_changes(m.service, now_ms),
    )

    ai_summary = await _build_ai_summary(m, correlated, recent_changes, now_ms)

    return {
        "correlated_monitors": correlated,
        "recent_changes": recent_changes,
        "ai_summary": ai_summary,
    }


async def stream_insights(monitor_id: str) -> AsyncIterator[str]:
    """
    SSE-format generator for `GET /v1/monitors/{id}/insights` (default).

    Emits one event per field as it becomes ready — so the frontend can paint
    correlated_monitors + recent_changes within ~150ms while ai_summary
    streams behind ~3s later. Final `done` event closes the stream.

    Event names match the JSON keys of `assemble_insights`:
      - correlated_monitors
      - recent_changes
      - ai_summary
      - error (only on monitor_id not found)
      - done

    Each event body is the JSON-serialized value of that field. The frontend
    appends to its monitor object as events arrive.
    """
    catalog = await catalog_store.get_catalog()
    m = catalog.get(monitor_id)
    if not m:
        yield _sse_event("error", {"message": f"monitor not found: {monitor_id}"})
        yield _sse_event("done", {})
        return

    now_ms = int(time.time() * 1000)
    window_start_ms = now_ms - CORRELATION_WINDOW_SECONDS * 1000

    # Primary time-series must come first — needed for Pearson, and likely
    # already in OS cache from the detail request seconds ago. Doesn't get
    # its own event because the detail endpoint already returned the chart.
    primary_points = await prom.first_series_points(
        m.expr, window_start_ms, now_ms, step_ms=CORRELATION_STEP_MS,
    )

    # Fire correlated + recent_changes in parallel — neither blocks the other.
    correlated_task = asyncio.create_task(
        _build_correlated_monitors(m, catalog, primary_points, window_start_ms, now_ms)
    )
    changes_task = asyncio.create_task(_build_recent_changes(m.service, now_ms))

    # Emit each one as soon as it finishes — whichever lands first goes first.
    pending = {correlated_task, changes_task}
    correlated: list[CorrelatedMonitor] = []
    recent_changes: list[RecentChange] = []
    while pending:
        done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            if task is correlated_task:
                correlated = task.result()
                yield _sse_event(
                    "correlated_monitors",
                    [c.model_dump() for c in correlated],
                )
            elif task is changes_task:
                recent_changes = task.result()
                yield _sse_event(
                    "recent_changes",
                    [rc.model_dump() for rc in recent_changes],
                )

    # ai_summary runs last because the LLM prompt includes correlated +
    # recent_changes as context. Slowest leg of the stream.
    ai_summary = await _build_ai_summary(m, correlated, recent_changes, now_ms)
    yield _sse_event(
        "ai_summary",
        ai_summary.model_dump() if ai_summary is not None else None,
    )
    yield _sse_event("done", {})


def _sse_event(event_name: str, payload) -> str:
    """Format one event in the SSE wire format: `event: <name>\\ndata: <json>\\n\\n`."""
    return f"event: {event_name}\ndata: {json.dumps(payload, default=str)}\n\n"


# ─── correlated_monitors ──────────────────────────────────────────────────

async def _build_correlated_monitors(
    m: Monitor,
    catalog: dict[str, Monitor],
    primary_points: list[tuple[int, float]],
    window_start_ms: int,
    now_ms: int,
) -> list[CorrelatedMonitor]:
    # Peer discovery is ALWAYS dynamic — candidates are the monitors sharing
    # this monitor's service tag, then ranked below by live Pearson
    # correlation. We deliberately do NOT consult a hand-curated
    # related_monitor_ids list: monitors created at runtime (POST /v1/monitors)
    # have no such list, so correlation must derive from tags + live data and
    # never be maintained by hand.
    peer_ids = [
        mid for mid, peer in catalog.items()
        if peer.service == m.service and mid != m.id
    ]
    if not peer_ids:
        return []

    results = await asyncio.gather(*[
        _build_correlation(related_id, catalog, primary_points, window_start_ms, now_ms)
        for related_id in peer_ids
    ])
    correlated = [c for c in results if c is not None]
    # Sort by |correlation| descending so the most relevant peer floats to the top.
    correlated.sort(
        key=lambda c: abs(c.correlation) if c.correlation is not None else -1,
        reverse=True,
    )
    return correlated


async def _build_correlation(
    related_id: str,
    catalog: dict[str, Monitor],
    primary_points: list[tuple[int, float]],
    window_start_ms: int,
    now_ms: int,
) -> CorrelatedMonitor | None:
    related = catalog.get(related_id)
    if not related:
        return None
    current_value, related_points = await asyncio.gather(
        prom.scalar(related.expr),
        prom.first_series_points(
            related.expr, window_start_ms, now_ms, step_ms=CORRELATION_STEP_MS,
        ),
    )
    correlation = _pearson(primary_points, related_points)
    return CorrelatedMonitor(
        id=related.id,
        title=related.title,
        status=_status_from_value(current_value, related.threshold),       # type: ignore[arg-type]
        display_value=_format_value(current_value, related.unit),
        correlation=correlation,
    )


def _pearson(
    a: list[tuple[int, float]],
    b: list[tuple[int, float]],
) -> float | None:
    """
    Pearson correlation between two time-series aligned on timestamp.

    Returns None when there are fewer than 4 overlapping samples or when
    either series has zero variance (constant series → undefined correlation).
    """
    if not a or not b:
        return None
    a_map = {ts: v for ts, v in a if not (isinstance(v, float) and math.isnan(v))}
    xs: list[float] = []
    ys: list[float] = []
    for ts, v in b:
        if isinstance(v, float) and math.isnan(v):
            continue
        if ts in a_map:
            xs.append(a_map[ts])
            ys.append(v)
    n = len(xs)
    if n < 4:
        return None
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    num = sum((xs[i] - mean_x) * (ys[i] - mean_y) for i in range(n))
    var_x = sum((xs[i] - mean_x) ** 2 for i in range(n))
    var_y = sum((ys[i] - mean_y) ** 2 for i in range(n))
    if var_x == 0 or var_y == 0:
        return None
    return round(num / math.sqrt(var_x * var_y), 3)


# ─── recent_changes (deploys table) ───────────────────────────────────────

async def _build_recent_changes(service: str, now_ms: int) -> list[RecentChange]:
    """
    Detect recent K8s deploys for this service dynamically from Prometheus
    kube-state-metrics — no pre-populated table required.

    Strategy (two sources, merged and de-duped):

    1. Prometheus kube_replicaset_created
       Each ReplicaSet creation == one Kubernetes rollout.
       kube_replicaset_labels carries the pod template image tag.
       Both series are already scraped by kube-state-metrics.

    2. Loki deployment log lines (fallback when kube metrics are absent,
       e.g. docker-compose local dev where there is no K8s).
       Query: {service="$svc"} |json |message=~"deploy|rollout|scaled"

    Returns up to 5 changes, newest first.
    Falls back to empty list on any error so insights always completes.
    """
    changes: list[RecentChange] = []
    window_s = 86_400          # look back 24h
    now_s = now_ms / 1000.0

    # ── Source 1: Prometheus kube_replicaset_created ──────────────────────
    try:
        # One instant-query value per ReplicaSet = epoch when RS was created.
        # The metric is a gauge whose value is the RS creation timestamp.
        rs_expr = (
            f'kube_replicaset_created'
            f'{{replicaset=~"{service}.*"}}'
        )
        rs_results = await prom.query(rs_expr)
        for result in rs_results:
            try:
                created_at_s = float(result["value"][1])
            except (KeyError, IndexError, ValueError):
                continue
            if created_at_s < now_s - window_s:
                continue
            rs_name: str = result["metric"].get("replicaset", "")
            # Extract version from replicaset name suffix or image label
            # kube_replicaset_labels may carry an image/version label
            version = result["metric"].get("version") or result["metric"].get("image", "")
            deployed_by = result["metric"].get("deployed_by", "ci")
            changes.append(RecentChange(
                id=rs_name,
                type="deploy",
                by=deployed_by,
                service=service,
                at_ms=int(created_at_s * 1000),
            ))

        # Sort newest-first, keep top 5
        changes.sort(key=lambda c: c.at_ms, reverse=True)
        changes = changes[:5]
    except Exception as exc:
        logger.debug("kube_replicaset_created query failed (will try Loki): %s", exc)

    # ── Source 2: Loki deploy log lines (fallback for local dev / no K8s) ──
    if not changes:
        try:
            loki_url = os.getenv("LOKI_URL", "http://loki:3100")
            deploy_logql = (
                f'{{service="{service}"}}'
                '|json'
                '|message=~"(?i)deploy|rollout|scaled|updated|released"'
            )
            params = {
                "query": deploy_logql,
                "start": str(int((now_s - window_s) * 1e9)),  # nanoseconds
                "end":   str(int(now_s * 1e9)),
                "limit": "5",
                "direction": "backward",
            }
            async with httpx.AsyncClient(timeout=5.0) as client:
                r = await client.get(
                    f"{loki_url}/loki/api/v1/query_range", params=params,
                )
            if r.status_code == 200:
                streams = r.json().get("data", {}).get("result", [])
                seen: set[str] = set()
                for stream in streams:
                    for ts_ns, line in stream.get("values", []):
                        at_ms = int(ts_ns) // 1_000_000
                        # de-dup by minute bucket
                        bucket = str(at_ms // 60_000)
                        if bucket in seen:
                            continue
                        seen.add(bucket)
                        changes.append(RecentChange(
                            id=f"log-{at_ms}",
                            type="deploy",
                            by="ci",
                            service=service,
                            at_ms=at_ms,
                        ))
        except Exception as exc:
            logger.debug("Loki deploy-log query failed: %s", exc)

    return changes[:5]


# ─── ai_summary (LiteLLM) ─────────────────────────────────────────────────

async def _build_ai_summary(
    m: Monitor,
    correlated: list[CorrelatedMonitor],
    recent_changes: list[RecentChange],
    now_ms: int,
) -> AiSummary | None:
    """
    Ask LiteLLM for likely cause + suggested actions. Falls back to a
    template-based summary when LiteLLM is unreachable or the response
    can't be parsed — the UI always gets something to render.
    """
    try:
        parsed = await _call_litellm_for_summary(m, correlated, recent_changes)
        if parsed is not None:
            return AiSummary(
                model=LITELLM_MODEL,
                generated_at_ms=now_ms,
                likely_cause=parsed["likely_cause"],
                suggested_actions=[
                    SuggestedAction(
                        label=a["label"],
                        command=a.get("command"),
                    )
                    for a in parsed.get("suggested_actions", [])
                ],
            )
    except Exception as exc:
        logger.warning("LiteLLM ai_summary failed for monitor=%s: %s", m.id, exc)
    return _fallback_ai_summary(m, correlated, recent_changes, now_ms)


def _build_ai_prompt(
    m: Monitor,
    correlated: list[CorrelatedMonitor],
    recent_changes: list[RecentChange],
) -> str:
    threshold_str = (
        f"{m.threshold.comparator} {m.threshold.display}"
        if m.threshold else "none (informational)"
    )
    corr_lines = [
        f"- {c.title} ({c.id}): status={c.status}, value={c.display_value}, "
        f"pearson_r={c.correlation if c.correlation is not None else 'n/a'}"
        for c in correlated[:5]
    ] or ["- (no correlated monitors configured)"]
    deploy_lines = [
        f"- {rc.type} {rc.id} by {rc.by} on {rc.service} "
        f"({(int(time.time() * 1000) - rc.at_ms) // 60_000}m ago)"
        for rc in recent_changes[:5]
    ] or ["- (no deploys in last 24h)"]

    return (
        f"You are an SRE assistant. Diagnose a firing monitor and propose actions.\n"
        f"\nMonitor:\n"
        f"- id: {m.id}\n"
        f"- title: {m.title}\n"
        f"- service: {m.service}\n"
        f"- threshold: {threshold_str}\n"
        f"- category: {m.category}\n"
        f"- promql: {m.expr}\n"
        f"\nCorrelated monitors (last 1h Pearson r):\n"
        + "\n".join(corr_lines)
        + f"\n\nRecent changes (last 24h on {m.service}):\n"
        + "\n".join(deploy_lines)
        + "\n\nReply with ONLY a JSON object — no prose, no markdown fences:\n"
        + '{"likely_cause": "<one or two sentences>",\n'
        + ' "suggested_actions": [\n'
        + '   {"label": "<short imperative>", "command": "<shell command or null>"}\n'
        + ' ]}\n'
        + "Keep likely_cause under 240 chars. Include 2–4 actions. "
        + "Set command to null when the action is a human decision."
    )


async def _call_litellm_for_summary(
    m: Monitor,
    correlated: list[CorrelatedMonitor],
    recent_changes: list[RecentChange],
) -> dict | None:
    prompt = _build_ai_prompt(m, correlated, recent_changes)
    headers = {"accept": "application/json", "Content-Type": "application/json"}
    if LITELLM_API_KEY:
        # LiteLLM accepts either header; Bearer is the standard OpenAI-compat form.
        headers["Authorization"] = f"Bearer {LITELLM_API_KEY}"
        headers["x-litellm-api-key"] = LITELLM_API_KEY
    body = {
        "model": LITELLM_MODEL,
        "messages": [
            {"role": "system", "content": "Reply with a single JSON object and nothing else."},
            {"role": "user", "content": prompt},
        ],
        "temperature": 0.2,
        "max_tokens": 400,
    }
    async with httpx.AsyncClient(timeout=AI_SUMMARY_TIMEOUT_SECONDS) as client:
        r = await client.post(
            f"{LITELLM_API_BASE}/v1/chat/completions",
            headers=headers, json=body,
        )
        r.raise_for_status()
        data = r.json()
    content = data["choices"][0]["message"]["content"]
    return _extract_json(content)


def _extract_json(text: str) -> dict | None:
    """Strip code fences / leading prose and parse the first JSON object."""
    if not text:
        return None
    text = text.strip()
    if text.startswith("```"):
        # ```json\n{...}\n```  or  ```\n{...}\n```
        text = text.strip("`")
        if text.lstrip().lower().startswith("json"):
            text = text.split("\n", 1)[1] if "\n" in text else text[4:]
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end <= start:
        return None
    try:
        parsed = json.loads(text[start : end + 1])
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict) or "likely_cause" not in parsed:
        return None
    return parsed


def _fallback_ai_summary(
    m: Monitor,
    correlated: list[CorrelatedMonitor],
    recent_changes: list[RecentChange],
    now_ms: int,
) -> AiSummary:
    """Template-based summary used when LiteLLM is unreachable."""
    firing_peers = [c for c in correlated if c.status == "firing"]
    latest_deploy = recent_changes[0] if recent_changes else None

    if latest_deploy:
        mins_ago = (now_ms - latest_deploy.at_ms) // 60_000
        cause = (
            f"{m.service} {latest_deploy.type} {latest_deploy.id} by "
            f"{latest_deploy.by} {mins_ago}m ago precedes this breach"
        )
    elif firing_peers:
        cause = (
            f"{len(firing_peers)} correlated monitor"
            f"{'s' if len(firing_peers) != 1 else ''} firing on {m.service} "
            f"(strongest: {firing_peers[0].title})"
        )
    else:
        cause = f"{m.title} crossed its threshold; no peers firing and no recent deploys."

    actions: list[SuggestedAction] = []
    if latest_deploy:
        actions.append(SuggestedAction(
            label=f"Roll back {latest_deploy.type} {latest_deploy.id}",
            command=f"gh workflow run rollback --ref {latest_deploy.id}^",
        ))
    actions.append(SuggestedAction(
        label=f"Silence alerts for 30m on {m.service}",
        command=f"amtool silence add service={m.service} duration=30m",
    ))
    actions.append(SuggestedAction(label="Page secondary on-call"))

    return AiSummary(
        model="fallback",
        generated_at_ms=now_ms,
        likely_cause=cause,
        suggested_actions=actions,
    )


# ─── Facets (filter dropdown options + counts) ────────────────────────────

# Stable display order for the status facet — matches the order users see in
# the UI summary row (firing first, then degraded, ok, no_data, muted).
_STATUS_ORDER = ["firing", "degraded", "ok", "no_data", "muted"]


async def assemble_facets() -> FacetsResponse:
    """
    Build the filter dropdown options for the monitor grid.

    Six of the seven facets (service, team, env, region, priority, category)
    come straight from the catalog — they're metadata you set per Monitor,
    so the counts are trivially derived by walking MONITORS.values().

    The seventh — status — is dynamic. It depends on live Prometheus values
    (a monitor's status flips between firing/ok/degraded/no_data as metrics
    move), so we re-use the assembled list to count correctly.
    """
    # ── Static facets — O(n) walk over the catalog ──
    catalog = await catalog_store.get_catalog()
    visible_monitors = _visible_monitors(catalog)
    static_facets: dict[str, list[FacetOption]] = {}
    for attr in ("service", "team", "env", "region", "priority", "category"):
        counts: dict[str, int] = {}
        for m in visible_monitors:
            value = getattr(m, attr)
            counts[value] = counts.get(value, 0) + 1
        # Sorted alphabetically so the dropdown order is stable across requests.
        static_facets[attr] = [
            FacetOption(key=k, label=k, count=c)
            for k, c in sorted(counts.items())
        ]

    # ── Status facet — requires live data, so re-use the list assembly ──
    # This adds the cost of one full assemble_list() to /facets. If facets
    # ever gets polled aggressively, wrap this in a 30 s Redis cache (per the
    # design doc §6.3) — the static facets are cheap, the status one isn't.
    list_response = await assemble_list()
    status_counts: dict[str, int] = {s: 0 for s in _STATUS_ORDER}
    for item in list_response.monitors:
        status_counts[item.status] = status_counts.get(item.status, 0) + 1

    status_facets = [
        FacetOption(
            key=s,
            label=s.replace("_", " ").title(),   # "no_data" → "No Data"
            count=status_counts[s],
        )
        for s in _STATUS_ORDER
        if status_counts[s] > 0       # hide statuses with zero monitors
    ]

    return FacetsResponse(
        status=status_facets,
        **static_facets,
    )


# ─── Iteration utility for the routes layer ───────────────────────────────

async def all_monitor_ids() -> Iterable[str]:
    catalog = await catalog_store.get_catalog()
    return [monitor.id for monitor in _visible_monitors(catalog)]
