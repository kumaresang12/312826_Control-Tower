"""
Monitor object assembler.

Takes a `Monitor` from the catalog + the current time, fans out parallel
Prometheus queries, and shapes the results into the JSON contract that the
SRE dashboard consumes (see models.py).

Three input sources today:
  - Prometheus  (current value, sparkline/main chart, eval history, forecast)
  - Catalog     (static metadata: owner, team, priority, ...)
  - Stubs       (recent_changes + ai_summary — to be replaced when the
                 deploys table and LiteLLM integration land)
"""
from __future__ import annotations

import asyncio
import logging
import math
import time
from typing import Iterable

from reinvention_ai_control_tower.api_endpoints.monitors import prometheus_client as prom
from reinvention_ai_control_tower.api_endpoints.monitors.catalog import (
    MONITORS,
    Monitor,
    Threshold,
)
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

logger = logging.getLogger(__name__)

EVAL_HISTORY_BUCKET_SECONDS = 300        # 5-min cells → 288 cells in 24h


# ─── Helpers ──────────────────────────────────────────────────────────────

def _is_missing(value: float | None) -> bool:
    """True for None or NaN — both should render as 'no data' to the user."""
    return value is None or (isinstance(value, float) and math.isnan(value))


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

async def assemble_list() -> MonitorListResponse:
    now_ms = int(time.time() * 1000)
    range_ms = 60 * 60 * 1000               # sparkline = last 1h
    history_ms = 24 * 60 * 60 * 1000        # eval history = last 24h
    items = await asyncio.gather(
        *[_assemble_list_item(m, now_ms, range_ms, history_ms) for m in MONITORS.values()]
    )
    summary = MonitorListSummary()
    for item in items:
        setattr(summary, item.status, getattr(summary, item.status) + 1)
    return MonitorListResponse(total=len(items), summary=summary, monitors=items)


async def _assemble_list_item(
    m: Monitor, now_ms: int, range_ms: int, history_ms: int,
) -> MonitorListItem:
    current_value, spark_points, history_points = await asyncio.gather(
        prom.scalar(m.expr),
        prom.first_series_points(
            m.expr, now_ms - range_ms, now_ms, step_ms=60_000,
        ),
        prom.first_series_points(
            m.expr, now_ms - history_ms, now_ms, step_ms=EVAL_HISTORY_BUCKET_SECONDS * 1000,
        ),
    )
    status_str = _status_from_value(current_value, m.threshold)
    cells = _cells_from_series(history_points, EVAL_HISTORY_BUCKET_SECONDS, now_ms, m.threshold)
    return MonitorListItem(
        id=m.id,
        title=m.title,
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
    )


# ─── Detail view ──────────────────────────────────────────────────────────

async def assemble_detail(monitor_id: str, range_seconds: int = 3600) -> MonitorDetailResponse | None:
    m = MONITORS.get(monitor_id)
    if not m:
        return None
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
    status_str = _status_from_value(current_value, m.threshold)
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
    Insights bundle (correlations + recent_changes + ai_summary).

    Today: correlated_monitors are sourced from `related_monitor_ids` in the
    catalog (each one is queried for its current value + status). Recent
    changes and AI summary are stubbed — wire them up when the deploys
    table and LiteLLM prompt are ready.
    """
    m = MONITORS.get(monitor_id)
    if not m:
        return {"correlated_monitors": [], "recent_changes": [], "ai_summary": None}

    correlated = await asyncio.gather(*[
        _build_correlation(related_id) for related_id in m.related_monitor_ids
    ])
    correlated = [c for c in correlated if c is not None]

    now_ms = int(time.time() * 1000)
    recent_changes = [
        RecentChange(id="a4bb", type="deploy", by="mira",
                     service=m.service, at_ms=now_ms - 7 * 60 * 1000),
        RecentChange(id="b769", type="config", by="ci-bot",
                     service=m.service, at_ms=now_ms - 51 * 60 * 1000),
    ]

    ai_summary = AiSummary(
        model="stub",
        generated_at_ms=now_ms,
        likely_cause=(
            f"{m.service} deploy a4bb 7m ago preceded the breach by ~12m. "
            f"Correlated monitors {sum(1 for c in correlated if c.status == 'firing')} "
            "firing on the same service."
        ),
        suggested_actions=[
            SuggestedAction(label="Roll back deploy a4bb",
                            command="gh workflow run rollback --ref a4bb^"),
            SuggestedAction(label=f"Mute downstream alerts for 30m on {m.service}",
                            command=f"amtool silence add service={m.service} duration=30m"),
            SuggestedAction(label="Page secondary on-call"),
        ],
    )
    return {
        "correlated_monitors": correlated,
        "recent_changes": recent_changes,
        "ai_summary": ai_summary,
    }


async def _build_correlation(related_id: str) -> CorrelatedMonitor | None:
    related = MONITORS.get(related_id)
    if not related:
        return None
    value = await prom.scalar(related.expr)
    return CorrelatedMonitor(
        id=related.id,
        title=related.title,
        status=_status_from_value(value, related.threshold),               # type: ignore[arg-type]
        display_value=_format_value(value, related.unit),
        correlation=None,        # Pearson computation lands when we have time-series correlation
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
    static_facets: dict[str, list[FacetOption]] = {}
    for attr in ("service", "team", "env", "region", "priority", "category"):
        counts: dict[str, int] = {}
        for m in MONITORS.values():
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

def all_monitor_ids() -> Iterable[str]:
    return MONITORS.keys()
