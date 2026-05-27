"""Pydantic response models — the JSON contract the frontend consumes."""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


Status = Literal["firing", "degraded", "ok", "no_data", "muted"]


class Tags(BaseModel):
    service: str
    env: str
    region: str
    cluster: str | None = None
    team: str
    priority: str
    category: str


class Value(BaseModel):
    raw: float | None
    display: str


class ThresholdView(BaseModel):
    raw: float
    display: str
    comparator: str


class FiringInfo(BaseModel):
    since_ms: int | None = None
    duration_ms: int | None = None
    alert_count: int = 0


class Owner(BaseModel):
    name: str
    short: str
    avatar_url: str | None = None


class Range(BaseModel):
    from_ms: int
    to_ms: int
    step_ms: int


# ─── Charts ────────────────────────────────────────────────────────────────

class Series(BaseModel):
    name: str
    # points: [[ts_ms, value], ...] — tuples to save bytes
    points: list[tuple[int, float]]


class Forecast(BaseModel):
    model: str = "predict_linear"
    next_evaluations: int
    points: list[tuple[int, float]]


class ThresholdBand(BaseModel):
    value: float
    color: str = "rose"


class MainChart(BaseModel):
    range: Range
    series: list[Series]
    forecast: Forecast | None = None
    threshold_band: ThresholdBand | None = None


class Sparkline(BaseModel):
    range: Range
    points: list[tuple[int, float]]


class EvalHistory24h(BaseModel):
    bucket_seconds: int = 300
    # One char per bucket: O ok / W warn / F fire / N no_data / M muted
    cells: str


# ─── Definition / extras ───────────────────────────────────────────────────

class Definition(BaseModel):
    expr: str
    threshold: ThresholdView | None = None
    evaluated_every_ms: int
    last_evaluated_at_ms: int


class CorrelatedMonitor(BaseModel):
    id: str
    title: str
    status: Status
    display_value: str
    correlation: float | None = None


class RecentChange(BaseModel):
    id: str
    type: Literal["deploy", "config", "scaling"]
    by: str
    service: str
    at_ms: int


class SuggestedAction(BaseModel):
    label: str
    command: str | None = None


class AiSummary(BaseModel):
    model: str
    generated_at_ms: int
    likely_cause: str
    suggested_actions: list[SuggestedAction] = Field(default_factory=list)


# ─── Top-level responses ───────────────────────────────────────────────────

class MonitorListItem(BaseModel):
    id: str
    title: str
    tags: Tags
    status: Status
    value: Value
    threshold: ThresholdView | None = None
    firing: FiringInfo = Field(default_factory=FiringInfo)
    owner: Owner
    sparkline: Sparkline | None = None
    eval_history_24h: EvalHistory24h | None = None


class MonitorListSummary(BaseModel):
    firing: int = 0
    degraded: int = 0
    ok: int = 0
    no_data: int = 0
    muted: int = 0


class MonitorListResponse(BaseModel):
    total: int
    summary: MonitorListSummary
    monitors: list[MonitorListItem]


class MonitorDetailResponse(BaseModel):
    id: str
    title: str
    description: str
    tags: Tags
    status: Status
    owner: Owner
    firing: FiringInfo
    definition: Definition
    current: Value
    main_chart: MainChart
    eval_history_24h: EvalHistory24h
    correlated_monitors: list[CorrelatedMonitor] | None = None
    recent_changes: list[RecentChange] | None = None
    ai_summary: AiSummary | None = None


# ─── Facets (filter dropdown options with per-value counts) ────────────────

class FacetOption(BaseModel):
    """One selectable value inside a filter dropdown."""
    key: str        # canonical identifier — what gets sent back when selected
    label: str      # human-readable label shown in the UI
    count: int      # how many monitors currently match this value


class FacetsResponse(BaseModel):
    """
    Populates the filter dropdowns above the monitor grid. Each top-level key
    corresponds to one dropdown (Status / Priority / Service / Team / Env /
    Region / Category). Per-value counts let the UI show "(N)" badges so users
    know how many monitors will remain after selecting an option.
    """
    status:   list[FacetOption] = Field(default_factory=list)
    priority: list[FacetOption] = Field(default_factory=list)
    service:  list[FacetOption] = Field(default_factory=list)
    team:     list[FacetOption] = Field(default_factory=list)
    env:      list[FacetOption] = Field(default_factory=list)
    region:   list[FacetOption] = Field(default_factory=list)
    category: list[FacetOption] = Field(default_factory=list)
