"""Pydantic response models — the JSON contract the frontend consumes."""
from __future__ import annotations

from datetime import datetime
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
    show_on_dashboard: bool = True
    muted_until: str | None = None      # ISO-8601 while muted; null when active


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
    muted_until: str | None = None      # ISO-8601 while muted; null when active
    muted_by: str | None = None
    mute_reason: str | None = None      # manual reason or "maintenance window"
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


# ─── Write contract (create / update a monitor) ──────────────────────────

Comparator = Literal[">", "<", ">=", "<=", "=="]


class MonitorUpsertRequest(BaseModel):
    """
    Body for POST /v1/monitors (create) and PUT /v1/monitors/{id} (update).

    `expr` is validated against Prometheus before the row is persisted (see
    routes), so a broken query is rejected at write time rather than failing
    on every dashboard load. `threshold_value` + `threshold_comparator` are
    optional — omit both for an informational monitor.
    """
    id: str = Field(..., min_length=1, max_length=128, description="Stable rule_id / dict key")
    title: str
    expr: str = Field(..., min_length=1, description="PromQL — a single instant/range value")
    description: str = ""
    unit: str = "short"
    priority: str = "P3"
    category: str = "Infra"
    service: str = ""
    env: str = "prod"
    region: str = ""
    cluster: str | None = None
    team: str = ""
    owner_name: str = ""
    owner_short: str = ""
    owner_user_id: str | None = None
    runbook_url: str | None = None
    threshold_value: float | None = None
    threshold_comparator: Comparator | None = None
    evaluated_every_ms: int = Field(60_000, ge=1_000)
    show_on_dashboard: bool = True
    # Notification routing + escalation policy. Optional; when changed via PUT a
    # CONFIG row is recorded on the monitor history timeline with before→after.
    notification_channels: list[str] | None = Field(
        None, description='e.g. ["PagerDuty · AI Platform", "Slack #alerts-mlops"]'
    )
    escalation_policy: dict | None = Field(
        None, description='e.g. {"summary": "oncall → secondary → manager (5m steps)"}'
    )
    # NOTE: no related_monitor_ids field — correlated monitors are discovered
    # dynamically at read time (shared service tag, ranked by live Pearson
    # correlation), never set by hand. See assembler._build_correlated_monitors.


class MonitorWriteResult(BaseModel):
    """Returned by the create/update/delete endpoints."""
    id: str
    action: Literal["created", "updated", "deleted"]


# ─── History tab (GET /v1/monitors/{id}/history) ─────────────────────────

HistoryKind = Literal[
    "CREATE", "CONFIG", "STATE", "ACK", "PAGERDUTY", "DEPLOY", "MUTE", "MAINTENANCE",
]


class MonitorHistoryItem(BaseModel):
    """One row in the monitor's unified history timeline."""
    id: str
    rule_id: str
    kind: HistoryKind
    summary: str
    actor: str | None = None
    source: str
    occurred_at: datetime
    details: dict = Field(default_factory=dict)


class MonitorHistoryResponse(BaseModel):
    """Monitor history timeline, newest first."""
    id: str                              # the monitor id (rule_id)
    total: int
    items: list[MonitorHistoryItem] = Field(default_factory=list)


# ─── Notifications tab (GET /v1/monitors/{id}/notifications) ──────────────

class MonitorNotificationChannel(BaseModel):
    """A routed channel + its recipients for the monitor's Notifications tab."""
    channel_type: str                    # pagerduty / slack / email / teams
    channel_target: str                  # "#sre-alerts", team name, address…
    provider_name: str | None = None     # "PagerDuty", "Slack", …
    recipient_count: int = 0
    recipients: list[str] = Field(default_factory=list)
    configured: bool = False             # True = from monitor routing config (no delivery seen yet)


class MonitorNotificationDelivery(BaseModel):
    """One row of the delivery log (delivered / deduplicated / suppressed / failed)."""
    channel_type: str
    channel_target: str
    delivery_status: str
    delivery_message: str | None = None
    occurred_at: datetime
    details: dict = Field(default_factory=dict)


class MonitorNotificationsResponse(BaseModel):
    """
    Monitor Notifications tab: routed channels & recipients, escalation policy,
    and the delivery log aggregated across the monitor's incidents. Keyed by the
    monitor id (rule_id).
    """
    id: str
    channels: list[MonitorNotificationChannel] = Field(default_factory=list)
    deliveries: list[MonitorNotificationDelivery] = Field(default_factory=list)
    escalation: dict | None = None
    message_preview: str | None = None


class MuteRequest(BaseModel):
    """Body for POST /v1/monitors/{id}/mute."""
    duration_minutes: int = Field(..., ge=1, le=60 * 24 * 30, description="Mute window from now")
    reason: str | None = None
    actor: str | None = None        # who muted it (user id / handle)


class MuteResponse(BaseModel):
    id: str
    muted: bool
    muted_until: str | None = None  # ISO-8601 when muted; null after unmute
    muted_by: str | None = None
    reason: str | None = None


# ─── Maintenance windows (scheduled auto-mute) ───────────────────────────

class MaintenanceWindowRequest(BaseModel):
    """Body for POST /v1/monitors/{id}/maintenance."""
    starts_at: datetime
    ends_at: datetime
    reason: str | None = None
    actor: str | None = None        # who scheduled it


class MaintenanceWindowView(BaseModel):
    id: int
    rule_id: str
    starts_at: str
    ends_at: str
    reason: str | None = None
    created_by: str | None = None
    active: bool                    # is now inside the window?


class MaintenanceWindowList(BaseModel):
    windows: list[MaintenanceWindowView]


# ─── Conditions tab (GET /v1/monitors/{id}/conditions) ───────────────────

class ConditionView(BaseModel):
    op: str | None = None          # ">", "<", "!=", ...
    warning: float | None = None
    critical: float | None = None
    unit: str
    recovery: float | None = None
    no_data: str = "ignore"


class FlappingView(BaseModel):
    required_evals: int = 3
    window_ms: int = 300_000


class PermissionsView(BaseModel):
    edit_team: str | None = None
    edit_scope: str | None = None
    mute_team: str | None = None
    mute_scope: str | None = None
    display: str                    # "Edit · Core team · Mute · on-call only"


class DeepLinks(BaseModel):
    investigate_metric: str         # Prometheus expression-browser deep-link
    search_logs: str                # Loki query_range URL (filtered to service)


class ConditionsResponse(BaseModel):
    id: str
    title: str
    monitor_type: str
    aggregation: str
    evaluation_window_ms: int
    condition: ConditionView
    recovery_threshold: float | None = None
    no_data_policy: str
    flapping: FlappingView
    permissions: PermissionsView
    tags: list[str]
    runbook_url: str | None = None
    links: DeepLinks
