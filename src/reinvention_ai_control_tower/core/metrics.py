"""Metrics Collector - Collect and expose metrics."""

from __future__ import annotations

import time
from collections import defaultdict, deque
from typing import Any, Dict, Optional, cast

import structlog
from prometheus_client import Counter, Gauge, Histogram

from reinvention_ai_control_tower.models.types import Metric, MetricType

logger = structlog.get_logger(__name__)


def _to_int_or_none(value: Any) -> Optional[int]:
    if value is None:
        return None
    try:
        return int(value)
    except Exception:
        return None


class MetricsCollector:
    """Collector for AI operations metrics."""

    # Entries in the activity trackers older than this are evicted on the next
    # periodic sweep, guarding against unbounded growth when terminal events
    # are dropped or reordered.
    _ACTIVITY_TTL_S: int = 3600
    # Run the sweep once every N record_event_kpis calls to amortise cost.
    _ACTIVITY_EXPIRE_EVERY_N: int = 200

    def __init__(self, namespace: str = "reinvention_ai") -> None:
        self.namespace = namespace
        self._metrics: dict[str, Metric] = {}

        # Prometheus metrics
        self._counters: dict[str, Counter] = {}
        self._gauges: dict[str, Gauge] = {}
        self._histograms: dict[str, Histogram] = {}

        # Initialize default metrics
        self._init_default_metrics()

        # Initialize tools-domain metrics
        self._init_tools_metrics()

        # In-process tracking for computed rates/latencies (tools domain)
        self._t_invoked: dict = defaultdict(int)
        self._t_success: dict = defaultdict(int)
        self._t_failure: dict = defaultdict(int)
        self._t_latency_sum: dict = defaultdict(int)
        self._t_latency_count: dict = defaultdict(int)
        self._t_latency_window: dict = defaultdict(lambda: deque(maxlen=500))
        # DISABLED — backing tools.export.* events not produced.
        # self._t_export_requested: dict = defaultdict(int)
        # self._t_export_completed: dict = defaultdict(int)
        # self._t_export_denied: dict = defaultdict(int)

        # In-memory activity trackers for real-time gauges (hub / canvas).
        # Stored as id→insertion_timestamp so stale entries can be expired.
        self._active_runs: dict[str, float] = {}
        # DISABLED — canvas.collaboration.* / canvas.hitl.* events not produced.
        # self._active_collab_sessions: dict[str, float] = {}
        # self._pending_hitl: dict[str, float] = {}
        self._archived_projects: dict[str, float] = {}
        self._assigned_tasks: dict[str, float] = {}
        self._kpi_call_count: int = 0

    def _init_default_metrics(self) -> None:
        """Initialize default metrics."""
        # Request metrics
        self.create_counter(
            "requests_total",
            "Total number of requests",
            ["product", "operation", "status"],
        )

        # Latency metrics
        self.create_histogram(
            "request_duration_seconds",
            "Request duration in seconds",
            ["product", "operation"],
        )

        # Active connections
        self.create_gauge(
            "active_connections",
            "Number of active connections",
            ["product"],
        )

        # Token usage
        self.create_counter(
            "tokens_total",
            "Total tokens processed",
            ["product", "model", "type"],
        )

        # Errors
        self.create_counter(
            "errors_total",
            "Total errors",
            ["product", "error_type"],
        )
        
        # Events processed
        self.create_counter(
            "events_processed_total",
            "Total events processed by type",
            ["type", "status"]
        )

        # Unified event intake and classification metrics.
        self.create_counter(
            "module_events_total",
            "Total ingested events grouped by module/event/status/severity",
            ["module", "event_type", "status", "severity", "region"],
        )
        self.create_counter(
            "module_errors_total",
            "Total error events by module/event/error_code",
            ["module", "event_type", "error_code"],
        )
        self.create_histogram(
            "module_latency_ms",
            "Latency observed from ingested events in milliseconds",
            ["module", "event_type"],
            buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000),
        )

        # Kafka consumer health — end-to-end lag from producer event_time to
        # consumer processing time. One metric per module so each consumer
        # pod gets its own dedicated histogram (no shared labels).
        # Recorded per message after Kafka offset commit.
        _LAG_BUCKETS = (10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 300000)
        for _module in ("hub", "canvas", "tools", "connectors", "memory", "marketplace", "controltower"):
            self.create_histogram(
                f"{_module}_event_end_to_end_lag_ms",
                f"End-to-end lag from event.event_time to consumer processing for {_module} (ms)",
                buckets=_LAG_BUCKETS,
            )
        # DISABLED — offset-based lag gauges and broker-timestamp histogram.
        # Re-enable alongside the lag-poll loop and broker-timestamp block in
        # consumer.py if you need them.
        # self.create_gauge(
        #     "kafka_consumer_lag",
        #     "Kafka consumer lag (high watermark - committed offset) per topic-partition",
        #     ["topic", "partition"],
        # )
        # self.create_gauge(
        #     "kafka_consumer_lag_total",
        #     "Kafka consumer lag summed across partitions, per topic",
        #     ["topic"],
        # )
        # self.create_histogram(
        #     "kafka_message_age_ms",
        #     "Time between Kafka message timestamp and consumer processing it (ms)",
        #     ["topic"],
        #     buckets=(10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 300000),
        # )

        # Platform-wide KPI metrics.
        self.create_counter(
            "platform_event_region_total",
            "Event volume per region",
            ["region"],
        )
        self.create_counter(
            "platform_correlation_keys_total",
            "Correlation key coverage from ingested events",
            ["coverage"],
        )
        self.create_counter(
            "platform_token_count_total",
            "Token count extracted from ingested events",
            ["module"],
        )
        self.create_counter(
            "platform_byte_count_total",
            "Byte count extracted from ingested events",
            ["module"],
        )

        # Hub KPIs.
        self.create_counter(
            "hub_runs_total",
            "Hub run events grouped by terminal status",
            ["status"],
        )
        self.create_counter(
            "hub_steps_total",
            "Hub step events grouped by status",
            ["status"],
        )
        self.create_histogram(
            "hub_run_latency_ms",
            "Hub run latency in milliseconds",
            buckets=(10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000),
        )
        self.create_histogram(
            "hub_step_latency_ms",
            "Hub step latency in milliseconds",
            buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000),
        )
        self.create_counter(
            "hub_policy_denials_total",
            "Hub policy denials count",
        )
        self.create_counter(
            "hub_budget_exceeded_total",
            "Hub budget exceeded event count",
        )
        self.create_gauge(
            "hub_active_runs",
            "Approximate active Hub runs observed by this consumer instance",
        )

        # Connectors KPIs.
        self.create_counter(
            "connectors_calls_total",
            "Connector calls grouped by status",
            ["status"],
        )
        self.create_histogram(
            "connectors_latency_ms",
            "Connector call latency in milliseconds",
            buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000),
        )
        self.create_counter("connectors_residency_denied_total", "Connector residency denials")
        self.create_counter("connectors_response_filtered_total", "Connector response filtered count")
        self.create_counter("connectors_rate_limited_total", "Connector rate limited count")

        # Memory KPIs.
        self.create_counter(
            "memory_search_total",
            "Memory search events grouped by status",
            ["status"],
        )
        self.create_histogram(
            "memory_search_latency_ms",
            "Memory search latency in milliseconds",
            buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000),
        )
        self.create_counter(
            "memory_cache_total",
            "Memory cache hit/miss counts",
            ["result"],
        )
        self.create_counter("memory_model_switch_total", "Memory model version switch count")
        self.create_counter("memory_index_switch_total", "Memory index version switch count")
        self.create_counter("memory_access_denied_total", "Memory access denied count")

        # Canvas KPIs.
        # NOTE: The following canvas metrics are disabled because the corresponding
        # events (canvas.document.*, canvas.export.*, canvas.hitl.*, canvas.collaboration.*)
        # are not currently produced. Re-enable when those event types start flowing.
        # self.create_counter("canvas_document_created_total", "Canvas documents created")
        # self.create_counter("canvas_document_updated_total", "Canvas documents updated")
        # self.create_counter("canvas_export_requested_total", "Canvas export requests")
        # self.create_counter("canvas_hitl_requested_total", "Canvas HITL approvals requested")
        # self.create_counter("canvas_hitl_completed_total", "Canvas HITL approvals completed")
        # self.create_gauge(
        #     "canvas_collaboration_sessions_active",
        #     "Approximate active collaboration sessions observed by this consumer instance",
        # )
        # self.create_gauge(
        #     "canvas_hitl_pending_active",
        #     "Approximate pending HITL approvals observed by this consumer instance",
        # )

        # Canvas project lifecycle KPIs.
        self.create_counter(
            "canvas_project_archived_total",
            "Canvas projects archived",
            ["tenant_id", "region", "project_id", "actor_name"],
        )
        self.create_counter(
            "canvas_project_restored_total",
            "Canvas projects restored",
            ["tenant_id", "region", "project_id", "actor_name"],
        )
        self.create_counter(
            "canvas_project_details_updated_total",
            "Canvas project details updates",
            ["tenant_id", "region", "project_id", "actor_name"],
        )

        # Canvas membership KPIs.
        self.create_counter(
            "canvas_project_member_added_total",
            "Canvas project members added",
            ["tenant_id", "region", "project_id", "added_user_name"],
        )
        self.create_counter(
            "canvas_project_member_removed_total",
            "Canvas project members removed",
            ["tenant_id", "region", "project_id", "removed_user_name"],
        )

        # Canvas task assignment KPIs.
        self.create_counter(
            "canvas_task_assigned_total",
            "Canvas worklist task assignments",
            ["tenant_id", "region", "project_id", "task_type", "assigned_user_id"],
        )
        self.create_counter(
            "canvas_task_unassigned_total",
            "Canvas worklist task unassignments",
            ["tenant_id", "region", "project_id", "task_type", "unassigned_user_id"],
        )
        self.create_gauge(
            "canvas_projects_archived_active",
            "Approximate archived Canvas projects observed by this consumer instance",
        )
        self.create_gauge(
            "canvas_tasks_assigned_active",
            "Approximate active Canvas task assignments observed by this consumer instance",
        )

        # Marketplace KPIs.
        self.create_counter("marketplace_asset_installed_total", "Marketplace asset installs")
        self.create_counter("marketplace_asset_rollback_total", "Marketplace rollbacks")
        self.create_counter("marketplace_asset_approved_total", "Marketplace asset approvals")
        self.create_counter("marketplace_asset_deprecated_total", "Marketplace asset deprecations")

        # Control Tower and anomaly KPIs.
        self.create_counter(
            "controltower_admin_actions_total",
            "Control Tower admin actions by terminal status",
            ["status"],
        )
        self.create_counter(
            "controltower_evidence_exports_total",
            "Evidence export events by status",
            ["status"],
        )
        self.create_counter(
            "controltower_anomalies_total",
            "Detected anomalies by severity",
            ["severity"],
        )
        self.create_histogram(
            "controltower_anomaly_detection_latency_seconds",
            "Latency from event to anomaly detection in seconds (if provided)",
            buckets=(0.5, 1, 2, 5, 10, 30, 60, 120, 300),
        )

    def create_counter(
        self,
        name: str,
        description: str,
        labels: list[str] | None = None,
    ) -> Counter:
        """Create a counter metric."""
        full_name = f"{self.namespace}_{name}"
        from prometheus_client import REGISTRY
        if full_name in REGISTRY._names_to_collectors:
            counter = cast(Counter, REGISTRY._names_to_collectors[full_name])
        else:
            counter = Counter(full_name, description, labels or [])
        self._counters[name] = counter
        return counter

    def create_gauge(
        self,
        name: str,
        description: str,
        labels: list[str] | None = None,
    ) -> Gauge:
        """Create a gauge metric."""
        full_name = f"{self.namespace}_{name}"
        from prometheus_client import REGISTRY
        if full_name in REGISTRY._names_to_collectors:
            gauge = cast(Gauge, REGISTRY._names_to_collectors[full_name])
        else:
            gauge = Gauge(full_name, description, labels or [])
        self._gauges[name] = gauge
        return gauge

    def create_histogram(
        self,
        name: str,
        description: str,
        labels: list[str] | None = None,
        buckets: tuple[float, ...] | None = None,
    ) -> Histogram:
        """Create a histogram metric."""
        full_name = f"{self.namespace}_{name}"
        from prometheus_client import REGISTRY
        if full_name in REGISTRY._names_to_collectors:
            histogram = cast(Histogram, REGISTRY._names_to_collectors[full_name])
        else:
            histogram = Histogram(
                full_name,
                description,
                labels or [],
                buckets=buckets or Histogram.DEFAULT_BUCKETS,
            )
        self._histograms[name] = histogram
        return histogram


    def increment(self, name: str, value: float = 1, labels: dict[str, str] | None = None) -> None:
        """Increment a counter."""
        counter = self._counters.get(name)
        if counter:
            if labels:
                counter.labels(**labels).inc(value)
            else:
                counter.inc(value)

    def set_gauge(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        """Set a gauge value."""
        gauge = self._gauges.get(name)
        if gauge:
            if labels:
                gauge.labels(**labels).set(value)
            else:
                gauge.set(value)

    def observe(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        """Observe a histogram value."""
        histogram = self._histograms.get(name)
        if histogram:
            if labels:
                histogram.labels(**labels).observe(value)
            else:
                histogram.observe(value)

    def record_request(
        self,
        product: str,
        operation: str,
        status: str,
        duration: float,
    ) -> None:
        """Record a request metric."""
        self.increment(
            "requests_total",
            labels={"product": product, "operation": operation, "status": status},
        )
        self.observe(
            "request_duration_seconds",
            duration,
            labels={"product": product, "operation": operation},
        )

    def record_tokens(
        self,
        product: str,
        model: str,
        input_tokens: int,
        output_tokens: int,
    ) -> None:
        """Record token usage."""
        self.increment(
            "tokens_total",
            input_tokens,
            labels={"product": product, "model": model, "type": "input"},
        )
        self.increment(
            "tokens_total",
            output_tokens,
            labels={"product": product, "model": model, "type": "output"},
        )

    def record_error(self, product: str, error_type: str) -> None:
        """Record an error."""
        self.increment(
            "errors_total",
            labels={"product": product, "error_type": error_type},
        )

    @staticmethod
    def _safe_str(value: Any, default: str = "unknown") -> str:
        if value is None:
            return default
        text = str(value).strip()
        return text if text else default

    @staticmethod
    def _severity_from_event_type(event_type: str) -> str:
        lowered = event_type.lower()
        if any(
            lowered.endswith(suffix)
            for suffix in (
                ".failed",
                ".timed_out",
                ".corrupted",
                ".validation.failed",
                ".normalization.failed",
            )
        ):
            return "error"
        if any(
            lowered.endswith(suffix)
            for suffix in (
                ".denied",
                ".exceeded",
                ".degraded",
                ".rate_limited",
                ".escalated",
                ".breached",
                ".truncated",
                ".failed",
            )
        ):
            return "warning"
        return "info"

    @staticmethod
    def _normalize_status(event_type: str, raw_status: Any) -> str:
        if raw_status:
            return str(raw_status).lower()

        lowered = event_type.lower()
        if lowered.endswith((".completed", ".created", ".published", ".approved", ".executed")):
            return "success"
        if lowered.endswith((".failed", ".timed_out", ".corrupted")):
            return "failure"
        if lowered.endswith((".denied", ".rate_limited")):
            return "denied"
        if lowered.endswith(".cancelled"):
            return "cancelled"
        if lowered.endswith(".skipped"):
            return "skipped"
        if lowered.endswith(".retried"):
            return "retried"
        if lowered.endswith(".truncated"):
            return "truncated"
        if lowered.endswith(".pending"):
            return "pending"
        return "unknown"

    # ─────────────────────────────────────────────────────────────────────────
    # Tools-domain Prometheus metrics (ported from PrometheusToolsExporter)
    # ─────────────────────────────────────────────────────────────────────────

    def _init_tools_metrics(self) -> None:
        """Register all tools-domain Prometheus metrics."""
        self.tool_invoked_total = self.create_counter(
            "tool_invoked_total",
            "Total tool invocations",
            ["tenant_id", "region", "tool_id"],
        )
        self.tool_completed_total = self.create_counter(
            "tool_completed_total",
            "Total tool completions by status",
            ["tenant_id", "region", "tool_id", "status"],
        )
        self.tool_failures_total = self.create_counter(
            "tool_failures_total",
            "Total failed tool invocations",
            ["tenant_id", "region", "tool_id", "error_code"],
        )
        # DISABLED — events tools.tool.timed_out / .rate_limited / .retried not produced.
        # self.tool_timeout_total = self.create_counter(
        #     "tool_timed_out_total",
        #     "Total timed out tool invocations",
        #     ["tenant_id", "region", "tool_id"],
        # )
        # self.tool_rate_limited_total = self.create_counter(
        #     "tool_rate_limited_total",
        #     "Total rate-limited tool invocations",
        #     ["tenant_id", "region", "tool_id"],
        # )
        # self.tool_retried_total = self.create_counter(
        #     "tool_retried_total",
        #     "Total retried tool invocations",
        #     ["tenant_id", "region", "tool_id"],
        # )
        self.tool_latency_ms = self.create_histogram(
            "tool_latency_ms",
            "Tool execution latency in milliseconds",
            ["tenant_id", "region", "tool_id"],
            buckets=(50, 100, 250, 500, 1000, 2500, 5000, 10000, 15000, 30000, 60000),
        )
        self.artifact_created_total = self.create_counter(
            "artifact_created_total",
            "Total artifacts created",
            ["tenant_id", "region", "tool_id", "artifact_type"],
        )
        self.artifact_versioned_total = self.create_counter(
            "artifact_versioned_total",
            "Total artifact versions created",
            ["tenant_id", "region", "artifact_id"],
        )
        self.artifact_deleted_total = self.create_counter(
            "artifact_deleted_total",
            "Total artifacts deleted",
            ["tenant_id", "region", "deletion_type"],
        )
        # DISABLED — events tools.artifact.accessed / .corrupted, tools.lineage.*,
        # tools.export.*, and tools.policy.denied not produced. Re-enable when these
        # event types start flowing.
        # self.artifact_accessed_total = self.create_counter(
        #     "artifact_accessed_total",
        #     "Total artifact accesses",
        #     ["tenant_id", "region", "access_type"],
        # )
        # self.artifact_corrupted_total = self.create_counter(
        #     "artifact_corrupted_total",
        #     "Total artifact corruption incidents",
        #     ["tenant_id", "region", "artifact_id", "error_code"],
        # )
        # self.lineage_recorded_total = self.create_counter(
        #     "lineage_recorded_total",
        #     "Total lineage records created",
        #     ["tenant_id", "region", "tool_id"],
        # )
        # self.lineage_failed_total = self.create_counter(
        #     "lineage_failed_total",
        #     "Total lineage failures",
        #     ["tenant_id", "region", "tool_id", "error_code"],
        # )
        # self.export_requested_total = self.create_counter(
        #     "export_requested_total",
        #     "Total export requests",
        #     ["tenant_id", "region", "export_format"],
        # )
        # self.export_completed_total = self.create_counter(
        #     "export_completed_total",
        #     "Total successful exports",
        #     ["tenant_id", "region", "export_format"],
        # )
        # self.export_denied_total = self.create_counter(
        #     "export_denied_total",
        #     "Total export denials",
        #     ["tenant_id", "region", "denial_reason"],
        # )
        # self.export_failed_total = self.create_counter(
        #     "export_failed_total",
        #     "Total failed exports",
        #     ["tenant_id", "region", "error_code"],
        # )
        # self.policy_denied_total = self.create_counter(
        #     "policy_denied_total",
        #     "Total policy denials",
        #     ["tenant_id", "region", "tool_id", "policy_id"],
        # )
        self.tool_success_rate = self.create_gauge(
            "tool_success_rate",
            "Process-local tool success rate",
            ["tenant_id", "region", "tool_id"],
        )
        self.tool_failure_rate = self.create_gauge(
            "tool_failure_rate",
            "Process-local tool failure rate",
            ["tenant_id", "region", "tool_id"],
        )
        self.tool_avg_latency_ms = self.create_gauge(
            "tool_avg_latency_ms",
            "Process-local average tool latency in ms",
            ["tenant_id", "region", "tool_id"],
        )
        self.tool_p99_latency_ms = self.create_gauge(
            "tool_p99_latency_ms",
            "Approximate process-local p99 tool latency in ms",
            ["tenant_id", "region", "tool_id"],
        )
        # DISABLED — depend on tools.export.* events which are not produced.
        # self.export_success_rate = self.create_gauge(
        #     "export_success_rate",
        #     "Process-local export success rate",
        #     ["tenant_id", "region"],
        # )
        # self.export_denial_rate = self.create_gauge(
        #     "export_denial_rate",
        #     "Process-local export denial rate",
        #     ["tenant_id", "region"],
        # )
        self.artifact_version_count = self.create_gauge(
            "artifact_version_count",
            "Latest observed version per artifact",
            ["tenant_id", "region", "artifact_id"],
        )
        self.top_failing_tool_count = self.create_gauge(
            "top_failing_tool_count",
            "Observed failure count per tool since process start",
            ["tenant_id", "region", "tool_id"],
        )
        self.tool_registered_total = self.create_counter(
            "tool_registered_total",
            "Total tool registrations",
            ["tenant_id", "region", "tool_id", "registration_type"],
        )
        # DISABLED — events tools.tool.deprecated/.retired/.cancelled/.skipped,
        # tools.tenant.kill_switch_updated/.settings_updated, tools.artifact.searched,
        # and tools.export.completed (latency) are not currently produced.
        # self.tool_deprecated_total = self.create_counter(
        #     "tool_deprecated_total",
        #     "Total tool deprecations",
        #     ["tenant_id", "region", "tool_id"],
        # )
        # self.tool_retired_total = self.create_counter(
        #     "tool_retired_total",
        #     "Total tool retirements",
        #     ["tenant_id", "region", "tool_id"],
        # )
        # self.tool_cancelled_total = self.create_counter(
        #     "tool_cancelled_total",
        #     "Total cancelled tool invocations",
        #     ["tenant_id", "region", "tool_id"],
        # )
        # self.tool_skipped_total = self.create_counter(
        #     "tool_skipped_total",
        #     "Total skipped tool invocations",
        #     ["tenant_id", "region", "tool_id"],
        # )
        # self.tool_kill_switch_total = self.create_counter(
        #     "tool_kill_switch_total",
        #     "Total kill switch updates by enabled state",
        #     ["tenant_id", "region", "enabled"],
        # )
        # self.tool_settings_updated_total = self.create_counter(
        #     "tool_settings_updated_total",
        #     "Total tenant tool settings updates (allowlist, budgets, export settings)",
        #     ["tenant_id", "region"],
        # )
        # self.artifact_searched_total = self.create_counter(
        #     "artifact_searched_total",
        #     "Total artifact search operations",
        #     ["tenant_id", "region"],
        # )
        # self.export_latency_ms = self.create_histogram(
        #     "export_latency_ms",
        #     "Export completion latency in milliseconds",
        #     ["tenant_id", "region", "export_format"],
        #     buckets=(100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000),
        # )

    def _tool_key(self, event: Dict[str, Any]) -> tuple:
        payload = event.get("payload") or {}
        return (
            str(event.get("tenant_id", "unknown")),
            str(event.get("region", "unknown")),
            str(event.get("tool_id") or payload.get("tool_id") or "unknown"),
        )

    def _tenant_region_key(self, event: Dict[str, Any]) -> tuple:
        return (
            str(event.get("tenant_id", "unknown")),
            str(event.get("region", "unknown")),
        )

    def _set_tool_rates(self, key: tuple) -> None:
        tenant_id, region, tool_id = key
        invoked = self._t_invoked[key]
        success = self._t_success[key]
        failure = self._t_failure[key]
        self.tool_success_rate.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).set(
            (success / invoked) if invoked else 0.0
        )
        self.tool_failure_rate.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).set(
            (failure / invoked) if invoked else 0.0
        )
        self.top_failing_tool_count.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).set(failure)

    def _set_tool_latency(self, key: tuple) -> None:
        tenant_id, region, tool_id = key
        count = self._t_latency_count[key]
        avg = (self._t_latency_sum[key] / count) if count else 0.0
        self.tool_avg_latency_ms.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).set(avg)
        values = sorted(self._t_latency_window[key])
        if values:
            index = int(0.99 * (len(values) - 1))
            self.tool_p99_latency_ms.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).set(values[index])

    def _set_export_rates(self, key: tuple) -> None:
        # DISABLED — relies on tools.export.* tracking dicts and gauges that
        # are commented out. Re-enable alongside those when export events flow.
        return
        # tenant_id, region = key
        # requested = self._t_export_requested[key]
        # completed = self._t_export_completed[key]
        # denied = self._t_export_denied[key]
        # self.export_success_rate.labels(tenant_id=tenant_id, region=region).set(
        #     (completed / requested) if requested else 0.0
        # )
        # self.export_denial_rate.labels(tenant_id=tenant_id, region=region).set(
        #     (denied / requested) if requested else 0.0
        # )

    def process_event(self, event: Dict[str, Any]) -> None:
        """
        Route a normalized event to the correct tools-domain Prometheus metrics.
        Safe to call after every successful DB write — all errors are caught.
        """
        try:
            event_type = str(event.get("event_type", ""))
            if not event_type.startswith("tools."):
                return

            payload = event.get("payload_summary") or event.get("payload") or {}
            tool_key = self._tool_key(event)
            tenant_region_key = self._tenant_region_key(event)
            tenant_id, region, tool_id = tool_key

            artifact_id = str(event.get("artifact_id") or payload.get("artifact_id") or "unknown")
            artifact_type = str(event.get("artifact_type") or payload.get("artifact_type") or "unknown")
            export_format = str(event.get("export_format") or payload.get("export_format") or "unknown")
            denial_reason = str(event.get("denial_reason") or payload.get("denial_reason") or "unknown")
            deletion_type = str(event.get("deletion_type") or payload.get("deletion_type") or "unknown")
            access_type = str(event.get("access_type") or payload.get("access_type") or "unknown")
            error_code = str(event.get("error_code") or payload.get("error_code") or "unknown")
            policy_id = str(event.get("policy_id") or payload.get("policy_id") or "unknown")
            latency_ms = _to_int_or_none(event.get("latency_ms") or payload.get("latency_ms"))
            timeout_ms = _to_int_or_none(event.get("timeout_ms") or payload.get("timeout_ms"))

            if event_type == "tools.tool.invoked":
                self.tool_invoked_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
                self._t_invoked[tool_key] += 1
                self._set_tool_rates(tool_key)

            elif event_type in ("tools.tool.completed", "tools.invocation.completed"):
                self.tool_completed_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, status="success").inc()
                self._t_success[tool_key] += 1
                if latency_ms is not None:
                    self.tool_latency_ms.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).observe(latency_ms)
                    self._t_latency_sum[tool_key] += latency_ms
                    self._t_latency_count[tool_key] += 1
                    self._t_latency_window[tool_key].append(latency_ms)
                    self._set_tool_latency(tool_key)
                self._set_tool_rates(tool_key)

            elif event_type == "tools.tool.failed":
                self.tool_completed_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, status="failure").inc()
                self.tool_failures_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, error_code=error_code).inc()
                self._t_failure[tool_key] += 1
                if latency_ms is not None:
                    self.tool_latency_ms.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).observe(latency_ms)
                    self._t_latency_sum[tool_key] += latency_ms
                    self._t_latency_count[tool_key] += 1
                    self._t_latency_window[tool_key].append(latency_ms)
                    self._set_tool_latency(tool_key)
                self._set_tool_rates(tool_key)

            # DISABLED — events not produced. Re-enable handler + metric registration together.
            # elif event_type == "tools.tool.timed_out":
            #     self.tool_timeout_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
            #     self._t_failure[tool_key] += 1
            #     if timeout_ms is not None:
            #         self.tool_latency_ms.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).observe(timeout_ms)
            #         self._t_latency_sum[tool_key] += timeout_ms
            #         self._t_latency_count[tool_key] += 1
            #         self._t_latency_window[tool_key].append(timeout_ms)
            #         self._set_tool_latency(tool_key)
            #     self._set_tool_rates(tool_key)
            #
            # elif event_type == "tools.tool.rate_limited":
            #     self.tool_rate_limited_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
            #
            # elif event_type == "tools.tool.retried":
            #     self.tool_retried_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
            #
            # elif event_type == "tools.tool.cancelled":
            #     self.tool_cancelled_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
            #     self.tool_completed_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, status="cancelled").inc()
            #     self._t_failure[tool_key] += 1
            #     if latency_ms is not None:
            #         self.tool_latency_ms.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).observe(latency_ms)
            #         self._t_latency_sum[tool_key] += latency_ms
            #         self._t_latency_count[tool_key] += 1
            #         self._t_latency_window[tool_key].append(latency_ms)
            #         self._set_tool_latency(tool_key)
            #     self._set_tool_rates(tool_key)
            #
            # elif event_type == "tools.tool.skipped":
            #     self.tool_skipped_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()

            elif event_type == "tools.tool.registered":
                registration_type = str(event.get("registration_type") or payload.get("registration_type") or "unknown")
                self.tool_registered_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, registration_type=registration_type).inc()

            # DISABLED — events not produced.
            # elif event_type == "tools.tool.deprecated":
            #     self.tool_deprecated_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
            #     self.tool_completed_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, status="deprecated").inc()
            #
            # elif event_type == "tools.tool.retired":
            #     self.tool_retired_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
            #     self.tool_completed_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, status="retired").inc()
            #
            # elif event_type == "tools.tenant.kill_switch_updated":
            #     enabled = str(event.get("kill_switch_enabled") or payload.get("kill_switch_enabled") or "unknown").lower()
            #     self.tool_kill_switch_total.labels(tenant_id=tenant_id, region=region, enabled=enabled).inc()
            #
            # elif event_type == "tools.tenant.settings_updated":
            #     self.tool_settings_updated_total.labels(tenant_id=tenant_id, region=region).inc()
            #
            # elif event_type == "tools.artifact.searched":
            #     self.artifact_searched_total.labels(tenant_id=tenant_id, region=region).inc()

            elif event_type == "tools.artifact.created":
                self.artifact_created_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, artifact_type=artifact_type).inc()

            elif event_type == "tools.artifact.versioned":
                self.artifact_versioned_total.labels(tenant_id=tenant_id, region=region, artifact_id=artifact_id).inc()
                version = _to_int_or_none(event.get("version") or payload.get("version")) or 0
                self.artifact_version_count.labels(tenant_id=tenant_id, region=region, artifact_id=artifact_id).set(version)

            elif event_type == "tools.artifact.deleted":
                self.artifact_deleted_total.labels(tenant_id=tenant_id, region=region, deletion_type=deletion_type).inc()

            # DISABLED — events not produced.
            # elif event_type == "tools.artifact.accessed":
            #     self.artifact_accessed_total.labels(tenant_id=tenant_id, region=region, access_type=access_type).inc()
            #
            # elif event_type == "tools.artifact.corrupted":
            #     self.artifact_corrupted_total.labels(tenant_id=tenant_id, region=region, artifact_id=artifact_id, error_code=error_code).inc()
            #
            # elif event_type == "tools.lineage.recorded":
            #     self.lineage_recorded_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
            #
            # elif event_type == "tools.lineage.failed":
            #     self.lineage_failed_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, error_code=error_code).inc()
            #
            # elif event_type == "tools.export.requested":
            #     self.export_requested_total.labels(tenant_id=tenant_id, region=region, export_format=export_format).inc()
            #     self._t_export_requested[tenant_region_key] += 1
            #     self._set_export_rates(tenant_region_key)
            #
            # elif event_type == "tools.export.completed":
            #     self.export_completed_total.labels(tenant_id=tenant_id, region=region, export_format=export_format).inc()
            #     self._t_export_completed[tenant_region_key] += 1
            #     self._set_export_rates(tenant_region_key)
            #     if latency_ms is not None:
            #         self.export_latency_ms.labels(tenant_id=tenant_id, region=region, export_format=export_format).observe(latency_ms)
            #
            # elif event_type == "tools.export.denied":
            #     self.export_denied_total.labels(tenant_id=tenant_id, region=region, denial_reason=denial_reason).inc()
            #     self._t_export_denied[tenant_region_key] += 1
            #     self._set_export_rates(tenant_region_key)
            #
            # elif event_type == "tools.export.failed":
            #     self.export_failed_total.labels(tenant_id=tenant_id, region=region, error_code=error_code).inc()
            #
            # elif event_type == "tools.policy.denied":
            #     self.policy_denied_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, policy_id=policy_id).inc()

        except Exception:
            logger.warning("tools_metrics_process_event_failed", event_type=event.get("event_type"))

    def _expire_activity_trackers(self) -> None:
        """Remove tracker entries older than _ACTIVITY_TTL_S and sync gauges."""
        cutoff = time.time() - self._ACTIVITY_TTL_S
        for tracker, gauge_name in (
            (self._active_runs, "hub_active_runs"),
            # DISABLED — backing canvas.collaboration.* / canvas.hitl.* events not produced.
            # (self._active_collab_sessions, "canvas_collaboration_sessions_active"),
            # (self._pending_hitl, "canvas_hitl_pending_active"),
            (self._archived_projects, "canvas_projects_archived_active"),
            (self._assigned_tasks, "canvas_tasks_assigned_active"),
        ):
            stale = [k for k, ts in tracker.items() if ts < cutoff]
            if stale:
                for k in stale:
                    del tracker[k]
                self.set_gauge(gauge_name, float(len(tracker)))

    def record_event_kpis(self, event: Dict[str, Any]) -> None:
        """
        Record module-wise KPI metrics from a normalized event.

        This method is called per ingested Kafka event after normalization.
        """
        try:
            self._kpi_call_count += 1
            if self._kpi_call_count % self._ACTIVITY_EXPIRE_EVERY_N == 0:
                self._expire_activity_trackers()

            event_type = self._safe_str(event.get("event_type"))
            module = self._safe_str(
                event.get("event_category")
                or (event_type.split(".", 1)[0] if "." in event_type else None)
            )
            status = self._normalize_status(event_type, event.get("status"))
            severity = self._severity_from_event_type(event_type)
            region = self._safe_str(event.get("region"))
            payload = event.get("payload_summary") or {}
            latency_ms = event.get("latency_ms")
            error_code = self._safe_str(event.get("error_code"), default="none")

            # Unified platform counters.
            self.increment(
                "module_events_total",
                labels={
                    "module": module,
                    "event_type": event_type,
                    "status": status,
                    "severity": severity,
                    "region": region,
                },
            )
            self.increment("platform_event_region_total", labels={"region": region})

            has_trace = bool(event.get("trace_id"))
            has_run = bool(event.get("run_id"))
            coverage = "both" if has_trace and has_run else "trace_only" if has_trace else "run_only" if has_run else "none"
            self.increment("platform_correlation_keys_total", labels={"coverage": coverage})

            token_count = event.get("token_count")
            if isinstance(token_count, int) and token_count >= 0:
                self.increment("platform_token_count_total", value=float(token_count), labels={"module": module})

            byte_count = event.get("byte_count")
            if isinstance(byte_count, int) and byte_count >= 0:
                self.increment("platform_byte_count_total", value=float(byte_count), labels={"module": module})

            if isinstance(latency_ms, (int, float)) and latency_ms >= 0:
                self.observe("module_latency_ms", float(latency_ms), labels={"module": module, "event_type": event_type})

            if severity == "error":
                self.increment(
                    "module_errors_total",
                    labels={"module": module, "event_type": event_type, "error_code": error_code},
                )

            # Hub KPIs
            if event_type.startswith("hub.run."):
                if event_type in (
                    "hub.run.completed",
                    "hub.run.failed",
                    "hub.run.cancelled",
                    "hub.run.timed_out",
                ):
                    self.increment("hub_runs_total", labels={"status": status})

                if event_type == "hub.run.created":
                    run_id = event.get("run_id")
                    if run_id:
                        self._active_runs[str(run_id)] = time.time()
                        self.set_gauge("hub_active_runs", float(len(self._active_runs)))

                if event_type in (
                    "hub.run.completed",
                    "hub.run.failed",
                    "hub.run.cancelled",
                    "hub.run.timed_out",
                ):
                    run_id = event.get("run_id")
                    if run_id and str(run_id) in self._active_runs:
                        del self._active_runs[str(run_id)]
                        self.set_gauge("hub_active_runs", float(len(self._active_runs)))

                if event_type == "hub.run.completed" and isinstance(latency_ms, (int, float)):
                    self.observe("hub_run_latency_ms", float(latency_ms))

            if event_type.startswith("hub.step."):
                if event_type in (
                    "hub.step.completed",
                    "hub.step.failed",
                    "hub.step.cancelled",
                    "hub.step.skipped",
                    "hub.step.retried",
                ):
                    self.increment("hub_steps_total", labels={"status": status})
                if event_type == "hub.step.completed" and isinstance(latency_ms, (int, float)):
                    self.observe("hub_step_latency_ms", float(latency_ms))

            if event_type == "hub.policy.denied":
                self.increment("hub_policy_denials_total")
            if event_type == "hub.budget.exceeded":
                self.increment("hub_budget_exceeded_total")

            # Connectors KPIs
            if event_type.startswith("connectors.call."):
                self.increment("connectors_calls_total", labels={"status": status})
                if event_type == "connectors.call.completed" and isinstance(latency_ms, (int, float)):
                    self.observe("connectors_latency_ms", float(latency_ms))

            if event_type == "connectors.residency.denied":
                self.increment("connectors_residency_denied_total")
            if event_type == "connectors.response.filtered":
                self.increment("connectors_response_filtered_total")
            if event_type == "connectors.rate_limited":
                self.increment("connectors_rate_limited_total")

            # Memory KPIs
            if event_type in ("memory.search.executed", "memory.search.failed", "memory.search.truncated"):
                self.increment("memory_search_total", labels={"status": status})
                if event_type == "memory.search.executed" and isinstance(latency_ms, (int, float)):
                    self.observe("memory_search_latency_ms", float(latency_ms))

            if event_type == "memory.cache.hit":
                self.increment("memory_cache_total", labels={"result": "hit"})
            if event_type == "memory.cache.miss":
                self.increment("memory_cache_total", labels={"result": "miss"})
            if event_type == "memory.model_version.changed":
                self.increment("memory_model_switch_total")
            if event_type == "memory.index_version.changed":
                self.increment("memory_index_switch_total")
            if event_type == "memory.access.denied":
                self.increment("memory_access_denied_total")

            # Canvas KPIs
            # DISABLED — canvas.document.* / canvas.export.* / canvas.collaboration.* /
            # canvas.hitl.* events are not currently produced. Re-enable handlers and
            # the matching metric registrations + tracker dicts together.
            # if event_type == "canvas.document.created":
            #     self.increment("canvas_document_created_total")
            # if event_type == "canvas.document.updated":
            #     self.increment("canvas_document_updated_total")
            # if event_type == "canvas.export.requested":
            #     self.increment("canvas_export_requested_total")
            #
            # if event_type == "canvas.collaboration.started":
            #     session_id = payload.get("session_id") or event.get("invocation_id")
            #     if session_id:
            #         self._active_collab_sessions[str(session_id)] = time.time()
            #         self.set_gauge(
            #             "canvas_collaboration_sessions_active",
            #             float(len(self._active_collab_sessions)),
            #         )
            # if event_type == "canvas.collaboration.ended":
            #     session_id = payload.get("session_id") or event.get("invocation_id")
            #     if session_id and str(session_id) in self._active_collab_sessions:
            #         del self._active_collab_sessions[str(session_id)]
            #         self.set_gauge(
            #             "canvas_collaboration_sessions_active",
            #             float(len(self._active_collab_sessions)),
            #         )
            #
            # if event_type == "canvas.hitl.approval.requested":
            #     self.increment("canvas_hitl_requested_total")
            #     pending_id = self._safe_str(event.get("step_id"), default="")
            #     if pending_id:
            #         self._pending_hitl[pending_id] = time.time()
            #         self.set_gauge("canvas_hitl_pending_active", float(len(self._pending_hitl)))
            # if event_type == "canvas.hitl.approval.completed":
            #     self.increment("canvas_hitl_completed_total")
            #     pending_id = self._safe_str(event.get("step_id"), default="")
            #     if pending_id and pending_id in self._pending_hitl:
            #         del self._pending_hitl[pending_id]
            #         self.set_gauge("canvas_hitl_pending_active", float(len(self._pending_hitl)))

            # Canvas project lifecycle KPIs
            tenant_id_label = self._safe_str(event.get("tenant_id"))
            region_label = self._safe_str(event.get("region"))
            project_id_label = self._safe_str(payload.get("project_id"))
            actor_name_label = self._safe_str(payload.get("actor_name"))

            if event_type == "canvas.project.archived":
                self.increment(
                    "canvas_project_archived_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "project_id": project_id_label,
                        "actor_name": actor_name_label,
                    },
                )
                project_id = self._safe_str(payload.get("project_id"), default="")
                if project_id:
                    self._archived_projects[project_id] = time.time()
                    self.set_gauge(
                        "canvas_projects_archived_active",
                        float(len(self._archived_projects)),
                    )
            if event_type == "canvas.project.restored":
                self.increment(
                    "canvas_project_restored_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "project_id": project_id_label,
                        "actor_name": actor_name_label,
                    },
                )
                project_id = self._safe_str(payload.get("project_id"), default="")
                if project_id and project_id in self._archived_projects:
                    del self._archived_projects[project_id]
                    self.set_gauge(
                        "canvas_projects_archived_active",
                        float(len(self._archived_projects)),
                    )
            if event_type == "canvas.project.details_updated":
                self.increment(
                    "canvas_project_details_updated_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "project_id": project_id_label,
                        "actor_name": actor_name_label,
                    },
                )

            # Canvas membership KPIs
            if event_type == "canvas.project.member_added":
                self.increment(
                    "canvas_project_member_added_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "project_id": project_id_label,
                        "added_user_name": self._safe_str(payload.get("added_user_name")),
                    },
                )
            if event_type == "canvas.project.member_removed":
                self.increment(
                    "canvas_project_member_removed_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "project_id": project_id_label,
                        "removed_user_name": self._safe_str(payload.get("removed_user_name")),
                    },
                )

            # Canvas task assignment KPIs
            if event_type == "canvas.task.assigned":
                task_type = self._safe_str(payload.get("task_type"))
                self.increment(
                    "canvas_task_assigned_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "project_id": project_id_label,
                        "task_type": task_type,
                        "assigned_user_id": self._safe_str(payload.get("assigned_user_id")),
                    },
                )
                task_id = self._safe_str(payload.get("task_id"), default="")
                if task_id:
                    self._assigned_tasks[task_id] = time.time()
                    self.set_gauge(
                        "canvas_tasks_assigned_active",
                        float(len(self._assigned_tasks)),
                    )
            if event_type == "canvas.task.unassigned":
                task_type = self._safe_str(payload.get("task_type"))
                self.increment(
                    "canvas_task_unassigned_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "project_id": project_id_label,
                        "task_type": task_type,
                        "unassigned_user_id": self._safe_str(payload.get("unassigned_user_id")),
                    },
                )
                task_id = self._safe_str(payload.get("task_id"), default="")
                if task_id and task_id in self._assigned_tasks:
                    del self._assigned_tasks[task_id]
                    self.set_gauge(
                        "canvas_tasks_assigned_active",
                        float(len(self._assigned_tasks)),
                    )

            # Marketplace KPIs
            if event_type in ("marketplace.agent.installed", "marketplace.asset.installed"):
                self.increment("marketplace_asset_installed_total")
            if event_type in ("marketplace.agent.rollback", "marketplace.asset.rollback"):
                self.increment("marketplace_asset_rollback_total")
            if event_type in ("marketplace.agent.approved", "marketplace.asset.approved"):
                self.increment("marketplace_asset_approved_total")
            if event_type == "marketplace.asset.deprecated":
                self.increment("marketplace_asset_deprecated_total")

            # Control Tower KPIs
            if event_type.startswith("controltower.admin.action."):
                self.increment("controltower_admin_actions_total", labels={"status": status})

            if event_type in ("controltower.evidence.exported", "controltower.evidence.export.failed"):
                export_status = "failed" if event_type.endswith(".failed") else "completed"
                self.increment("controltower_evidence_exports_total", labels={"status": export_status})

            if event_type == "controltower.anomaly.detected":
                anomaly_severity = self._safe_str(payload.get("severity") or event.get("status"), default="warning")
                self.increment("controltower_anomalies_total", labels={"severity": anomaly_severity})
                detection_latency_s = payload.get("detection_latency_s")
                if isinstance(detection_latency_s, (int, float)) and detection_latency_s >= 0:
                    self.observe("controltower_anomaly_detection_latency_seconds", float(detection_latency_s))
        except Exception as exc:
            logger.warning("kpi_metrics_record_event_failed", event_type=event.get("event_type"))

