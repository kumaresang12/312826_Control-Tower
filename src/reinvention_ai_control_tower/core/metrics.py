"""Metrics Collector - Collect and expose metrics."""

from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime
from typing import Any, Dict, Optional, cast

import structlog
from prometheus_client import Counter, Gauge, Histogram, Info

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
        self._t_export_requested: dict = defaultdict(int)
        self._t_export_completed: dict = defaultdict(int)
        self._t_export_denied: dict = defaultdict(int)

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
        self.tool_timeout_total = self.create_counter(
            "tool_timed_out_total",
            "Total timed out tool invocations",
            ["tenant_id", "region", "tool_id"],
        )
        self.tool_rate_limited_total = self.create_counter(
            "tool_rate_limited_total",
            "Total rate-limited tool invocations",
            ["tenant_id", "region", "tool_id"],
        )
        self.tool_retried_total = self.create_counter(
            "tool_retried_total",
            "Total retried tool invocations",
            ["tenant_id", "region", "tool_id"],
        )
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
        self.artifact_accessed_total = self.create_counter(
            "artifact_accessed_total",
            "Total artifact accesses",
            ["tenant_id", "region", "access_type"],
        )
        self.artifact_corrupted_total = self.create_counter(
            "artifact_corrupted_total",
            "Total artifact corruption incidents",
            ["tenant_id", "region", "artifact_id", "error_code"],
        )
        self.lineage_recorded_total = self.create_counter(
            "lineage_recorded_total",
            "Total lineage records created",
            ["tenant_id", "region", "tool_id"],
        )
        self.lineage_failed_total = self.create_counter(
            "lineage_failed_total",
            "Total lineage failures",
            ["tenant_id", "region", "tool_id", "error_code"],
        )
        self.export_requested_total = self.create_counter(
            "export_requested_total",
            "Total export requests",
            ["tenant_id", "region", "export_format"],
        )
        self.export_completed_total = self.create_counter(
            "export_completed_total",
            "Total successful exports",
            ["tenant_id", "region", "export_format"],
        )
        self.export_denied_total = self.create_counter(
            "export_denied_total",
            "Total export denials",
            ["tenant_id", "region", "denial_reason"],
        )
        self.export_failed_total = self.create_counter(
            "export_failed_total",
            "Total failed exports",
            ["tenant_id", "region", "error_code"],
        )
        self.policy_denied_total = self.create_counter(
            "policy_denied_total",
            "Total policy denials",
            ["tenant_id", "region", "tool_id", "policy_id"],
        )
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
        self.export_success_rate = self.create_gauge(
            "export_success_rate",
            "Process-local export success rate",
            ["tenant_id", "region"],
        )
        self.export_denial_rate = self.create_gauge(
            "export_denial_rate",
            "Process-local export denial rate",
            ["tenant_id", "region"],
        )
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
        tenant_id, region = key
        requested = self._t_export_requested[key]
        completed = self._t_export_completed[key]
        denied = self._t_export_denied[key]
        self.export_success_rate.labels(tenant_id=tenant_id, region=region).set(
            (completed / requested) if requested else 0.0
        )
        self.export_denial_rate.labels(tenant_id=tenant_id, region=region).set(
            (denied / requested) if requested else 0.0
        )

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

            elif event_type == "tools.tool.completed":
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

            elif event_type == "tools.tool.timed_out":
                self.tool_timeout_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()
                self._t_failure[tool_key] += 1
                if timeout_ms is not None:
                    self.tool_latency_ms.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).observe(timeout_ms)
                    self._t_latency_sum[tool_key] += timeout_ms
                    self._t_latency_count[tool_key] += 1
                    self._t_latency_window[tool_key].append(timeout_ms)
                    self._set_tool_latency(tool_key)
                self._set_tool_rates(tool_key)

            elif event_type == "tools.tool.rate_limited":
                self.tool_rate_limited_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()

            elif event_type == "tools.tool.retried":
                self.tool_retried_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()

            elif event_type == "tools.artifact.created":
                self.artifact_created_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, artifact_type=artifact_type).inc()

            elif event_type == "tools.artifact.versioned":
                self.artifact_versioned_total.labels(tenant_id=tenant_id, region=region, artifact_id=artifact_id).inc()
                version = _to_int_or_none(event.get("version") or payload.get("version")) or 0
                self.artifact_version_count.labels(tenant_id=tenant_id, region=region, artifact_id=artifact_id).set(version)

            elif event_type == "tools.artifact.deleted":
                self.artifact_deleted_total.labels(tenant_id=tenant_id, region=region, deletion_type=deletion_type).inc()

            elif event_type == "tools.artifact.accessed":
                self.artifact_accessed_total.labels(tenant_id=tenant_id, region=region, access_type=access_type).inc()

            elif event_type == "tools.artifact.corrupted":
                self.artifact_corrupted_total.labels(tenant_id=tenant_id, region=region, artifact_id=artifact_id, error_code=error_code).inc()

            elif event_type == "tools.lineage.recorded":
                self.lineage_recorded_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id).inc()

            elif event_type == "tools.lineage.failed":
                self.lineage_failed_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, error_code=error_code).inc()

            elif event_type == "tools.export.requested":
                self.export_requested_total.labels(tenant_id=tenant_id, region=region, export_format=export_format).inc()
                self._t_export_requested[tenant_region_key] += 1
                self._set_export_rates(tenant_region_key)

            elif event_type == "tools.export.completed":
                self.export_completed_total.labels(tenant_id=tenant_id, region=region, export_format=export_format).inc()
                self._t_export_completed[tenant_region_key] += 1
                self._set_export_rates(tenant_region_key)

            elif event_type == "tools.export.denied":
                self.export_denied_total.labels(tenant_id=tenant_id, region=region, denial_reason=denial_reason).inc()
                self._t_export_denied[tenant_region_key] += 1
                self._set_export_rates(tenant_region_key)

            elif event_type == "tools.export.failed":
                self.export_failed_total.labels(tenant_id=tenant_id, region=region, error_code=error_code).inc()

            elif event_type == "tools.policy.denied":
                self.policy_denied_total.labels(tenant_id=tenant_id, region=region, tool_id=tool_id, policy_id=policy_id).inc()

        except Exception:
            logger.warning("tools_metrics_process_event_failed", event_type=event.get("event_type"))

