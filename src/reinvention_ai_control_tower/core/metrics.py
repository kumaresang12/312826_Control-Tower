"""Metrics Collector - Collect and expose metrics."""

from __future__ import annotations

from datetime import datetime
from typing import Any, cast

import structlog
from prometheus_client import Counter, Gauge, Histogram, Info

from reinvention_ai_control_tower.models.types import Metric, MetricType

logger = structlog.get_logger(__name__)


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

