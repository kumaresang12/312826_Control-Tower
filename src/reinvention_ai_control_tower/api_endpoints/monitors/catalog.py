"""
Static catalog of monitors.

A monitor is a Prometheus query bundled with the operational metadata
(threshold, priority, owner, tags) that Prometheus alone doesn't carry.
This catalog is intentionally hand-written and small — once we have ~25+
monitors it should move to a Postgres `monitor_metadata` table.

Each `Monitor` is the source of truth for both the list view and detail
view; the assembler at runtime queries Prometheus using `expr` and joins
the result with the static metadata here.
"""
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Threshold:
    value: float
    comparator: str  # ">", "<", ">=", "<=", "=="

    @property
    def display(self) -> str:
        return f"{self.value:g}"


@dataclass(frozen=True)
class Monitor:
    id: str
    title: str
    description: str
    expr: str                       # PromQL — single instant/range value
    unit: str                       # "rps", "ms", "%", "short", "bytes"
    priority: str                   # P1..P4
    category: str                   # Latency / Errors / Infra / Database / Process / ...
    service: str
    env: str
    region: str
    cluster: str
    team: str
    owner_name: str
    owner_short: str
    threshold: Threshold | None = None
    evaluated_every_ms: int = 60_000
    related_monitor_ids: list[str] = field(default_factory=list)


# ─── Catalog ───────────────────────────────────────────────────────────────

MONITORS: dict[str, Monitor] = {
    # The example monitor from the design screenshot.
    "api-gateway-throughput": Monitor(
        id="api-gateway-throughput",
        title="API Gateway Throughput",
        description="HTTP requests/sec through the NGINX ingress controller.",
        expr="sum(rate(nginx_ingress_controller_requests[5m]))",
        unit="rps",
        priority="P4",
        category="Process",
        service="api-gateway",
        env="prod",
        region="eu-west-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Mira Kapoor",
        owner_short="Mira",
        threshold=None,                     # informational only
        evaluated_every_ms=5 * 60 * 1000,
        related_monitor_ids=[
            "api-gateway-p99-latency",
            "api-gateway-container-restarts",
            "api-gateway-tls-cert-days",
        ],
    ),

    "api-gateway-p99-latency": Monitor(
        id="api-gateway-p99-latency",
        title="API Gateway — p99 Latency",
        description="99th percentile request duration via NGINX ingress.",
        expr=(
            "histogram_quantile(0.99, "
            "sum by (le) (rate(nginx_ingress_controller_request_duration_seconds_bucket[5m]))"
            ") * 1000"
        ),
        unit="ms",
        priority="P2",
        category="Latency",
        service="api-gateway",
        env="prod",
        region="eu-west-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Mira Kapoor",
        owner_short="Mira",
        threshold=Threshold(value=500, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["api-gateway-throughput"],
    ),

    "api-gateway-container-restarts": Monitor(
        id="api-gateway-container-restarts",
        title="API Gateway Container Restarts",
        description="Container restarts per pod in the last hour.",
        expr=(
            "max(increase("
            "kube_pod_container_status_restarts_total{namespace=\"ingress-nginx\"}[1h]"
            "))"
        ),
        unit="short",
        priority="P3",
        category="Infra",
        service="api-gateway",
        env="prod",
        region="eu-west-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Mira Kapoor",
        owner_short="Mira",
        threshold=Threshold(value=3, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["api-gateway-throughput"],
    ),

    "api-gateway-tls-cert-days": Monitor(
        id="api-gateway-tls-cert-days",
        title="API Gateway TLS Cert Days",
        description="Days remaining on the API Gateway TLS certificate.",
        # If you scrape cert-manager: certmanager_certificate_expiration_timestamp_seconds.
        # Falls back to a constant value via `or vector(47)` so the panel renders
        # even when cert-manager metrics aren't present yet.
        expr=(
            "min((certmanager_certificate_expiration_timestamp_seconds{name=~\".*ingress.*\"} - time()) / 86400)"
            " or vector(47)"
        ),
        unit="days",
        priority="P4",
        category="Infra",
        service="api-gateway",
        env="prod",
        region="eu-west-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Mira Kapoor",
        owner_short="Mira",
        threshold=Threshold(value=14, comparator="<"),
        evaluated_every_ms=60 * 60 * 1000,
        related_monitor_ids=["api-gateway-throughput"],
    ),

    # ─── Examples backed by metrics we actively scrape ────────────────────

    "kafka-consumer-lag": Monitor(
        id="kafka-consumer-lag",
        title="Kafka Consumer Lag",
        description="Max lag across all consumer groups.",
        expr="max(kafka_consumergroup_lag)",
        unit="short",
        priority="P1",
        category="Queues",
        service="kafka",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=1000, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["events-processed-rate"],
    ),

    "events-processed-rate": Monitor(
        id="events-processed-rate",
        title="Event Ingestion Rate",
        description="Events/sec processed by all consumers.",
        expr="sum(rate(events_processed_total[5m]))",
        unit="ops",
        priority="P2",
        category="Throughput",
        service="control-tower",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=1, comparator="<"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["kafka-consumer-lag"],
    ),

    "knative-panic-mode": Monitor(
        id="knative-panic-mode",
        title="Knative Panic Mode",
        description="Any revision currently in panic-scaling mode.",
        expr="sum(kn_revision_panic_mode)",
        unit="short",
        priority="P1",
        category="Infra",
        service="knative",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Sara Chen",
        owner_short="Sara",
        threshold=Threshold(value=0, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=[],
    ),

    # ─── Tools events (emitted by tools-consumer) ────────────────────────

    "tools-invocations-rate": Monitor(
        id="tools-invocations-rate",
        title="Tool Invocations Rate",
        description="Tool invocations per second across all tenants.",
        expr="sum(rate(reinvention_ai_tool_invoked_total[5m]))",
        unit="ops",
        priority="P3",
        category="Throughput",
        service="tools",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=0.1, comparator="<"),         # warn if no traffic
        evaluated_every_ms=30_000,
        related_monitor_ids=[
            "tools-failure-rate",
            "tools-p99-latency",
        ],
    ),

    "tools-failure-rate": Monitor(
        id="tools-failure-rate",
        title="Tool Failure Rate",
        description="Share of tool invocations that ended in `tools.tool.failed`.",
        expr=(
            "100 * "
            "sum(rate(reinvention_ai_tool_completed_total{status=\"failure\"}[5m])) "
            "/ clamp_min(sum(rate(reinvention_ai_tool_completed_total[5m])), 1)"
        ),
        unit="percent",
        priority="P1",
        category="Errors",
        service="tools",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=5, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=[
            "tools-invocations-rate",
            "tools-p99-latency",
        ],
    ),

    "tools-p99-latency": Monitor(
        id="tools-p99-latency",
        title="Tool p99 Latency",
        description="99th-percentile tool execution latency.",
        expr=(
            "histogram_quantile(0.99, "
            "sum by (le) (rate(reinvention_ai_tool_latency_ms_bucket[5m]))"
            ")"
        ),
        unit="ms",
        priority="P2",
        category="Latency",
        service="tools",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=2000, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=[
            "tools-invocations-rate",
            "tools-failure-rate",
        ],
    ),

    "node-cpu-saturation": Monitor(
        id="node-cpu-saturation",
        title="Node CPU Usage",
        description="Average CPU usage across all nodes.",
        expr=(
            "100 * (1 - avg(rate(node_cpu_seconds_total{mode=\"idle\"}[5m])))"
        ),
        unit="percent",
        priority="P2",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=80, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["node-memory-usage", "node-disk-usage"],
    ),

    # ─── node-exporter (host-level) ──────────────────────────────────────

    "node-memory-usage": Monitor(
        id="node-memory-usage",
        title="Node Memory Usage",
        description="Used memory as a percentage of total, averaged across nodes.",
        expr=(
            "100 * (1 - avg("
            "node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes"
            "))"
        ),
        unit="percent",
        priority="P2",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=85, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["node-cpu-saturation"],
    ),

    "node-disk-usage": Monitor(
        id="node-disk-usage",
        title="Node Root Disk Usage",
        description="Highest root filesystem usage across nodes.",
        expr=(
            "100 * max(("
            "1 - node_filesystem_avail_bytes{mountpoint=\"/\",fstype!=\"tmpfs\"}"
            " / node_filesystem_size_bytes{mountpoint=\"/\",fstype!=\"tmpfs\"}"
            "))"
        ),
        unit="percent",
        priority="P1",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=85, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["pvc-near-full"],
    ),

    "node-load-average": Monitor(
        id="node-load-average",
        title="Node Load Average (1m)",
        description="Highest 1-minute load average across nodes (normalized to CPU count).",
        expr=(
            "max(node_load1 / count without(cpu, mode) ("
            "node_cpu_seconds_total{mode=\"idle\"}))"
        ),
        unit="short",
        priority="P3",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=2, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["node-cpu-saturation"],
    ),

    # ─── cAdvisor (per-container) ────────────────────────────────────────

    "pod-cpu-throttling": Monitor(
        id="pod-cpu-throttling",
        title="Pod CPU Throttling",
        description="Containers experiencing CPU throttling in the last 5 minutes.",
        expr=(
            "sum(rate(container_cpu_cfs_throttled_periods_total"
            "{namespace=~\"control-tower|ih-agent\"}[5m]))"
            " / clamp_min(sum(rate(container_cpu_cfs_periods_total"
            "{namespace=~\"control-tower|ih-agent\"}[5m])), 1) * 100"
        ),
        unit="percent",
        priority="P3",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=10, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["pod-memory-pressure", "node-cpu-saturation"],
    ),

    "pod-memory-pressure": Monitor(
        id="pod-memory-pressure",
        title="Pod Memory Pressure",
        description="Worst memory-usage-vs-limit ratio across control-tower / ih-agent pods.",
        expr=(
            "max(container_memory_working_set_bytes"
            "{namespace=~\"control-tower|ih-agent\",container!=\"\"}"
            " / on(pod, container) group_left() "
            "kube_pod_container_resource_limits{resource=\"memory\"}) * 100"
        ),
        unit="percent",
        priority="P2",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=85, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["node-memory-usage"],
    ),

    # ─── kube-state-metrics (K8s object state) ───────────────────────────

    "pods-not-ready": Monitor(
        id="pods-not-ready",
        title="Pods Not Ready",
        description="Count of pods not in the Ready condition across our namespaces.",
        expr=(
            "sum(kube_pod_status_ready"
            "{namespace=~\"control-tower|ih-agent|kafka|temporal|knative-serving\","
            "condition=\"false\"})"
        ),
        unit="short",
        priority="P1",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=0, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["pods-pending", "deployment-replicas-mismatch"],
    ),

    "pods-pending": Monitor(
        id="pods-pending",
        title="Pods Stuck Pending",
        description="Pods in Pending phase — usually scheduling failure or pull errors.",
        expr=(
            "sum(kube_pod_status_phase"
            "{namespace=~\"control-tower|ih-agent|kafka|temporal|knative-serving\","
            "phase=\"Pending\"})"
        ),
        unit="short",
        priority="P2",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=0, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["pods-not-ready"],
    ),

    "deployment-replicas-mismatch": Monitor(
        id="deployment-replicas-mismatch",
        title="Deployment Replicas Mismatch",
        description="Number of deployments whose available replicas don't match the spec.",
        expr=(
            "sum(kube_deployment_status_replicas_available"
            "{namespace=~\"control-tower|ih-agent\"} "
            "!= kube_deployment_spec_replicas"
            "{namespace=~\"control-tower|ih-agent\"})"
        ),
        unit="short",
        priority="P2",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=0, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["pods-not-ready", "container-restarts-1h"],
    ),

    "container-restarts-1h": Monitor(
        id="container-restarts-1h",
        title="Container Restarts (1h)",
        description="Total container restarts in the last hour across our namespaces.",
        expr=(
            "sum(increase("
            "kube_pod_container_status_restarts_total"
            "{namespace=~\"control-tower|ih-agent\"}[1h]))"
        ),
        unit="short",
        priority="P2",
        category="Infra",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=5, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["pod-memory-pressure", "pods-not-ready"],
    ),

    "pvc-near-full": Monitor(
        id="pvc-near-full",
        title="PVC Usage > 80%",
        description="Persistent volume claims approaching capacity.",
        expr=(
            "max(("
            "1 - kubelet_volume_stats_available_bytes "
            "/ kubelet_volume_stats_capacity_bytes"
            ")) * 100"
        ),
        unit="percent",
        priority="P1",
        category="Database",
        service="cluster",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Infra",
        owner_name="Dele Adewale",
        owner_short="Dele",
        threshold=Threshold(value=80, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["node-disk-usage"],
    ),

    # ─── reinvention_ai_* — Hub module ───────────────────────────────────

    "hub-run-success-rate": Monitor(
        id="hub-run-success-rate",
        title="Hub Run Success Rate",
        description="Percentage of hub runs ending in success over the last 5 minutes.",
        expr=(
            "100 * sum(rate(reinvention_ai_hub_runs_total{status=\"success\"}[5m]))"
            " / clamp_min(sum(rate(reinvention_ai_hub_runs_total[5m])), 1)"
        ),
        unit="percent",
        priority="P1",
        category="SLO",
        service="hub",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Priya Sharma",
        owner_short="Priya",
        threshold=Threshold(value=95, comparator="<"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["hub-p99-latency", "hub-policy-denials"],
    ),

    "hub-p99-latency": Monitor(
        id="hub-p99-latency",
        title="Hub Run p99 Latency",
        description="99th-percentile hub run duration over the last 5 minutes.",
        expr=(
            "histogram_quantile(0.99, "
            "sum by (le) (rate(reinvention_ai_hub_run_latency_ms_bucket[5m]))"
            ")"
        ),
        unit="ms",
        priority="P2",
        category="Latency",
        service="hub",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Priya Sharma",
        owner_short="Priya",
        threshold=Threshold(value=5000, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["hub-run-success-rate", "hub-active-runs"],
    ),

    "hub-active-runs": Monitor(
        id="hub-active-runs",
        title="Hub Active Runs",
        description="Currently in-flight hub runs.",
        expr="reinvention_ai_hub_active_runs",
        unit="short",
        priority="P3",
        category="Throughput",
        service="hub",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Priya Sharma",
        owner_short="Priya",
        threshold=Threshold(value=100, comparator=">"),
        evaluated_every_ms=15_000,
        related_monitor_ids=["hub-p99-latency"],
    ),

    "hub-policy-denials": Monitor(
        id="hub-policy-denials",
        title="Hub Policy Denials",
        description="Hub runs denied by OPA policy in the last 5 minutes.",
        expr="sum(rate(reinvention_ai_hub_policy_denials_total[5m]))",
        unit="ops",
        priority="P2",
        category="Errors",
        service="hub",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Security",
        owner_name="Sara Chen",
        owner_short="Sara",
        threshold=Threshold(value=0.5, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["hub-run-success-rate"],
    ),

    # ─── reinvention_ai_* — Memory module ────────────────────────────────

    "memory-cache-hit-rate": Monitor(
        id="memory-cache-hit-rate",
        title="Memory Cache Hit Rate",
        description="Percentage of memory retrievals served from cache.",
        expr=(
            "100 * sum(rate(reinvention_ai_memory_retrieval_cache_total{result=\"hit\"}[5m]))"
            " / clamp_min(sum(rate(reinvention_ai_memory_retrieval_cache_total[5m])), 1)"
        ),
        unit="percent",
        priority="P3",
        category="Cache",
        service="memory",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=60, comparator="<"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["memory-retrieval-failures"],
    ),

    "memory-retrieval-failures": Monitor(
        id="memory-retrieval-failures",
        title="Memory Retrieval Failures",
        description="Memory retrieval failures per second over 5 minutes.",
        expr="sum(rate(reinvention_ai_memory_retrieval_failed_total[5m]))",
        unit="ops",
        priority="P2",
        category="Errors",
        service="memory",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=0.5, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["memory-cache-hit-rate"],
    ),

    # ─── reinvention_ai_* — Canvas module ────────────────────────────────

    "canvas-hitl-pending": Monitor(
        id="canvas-hitl-pending",
        title="Canvas HITL Pending",
        description="Tasks waiting on human-in-the-loop review.",
        expr="sum(reinvention_ai_canvas_hitl_pending_active)",
        unit="short",
        priority="P3",
        category="Queues",
        service="canvas",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Tomás Castro",
        owner_short="Tomás",
        threshold=Threshold(value=20, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=[],
    ),

    # ─── reinvention_ai_* — Connectors module ────────────────────────────

    "connectors-failure-rate": Monitor(
        id="connectors-failure-rate",
        title="Connector Failure Rate",
        description="Share of connector calls ending in failure.",
        expr=(
            "100 * sum(rate(reinvention_ai_connectors_calls_total{status=\"failure\"}[5m]))"
            " / clamp_min(sum(rate(reinvention_ai_connectors_calls_total[5m])), 1)"
        ),
        unit="percent",
        priority="P1",
        category="Errors",
        service="connectors",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=5, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["connectors-rate-limited", "connectors-residency-denied"],
    ),

    "connectors-rate-limited": Monitor(
        id="connectors-rate-limited",
        title="Connectors Rate-Limited",
        description="Connector calls rate-limited by upstream in the last hour.",
        expr="sum(increase(reinvention_ai_connectors_rate_limited_total[1h]))",
        unit="short",
        priority="P3",
        category="Errors",
        service="connectors",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=10, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["connectors-failure-rate"],
    ),

    "connectors-residency-denied": Monitor(
        id="connectors-residency-denied",
        title="Connectors Residency Denials",
        description="Connector calls denied for data-residency reasons.",
        expr="sum(increase(reinvention_ai_connectors_residency_denied_total[1h]))",
        unit="short",
        priority="P1",
        category="Errors",
        service="connectors",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Security",
        owner_name="Sara Chen",
        owner_short="Sara",
        threshold=Threshold(value=0, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["connectors-failure-rate"],
    ),

    # ─── reinvention_ai_* — Platform / cost ──────────────────────────────

    "platform-token-cost-1h": Monitor(
        id="platform-token-cost-1h",
        title="Platform Token Cost (1h)",
        description="LLM token spend in USD over the last hour.",
        expr="sum(increase(reinvention_ai_platform_token_cost_usd_total[1h]))",
        unit="short",
        priority="P3",
        category="Process",
        service="platform",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Platform",
        owner_name="Priya Sharma",
        owner_short="Priya",
        threshold=Threshold(value=50, comparator=">"),
        evaluated_every_ms=60_000,
        related_monitor_ids=["hub-active-runs"],
    ),

    # ─── reinvention_ai_* — Control Tower self ───────────────────────────

    "controltower-anomalies-rate": Monitor(
        id="controltower-anomalies-rate",
        title="CT Anomalies Detected",
        description="Anomaly detections per minute across all severities.",
        expr="sum(rate(reinvention_ai_controltower_anomalies_total[5m])) * 60",
        unit="ops",
        priority="P2",
        category="Errors",
        service="control-tower",
        env="prod",
        region="us-east-1",
        cluster="k8s-stage-a",
        team="Data",
        owner_name="Adaeze Okeke",
        owner_short="Adaeze",
        threshold=Threshold(value=5, comparator=">"),
        evaluated_every_ms=30_000,
        related_monitor_ids=["tools-failure-rate", "connectors-failure-rate"],
    ),
}


def get_monitor(monitor_id: str) -> Monitor | None:
    return MONITORS.get(monitor_id)


def list_monitor_ids() -> list[str]:
    return list(MONITORS.keys())
