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
     show_on_dashboard: bool = True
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


# ═════════════════════════════════════════════════════════════════════════
# Bulk expansion — pushes the catalog past 100 entries by appending
# monitors for every metric source in docs/METRICS_INVENTORY.csv that
# wasn't already covered above. Each entry is one `_add(...)` call so the
# section stays readable. New monitors append to the same MONITORS dict.
#
# Once the catalog stabilizes here it should move to Postgres
# (monitor_metadata table per design §6.4) — but for the 100+-tile load
# test fixture, this in-code expansion is enough.
# ═════════════════════════════════════════════════════════════════════════

_OWNERS_BY_TEAM: dict[str, tuple[str, str]] = {
    "Platform": ("Priya Sharma", "Priya"),
    "Data":     ("Adaeze Okeke", "Adaeze"),
    "Infra":    ("Dele Adewale", "Dele"),
    "Security": ("Sara Chen",    "Sara"),
}


def _add(
    id: str,
    title: str,
    description: str,
    expr: str,
    *,
    unit: str = "short",
    priority: str = "P3",
    category: str = "Infra",
    service: str = "cluster",
    team: str = "Infra",
    threshold: float | None = None,
    comparator: str = ">",
    evaluated_every_ms: int = 60_000,
    related: list[str] | None = None,
) -> None:
    """One Monitor per call, owner derived from team."""
    name, short = _OWNERS_BY_TEAM[team]
    MONITORS[id] = Monitor(
        id=id, title=title, description=description, expr=expr,
        unit=unit, priority=priority, category=category,
        service=service, env="prod", region="us-east-1", cluster="k8s-stage-a",
        team=team, owner_name=name, owner_short=short,
        threshold=Threshold(threshold, comparator) if threshold is not None else None,
        evaluated_every_ms=evaluated_every_ms,
        related_monitor_ids=related or [],
    )


# ── Elasticsearch (Temporal visibility store) — 15 ───────────────────────
_add("es-cluster-health-status", "ES Cluster Health Status",
     "0=green, 1=yellow, 2=red.",
     "max(elasticsearch_cluster_health_status)",
     priority="P1", service="elasticsearch", team="Data", threshold=0)
_add("es-unassigned-shards", "ES Unassigned Shards",
     "Shards that can't be allocated.",
     "sum(elasticsearch_cluster_health_unassigned_shards)",
     priority="P1", service="elasticsearch", team="Data", threshold=0)
_add("es-delayed-unassigned-shards", "ES Delayed-Unassigned Shards",
     "Shards waiting past node-leave timeout.",
     "sum(elasticsearch_cluster_health_delayed_unassigned_shards)",
     priority="P1", service="elasticsearch", team="Data", threshold=0)
_add("es-initializing-shards", "ES Initializing Shards",
     "Shards mid-recovery.",
     "sum(elasticsearch_cluster_health_initializing_shards)",
     priority="P3", service="elasticsearch", team="Data", threshold=10)
_add("es-relocating-shards", "ES Relocating Shards",
     "Shards moving between nodes.",
     "sum(elasticsearch_cluster_health_relocating_shards)",
     priority="P3", service="elasticsearch", team="Data", threshold=10)
_add("es-data-nodes", "ES Data Nodes Online",
     "Drop below 3 → no quorum for 3-node cluster.",
     "min(elasticsearch_cluster_health_number_of_data_nodes)",
     priority="P2", service="elasticsearch", team="Data",
     threshold=3, comparator="<")
_add("es-pending-tasks", "ES Pending Cluster Tasks",
     "Master backlog — indicates a bottleneck.",
     "sum(elasticsearch_cluster_health_number_of_pending_tasks)",
     priority="P2", service="elasticsearch", team="Data", threshold=50)
_add("es-jvm-heap-pct", "ES JVM Heap Usage",
     "Percent of max JVM heap currently used.",
     "100 * max(elasticsearch_jvm_memory_used_bytes "
     "/ elasticsearch_jvm_memory_max_bytes)",
     unit="percent", priority="P2", service="elasticsearch", team="Data",
     threshold=80)
_add("es-fs-free-pct", "ES Filesystem Free",
     "Percent of usable disk free on data nodes.",
     "100 * min(elasticsearch_filesystem_data_available_bytes "
     "/ elasticsearch_filesystem_data_size_bytes)",
     unit="percent", priority="P1", category="Database",
     service="elasticsearch", team="Data",
     threshold=15, comparator="<")
_add("es-thread-pool-rejected", "ES Thread-Pool Rejections",
     "Rejections in the search/write thread pools.",
     "sum(rate(elasticsearch_thread_pool_rejected[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="elasticsearch", team="Data", threshold=0.1)
_add("es-breakers-tripped", "ES Circuit Breakers Tripped",
     "Memory circuit breaker trips — likely OOM imminent.",
     "sum(rate(elasticsearch_breakers_tripped[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="elasticsearch", team="Data", threshold=0)
_add("es-query-latency-rate", "ES Query Latency Rate",
     "Seconds spent querying per second across nodes.",
     "sum(rate(elasticsearch_indices_search_query_time_seconds[5m]))",
     unit="short", priority="P2", category="Latency",
     service="elasticsearch", team="Data", threshold=5)
_add("es-indexing-latency-rate", "ES Indexing Latency Rate",
     "Seconds spent indexing per second.",
     "sum(rate(elasticsearch_indices_indexing_index_time_seconds_total[5m]))",
     unit="short", priority="P2", category="Latency",
     service="elasticsearch", team="Data", threshold=10)
_add("es-process-cpu-pct", "ES Process CPU",
     "CPU% used by ES JVMs.",
     "max(elasticsearch_process_cpu_percent)",
     unit="percent", priority="P3", service="elasticsearch", team="Data",
     threshold=85)
_add("es-gc-rate", "ES GC Time",
     "Seconds spent in GC per second of wall-clock — sustained >0.2 means trouble.",
     "max(rate(elasticsearch_jvm_gc_collection_seconds[5m]))",
     unit="short", priority="P3", category="Process",
     service="elasticsearch", team="Data", threshold=0.2)

# ── Temporal — 5 ─────────────────────────────────────────────────────────
_add("temporal-workflow-failures", "Temporal Workflow Failures",
     "Workflow runs ending in failure per second.",
     "sum(rate(temporal_workflow_failed_total[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="temporal", team="Platform", threshold=0.1)
_add("temporal-workflow-throughput", "Temporal Workflow Throughput",
     "Workflows completing per second.",
     "sum(rate(temporal_workflow_completed_total[5m]))",
     unit="ops", priority="P3", category="Throughput",
     service="temporal", team="Platform",
     threshold=0.05, comparator="<")
_add("temporal-task-slots-available", "Temporal Worker Task Slots",
     "Free task slots across all workers.",
     "sum(temporal_worker_task_slots_available)",
     priority="P2", category="Queues",
     service="temporal", team="Platform",
     threshold=10, comparator="<")
_add("temporal-task-schedule-latency", "Temporal Task Schedule Latency",
     "Time tasks spend waiting to start.",
     "max(temporal_workflow_task_schedule_to_start_latency)",
     unit="ms", priority="P2", category="Latency",
     service="temporal", team="Platform", threshold=1000)
_add("temporal-worker-failure-ratio", "Temporal Failure Ratio",
     "Failed / (failed + completed) over 5m.",
     "sum(rate(temporal_workflow_failed_total[5m])) "
     "/ clamp_min(sum(rate(temporal_workflow_completed_total[5m])) "
     "+ sum(rate(temporal_workflow_failed_total[5m])), 1)",
     unit="percent", priority="P1", category="SLO",
     service="temporal", team="Platform", threshold=0.05)

# ── MinIO — 8 ────────────────────────────────────────────────────────────
_add("minio-cluster-health", "MinIO Cluster Health",
     "Aggregate health status (1=ok).",
     "min(minio_cluster_health_status)",
     priority="P1", service="minio", team="Infra",
     threshold=1, comparator="<")
_add("minio-free-capacity-pct", "MinIO Free Capacity",
     "Usable free / total capacity.",
     "100 * min(minio_cluster_capacity_usable_free_bytes "
     "/ clamp_min(minio_cluster_capacity_usable_total_bytes, 1))",
     unit="percent", priority="P1", category="Database",
     service="minio", team="Infra",
     threshold=20, comparator="<")
_add("minio-drives-offline", "MinIO Offline Drives",
     "Drive failures across the cluster.",
     "sum(minio_cluster_drive_offline_total)",
     priority="P1", service="minio", team="Infra", threshold=0)
_add("minio-5xx-rate", "MinIO 5xx Errors",
     "5xx responses per second.",
     "sum(rate(minio_s3_requests_5xx_errors_total[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="minio", team="Infra", threshold=0.1)
_add("minio-4xx-rate", "MinIO 4xx Errors",
     "4xx responses per second (mostly client errors).",
     "sum(rate(minio_s3_requests_4xx_errors_total[5m]))",
     unit="ops", priority="P3", category="Errors",
     service="minio", team="Infra", threshold=1)
_add("minio-cpu-rate", "MinIO CPU Time",
     "CPU seconds per second across MinIO nodes.",
     "sum(rate(minio_node_process_cpu_total_seconds[5m]))",
     unit="short", priority="P3", category="Process",
     service="minio", team="Infra", threshold=8)
_add("minio-open-fds", "MinIO Open File Descriptors",
     "Worst open-FD count across MinIO nodes.",
     "max(minio_node_file_descriptor_open_total)",
     priority="P3", service="minio", team="Infra", threshold=5000)
_add("minio-kms-failures", "MinIO KMS Failures",
     "Key-management failures — blocks encrypted writes.",
     "sum(rate(minio_cluster_kms_request_failure[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="minio", team="Security", threshold=0)

# ── Postgres / TimescaleDB — 10 ──────────────────────────────────────────
_add("pg-deadlocks", "Postgres Deadlocks",
     "Deadlocks detected by Postgres.",
     "sum(rate(pg_stat_database_deadlocks[5m]))",
     unit="ops", priority="P1", category="Database",
     service="postgres", team="Data", threshold=0)
_add("pg-conflicts", "Postgres Recovery Conflicts",
     "Replication-conflict cancels.",
     "sum(rate(pg_stat_database_conflicts[5m]))",
     unit="ops", priority="P2", category="Database",
     service="postgres", team="Data", threshold=0)
_add("pg-active-connections", "Postgres Active Connections",
     "Live sessions across all databases.",
     "sum(pg_stat_activity)",
     priority="P2", category="Database",
     service="postgres", team="Data", threshold=150)
_add("pg-cache-hit-ratio", "Postgres Cache Hit Ratio",
     "Block cache hit ratio. <90% suggests memory or query problem.",
     "100 * sum(pg_stat_database_blks_hit) "
     "/ clamp_min(sum(pg_stat_database_blks_hit) "
     "+ sum(pg_stat_database_blks_read), 1)",
     unit="percent", priority="P3", category="Database",
     service="postgres", team="Data",
     threshold=90, comparator="<")
_add("pg-locks-total", "Postgres Locks",
     "Total locks held across the cluster.",
     "sum(pg_locks)",
     priority="P2", category="Database",
     service="postgres", team="Data", threshold=200)
_add("pg-temp-bytes-rate", "Postgres Temp File Bytes",
     "Bytes spilled to disk per second by queries.",
     "sum(rate(pg_stat_database_temp_bytes[5m]))",
     unit="bytes", priority="P3", category="Database",
     service="postgres", team="Data", threshold=10_000_000)
_add("pg-rollback-rate", "Postgres Rollback Rate",
     "Rollbacks as a share of all transactions.",
     "100 * sum(rate(pg_stat_database_xact_rollback[5m])) "
     "/ clamp_min(sum(rate(pg_stat_database_xact_commit[5m])) "
     "+ sum(rate(pg_stat_database_xact_rollback[5m])), 1)",
     unit="percent", priority="P2", category="Database",
     service="postgres", team="Data", threshold=5)
_add("pg-bgwriter-fsync-rate", "Postgres bgwriter Fsync",
     "Backend fsyncs — high = slow checkpoints / IO.",
     "sum(rate(pg_stat_bgwriter_buffers_backend_fsync_total[5m]))",
     unit="ops", priority="P2", category="Database",
     service="postgres", team="Data", threshold=1)
_add("pg-checkpoint-write-time", "Postgres Checkpoint Write Time",
     "Time spent writing checkpoint buffers.",
     "sum(rate(pg_stat_bgwriter_checkpoint_write_time_total[5m]))",
     unit="short", priority="P3", category="Database",
     service="postgres", team="Data", threshold=5)
_add("pg-up", "Postgres Reachable",
     "Whether the postgres exporter can connect.",
     "min(pg_static)",
     priority="P1", category="Database",
     service="postgres", team="Data",
     threshold=1, comparator="<")

# ── Knative — 8 ──────────────────────────────────────────────────────────
_add("knative-pods-not-ready", "Knative Pods Not Ready",
     "Pods backing a revision that aren't ready.",
     "sum(kn_revision_pods_not_ready)",
     priority="P1", service="knative", team="Platform", threshold=0)
_add("knative-pods-pending", "Knative Pods Pending",
     "Revision pods stuck in Pending phase.",
     "sum(kn_revision_pods_pending)",
     priority="P2", service="knative", team="Platform", threshold=0)
_add("knative-pods-terminating", "Knative Pods Terminating",
     "Pods stuck draining.",
     "sum(kn_revision_pods_terminating)",
     priority="P3", service="knative", team="Platform", threshold=5)
_add("knative-concurrency-panic", "Knative Concurrency Panic",
     "Concurrency-overshoot triggering panic mode.",
     "max(kn_revision_concurrency_panic)",
     priority="P1", service="knative", team="Platform", threshold=0)
_add("knative-capacity-excess", "Knative Capacity Excess",
     "Idle capacity — flag for cost regressions.",
     "avg(kn_revision_capacity_excess)",
     priority="P3", category="Process",
     service="knative", team="Platform", threshold=50)
_add("knative-activator-conn-errors", "Knative Activator Conn Errors",
     "Connection errors fronting cold-start revisions.",
     "sum(rate(kn_activator_stats_conn_errors_total[5m]))",
     unit="ops", priority="P2", category="Errors",
     service="knative", team="Platform", threshold=0.5)
_add("knative-activator-unreachable", "Knative Activator Unreachable",
     "Activator marked the revision unreachable.",
     "max(kn_activator_stats_conn_reachable)",
     priority="P1", service="knative", team="Platform",
     threshold=1, comparator="<")
_add("knative-pod-count", "Knative Pod Count",
     "Total revision pods across all services.",
     "sum(kn_revision_pods)",
     priority="P4", category="Process",
     service="knative", team="Platform")

# ── Redis — 8 ────────────────────────────────────────────────────────────
_add("redis-evictions", "Redis Evictions",
     "Keys evicted under memory pressure.",
     "sum(rate(redis_evicted_keys_total[5m]))",
     unit="ops", priority="P2", category="Cache",
     service="redis", team="Data", threshold=0.5)
_add("redis-blocked-clients", "Redis Blocked Clients",
     "Clients blocked waiting on commands (BLPOP, etc).",
     "max(redis_blocked_clients)",
     priority="P2", category="Cache",
     service="redis", team="Data", threshold=5)
_add("redis-hit-rate", "Redis Hit Rate",
     "Cache hit rate over 5m.",
     "100 * sum(rate(redis_keyspace_hits_total[5m])) "
     "/ clamp_min(sum(rate(redis_keyspace_hits_total[5m])) "
     "+ sum(rate(redis_keyspace_misses_total[5m])), 1)",
     unit="percent", priority="P3", category="Cache",
     service="redis", team="Data",
     threshold=80, comparator="<")
_add("redis-memory-pct", "Redis Memory Used",
     "Used / max memory ratio.",
     "100 * max(redis_memory_used_bytes / clamp_min(redis_memory_max_bytes, 1))",
     unit="percent", priority="P1", category="Cache",
     service="redis", team="Data", threshold=90)
_add("redis-connected-clients", "Redis Connected Clients",
     "Current client connections.",
     "max(redis_connected_clients)",
     priority="P3", category="Cache",
     service="redis", team="Data", threshold=100)
_add("redis-commands-rate", "Redis Commands/sec",
     "Total commands per second.",
     "sum(rate(redis_commands_total[5m]))",
     unit="ops", priority="P3", category="Throughput",
     service="redis", team="Data")
_add("redis-expired-rate", "Redis Expired Keys",
     "Keys expired by TTL per second.",
     "sum(rate(redis_expired_keys_total[5m]))",
     unit="ops", priority="P4", category="Cache",
     service="redis", team="Data")
_add("redis-up", "Redis Reachable",
     "Whether redis-exporter can connect.",
     "min(redis_up)",
     priority="P1", category="Cache",
     service="redis", team="Data",
     threshold=1, comparator="<")

# ── Host metrics (additional node-exporter) — 8 ──────────────────────────
_add("node-filefd-pct", "Node File-Descriptor Usage",
     "Allocated / max FDs across hosts.",
     "100 * max(node_filefd_allocated / clamp_min(node_filefd_maximum, 1))",
     unit="percent", priority="P2", service="cluster", team="Infra",
     threshold=80)
_add("node-conntrack-pct", "Node Conntrack Usage",
     "Connections tracked vs limit — NAT/proxy pressure.",
     "100 * max(node_nf_conntrack_entries "
     "/ clamp_min(node_nf_conntrack_entries_limit, 1))",
     unit="percent", priority="P2", service="cluster", team="Infra",
     threshold=80)
_add("node-net-rx-errs", "Node Network RX Errors",
     "Network receive errors per second.",
     "sum(rate(node_network_receive_errs_total[5m]))",
     unit="ops", priority="P3", category="Errors",
     service="cluster", team="Infra", threshold=1)
_add("node-net-tx-errs", "Node Network TX Errors",
     "Network transmit errors per second.",
     "sum(rate(node_network_transmit_errs_total[5m]))",
     unit="ops", priority="P3", category="Errors",
     service="cluster", team="Infra", threshold=1)
_add("node-disk-io-busy", "Node Disk Busy",
     "Disk IO seconds per second of wall-clock (≈utilization).",
     "max(rate(node_disk_io_time_seconds_total[5m]))",
     unit="short", priority="P3", category="Infra",
     service="cluster", team="Infra", threshold=0.85)
_add("node-load5-norm", "Node Load5 (per-CPU)",
     "5-min load normalized to CPU count.",
     "max(node_load5 / count without(cpu, mode) "
     "(node_cpu_seconds_total{mode=\"idle\"}))",
     priority="P3", service="cluster", team="Infra", threshold=2)
_add("node-load15-norm", "Node Load15 (per-CPU)",
     "15-min load normalized.",
     "max(node_load15 / count without(cpu, mode) "
     "(node_cpu_seconds_total{mode=\"idle\"}))",
     priority="P4", service="cluster", team="Infra", threshold=2)
_add("node-time-skew", "Node Clock Skew",
     "NTP estimated-error in seconds.",
     "max(node_timex_estimated_error_seconds)",
     priority="P2", service="cluster", team="Infra", threshold=0.5)

# ── K8s state (additional) — 6 ──────────────────────────────────────────
_add("k8s-pods-nonzero-exit", "K8s Pods Non-Zero Exit",
     "Pods whose last terminated container exited non-zero.",
     "sum(kube_pod_container_status_last_terminated_exitcode != 0)",
     priority="P1", service="cluster", team="Infra", threshold=0)
_add("k8s-pods-waiting-imagepull", "K8s Pods ImagePullBackOff",
     "Containers stuck waiting on image pulls.",
     "sum(kube_pod_container_status_waiting_reason"
     "{reason=~\"ImagePullBackOff|ErrImagePull\"})",
     priority="P2", service="cluster", team="Infra", threshold=0)
_add("k8s-pods-waiting-crash", "K8s Pods CrashLoopBackOff",
     "Containers in CrashLoopBackOff.",
     "sum(kube_pod_container_status_waiting_reason"
     "{reason=\"CrashLoopBackOff\"})",
     priority="P1", service="cluster", team="Infra", threshold=0)
_add("k8s-pods-unscheduled", "K8s Pods Unscheduled",
     "Pods not yet bound to a node.",
     "sum(kube_pod_status_scheduled{condition=\"false\"})",
     priority="P2", service="cluster", team="Infra", threshold=0)
_add("k8s-pvc-inode-pct", "K8s PVC Inode Usage",
     "Worst inode usage across PVCs.",
     "100 * max(kubelet_volume_stats_inodes_used "
     "/ clamp_min(kubelet_volume_stats_inodes, 1))",
     unit="percent", priority="P1", category="Database",
     service="cluster", team="Infra", threshold=90)
_add("k8s-burstable-pods", "K8s Burstable Pod Share",
     "Share of pods running without resource guarantees.",
     "100 * sum(kube_pod_status_qos_class{qos_class=\"Burstable\"}) "
     "/ clamp_min(sum(kube_pod_status_qos_class), 1)",
     unit="percent", priority="P4", category="Process",
     service="cluster", team="Infra", threshold=50)

# ── LiteLLM — 5 ──────────────────────────────────────────────────────────
_add("litellm-in-flight", "LiteLLM In-Flight Requests",
     "Concurrently-running LLM calls.",
     "sum(litellm_in_flight_requests)",
     priority="P3", category="Throughput",
     service="litellm", team="Platform", threshold=50)
_add("litellm-failures-rate", "LiteLLM Failed Requests",
     "Failed LLM calls per second.",
     "sum(rate(litellm_proxy_failed_requests_metric_total[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="litellm", team="Platform", threshold=0.1)
_add("litellm-spend-rate", "LiteLLM Spend Rate",
     "USD spent per minute across all models.",
     "60 * sum(rate(litellm_spend_metric_total[5m]))",
     unit="short", priority="P3", category="Process",
     service="litellm", team="Platform", threshold=10)
_add("litellm-requests-rate", "LiteLLM Requests/sec",
     "Throughput across all models.",
     "sum(rate(litellm_requests_metric_total[5m]))",
     unit="ops", priority="P4", category="Throughput",
     service="litellm", team="Platform")
_add("litellm-output-tokens-rate", "LiteLLM Output Tokens/sec",
     "Output tokens streamed per second.",
     "sum(rate(litellm_output_tokens_metric_total[5m]))",
     unit="ops", priority="P4", category="Throughput",
     service="litellm", team="Platform")

# ── Keycloak — 3 ────────────────────────────────────────────────────────
_add("keycloak-failed-logins", "Keycloak Failed Logins",
     "Failed login attempts per second — sustained high = attack.",
     "sum(rate(keycloak_failed_login_attempts[5m]))",
     unit="ops", priority="P2", category="Errors",
     service="keycloak", team="Security", threshold=1)
_add("keycloak-registration-errors", "Keycloak Registration Errors",
     "Registration failures.",
     "sum(rate(keycloak_registrations_errors[5m]))",
     unit="ops", priority="P3", category="Errors",
     service="keycloak", team="Security", threshold=0.1)
_add("keycloak-response-errors", "Keycloak Response Errors",
     "5xx responses from Keycloak.",
     "sum(rate(keycloak_response_errors[5m]))",
     unit="ops", priority="P2", category="Errors",
     service="keycloak", team="Security", threshold=0.5)

# ── cert-manager — 2 ────────────────────────────────────────────────────
_add("certmanager-not-ready", "Cert-Manager Cert Not Ready",
     "Certificates failing to provision.",
     "sum(certmanager_certificate_ready_status == 0)",
     priority="P1", service="cert-manager", team="Security", threshold=0)
_add("certmanager-acme-errors", "Cert-Manager ACME Errors",
     "ACME request failures.",
     "sum(rate(certmanager_http_acme_client_request[5m]))",
     unit="ops", priority="P3", category="Errors",
     service="cert-manager", team="Security", threshold=0.5)

# ── NGINX Ingress — additional 3 ────────────────────────────────────────
_add("nginx-reload-ok", "NGINX Last Reload Status",
     "Whether the last ingress reload succeeded.",
     "min(nginx_ingress_controller_config_last_reload_successful)",
     priority="P1", service="api-gateway", team="Platform",
     threshold=1, comparator="<")
_add("nginx-ssl-cert-days", "NGINX SSL Cert Days",
     "Soonest certificate expiry across upstreams.",
     "min((nginx_ingress_controller_ssl_expire_time_seconds - time()) / 86400)",
     unit="days", priority="P2", category="Infra",
     service="api-gateway", team="Security",
     threshold=14, comparator="<")
_add("nginx-process-cpu", "NGINX Process CPU",
     "CPU seconds per second across NGINX processes.",
     "sum(rate(nginx_ingress_controller_nginx_process_cpu_seconds_total[5m]))",
     unit="short", priority="P3", category="Process",
     service="api-gateway", team="Platform", threshold=4)

# ── reinvention_ai_* additional (canvas, memory, marketplace, hub) — 25 ─
_add("canvas-project-failures", "Canvas Project Failures",
     "Canvas projects ending in failure.",
     "sum(rate(reinvention_ai_canvas_project_failed_total[5m]))",
     unit="ops", priority="P2", category="Errors",
     service="canvas", team="Platform", threshold=0.1)
_add("canvas-step-failures", "Canvas Step Failures",
     "Per-step failures across journeys.",
     "sum(rate(reinvention_ai_canvas_journey_step_failures_total[5m]))",
     unit="ops", priority="P2", category="Errors",
     service="canvas", team="Platform", threshold=0.2)
_add("canvas-session-failures", "Canvas Session Failures",
     "Canvas session failures.",
     "sum(rate(reinvention_ai_canvas_session_failures_total[5m]))",
     unit="ops", priority="P2", category="Errors",
     service="canvas", team="Platform", threshold=0.1)
_add("canvas-tasks-assigned", "Canvas Active Assigned Tasks",
     "Tasks currently assigned (gauge).",
     "sum(reinvention_ai_canvas_tasks_assigned_active)",
     priority="P4", category="Queues",
     service="canvas", team="Platform")
_add("canvas-projects-archived", "Canvas Archived Projects",
     "Currently archived projects.",
     "sum(reinvention_ai_canvas_projects_archived_active)",
     priority="P4", category="Process",
     service="canvas", team="Platform")
_add("memory-ingestion-failures", "Memory Ingestion Failures",
     "Failed ingestion runs per second.",
     "sum(rate(reinvention_ai_memory_ingestion_failed_total[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="memory", team="Data", threshold=0.05)
_add("memory-ingestion-pending", "Memory Ingestion Pending",
     "Ingestion jobs still pending.",
     "sum(reinvention_ai_memory_ingestion_pending_total)",
     priority="P3", category="Queues",
     service="memory", team="Data", threshold=50)
_add("memory-ingestion-rejected", "Memory Files Rejected",
     "Files rejected at ingestion (size/format).",
     "sum(rate(reinvention_ai_memory_ingestion_files_rejected_total[5m]))",
     unit="ops", priority="P3", category="Errors",
     service="memory", team="Data", threshold=0.5)
_add("memory-llm-tokens-rate", "Memory LLM Tokens",
     "Tokens used by memory module per second.",
     "sum(rate(reinvention_ai_memory_llm_tokens_total[5m]))",
     unit="ops", priority="P3", category="Throughput",
     service="memory", team="Data")
_add("memory-retrieval-throughput", "Memory Retrievals/sec",
     "Retrieval requests per second.",
     "sum(rate(reinvention_ai_memory_retrieval_requests_total[5m]))",
     unit="ops", priority="P4", category="Throughput",
     service="memory", team="Data")
_add("memory-project-rollbacks", "Memory Milvus Rollbacks",
     "Vector-store rollback events.",
     "sum(rate(reinvention_ai_memory_project_milvus_rollbacks_total[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="memory", team="Data", threshold=0)
_add("marketplace-asset-deprecated", "Marketplace Assets Deprecated",
     "Assets deprecated per hour.",
     "sum(rate(reinvention_ai_marketplace_asset_deprecated_total[1h]))",
     unit="ops", priority="P4", category="Process",
     service="marketplace", team="Platform")
_add("marketplace-asset-rollbacks", "Marketplace Rollbacks",
     "Asset rollbacks in the last hour.",
     "sum(increase(reinvention_ai_marketplace_asset_rollback_total[1h]))",
     priority="P2", category="Errors",
     service="marketplace", team="Platform", threshold=3)
_add("marketplace-installs-rate", "Marketplace Install Rate",
     "Installs per minute.",
     "60 * sum(rate(reinvention_ai_marketplace_asset_installed_total[5m]))",
     unit="ops", priority="P4", category="Throughput",
     service="marketplace", team="Platform")
_add("platform-token-amount-rate", "Platform Token Amount",
     "LLM tokens (any model) used per second.",
     "sum(rate(reinvention_ai_platform_token_amount_total[5m]))",
     unit="ops", priority="P3", category="Throughput",
     service="platform", team="Platform")
_add("platform-correlation-keys", "Platform Correlation Keys",
     "Correlation-key allocations per second.",
     "sum(rate(reinvention_ai_platform_correlation_keys_total[5m]))",
     unit="ops", priority="P4", category="Process",
     service="platform", team="Platform")
_add("hub-active-streams", "Hub Active Streams",
     "Streaming hub responses in progress.",
     "sum(reinvention_ai_hub_active_streams)",
     priority="P3", category="Throughput",
     service="hub", team="Platform", threshold=200)
_add("hub-stream-completion-rate", "Hub Stream Completion Rate",
     "Streams completing per second.",
     "sum(rate(reinvention_ai_hub_stream_completed_total[5m]))",
     unit="ops", priority="P4", category="Throughput",
     service="hub", team="Platform")
_add("hub-step-executions-rate", "Hub Step Executions",
     "Per-step executions per second.",
     "sum(rate(reinvention_ai_hub_step_execution_total[5m]))",
     unit="ops", priority="P4", category="Throughput",
     service="hub", team="Platform")
_add("hub-journey-steps-rate", "Hub Journey Steps",
     "Step starts across all journeys.",
     "sum(rate(reinvention_ai_hub_journey_steps_total[5m]))",
     unit="ops", priority="P4", category="Throughput",
     service="hub", team="Platform")
_add("connectors-latency-rate", "Connector Latency Total",
     "Connector latency seconds per second (sum across all calls).",
     "sum(rate(reinvention_ai_connectors_latency_ms[5m]))",
     unit="short", priority="P3", category="Latency",
     service="connectors", team="Data", threshold=10000)
_add("module-errors-rate", "Module Errors Rate",
     "Across all reinvention_ai modules.",
     "sum(rate(reinvention_ai_module_errors_total[5m]))",
     unit="ops", priority="P1", category="Errors",
     service="control-tower", team="Data", threshold=1)
_add("module-events-rate", "Module Events Rate",
     "Events produced across modules.",
     "sum(rate(reinvention_ai_module_events_total[5m]))",
     unit="ops", priority="P4", category="Throughput",
     service="control-tower", team="Data")
_add("controltower-lag-canvas", "Event Lag — Canvas",
     "End-to-end lag for canvas events.",
     "max(reinvention_ai_canvas_event_end_to_end_lag_ms)",
     unit="ms", priority="P2", category="Latency",
     service="control-tower", team="Data", threshold=5000)
_add("controltower-lag-memory", "Event Lag — Memory",
     "End-to-end lag for memory events.",
     "max(reinvention_ai_memory_event_end_to_end_lag_ms)",
     unit="ms", priority="P2", category="Latency",
     service="control-tower", team="Data", threshold=5000)


def get_monitor(monitor_id: str) -> Monitor | None:
    return MONITORS.get(monitor_id)


def list_monitor_ids() -> list[str]:
    return list(MONITORS.keys())
