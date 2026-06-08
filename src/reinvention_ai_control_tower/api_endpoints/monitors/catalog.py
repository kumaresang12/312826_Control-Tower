"""
Monitor catalog — seed + fallback for the DB-backed monitor store.

This is the full platform-module + infrastructure monitor set. Each `Monitor`
bundles a PromQL query with the operational metadata (threshold, priority,
owner, tags) that Prometheus alone doesn't carry. At runtime the assembler
reads monitors from the Postgres `monitor_metadata` table (via catalog_store);
this dict is the backfill seed and the fallback when the table is empty.

Built compactly via `_m(...)` from a flat table so the ~170-monitor set stays
reviewable. `show_on_dashboard` marks the golden-signal set shown by default
(`Dash=Y` in the design sheet); the rest are available for drill-down.

NOTE on p95 latency gauges: metrics tagged "gauge or counter" in the metrics
inventory are queried as `max(quantile_over_time(0.95, <m>[5m]))` (gauge
semantics). If a given metric is actually exported as a histogram, swap to
`histogram_quantile(0.95, sum by(le)(rate(<m>_bucket[5m])))`.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True)
class Threshold:
    value: float
    comparator: str  # ">", "<", ">=", "<=", "==", "!="

    @property
    def display(self) -> str:
        return f"{self.value:g}"


@dataclass(frozen=True)
class Monitor:
    id: str
    title: str
    description: str
    expr: str                       # PromQL — single instant/range value
    unit: str                       # "rps" / "ms" / "percent" / "bytes" / "short" / ...
    priority: str                   # P1..P4
    category: str                   # Latency / Errors / Process / Infra / Database / Cost / Security / Availability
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
    show_on_dashboard: bool = True
    muted_until: datetime | None = None    # future timestamp ⇒ status renders as "muted"
    muted_by: str | None = None
    mute_reason: str | None = None


# ─── Builder ────────────────────────────────────────────────────────────────

# team → (owner_name, owner_short)
_OWNERS: dict[str, tuple[str, str]] = {
    "Platform": ("Mira Kapoor", "Mira"),
    "Data":     ("Priya Nair", "Priya"),
    "Infra":    ("Sara Lund", "Sara"),
    "Security": ("Adaeze Okafor", "Adaeze"),
    "AI":       ("Tomás Castro", "Tomás"),
    "SRE":      ("Dele Adeyemi", "Dele"),
}

# table unit → assembler-known display unit
_UNIT = {"%": "percent", "ops/s": "ops", "msg/s": "ops", "qpm": "ops", "B/s": "bytes"}

_CMP_RE = re.compile(r"^(>=|<=|==|!=|>|<)\s*([0-9.]+)")


def _thr(s: str | None) -> Threshold | None:
    """Parse '>2', '<15', '!=1' → Threshold; None / 'budget' / 'spike' → None."""
    if not s:
        return None
    m = _CMP_RE.match(s)
    if not m:
        return None  # 'budget', 'spike', informational
    return Threshold(value=float(m.group(2)), comparator=m.group(1))


MONITORS: dict[str, Monitor] = {}


def _m(mid, title, service, team, category, expr, unit, thr, pri, dash):
    """One Monitor per call; owner derived from team, sensible env/region defaults."""
    name, short = _OWNERS[team]
    MONITORS[mid] = Monitor(
        id=mid,
        title=title,
        description=f"{title} — {service}.",
        expr=expr,
        unit=_UNIT.get(unit, unit),
        priority=pri,
        category=category,
        service=service,
        env="prod",
        region="us-east-1",
        cluster="k8s-prod",
        team=team,
        owner_name=name,
        owner_short=short,
        threshold=_thr(thr),
        evaluated_every_ms=60_000,
        show_on_dashboard=dash,
    )


def _p95(metric: str) -> str:
    """p95 over a latency gauge (see module docstring for histogram variant)."""
    return f"max(quantile_over_time(0.95, {metric}[5m]))"


# ═════════════════════════════════════════════════════════════════════════
# A. Platform modules
# ═════════════════════════════════════════════════════════════════════════

# ── Tools ──
_m("tool-failure-rate", "Tool Failure Rate", "tools", "Platform", "Errors",
   'sum(rate(reinvention_ai_module_errors_total{module="tools"}[5m]))/sum(rate(reinvention_ai_module_events_total{module="tools"}[5m]))*100', "%", ">2", "P2", True)
_m("tool-latency-p95", "Tool Latency p95", "tools", "Platform", "Latency",
   _p95("reinvention_ai_tool_latency_ms"), "ms", ">3000", "P3", True)
_m("tool-completion-rate", "Tool Completion Rate", "tools", "Platform", "Process",
   "sum(rate(reinvention_ai_tool_completed_total[5m]))", "ops/s", None, "P4", False)
_m("tools-event-e2e-lag", "Tools Event E2E Lag", "tools", "Platform", "Latency",
   "max(reinvention_ai_tools_event_end_to_end_lag_ms)", "ms", ">5000", "P2", True)

# ── Integration Hub ──
_m("hub-event-e2e-lag", "Hub Event E2E Lag", "hub", "Platform", "Latency",
   "max(reinvention_ai_hub_event_end_to_end_lag_ms)", "ms", ">5000", "P2", True)
_m("hub-active-streams", "Hub Active Streams", "hub", "Platform", "Process",
   "sum(reinvention_ai_hub_active_streams)", "count", None, "P4", True)
_m("hub-step-latency-p95", "Hub Step Latency p95", "hub", "Platform", "Latency",
   _p95("reinvention_ai_hub_step_execution_latency_ms"), "ms", ">2000", "P3", True)
_m("hub-stream-latency-p95", "Hub Stream Latency p95", "hub", "Platform", "Latency",
   _p95("reinvention_ai_hub_stream_latency_ms"), "ms", ">2000", "P3", True)
_m("hub-stream-completion-deficit", "Hub Stream Completion Deficit", "hub", "Platform", "Process",
   "sum(rate(reinvention_ai_hub_stream_started_total[5m]))-sum(rate(reinvention_ai_hub_stream_completed_total[5m]))", "ops/s", ">0", "P3", False)
_m("hub-step-execution-rate", "Hub Step Execution Rate", "hub", "Platform", "Process",
   "sum(rate(reinvention_ai_hub_step_execution_total[5m]))", "ops/s", None, "P4", False)
_m("hub-journey-execution-rate", "Hub Journey Execution Rate", "hub", "Platform", "Process",
   "sum(rate(reinvention_ai_hub_journey_execution_total[5m]))", "ops/s", None, "P4", False)
_m("hub-journey-steps-rate", "Hub Journey Steps Rate", "hub", "Platform", "Process",
   "sum(rate(reinvention_ai_hub_journey_steps_total[5m]))", "ops/s", None, "P4", False)

# ── Canvas ──
_m("canvas-session-failure-rate", "Canvas Session Failure Rate", "canvas", "Platform", "Errors",
   "sum(rate(reinvention_ai_canvas_session_failures_total[5m]))/sum(rate(reinvention_ai_canvas_sessions_total[5m]))*100", "%", ">5", "P2", True)
_m("canvas-journey-step-failures", "Canvas Journey Step Failures", "canvas", "Platform", "Errors",
   "sum(rate(reinvention_ai_canvas_journey_step_failures_total[5m]))", "ops/s", ">0", "P3", True)
_m("canvas-event-e2e-lag", "Canvas Event E2E Lag", "canvas", "Platform", "Latency",
   "max(reinvention_ai_canvas_event_end_to_end_lag_ms)", "ms", ">5000", "P2", True)
_m("canvas-task-assign-failures", "Canvas Task-Assign Failures", "canvas", "Platform", "Errors",
   "sum(rate(reinvention_ai_canvas_task_assign_failed_total[5m]))", "ops/s", ">0", "P3", True)
_m("canvas-project-failures", "Canvas Project Failures", "canvas", "Platform", "Errors",
   "sum(rate(reinvention_ai_canvas_project_failed_total[5m]))", "ops/s", ">0", "P3", True)
_m("canvas-hitl-backlog", "Canvas HITL Backlog", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_hitl_requested_total[5m]))-sum(rate(reinvention_ai_canvas_hitl_completed_total[5m]))", "ops/s", ">0", "P3", False)
_m("canvas-active-projects", "Canvas Active Projects", "canvas", "Platform", "Process",
   "sum(reinvention_ai_canvas_projects_archived_active)", "count", None, "P4", False)
_m("canvas-active-assigned-tasks", "Canvas Active Assigned Tasks", "canvas", "Platform", "Process",
   "sum(reinvention_ai_canvas_tasks_assigned_active)", "count", None, "P4", False)
_m("canvas-journey-step-count", "Canvas Journey Step Count", "canvas", "Platform", "Process",
   "sum(reinvention_ai_canvas_journey_step_count)", "count", None, "P4", False)
_m("canvas-journey-phase-count", "Canvas Journey Phase Count", "canvas", "Platform", "Process",
   "sum(reinvention_ai_canvas_journey_phase_count)", "count", None, "P4", False)
_m("canvas-sessions-rate", "Canvas Sessions Rate", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_sessions_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-journeys-created", "Canvas Journeys Created", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_journey_created_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-journey-phase-rate", "Canvas Journey Phase Rate", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_journey_phase_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-journey-step-rate", "Canvas Journey Step Rate", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_journey_step_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-journey-step-members", "Canvas Journey Step Members", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_journey_step_members_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-tasks-assigned-rate", "Canvas Tasks Assigned Rate", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_task_assigned_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-tasks-unassigned-rate", "Canvas Tasks Unassigned Rate", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_task_unassigned_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-projects-created", "Canvas Projects Created", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_project_created_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-projects-archived", "Canvas Projects Archived", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_project_archived_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-projects-restored", "Canvas Projects Restored", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_project_restored_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-project-details-updated", "Canvas Project Details Updated", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_project_details_updated_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-members-added", "Canvas Members Added", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_project_member_added_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-members-removed", "Canvas Members Removed", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_project_member_removed_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-documents-created", "Canvas Documents Created", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_document_created_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-documents-updated", "Canvas Documents Updated", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_document_updated_total[5m]))", "ops/s", None, "P4", False)
_m("canvas-exports-requested", "Canvas Exports Requested", "canvas", "Platform", "Process",
   "sum(rate(reinvention_ai_canvas_export_requested_total[5m]))", "ops/s", None, "P4", False)

# ── Connectors ──
_m("connector-error-rate", "Connector Error Rate", "connectors", "Platform", "Errors",
   'sum(rate(reinvention_ai_module_errors_total{module="connectors"}[5m]))/sum(rate(reinvention_ai_module_events_total{module="connectors"}[5m]))*100', "%", ">2", "P2", True)
_m("connector-latency-p95", "Connector Latency p95", "connectors", "Platform", "Latency",
   _p95("reinvention_ai_connectors_latency_ms"), "ms", ">2000", "P3", True)
_m("connector-event-e2e-lag", "Connector Event E2E Lag", "connectors", "Platform", "Latency",
   "max(reinvention_ai_connectors_event_end_to_end_lag_ms)", "ms", ">5000", "P2", True)
_m("connector-call-rate", "Connector Call Rate", "connectors", "Platform", "Process",
   "sum(rate(reinvention_ai_connectors_calls_total[5m]))", "ops/s", None, "P4", False)

# ── Memory — API ──
_m("memory-api-latency-p95", "Memory API Latency p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_api_request_duration_ms"), "ms", ">1500", "P3", True)
_m("memory-api-error-rate", "Memory API Error Rate", "memory", "Data", "Errors",
   'sum(rate(reinvention_ai_memory_api_responses_total{status=~"5.."}[5m]))/sum(rate(reinvention_ai_memory_api_responses_total[5m]))*100', "%", ">2", "P2", True)
_m("memory-event-e2e-lag", "Memory Event E2E Lag", "memory", "Data", "Latency",
   "max(reinvention_ai_memory_event_end_to_end_lag_ms)", "ms", ">5000", "P2", True)
_m("memory-api-request-rate", "Memory API Request Rate", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_api_requests_total[5m]))", "ops/s", None, "P4", False)
_m("memory-auth-validations", "Memory Auth Validations", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_auth_validations_total[5m]))", "ops/s", None, "P4", False)
_m("memory-tenant-config-lookups", "Memory Tenant Config Lookups", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_tenant_config_lookups_total[5m]))", "ops/s", None, "P4", False)

# ── Memory — Ingestion ──
_m("memory-ingestion-failure-rate", "Memory Ingestion Failure Rate", "memory", "Data", "Errors",
   "sum(rate(reinvention_ai_memory_ingestion_failed_total[5m]))/sum(rate(reinvention_ai_memory_ingestion_requests_total[5m]))*100", "%", ">2", "P2", True)
_m("memory-ingestion-pipeline-p95", "Memory Ingestion Pipeline p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_ingestion_pipeline_duration_ms"), "ms", ">10000", "P3", True)
_m("memory-ingestion-pending", "Memory Ingestion Pending", "memory", "Data", "Process",
   "sum(reinvention_ai_memory_ingestion_pending_total)", "count", ">100", "P3", True)
_m("memory-files-rejected", "Memory Files Rejected", "memory", "Data", "Errors",
   "sum(rate(reinvention_ai_memory_ingestion_files_rejected_total[5m]))", "ops/s", ">0", "P3", False)
_m("memory-embedding-duration-p95", "Memory Embedding Duration p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_ingestion_embedding_duration_ms"), "ms", ">5000", "P4", False)
_m("memory-ingestion-requests", "Memory Ingestion Requests", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_requests_total[5m]))", "ops/s", None, "P4", False)
_m("memory-embedding-rate", "Memory Embedding Rate", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_embedding_total[5m]))", "ops/s", None, "P4", False)
_m("memory-parsing-rate", "Memory Parsing Rate", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_parsing_total[5m]))", "ops/s", None, "P4", False)
_m("memory-chunking-rate", "Memory Chunking Rate", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_chunking_total[5m]))", "ops/s", None, "P4", False)
_m("memory-chunks-per-doc", "Memory Chunks/Doc", "memory", "Data", "Process",
   "avg(reinvention_ai_memory_ingestion_chunks_per_doc)", "count", None, "P4", False)
_m("memory-ingestion-steps", "Memory Ingestion Steps", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_step_total[5m]))", "ops/s", None, "P4", False)
_m("memory-amendments", "Memory Amendments", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_amendments_total[5m]))", "ops/s", None, "P4", False)
_m("memory-kafka-publishes", "Memory Kafka Publishes", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_kafka_publish_total[5m]))", "ops/s", None, "P4", False)
_m("memory-minio-uploads", "Memory MinIO Uploads", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_minio_uploads_total[5m]))", "ops/s", None, "P4", False)
_m("memory-minio-upload-bytes", "Memory MinIO Upload Bytes", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_minio_upload_bytes[5m]))", "B/s", None, "P4", False)
_m("memory-topic-assignments", "Memory Topic Assignments", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_topic_assignments_total[5m]))", "ops/s", None, "P4", False)
_m("memory-versions-marked", "Memory Versions Marked", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_ingestion_versions_marked_total[5m]))", "ops/s", None, "P4", False)
_m("memory-zips-extracted", "Memory Zips Extracted", "memory", "Data", "Process",
   "sum(reinvention_ai_memory_ingestion_zip_files_extracted)", "count", None, "P4", False)

# ── Memory — Retrieval ──
_m("memory-retrieval-failure-rate", "Memory Retrieval Failure Rate", "memory", "Data", "Errors",
   "sum(rate(reinvention_ai_memory_retrieval_failed_total[5m]))/sum(rate(reinvention_ai_memory_retrieval_requests_total[5m]))*100", "%", ">2", "P2", True)
_m("memory-retrieval-pipeline-p95", "Memory Retrieval Pipeline p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_retrieval_pipeline_duration_ms"), "ms", ">3000", "P3", True)
_m("memory-vector-search-p95", "Memory Vector Search p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_retrieval_vector_search_duration_ms"), "ms", ">800", "P3", True)
_m("memory-retrieval-cache-hit", "Memory Retrieval Cache Hit %", "memory", "Data", "Process",
   'sum(rate(reinvention_ai_memory_retrieval_cache_total{result="hit"}[5m]))/sum(rate(reinvention_ai_memory_retrieval_cache_total[5m]))*100', "%", "<70", "P4", False)
_m("memory-rerank-duration-p95", "Memory Rerank Duration p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_retrieval_reranking_duration_ms"), "ms", ">1000", "P4", False)
_m("memory-llm-summary-p95", "Memory LLM Summary p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_retrieval_llm_summary_duration_ms"), "ms", ">5000", "P4", False)
_m("memory-retrieval-requests", "Memory Retrieval Requests", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_retrieval_requests_total[5m]))", "ops/s", None, "P4", False)
_m("memory-retrieval-completed", "Memory Retrieval Completed", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_retrieval_completed_total[5m]))", "ops/s", None, "P4", False)
_m("memory-dedup-removed", "Memory Dedup Removed", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_retrieval_dedup_removed_total[5m]))", "ops/s", None, "P4", False)
_m("memory-retrieval-steps", "Memory Retrieval Steps", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_retrieval_step_total[5m]))", "ops/s", None, "P4", False)

# ── Memory — ARC / Method-One / Project / LLM ──
_m("memory-milvus-rollbacks", "Memory Milvus Rollbacks", "memory", "Data", "Errors",
   "sum(rate(reinvention_ai_memory_project_milvus_rollbacks_total[5m]))", "ops/s", ">0", "P3", True)
_m("memory-llm-token-rate", "Memory LLM Token Rate", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_llm_tokens_total[5m]))", "tok/s", None, "P4", False)
_m("memory-llm-call-duration-p95", "Memory LLM Call Duration p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_llm_call_duration_ms"), "ms", ">5000", "P4", False)
_m("memory-arc-pipeline-p95", "Memory ARC Pipeline p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_arc_pipeline_duration_ms"), "ms", None, "P4", False)
_m("memory-arc-step-duration", "Memory ARC Step Duration", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_arc_step_duration_ms"), "ms", None, "P4", False)
_m("memory-arc-completions", "Memory ARC Completions", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_arc_completions_total[5m]))", "ops/s", None, "P4", False)
_m("memory-method-one-pipeline-p95", "Memory Method-One Pipeline p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_method_one_pipeline_duration_ms"), "ms", None, "P4", False)
_m("memory-method-one-sa-selection-p95", "Memory Method-One SA-Selection p95", "memory", "Data", "Latency",
   _p95("reinvention_ai_memory_method_one_sa_selection_duration_ms"), "ms", None, "P4", False)
_m("memory-method-one-started", "Memory Method-One Started", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_method_one_started_total[5m]))", "ops/s", None, "P4", False)
_m("memory-method-one-retrievals", "Memory Method-One Retrievals", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_method_one_retrievals_total[5m]))", "ops/s", None, "P4", False)
_m("memory-project-inits", "Memory Project Inits", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_project_init_total[5m]))", "ops/s", None, "P4", False)
_m("memory-project-duplicates", "Memory Project Duplicates", "memory", "Data", "Errors",
   "sum(rate(reinvention_ai_memory_project_duplicates_total[5m]))", "ops/s", ">0", "P4", False)
_m("memory-milvus-collections-created", "Memory Milvus Collections Created", "memory", "Data", "Process",
   "sum(rate(reinvention_ai_memory_project_milvus_collections_created_total[5m]))", "ops/s", None, "P4", False)

# ── Marketplace ──
_m("marketplace-rollback-rate", "Marketplace Rollback Rate", "marketplace", "Platform", "Errors",
   "sum(rate(reinvention_ai_marketplace_asset_rollback_total[5m]))", "ops/s", ">0", "P3", True)
_m("marketplace-event-e2e-lag", "Marketplace Event E2E Lag", "marketplace", "Platform", "Latency",
   "max(reinvention_ai_marketplace_event_end_to_end_lag_ms)", "ms", ">5000", "P2", True)
_m("marketplace-install-rate", "Marketplace Install Rate", "marketplace", "Platform", "Process",
   "sum(rate(reinvention_ai_marketplace_asset_installed_total[5m]))", "ops/s", None, "P4", False)
_m("marketplace-approval-rate", "Marketplace Approval Rate", "marketplace", "Platform", "Process",
   "sum(rate(reinvention_ai_marketplace_asset_approved_total[5m]))", "ops/s", None, "P4", False)
_m("marketplace-deprecation-rate", "Marketplace Deprecation Rate", "marketplace", "Platform", "Process",
   "sum(rate(reinvention_ai_marketplace_asset_deprecated_total[5m]))", "ops/s", None, "P4", False)

# ── Control Tower ──
_m("ct-pipeline-e2e-lag", "CT Pipeline E2E Lag", "controltower", "Platform", "Latency",
   "max(reinvention_ai_controltower_event_end_to_end_lag_ms)", "ms", ">5000", "P1", True)
_m("ct-anomaly-detection-p95", "CT Anomaly Detection p95", "controltower", "Platform", "Latency",
   "histogram_quantile(0.95,sum by(le)(rate(reinvention_ai_controltower_anomaly_detection_latency_seconds_bucket[5m])))", "s", ">1", "P3", True)
_m("ct-anomalies-raised", "CT Anomalies Raised", "controltower", "Platform", "Process",
   "sum(rate(reinvention_ai_controltower_anomalies_total[5m]))", "ops/s", None, "P3", True)
_m("ct-admin-actions", "CT Admin Actions", "controltower", "Platform", "Process",
   "sum(rate(reinvention_ai_controltower_admin_actions_total[5m]))", "ops/s", None, "P4", False)

# ── Shared / cross-module ──
_m("global-module-error-rate", "Global Module Error Rate", "controltower", "Platform", "Errors",
   "sum(rate(reinvention_ai_module_errors_total[5m]))/sum(rate(reinvention_ai_module_events_total[5m]))*100", "%", ">2", "P1", True)
_m("per-module-latency-p95", "Per-Module Latency p95", "controltower", "Platform", "Latency",
   _p95("reinvention_ai_module_latency_ms"), "ms", ">2000", "P3", True)
_m("generic-request-p99", "Generic Request p99", "controltower", "Platform", "Latency",
   "histogram_quantile(0.99,sum by(le)(rate(reinvention_ai_request_duration_seconds_bucket[5m])))*1000", "ms", ">1000", "P2", True)
_m("module-event-throughput", "Module Event Throughput", "controltower", "Platform", "Process",
   "sum(rate(reinvention_ai_module_events_total[5m]))", "ops/s", None, "P4", False)
_m("generic-token-rate", "Generic Token Rate", "controltower", "Platform", "Process",
   "sum(rate(reinvention_ai_tokens_total[5m]))", "tok/s", None, "P4", False)
_m("deployed-artifact-version", "Deployed Artifact Version", "controltower", "Platform", "Process",
   "reinvention_ai_artifact_version", "info", None, "P4", False)

# ── Platform — tokens & cost ──
_m("llm-spend-24h", "LLM Spend 24h (USD)", "platform", "AI", "Cost",
   "increase(reinvention_ai_platform_token_cost_usd_total[24h])", "USD", "budget", "P2", True)
_m("spend-by-user-24h", "Spend by User (24h)", "platform", "AI", "Cost",
   "topk(10,increase(reinvention_ai_platform_token_cost_usd_by_user_total[24h]))", "USD", "budget", "P3", True)
_m("token-amount-rate", "Token Amount Rate", "platform", "AI", "Process",
   "sum(rate(reinvention_ai_platform_token_amount_total[5m]))", "tok/s", None, "P4", False)
_m("tokens-by-user", "Tokens by User", "platform", "AI", "Process",
   "topk(10,rate(reinvention_ai_platform_token_amount_by_user_total[5m]))", "tok/s", None, "P4", False)
_m("events-by-region", "Events by Region", "platform", "AI", "Process",
   "sum by(region)(rate(reinvention_ai_platform_event_region_total[5m]))", "ops/s", None, "P4", False)
_m("correlation-keys", "Correlation Keys", "platform", "AI", "Process",
   "sum(rate(reinvention_ai_platform_correlation_keys_total[5m]))", "ops/s", None, "P4", False)

# ── LLM — LiteLLM ──
_m("litellm-error-rate", "LiteLLM Error Rate", "litellm", "AI", "Errors",
   "sum(rate(litellm_proxy_failed_requests_metric_total[5m]))/sum(rate(litellm_requests_metric_total[5m]))*100", "%", ">2", "P1", True)
_m("litellm-latency-p95", "LiteLLM Latency p95", "litellm", "AI", "Latency",
   _p95("litellm_request_total_latency_metric"), "ms", ">8000", "P2", True)
_m("litellm-in-flight-requests", "LiteLLM In-Flight Requests", "litellm", "AI", "Process",
   "sum(litellm_in_flight_requests)", "count", ">50", "P3", True)
_m("litellm-spend-rate", "LiteLLM Spend Rate", "litellm", "AI", "Cost",
   "sum(rate(litellm_spend_metric_total[1h]))", "USD/h", "budget", "P2", True)
_m("litellm-token-throughput", "LiteLLM Token Throughput", "litellm", "AI", "Process",
   "sum(rate(litellm_input_tokens_total[5m]))+sum(rate(litellm_output_tokens_total[5m]))", "tok/s", None, "P4", False)
_m("litellm-users", "LiteLLM Users", "litellm", "AI", "Process",
   "litellm_total_users", "count", None, "P4", False)
_m("litellm-teams", "LiteLLM Teams", "litellm", "AI", "Process",
   "litellm_teams", "count", None, "P4", False)

# ═════════════════════════════════════════════════════════════════════════
# B. Infra services / exporters
# ═════════════════════════════════════════════════════════════════════════

# ── Redis ──
_m("redis-up", "Redis Up", "redis", "Data", "Availability",
   "min(redis_up)", "bool", "<1", "P1", True)
_m("redis-memory-pct", "Redis Memory %", "redis", "Data", "Infra",
   "redis_memory_used_bytes/redis_memory_max_bytes*100", "%", ">85", "P2", True)
_m("redis-cache-hit-rate", "Redis Cache Hit Rate", "redis", "Data", "Process",
   "sum(rate(redis_keyspace_hits_total[5m]))/(sum(rate(redis_keyspace_hits_total[5m]))+sum(rate(redis_keyspace_misses_total[5m])))*100", "%", "<80", "P3", True)
_m("redis-evictions", "Redis Evictions", "redis", "Data", "Errors",
   "sum(rate(redis_evicted_keys_total[5m]))", "ops/s", ">0", "P3", True)
_m("redis-connected-clients", "Redis Connected Clients", "redis", "Data", "Process",
   "redis_connected_clients", "count", None, "P4", False)
_m("redis-blocked-clients", "Redis Blocked Clients", "redis", "Data", "Process",
   "redis_blocked_clients", "count", ">0", "P4", False)
_m("redis-ops-per-sec", "Redis Ops/sec", "redis", "Data", "Process",
   "sum(rate(redis_commands_total[5m]))", "ops/s", None, "P4", False)
_m("redis-expired-keys", "Redis Expired Keys", "redis", "Data", "Process",
   "sum(rate(redis_expired_keys_total[5m]))", "ops/s", None, "P4", False)
_m("redis-keys", "Redis Keys", "redis", "Data", "Process",
   "sum(redis_db_keys)", "count", None, "P4", False)
_m("redis-net-io", "Redis Net I/O", "redis", "Data", "Infra",
   "sum(rate(redis_net_input_bytes_total[5m]))+sum(rate(redis_net_output_bytes_total[5m]))", "B/s", None, "P4", False)

# ── Kafka ──
_m("kafka-consumer-lag", "Kafka Consumer Lag", "kafka", "Data", "Process",
   "sum by(consumergroup)(kafka_consumergroup_lag)", "msgs", ">5000", "P1", True)
_m("kafka-brokers-online", "Kafka Brokers Online", "kafka", "Data", "Availability",
   "count(kafka_brokers)", "count", "<1", "P1", True)
_m("kafka-consumer-group-members", "Kafka Consumer Group Members", "kafka", "Data", "Availability",
   "min by(consumergroup)(kafka_consumergroup_members)", "count", "<1", "P2", True)
_m("kafka-msg-in-rate", "Kafka Msg In Rate", "kafka", "Data", "Process",
   "sum by(topic)(rate(kafka_topic_partition_current_offset[5m]))", "msg/s", None, "P4", False)
_m("kafka-consumer-offset-rate", "Kafka Consumer Offset Rate", "kafka", "Data", "Process",
   "sum by(consumergroup)(rate(kafka_consumergroup_current_offset[5m]))", "msg/s", None, "P4", False)

# ── MinIO ──
_m("minio-cluster-health", "MinIO Cluster Health", "minio", "Data", "Availability",
   "minio_cluster_health_status", "status", "!=1", "P1", True)
_m("minio-free-capacity-pct", "MinIO Free Capacity %", "minio", "Data", "Infra",
   "minio_cluster_capacity_usable_free_bytes/minio_cluster_capacity_usable_total_bytes*100", "%", "<15", "P2", True)
_m("minio-5xx-rate", "MinIO 5xx Rate", "minio", "Data", "Errors",
   "sum(rate(minio_s3_requests_5xx_errors_total[5m]))", "ops/s", ">0", "P2", True)
_m("minio-drives-offline", "MinIO Drives Offline", "minio", "Data", "Errors",
   "minio_cluster_drive_offline_total", "count", ">0", "P1", True)
_m("minio-4xx-rate", "MinIO 4xx Rate", "minio", "Data", "Errors",
   "sum(rate(minio_s3_requests_4xx_errors_total[5m]))", "ops/s", None, "P4", False)
_m("minio-request-rate", "MinIO Request Rate", "minio", "Data", "Process",
   "sum(rate(minio_s3_requests_total[5m]))", "ops/s", None, "P4", False)
_m("minio-usage-bytes", "MinIO Usage Bytes", "minio", "Data", "Infra",
   "minio_cluster_usage_total_bytes", "bytes", None, "P4", False)

# ── Postgres / TimescaleDB ──
_m("pg-connections-pct", "PG Connections %", "postgres", "Data", "Database",
   "sum(pg_stat_activity_count)/max(pg_settings_max_connections)*100", "%", ">85", "P1", True)
_m("pg-cache-hit-ratio", "PG Cache Hit Ratio", "postgres", "Data", "Database",
   "sum(rate(pg_stat_database_blks_hit[5m]))/(sum(rate(pg_stat_database_blks_hit[5m]))+sum(rate(pg_stat_database_blks_read[5m])))*100", "%", "<95", "P3", True)
_m("pg-deadlocks", "PG Deadlocks", "postgres", "Data", "Errors",
   "sum(rate(pg_stat_database_deadlocks[5m]))", "ops/s", ">0", "P2", True)
_m("pg-replica-lag", "PG Replica Lag", "postgres", "Data", "Database",
   "max(pg_replication_lag_seconds)", "s", ">5", "P1", True)
_m("pg-rollback-ratio", "PG Rollback Ratio", "postgres", "Data", "Database",
   "sum(rate(pg_stat_database_xact_rollback[5m]))/(sum(rate(pg_stat_database_xact_commit[5m]))+sum(rate(pg_stat_database_xact_rollback[5m])))*100", "%", ">5", "P3", False)
_m("pg-locks", "PG Locks", "postgres", "Data", "Database",
   "sum(pg_locks_count)", "count", None, "P4", False)
_m("pg-temp-bytes", "PG Temp Bytes", "postgres", "Data", "Database",
   "sum(rate(pg_stat_database_temp_bytes[5m]))", "B/s", None, "P4", False)
_m("pg-slow-queries", "PG Slow Queries", "postgres", "Data", "Database",
   "sum(rate(pg_stat_statements_calls[1m]))", "ops/s", ">10", "P1", False)

# ── Node / host ──
_m("node-cpu-pct", "Node CPU %", "node", "Infra", "Infra",
   '100*(1-avg by(instance)(rate(node_cpu_seconds_total{mode="idle"}[5m])))', "%", ">85", "P2", True)
_m("node-memory-pct", "Node Memory %", "node", "Infra", "Infra",
   "(1-node_memory_MemAvailable_bytes/node_memory_MemTotal_bytes)*100", "%", ">85", "P2", True)
_m("node-disk-pct", "Node Disk %", "node", "Infra", "Infra",
   "(1-min(node_filesystem_avail_bytes/node_filesystem_size_bytes))*100", "%", ">85", "P2", True)
_m("node-load-per-core", "Node Load per Core", "node", "Infra", "Infra",
   "max(node_load1)/min(machine_cpu_cores)", "ratio", ">2", "P3", True)
_m("node-net-errors", "Node Net Errors", "node", "Infra", "Errors",
   "sum(rate(node_network_receive_errs_total[5m])+rate(node_network_transmit_errs_total[5m]))", "ops/s", ">0", "P3", False)
_m("node-disk-io-util", "Node Disk IO Util", "node", "Infra", "Infra",
   "max(rate(node_disk_io_time_seconds_total[5m]))*100", "%", ">90", "P3", False)

# ── Kubernetes workloads ──
_m("kube-crashloopbackoff", "CrashLoopBackOff Pods", "kubernetes", "Infra", "Errors",
   'count(kube_pod_container_status_waiting_reason{reason="CrashLoopBackOff"}==1)', "count", ">0", "P1", True)
_m("kube-pod-restarts-1h", "Pod Restarts (1h)", "kubernetes", "Infra", "Errors",
   "max(increase(kube_pod_container_status_restarts_total[1h]))", "count", ">3", "P3", True)
_m("kube-oom-kills-1h", "Container OOM Kills (1h)", "kubernetes", "Infra", "Errors",
   "sum(increase(container_oom_events_total[1h]))", "count", ">0", "P2", True)
_m("kube-cpu-throttling", "CPU Throttling", "kubernetes", "Infra", "Infra",
   "sum(rate(container_cpu_cfs_throttled_seconds_total[5m]))", "s", ">0", "P3", True)
_m("kube-pods-not-running", "Pods Not Running", "kubernetes", "Infra", "Errors",
   'count(kube_pod_status_phase{phase!="Running"}==1)', "count", ">0", "P3", False)
_m("kube-container-mem-vs-limit", "Container Mem vs Limit", "kubernetes", "Infra", "Infra",
   'max by(pod)(container_memory_working_set_bytes/ on(pod) kube_pod_container_resource_limits{resource="memory"})*100', "%", ">90", "P3", False)

# ── Elasticsearch ──
_m("es-cluster-health", "ES Cluster Health", "elasticsearch", "Data", "Availability",
   "max(elasticsearch_cluster_health_status)", "status", ">0", "P1", True)
_m("es-unassigned-shards", "ES Unassigned Shards", "elasticsearch", "Data", "Errors",
   "sum(elasticsearch_cluster_health_unassigned_shards)", "count", ">0", "P1", True)
_m("es-jvm-heap-pct", "ES JVM Heap %", "elasticsearch", "Data", "Infra",
   "100*max(elasticsearch_jvm_memory_used_bytes/elasticsearch_jvm_memory_max_bytes)", "%", ">85", "P2", False)
_m("es-search-latency-avg", "ES Search Latency (avg)", "elasticsearch", "Data", "Latency",
   "rate(elasticsearch_indices_search_query_time_seconds[5m])/rate(elasticsearch_indices_search_query_total[5m])*1000", "ms", ">300", "P3", False)

# ── Temporal ──
_m("temporal-workflow-failure-rate", "Temporal Workflow Failure Rate", "temporal", "Infra", "Errors",
   "sum(rate(temporal_workflow_failed_total[5m]))/(sum(rate(temporal_workflow_completed_total[5m]))+sum(rate(temporal_workflow_failed_total[5m])))*100", "%", ">5", "P2", True)
_m("temporal-schedule-to-start-p95", "Temporal Schedule→Start p95", "temporal", "Infra", "Latency",
   _p95("temporal_workflow_task_schedule_to_start_latency"), "s", ">2", "P3", True)
_m("temporal-worker-slots-free", "Temporal Worker Slots Free", "temporal", "Infra", "Process",
   "min(temporal_worker_task_slots_available)", "count", "<1", "P3", False)

# ── Keycloak ──
_m("keycloak-failed-login-rate", "Keycloak Failed Login Rate", "keycloak", "Security", "Security",
   "sum(rate(keycloak_failed_login_attempts[5m]))", "ops/s", "spike", "P3", True)
_m("keycloak-response-errors", "Keycloak Response Errors", "keycloak", "Security", "Errors",
   "sum(rate(keycloak_response_errors[5m]))", "ops/s", ">0", "P3", False)
_m("keycloak-login-rate", "Keycloak Login Rate", "keycloak", "Security", "Process",
   "sum(rate(keycloak_logins[5m]))", "ops/s", None, "P4", False)

# ── Ingress & certs ──
_m("ingress-5xx-rate", "Ingress 5xx Rate", "ingress", "Platform", "Errors",
   'sum(rate(nginx_ingress_controller_requests{status=~"5.."}[5m]))/sum(rate(nginx_ingress_controller_requests[5m]))*100', "%", ">1", "P1", True)
_m("ingress-p99-latency", "Ingress p99 Latency", "ingress", "Platform", "Latency",
   "histogram_quantile(0.99,sum by(le)(rate(nginx_ingress_controller_request_duration_seconds_bucket[5m])))*1000", "ms", ">500", "P2", True)
_m("ingress-throughput", "Ingress Throughput", "ingress", "Platform", "Process",
   "sum(rate(nginx_ingress_controller_requests[5m]))", "rps", None, "P4", False)
_m("ingress-tls-cert-days", "TLS Cert Days Left", "ingress", "Platform", "Availability",
   "min((certmanager_certificate_expiration_timestamp_seconds-time())/86400)", "days", "<14", "P3", True)
