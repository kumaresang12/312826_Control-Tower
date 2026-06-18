"""Metrics Collector - Collect and expose metrics."""

from __future__ import annotations

import re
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

        # Per-model token usage and cost (driven by *.token_usage / llm.usage.recorded events).
        self.create_counter(
            "platform_token_amount_total",
            "Total tokens consumed from token-usage events",
            ["model", "tenant_id", "region"],
        )
        self.create_counter(
            "platform_token_cost_usd_total",
            "Total LLM/embedding token cost in USD (total_tokens * per-token rate)",
            ["model", "tenant_id", "region"],
        )
        # Per-user token usage and cost — splits the above by user_id for
        # per-user dashboards and chargeback.
        self.create_counter(
            "platform_token_amount_by_user_total",
            "Total tokens consumed per user from token-usage events",
            ["user_id", "model", "tenant_id", "region"],
        )
        self.create_counter(
            "platform_token_cost_usd_by_user_total",
            "Total LLM/embedding token cost in USD per user",
            ["user_id", "model", "tenant_id", "region"],
        )
        self.create_counter(
            "platform_token_cost_usd_by_caller_total",
            "Total LLM token cost in USD per calling module/product (from LiteLLM product_caller)",
            ["caller", "tenant_id", "region"],
        )
        self.create_counter(
            "platform_byte_count_total",
            "Byte count extracted from ingested events",
            ["module"],
        )

        # Generated by GitHub Copilot
        # Hub KPIs for the current hub.stream.*, hub.journey.execution.*, and
        # hub.step.execution.* contracts.
        self.create_counter(
            "hub_stream_started_total",
            "Hub stream starts grouped by tenant, region, and model",
            ["tenant_id", "region", "model"],
        )
        self.create_counter(
            "hub_stream_completed_total",
            "Hub stream completions grouped by tenant, region, task, and completion state",
            ["tenant_id", "region", "task_name", "completion_state"],
        )
        self.create_histogram(
            "hub_stream_latency_ms",
            "Hub stream completion latency in milliseconds",
            ["tenant_id", "region", "task_name"],
            buckets=(10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000),
        )
        self.create_counter(
            "hub_stream_output_characters_total",
            "Hub stream output characters emitted on completion",
            ["tenant_id", "region", "task_name"],
        )
        self.create_counter(
            "hub_stream_output_chunks_total",
            "Hub stream output chunks emitted on completion",
            ["tenant_id", "region", "task_name"],
        )
        self.create_gauge(
            "hub_active_streams",
            "Approximate active Hub streams observed by this consumer instance",
        )
        self.create_counter(
            "hub_journey_execution_total",
            "Hub journey execution lifecycle events grouped by status",
            ["tenant_id", "region", "status"],
        )
        self.create_histogram(
            "hub_journey_total_steps",
            "Total steps declared per Hub journey execution",
            ["tenant_id", "region"],
            buckets=(1, 2, 3, 5, 10, 20, 50, 100),
        )
        self.create_counter(
            "hub_journey_steps_total",
            "Hub journey step totals grouped by outcome",
            ["tenant_id", "region", "outcome"],
        )
        self.create_counter(
            "hub_step_execution_total",
            "Hub step execution lifecycle events grouped by status",
            ["tenant_id", "region", "status"],
        )
        self.create_counter(
            "hub_step_retry_total",
            "Hub step retries grouped by retry type",
            ["tenant_id", "region", "retry_type"],
        )
        self.create_histogram(
            "hub_step_execution_latency_ms",
            "Hub step execution latency in milliseconds",
            ["tenant_id", "region"],
            buckets=(10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 300000),
        )
        self.create_histogram(
            "hub_step_output_length",
            "Hub step output length in characters",
            ["tenant_id", "region"],
            buckets=(0, 100, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100000),
        )

        # Connectors KPIs.
        # DISABLED — backing connectors.call.* / connectors.residency.* /
        # connectors.response.* / connectors.rate_limited events are not flowing yet.
        # Only the per-module end-to-end lag histogram is kept.
        # self.create_counter(
        #     "connectors_calls_total",
        #     "Connector calls grouped by status",
        #     ["status"],
        # )
        # self.create_histogram(
        #     "connectors_latency_ms",
        #     "Connector call latency in milliseconds",
        #     buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000),
        # )
        # self.create_counter("connectors_residency_denied_total", "Connector residency denials")
        # self.create_counter("connectors_response_filtered_total", "Connector response filtered count")
        # self.create_counter("connectors_rate_limited_total", "Connector rate limited count")

        # Memory KPIs.
        # DISABLED — backing events (memory.search.*, memory.cache.*,
        # memory.model_version.changed, memory.index_version.changed,
        # memory.access.denied) are not in the current Memory event
        # contract. Re-enable alongside the matching handlers in
        # record_event_kpis() if these event types start flowing.
        # self.create_counter(
        #     "memory_search_total",
        #     "Memory search events grouped by status",
        #     ["status"],
        # )
        # self.create_histogram(
        #     "memory_search_latency_ms",
        #     "Memory search latency in milliseconds",
        #     buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000),
        # )
        # self.create_counter(
        #     "memory_cache_total",
        #     "Memory cache hit/miss counts",
        #     ["result"],
        # )
        # self.create_counter("memory_model_switch_total", "Memory model version switch count")
        # self.create_counter("memory_index_switch_total", "Memory index version switch count")
        # self.create_counter("memory_access_denied_total", "Memory access denied count")

        # ── Memory API surface ─────────────────────────────────────────
        self.create_counter(
            "memory_api_requests_total",
            "Memory API requests received",
            ["tenant_id", "region", "http_method", "path", "status"],
        )
        self.create_counter(
            "memory_api_responses_total",
            "Memory API responses sent",
            ["tenant_id", "region", "http_method", "path", "status_code"],
        )
        self.create_histogram(
            "memory_api_request_duration_ms",
            "Memory API request handler duration",
            ["tenant_id", "region", "http_method", "path"],
            buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000),
        )
        self.create_counter(
            "memory_api_health_checks_total",
            "Memory API health check calls",
        )

        # ── Memory Auth ────────────────────────────────────────────────
        self.create_counter(
            "memory_auth_validations_total",
            "Memory JWT/OAuth token validations",
            ["tenant_id", "region", "status", "error_reason"],
        )

        # ── Memory Tenant config ───────────────────────────────────────
        self.create_counter(
            "memory_tenant_config_lookups_total",
            "Memory tenant configuration lookups",
            ["tenant_id", "region", "classification_context", "language", "status"],
        )

        # ── Memory Ingestion pipeline ──────────────────────────────────
        self.create_counter(
            "memory_ingestion_requests_total",
            "Memory document ingestion requests received",
            ["tenant_id", "region", "classification_context", "language"],
        )
        self.create_counter(
            "memory_ingestion_files_rejected_total",
            "Memory ingestion files rejected (format, size, zip)",
            ["tenant_id", "region", "rejection_reason"],
        )
        self.create_counter(
            "memory_ingestion_duplicates_total",
            "Memory ingestion duplicate documents detected",
            ["tenant_id", "region"],
        )
        self.create_counter(
            "memory_ingestion_pending_total",
            "Memory ingestion documents queued for async processing",
            ["tenant_id", "region", "classification_context"],
        )
        self.create_counter(
            "memory_ingestion_completed_total",
            "Memory ingestion documents successfully stored in vector store",
            ["tenant_id", "region", "classification_context"],
        )
        self.create_counter(
            "memory_ingestion_failed_total",
            "Memory ingestion pipeline failures grouped by failed step",
            ["tenant_id", "region", "failed_step"],
        )
        self.create_histogram(
            "memory_ingestion_pipeline_duration_ms",
            "Memory ingestion end-to-end pipeline duration",
            ["tenant_id", "region", "classification_context"],
            buckets=(100, 500, 1000, 2500, 5000, 10000, 30000, 60000, 120000, 300000),
        )
        self.create_histogram(
            "memory_ingestion_chunks_per_doc",
            "Chunk count produced per ingested document",
            ["tenant_id", "region"],
            buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500),
        )
        self.create_counter(
            "memory_ingestion_dlq_routed_total",
            "Memory ingestion events routed to Dead Letter Queue",
            ["tenant_id", "region"],
        )
        self.create_counter(
            "memory_ingestion_amendments_total",
            "Memory ingestion amendments detected, grouped by mapping type",
            ["tenant_id", "region", "mapping_type"],
        )

        # Ingestion sub-step metrics.
        self.create_counter(
            "memory_ingestion_parsing_total",
            "Memory ingestion document parsing events",
            ["tenant_id", "region", "file_format", "status"],
        )
        self.create_counter(
            "memory_ingestion_embedding_total",
            "Memory ingestion embedding generation events",
            ["tenant_id", "region", "embedding_model", "status"],
        )
        self.create_histogram(
            "memory_ingestion_embedding_duration_ms",
            "Memory ingestion embedding generation duration",
            ["tenant_id", "region", "embedding_model"],
            buckets=(50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000),
        )
        self.create_counter(
            "memory_ingestion_kafka_publish_total",
            "Memory ingestion Kafka publish events",
            ["tenant_id", "region", "status"],
        )
        self.create_counter(
            "memory_ingestion_minio_uploads_total",
            "Memory ingestion MinIO uploads completed",
            ["tenant_id", "region"],
        )
        self.create_histogram(
            "memory_ingestion_minio_upload_bytes",
            "Memory ingestion uploaded file size in bytes",
            ["tenant_id", "region"],
            buckets=(1024, 10240, 102400, 1048576, 10485760, 104857600, 1073741824),
        )

        # ── Memory Retrieval pipeline ──────────────────────────────────
        self.create_counter(
            "memory_retrieval_requests_total",
            "Memory retrieval requests received",
            ["tenant_id", "region", "retrieval_method"],
        )
        self.create_counter(
            "memory_retrieval_completed_total",
            "Memory retrieval requests completed",
            ["tenant_id", "region", "retrieval_method", "cache_used"],
        )
        self.create_counter(
            "memory_retrieval_failed_total",
            "Memory retrieval failures grouped by failed step",
            ["tenant_id", "region", "failed_step"],
        )
        self.create_histogram(
            "memory_retrieval_pipeline_duration_ms",
            "Memory retrieval end-to-end pipeline duration",
            ["tenant_id", "region", "retrieval_method"],
            buckets=(50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000),
        )
        self.create_counter(
            "memory_retrieval_cache_total",
            "Memory retrieval cache outcomes (hit/miss/stored)",
            ["tenant_id", "region", "result"],
        )
        self.create_histogram(
            "memory_retrieval_vector_search_duration_ms",
            "Memory retrieval Milvus vector search duration",
            ["tenant_id", "region", "retrieval_method"],
            buckets=(10, 25, 50, 100, 250, 500, 1000, 2500, 5000),
        )
        self.create_histogram(
            "memory_retrieval_reranking_duration_ms",
            "Memory retrieval LLM reranking duration",
            ["tenant_id", "region"],
            buckets=(50, 100, 250, 500, 1000, 2500, 5000, 10000),
        )
        self.create_histogram(
            "memory_retrieval_llm_summary_duration_ms",
            "Memory retrieval LLM answer synthesis duration",
            ["tenant_id", "region"],
            buckets=(100, 250, 500, 1000, 2500, 5000, 10000, 30000),
        )
        self.create_counter(
            "memory_retrieval_dedup_removed_total",
            "Memory retrieval near-duplicate chunks removed",
            ["tenant_id", "region"],
        )

        # ── Memory Project lifecycle ───────────────────────────────────
        self.create_counter(
            "memory_project_init_total",
            "Memory project initialization events",
            ["tenant_id", "region", "classification_context", "status"],
        )
        self.create_counter(
            "memory_project_duplicates_total",
            "Memory project name duplicates detected",
            ["tenant_id", "region", "classification_context"],
        )
        self.create_counter(
            "memory_project_milvus_rollbacks_total",
            "Memory project Milvus collection rollbacks",
            ["tenant_id", "region", "rollback_reason"],
        )

        # ── Memory Method One (Standard Approach) ──────────────────────
        self.create_counter(
            "memory_method_one_retrievals_total",
            "Method One retrieval pipeline completions",
            ["tenant_id", "region", "status"],
        )
        self.create_histogram(
            "memory_method_one_pipeline_duration_ms",
            "Method One end-to-end pipeline duration",
            ["tenant_id", "region"],
            buckets=(100, 250, 500, 1000, 2500, 5000, 10000, 30000),
        )
        self.create_histogram(
            "memory_method_one_sa_selection_duration_ms",
            "Method One Standard Approach selection duration",
            ["tenant_id", "region"],
            buckets=(50, 100, 250, 500, 1000, 2500, 5000, 10000),
        )

        # ── Memory ARC retrieval pipeline ──────────────────────────────
        self.create_histogram(
            "memory_arc_step_duration_ms",
            "ARC retrieval pipeline per-step duration",
            ["tenant_id", "region", "step"],
            buckets=(50, 100, 250, 500, 1000, 2500, 5000, 10000),
        )
        self.create_histogram(
            "memory_arc_pipeline_duration_ms",
            "ARC retrieval end-to-end pipeline duration",
            ["tenant_id", "region"],
            buckets=(500, 1000, 2500, 5000, 10000, 30000, 60000),
        )
        self.create_counter(
            "memory_arc_completions_total",
            "ARC retrieval pipeline completions",
            ["tenant_id", "region"],
        )

        # ── Memory LLM token usage (shared across ingestion/retrieval) ─
        self.create_counter(
            "memory_llm_tokens_total",
            "Memory LLM token consumption by purpose, model, and token type",
            ["tenant_id", "region", "purpose", "llm_model", "token_type"],
        )
        self.create_histogram(
            "memory_llm_call_duration_ms",
            "Memory LLM call duration by purpose and model",
            ["tenant_id", "region", "purpose", "llm_model"],
            buckets=(50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000),
        )

        # ── Memory pipeline checkpoint counters ───────────────────────
        # Generic step counters capture intermediate funnel events that
        # don't warrant a dedicated metric on their own but are useful
        # for stage-by-stage drop-off analysis. Steps:
        #   ingestion: zip_extracted, kafka_published, kafka_consumed,
        #              chunking_completed, topic_assigned, version_marked
        #   retrieval: query_normalized, source_id_resolved,
        #              collection_resolved
        self.create_counter(
            "memory_ingestion_step_total",
            "Memory ingestion pipeline step completions",
            ["tenant_id", "region", "step"],
        )
        self.create_counter(
            "memory_retrieval_step_total",
            "Memory retrieval pipeline step completions",
            ["tenant_id", "region", "step"],
        )
        self.create_histogram(
            "memory_ingestion_zip_files_extracted",
            "Files extracted per ingestion ZIP",
            ["tenant_id", "region"],
            buckets=(1, 5, 10, 25, 50, 100, 250, 500),
        )
        self.create_counter(
            "memory_ingestion_chunking_total",
            "Memory ingestion chunking completions by strategy",
            ["tenant_id", "region", "chunking_strategy"],
        )
        self.create_counter(
            "memory_ingestion_topic_assignments_total",
            "Memory ingestion topic assignments by model",
            ["tenant_id", "region", "topic_model"],
        )
        self.create_counter(
            "memory_ingestion_versions_marked_total",
            "Memory ingestion document version marks (deprecations)",
            ["tenant_id", "region"],
        )
        self.create_counter(
            "memory_project_milvus_collections_created_total",
            "Memory project Milvus collections created",
            ["tenant_id", "region"],
        )
        self.create_counter(
            "memory_method_one_started_total",
            "Method One retrieval pipeline starts",
            ["tenant_id", "region"],
        )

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

        # ── Canvas project lifecycle (extended) ────────────────────────
        self.create_counter(
            "canvas_project_created_total",
            "Canvas projects created",
            ["tenant_id", "region"],
        )
        self.create_counter(
            "canvas_project_failed_total",
            "Canvas project operation failures (creation, update, etc.)",
            ["tenant_id", "region"],
        )

        # ── Canvas journey lifecycle ───────────────────────────────────
        self.create_counter(
            "canvas_journey_created_total",
            "Canvas journeys created",
            ["tenant_id", "region"],
        )
        self.create_histogram(
            "canvas_journey_phase_count",
            "Phases declared per created journey",
            ["tenant_id", "region"],
            buckets=(1, 2, 3, 5, 10, 20, 50),
        )
        self.create_histogram(
            "canvas_journey_step_count",
            "Steps declared per created journey",
            ["tenant_id", "region"],
            buckets=(1, 5, 10, 25, 50, 100, 250),
        )
        self.create_counter(
            "canvas_journey_phase_total",
            "Canvas journey phase lifecycle events grouped by action",
            ["tenant_id", "region", "action"],
        )
        self.create_counter(
            "canvas_journey_step_total",
            "Canvas journey step lifecycle events grouped by action",
            ["tenant_id", "region", "action"],
        )
        self.create_counter(
            "canvas_journey_step_members_total",
            "Canvas journey step team membership changes",
            ["tenant_id", "region", "action"],
        )
        self.create_counter(
            "canvas_journey_step_failures_total",
            "Canvas journey step creation failures",
            ["tenant_id", "region"],
        )

        # ── Canvas task failures ───────────────────────────────────────
        self.create_counter(
            "canvas_task_assign_failed_total",
            "Canvas task assignment failures",
            ["tenant_id", "region", "task_type"],
        )

        # ── Canvas chat sessions ───────────────────────────────────────
        self.create_counter(
            "canvas_sessions_total",
            "Canvas chat session lifecycle events grouped by action",
            ["tenant_id", "region", "session_type", "action"],
        )
        self.create_counter(
            "canvas_session_failures_total",
            "Canvas chat session creation failures",
            ["tenant_id", "region", "session_type"],
        )

        # Marketplace KPIs.
        # DISABLED — backing marketplace.asset.* / marketplace.agent.* events are
        # not flowing yet. Only the per-module end-to-end lag histogram is kept.
        # self.create_counter("marketplace_asset_installed_total", "Marketplace asset installs")
        # self.create_counter("marketplace_asset_rollback_total", "Marketplace rollbacks")
        # self.create_counter("marketplace_asset_approved_total", "Marketplace asset approvals")
        # self.create_counter("marketplace_asset_deprecated_total", "Marketplace asset deprecations")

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

    # Pre-compiled regexes — module-level constants would be slightly faster but
    # keeping them adjacent to the function that uses them aids readability.
    _PATH_UUID_RE = re.compile(
        r"/[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
    )
    _PATH_PREFIXED_ID_RE = re.compile(r"/[a-zA-Z]{2,}[-_][0-9a-zA-Z][0-9a-zA-Z\-_]{3,}")
    _PATH_NUMERIC_RE = re.compile(r"/\d+")
    _PATH_HEX_RE = re.compile(r"/[0-9a-fA-F]{16,}")

    @staticmethod
    def _normalize_path(value: Any, default: str = "unknown") -> str:
        """Collapse dynamic path segments to route templates.

        Why: raw URL paths embed entity IDs (ingestion_id, project_id, UUIDs)
        which would create one Prometheus series per request — unbounded
        cardinality that wrecks the TSDB. We collapse those segments to
        :uuid / :id / :hex tokens so all variants of the same route share
        a single series.

        Examples:
            /v1/ingestions/ing-001-abc       -> /v1/ingestions/:id
            /v1/projects/550e8400-e29b-...   -> /v1/projects/:uuid
            /v1/runs/12345                   -> /v1/runs/:id
            /v1/files/deadbeef0123456789ab   -> /v1/files/:hex
        """
        if value is None:
            return default
        path = str(value).strip()
        if not path:
            return default
        path = MetricsCollector._PATH_UUID_RE.sub("/:uuid", path)
        path = MetricsCollector._PATH_HEX_RE.sub("/:hex", path)
        path = MetricsCollector._PATH_PREFIXED_ID_RE.sub("/:id", path)
        path = MetricsCollector._PATH_NUMERIC_RE.sub("/:id", path)
        return path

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
            (self._active_runs, "hub_active_streams"),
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

            # Per-model token amount + cost for *.token_usage / llm.usage.recorded events.
            # Pricing is computed during ingestion (processors). Here we just fan out to
            # Prometheus with [model, tenant_id, region] for cost dashboards, plus a
            # parallel [user_id, model, tenant_id, region] series for per-user chargeback.
            lowered_type = event_type.lower()
            if (
                "token_usage" in lowered_type
                or "usage.recorded" in lowered_type
                or "spend.recorded" in lowered_type
                or lowered_type.endswith(".token.usage")
            ):
                tenant_id = self._safe_str(event.get("tenant_id"))
                user_id = self._safe_str(
                    event.get("user_id_hash") or event.get("user_id"),
                    default="unknown",
                )
                model = self._safe_str(
                    payload.get("model_name")
                    or payload.get("llm_model")
                    or payload.get("embedding_model"),
                )
                total_tokens = payload.get("total_tokens")
                if total_tokens is None and isinstance(token_count, int):
                    total_tokens = token_count
                if isinstance(total_tokens, (int, float)) and total_tokens >= 0:
                    self.increment(
                        "platform_token_amount_total",
                        value=float(total_tokens),
                        labels={"model": model, "tenant_id": tenant_id, "region": region},
                    )
                    self.increment(
                        "platform_token_amount_by_user_total",
                        value=float(total_tokens),
                        labels={"user_id": user_id, "model": model, "tenant_id": tenant_id, "region": region},
                    )
                cost_usd = payload.get("cost_usd") or payload.get("spend_usd")
                if isinstance(cost_usd, (int, float)) and cost_usd >= 0:
                    self.increment(
                        "platform_token_cost_usd_total",
                        value=float(cost_usd),
                        labels={"model": model, "tenant_id": tenant_id, "region": region},
                    )
                    self.increment(
                        "platform_token_cost_usd_by_user_total",
                        value=float(cost_usd),
                        labels={"user_id": user_id, "model": model, "tenant_id": tenant_id, "region": region},
                    )
                caller = self._safe_str(payload.get("product_caller"), default="unknown")
                if caller != "unknown":
                    self.increment(
                        "platform_token_cost_usd_by_caller_total",
                        value=float(cost_usd) if isinstance(cost_usd, (int, float)) and cost_usd >= 0 else 0.0,
                        labels={"caller": caller, "tenant_id": tenant_id, "region": region},
                    )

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

            # Generated by GitHub Copilot
            # Hub KPIs derived from the current hub event contracts.
            tenant_id = self._safe_str(event.get("tenant_id"))
            if event_type == "hub.stream.started":
                model = self._safe_str(payload.get("model"))
                self.increment(
                    "hub_stream_started_total",
                    labels={"tenant_id": tenant_id, "region": region, "model": model},
                )

                run_id = self._safe_str(event.get("run_id"), default="")
                if run_id:
                    self._active_runs[run_id] = time.time()
                    self.set_gauge("hub_active_streams", float(len(self._active_runs)))

            if event_type == "hub.stream.completed":
                task_name = self._safe_str(payload.get("task_name"))
                is_task_complete = payload.get("is_task_complete")
                if is_task_complete is True:
                    completion_state = "complete"
                elif is_task_complete is False:
                    completion_state = "incomplete"
                else:
                    completion_state = "unknown"

                self.increment(
                    "hub_stream_completed_total",
                    labels={
                        "tenant_id": tenant_id,
                        "region": region,
                        "task_name": task_name,
                        "completion_state": completion_state,
                    },
                )

                run_id = self._safe_str(event.get("run_id"), default="")
                if run_id and run_id in self._active_runs:
                    del self._active_runs[run_id]
                    self.set_gauge("hub_active_streams", float(len(self._active_runs)))

                stream_latency_ms = payload.get("latency_ms")
                if not isinstance(stream_latency_ms, (int, float)):
                    stream_latency_ms = latency_ms
                if isinstance(stream_latency_ms, (int, float)) and stream_latency_ms >= 0:
                    self.observe(
                        "hub_stream_latency_ms",
                        float(stream_latency_ms),
                        labels={"tenant_id": tenant_id, "region": region, "task_name": task_name},
                    )

                total_characters = _to_int_or_none(payload.get("total_characters"))
                if total_characters is not None and total_characters >= 0:
                    self.increment(
                        "hub_stream_output_characters_total",
                        value=float(total_characters),
                        labels={"tenant_id": tenant_id, "region": region, "task_name": task_name},
                    )

                total_chunks = _to_int_or_none(payload.get("total_chunks"))
                if total_chunks is not None and total_chunks >= 0:
                    self.increment(
                        "hub_stream_output_chunks_total",
                        value=float(total_chunks),
                        labels={"tenant_id": tenant_id, "region": region, "task_name": task_name},
                    )

            if event_type in ("hub.journey.execution.started", "hub.journey.execution.completed"):
                journey_status = "started" if event_type.endswith(".started") else "completed"
                self.increment(
                    "hub_journey_execution_total",
                    labels={"tenant_id": tenant_id, "region": region, "status": journey_status},
                )

                total_steps = _to_int_or_none(payload.get("total_steps"))
                if total_steps is not None and total_steps >= 0:
                    self.observe(
                        "hub_journey_total_steps",
                        float(total_steps),
                        labels={"tenant_id": tenant_id, "region": region},
                    )

                if event_type == "hub.journey.execution.completed":
                    for outcome, payload_key in (
                        ("completed", "steps_completed"),
                        ("failed", "steps_failed"),
                        ("skipped", "steps_skipped"),
                    ):
                        step_count = _to_int_or_none(payload.get(payload_key))
                        if step_count is not None and step_count >= 0:
                            self.increment(
                                "hub_journey_steps_total",
                                value=float(step_count),
                                labels={"tenant_id": tenant_id, "region": region, "outcome": outcome},
                            )

            if event_type.startswith("hub.step.execution."):
                step_status = event_type.rsplit(".", 1)[-1]
                self.increment(
                    "hub_step_execution_total",
                    labels={"tenant_id": tenant_id, "region": region, "status": step_status},
                )

                if event_type == "hub.step.execution.completed":
                    step_latency_ms = payload.get("duration_ms")
                    if not isinstance(step_latency_ms, (int, float)):
                        step_latency_ms = payload.get("latency_ms")
                    if not isinstance(step_latency_ms, (int, float)):
                        step_latency_ms = latency_ms
                    if isinstance(step_latency_ms, (int, float)) and step_latency_ms >= 0:
                        self.observe(
                            "hub_step_execution_latency_ms",
                            float(step_latency_ms),
                            labels={"tenant_id": tenant_id, "region": region},
                        )

                    output_length = _to_int_or_none(payload.get("output_length"))
                    if output_length is not None and output_length >= 0:
                        self.observe(
                            "hub_step_output_length",
                            float(output_length),
                            labels={"tenant_id": tenant_id, "region": region},
                        )

                if event_type == "hub.step.execution.retry":
                    retry_type = self._safe_str(payload.get("retry_type"))
                    self.increment(
                        "hub_step_retry_total",
                        labels={"tenant_id": tenant_id, "region": region, "retry_type": retry_type},
                    )

            # Connectors KPIs
            # DISABLED — backing connectors.call.* / connectors.residency.* /
            # connectors.response.* / connectors.rate_limited events are not flowing
            # yet. End-to-end lag is still recorded via connectors_event_end_to_end_lag_ms.
            # if event_type.startswith("connectors.call."):
            #     self.increment("connectors_calls_total", labels={"status": status})
            #     if event_type == "connectors.call.completed" and isinstance(latency_ms, (int, float)):
            #         self.observe("connectors_latency_ms", float(latency_ms))
            #
            # if event_type == "connectors.residency.denied":
            #     self.increment("connectors_residency_denied_total")
            # if event_type == "connectors.response.filtered":
            #     self.increment("connectors_response_filtered_total")
            # if event_type == "connectors.rate_limited":
            #     self.increment("connectors_rate_limited_total")

            # Memory KPIs
            # DISABLED — backing events (memory.search.*, memory.cache.*,
            # memory.model_version.changed, memory.index_version.changed,
            # memory.access.denied) are not in the current Memory event
            # contract. Re-enable alongside the matching metric registrations
            # in _init_default_metrics() if these event types start flowing.
            # if event_type in ("memory.search.executed", "memory.search.failed", "memory.search.truncated"):
            #     self.increment("memory_search_total", labels={"status": status})
            #     if event_type == "memory.search.executed" and isinstance(latency_ms, (int, float)):
            #         self.observe("memory_search_latency_ms", float(latency_ms))
            #
            # if event_type == "memory.cache.hit":
            #     self.increment("memory_cache_total", labels={"result": "hit"})
            # if event_type == "memory.cache.miss":
            #     self.increment("memory_cache_total", labels={"result": "miss"})
            # if event_type == "memory.model_version.changed":
            #     self.increment("memory_model_switch_total")
            # if event_type == "memory.index_version.changed":
            #     self.increment("memory_index_switch_total")
            # if event_type == "memory.access.denied":
            #     self.increment("memory_access_denied_total")

            # Memory KPIs — driven by the current memory.* event contract.
            if event_type.startswith("memory."):
                mem_tenant = self._safe_str(event.get("tenant_id"))
                mem_region = self._safe_str(event.get("region"))
                mem_payload = event.get("payload_summary") or event.get("payload") or {}

                # ── API surface ─────────────────────────────────────────
                if event_type == "memory.api.request.received":
                    self.increment(
                        "memory_api_requests_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "http_method": self._safe_str(mem_payload.get("http_method")),
                            "path": self._normalize_path(mem_payload.get("path")),
                            "status": status,
                        },
                    )
                elif event_type == "memory.api.response.sent":
                    method_label = self._safe_str(mem_payload.get("http_method"))
                    path_label = self._normalize_path(mem_payload.get("path"))
                    self.increment(
                        "memory_api_responses_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "http_method": method_label,
                            "path": path_label,
                            "status_code": self._safe_str(mem_payload.get("status_code")),
                        },
                    )
                    duration_ms = mem_payload.get("duration_ms")
                    if isinstance(duration_ms, (int, float)) and duration_ms >= 0:
                        self.observe(
                            "memory_api_request_duration_ms",
                            float(duration_ms),
                            labels={
                                "tenant_id": mem_tenant,
                                "region": mem_region,
                                "http_method": method_label,
                                "path": path_label,
                            },
                        )
                elif event_type == "memory.api.health.check":
                    self.increment("memory_api_health_checks_total")

                # ── Auth ────────────────────────────────────────────────
                elif event_type in ("memory.auth.token.validated", "memory.auth.token.failed"):
                    auth_status = "success" if event_type.endswith(".validated") else "failure"
                    self.increment(
                        "memory_auth_validations_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "status": auth_status,
                            "error_reason": self._safe_str(mem_payload.get("error_reason"), default="none"),
                        },
                    )

                # ── Tenant config ──────────────────────────────────────
                elif event_type in ("memory.tenant.config.validated", "memory.tenant.config.not_found"):
                    tenant_status = "success" if event_type.endswith(".validated") else "failure"
                    self.increment(
                        "memory_tenant_config_lookups_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "classification_context": self._safe_str(mem_payload.get("classification_context")),
                            "language": self._safe_str(mem_payload.get("language")),
                            "status": tenant_status,
                        },
                    )

                # ── Ingestion: high-level lifecycle ────────────────────
                elif event_type == "memory.ingestion.request.received":
                    self.increment(
                        "memory_ingestion_requests_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "classification_context": self._safe_str(mem_payload.get("classification_context")),
                            "language": self._safe_str(mem_payload.get("language")),
                        },
                    )
                elif event_type == "memory.ingestion.file.rejected":
                    self.increment(
                        "memory_ingestion_files_rejected_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "rejection_reason": self._safe_str(mem_payload.get("rejection_reason")),
                        },
                    )
                elif event_type == "memory.ingestion.duplicate.detected":
                    self.increment(
                        "memory_ingestion_duplicates_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region},
                    )
                elif event_type == "memory.ingestion.status.pending":
                    self.increment(
                        "memory_ingestion_pending_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "classification_context": self._safe_str(mem_payload.get("classification_context")),
                        },
                    )
                elif event_type == "memory.ingestion.completed":
                    classification = self._safe_str(mem_payload.get("classification_context"))
                    self.increment(
                        "memory_ingestion_completed_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "classification_context": classification},
                    )
                    total_lat = mem_payload.get("total_latency_ms")
                    if isinstance(total_lat, (int, float)) and total_lat >= 0:
                        self.observe(
                            "memory_ingestion_pipeline_duration_ms",
                            float(total_lat),
                            labels={"tenant_id": mem_tenant, "region": mem_region, "classification_context": classification},
                        )
                    chunk_count = mem_payload.get("chunk_count")
                    if isinstance(chunk_count, (int, float)) and chunk_count >= 0:
                        self.observe(
                            "memory_ingestion_chunks_per_doc",
                            float(chunk_count),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )
                elif event_type == "memory.ingestion.failed":
                    self.increment(
                        "memory_ingestion_failed_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "failed_step": self._safe_str(mem_payload.get("failed_step")),
                        },
                    )
                elif event_type == "memory.ingestion.dlq.routed":
                    self.increment(
                        "memory_ingestion_dlq_routed_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region},
                    )

                # ── Ingestion: amendments ──────────────────────────────
                elif event_type == "memory.ingestion.amendment.detected":
                    self.increment(
                        "memory_ingestion_amendments_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "mapping_type": "auto"},
                    )
                elif event_type == "memory.ingestion.mapping.json":
                    self.increment(
                        "memory_ingestion_amendments_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "mapping_type": "json"},
                    )
                elif event_type == "memory.ingestion.mapping.legacy":
                    self.increment(
                        "memory_ingestion_amendments_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "mapping_type": "legacy"},
                    )

                # ── Ingestion: sub-step events ─────────────────────────
                elif event_type in (
                    "memory.ingestion.document.parsing.started",
                    "memory.ingestion.document.parsing.completed",
                    "memory.ingestion.document.parsing.failed",
                ):
                    parsing_status = (
                        "started" if event_type.endswith(".started")
                        else "success" if event_type.endswith(".completed")
                        else "failure"
                    )
                    self.increment(
                        "memory_ingestion_parsing_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "file_format": self._safe_str(mem_payload.get("file_format")),
                            "status": parsing_status,
                        },
                    )
                elif event_type in ("memory.ingestion.embedding.completed", "memory.ingestion.embedding.failed"):
                    embedding_status = "success" if event_type.endswith(".completed") else "failure"
                    embedding_model = self._safe_str(mem_payload.get("embedding_model"))
                    self.increment(
                        "memory_ingestion_embedding_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "embedding_model": embedding_model,
                            "status": embedding_status,
                        },
                    )
                    if embedding_status == "success":
                        emb_lat = mem_payload.get("latency_ms")
                        if isinstance(emb_lat, (int, float)) and emb_lat >= 0:
                            self.observe(
                                "memory_ingestion_embedding_duration_ms",
                                float(emb_lat),
                                labels={"tenant_id": mem_tenant, "region": mem_region, "embedding_model": embedding_model},
                            )
                elif event_type in ("memory.ingestion.kafka.event.published", "memory.ingestion.kafka.publish.failed"):
                    publish_status = "success" if event_type.endswith(".published") else "failure"
                    self.increment(
                        "memory_ingestion_kafka_publish_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "status": publish_status},
                    )
                    if publish_status == "success":
                        self.increment(
                            "memory_ingestion_step_total",
                            labels={"tenant_id": mem_tenant, "region": mem_region, "step": "kafka_published"},
                        )
                elif event_type == "memory.ingestion.kafka.event.consumed":
                    self.increment(
                        "memory_ingestion_step_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "step": "kafka_consumed"},
                    )
                elif event_type == "memory.ingestion.minio.upload.completed":
                    self.increment(
                        "memory_ingestion_minio_uploads_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region},
                    )
                    file_size = mem_payload.get("file_size_bytes")
                    if isinstance(file_size, (int, float)) and file_size >= 0:
                        self.observe(
                            "memory_ingestion_minio_upload_bytes",
                            float(file_size),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )
                elif event_type == "memory.ingestion.zip.extracted":
                    self.increment(
                        "memory_ingestion_step_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "step": "zip_extracted"},
                    )
                    extracted = mem_payload.get("extracted_file_count")
                    if isinstance(extracted, (int, float)) and extracted >= 0:
                        self.observe(
                            "memory_ingestion_zip_files_extracted",
                            float(extracted),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )
                elif event_type == "memory.ingestion.chunking.completed":
                    self.increment(
                        "memory_ingestion_chunking_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "chunking_strategy": self._safe_str(mem_payload.get("chunking_strategy")),
                        },
                    )
                    self.increment(
                        "memory_ingestion_step_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "step": "chunking_completed"},
                    )
                elif event_type == "memory.ingestion.topic.assigned":
                    self.increment(
                        "memory_ingestion_topic_assignments_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "topic_model": self._safe_str(mem_payload.get("topic_model")),
                        },
                    )
                    self.increment(
                        "memory_ingestion_step_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "step": "topic_assigned"},
                    )
                elif event_type == "memory.ingestion.version.marked":
                    self.increment(
                        "memory_ingestion_versions_marked_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region},
                    )
                    self.increment(
                        "memory_ingestion_step_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "step": "version_marked"},
                    )

                # ── Retrieval: high-level ─────────────────────────────
                elif event_type == "memory.retrieval.request.received":
                    self.increment(
                        "memory_retrieval_requests_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "retrieval_method": self._safe_str(mem_payload.get("retrieval_method")),
                        },
                    )
                elif event_type == "memory.retrieval.completed":
                    method = self._safe_str(mem_payload.get("retrieval_method"))
                    cache_used = "true" if mem_payload.get("cache_used") else "false"
                    self.increment(
                        "memory_retrieval_completed_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "retrieval_method": method, "cache_used": cache_used},
                    )
                    total_lat = mem_payload.get("total_latency_ms")
                    if isinstance(total_lat, (int, float)) and total_lat >= 0:
                        self.observe(
                            "memory_retrieval_pipeline_duration_ms",
                            float(total_lat),
                            labels={"tenant_id": mem_tenant, "region": mem_region, "retrieval_method": method},
                        )
                elif event_type == "memory.retrieval.failed":
                    self.increment(
                        "memory_retrieval_failed_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "failed_step": self._safe_str(mem_payload.get("failed_step")),
                        },
                    )

                # ── Retrieval: cache outcomes ─────────────────────────
                elif event_type == "memory.retrieval.cache.hit":
                    self.increment(
                        "memory_retrieval_cache_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "result": "hit"},
                    )
                elif event_type == "memory.retrieval.cache.miss":
                    self.increment(
                        "memory_retrieval_cache_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "result": "miss"},
                    )
                elif event_type == "memory.retrieval.result.cached":
                    self.increment(
                        "memory_retrieval_cache_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "result": "stored"},
                    )

                # ── Retrieval: sub-step events ────────────────────────
                elif event_type == "memory.retrieval.vector_search.executed":
                    vs_lat = mem_payload.get("latency_ms")
                    if isinstance(vs_lat, (int, float)) and vs_lat >= 0:
                        self.observe(
                            "memory_retrieval_vector_search_duration_ms",
                            float(vs_lat),
                            labels={
                                "tenant_id": mem_tenant,
                                "region": mem_region,
                                "retrieval_method": self._safe_str(mem_payload.get("retrieval_method")),
                            },
                        )
                elif event_type == "memory.retrieval.reranking.executed":
                    rr_lat = mem_payload.get("latency_ms")
                    if isinstance(rr_lat, (int, float)) and rr_lat >= 0:
                        self.observe(
                            "memory_retrieval_reranking_duration_ms",
                            float(rr_lat),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )
                elif event_type == "memory.retrieval.llm_summary.generated":
                    ls_lat = mem_payload.get("latency_ms")
                    if isinstance(ls_lat, (int, float)) and ls_lat >= 0:
                        self.observe(
                            "memory_retrieval_llm_summary_duration_ms",
                            float(ls_lat),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )
                elif event_type == "memory.retrieval.deduplication.completed":
                    removed = mem_payload.get("removed_count")
                    if isinstance(removed, (int, float)) and removed >= 0:
                        self.increment(
                            "memory_retrieval_dedup_removed_total",
                            value=float(removed),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )
                elif event_type == "memory.retrieval.query.normalized":
                    self.increment(
                        "memory_retrieval_step_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "step": "query_normalized"},
                    )
                elif event_type == "memory.retrieval.source_id.resolved":
                    self.increment(
                        "memory_retrieval_step_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "step": "source_id_resolved"},
                    )
                elif event_type == "memory.retrieval.collection.resolved":
                    self.increment(
                        "memory_retrieval_step_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "step": "collection_resolved"},
                    )

                # ── Project lifecycle ─────────────────────────────────
                elif event_type == "memory.project.init.requested":
                    self.increment(
                        "memory_project_init_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "classification_context": self._safe_str(mem_payload.get("classification_context")),
                            "status": "requested",
                        },
                    )
                elif event_type == "memory.project.metadata.persisted":
                    self.increment(
                        "memory_project_init_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "classification_context": self._safe_str(mem_payload.get("classification_context")),
                            "status": "success",
                        },
                    )
                elif event_type == "memory.project.init.failed":
                    self.increment(
                        "memory_project_init_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "classification_context": self._safe_str(mem_payload.get("classification_context")),
                            "status": "failure",
                        },
                    )
                elif event_type == "memory.project.duplicate.detected":
                    self.increment(
                        "memory_project_duplicates_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "classification_context": self._safe_str(mem_payload.get("classification_context")),
                        },
                    )
                elif event_type == "memory.project.milvus_collection.created":
                    self.increment(
                        "memory_project_milvus_collections_created_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region},
                    )
                elif event_type == "memory.project.milvus_collection.dropped":
                    self.increment(
                        "memory_project_milvus_rollbacks_total",
                        labels={
                            "tenant_id": mem_tenant,
                            "region": mem_region,
                            "rollback_reason": self._safe_str(mem_payload.get("rollback_reason")),
                        },
                    )

                # ── Method One ────────────────────────────────────────
                elif event_type == "memory.method_one.retrieval.started":
                    self.increment(
                        "memory_method_one_started_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region},
                    )
                elif event_type == "memory.method_one.sa.selected":
                    sel_lat = mem_payload.get("selection_latency_ms")
                    if isinstance(sel_lat, (int, float)) and sel_lat >= 0:
                        self.observe(
                            "memory_method_one_sa_selection_duration_ms",
                            float(sel_lat),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )
                elif event_type == "memory.method_one.retrieval.completed":
                    self.increment(
                        "memory_method_one_retrievals_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region, "status": "success"},
                    )
                    total_lat = mem_payload.get("total_latency_ms")
                    if isinstance(total_lat, (int, float)) and total_lat >= 0:
                        self.observe(
                            "memory_method_one_pipeline_duration_ms",
                            float(total_lat),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )

                # ── ARC pipeline ──────────────────────────────────────
                elif event_type in (
                    "memory.arc.query.optimized",
                    "memory.arc.vector.retrieved",
                    "memory.arc.entity.identified",
                    "memory.arc.entity.selected",
                    "memory.arc.companion.loaded",
                    "memory.arc.companion.summarized",
                ):
                    arc_step = event_type.split(".", 2)[2].replace(".", "_")
                    step_lat = mem_payload.get("latency_ms")
                    if isinstance(step_lat, (int, float)) and step_lat >= 0:
                        self.observe(
                            "memory_arc_step_duration_ms",
                            float(step_lat),
                            labels={"tenant_id": mem_tenant, "region": mem_region, "step": arc_step},
                        )
                elif event_type == "memory.arc.result.packaged":
                    self.increment(
                        "memory_arc_completions_total",
                        labels={"tenant_id": mem_tenant, "region": mem_region},
                    )
                    pipeline_lat = mem_payload.get("total_pipeline_latency_ms")
                    if isinstance(pipeline_lat, (int, float)) and pipeline_lat >= 0:
                        self.observe(
                            "memory_arc_pipeline_duration_ms",
                            float(pipeline_lat),
                            labels={"tenant_id": mem_tenant, "region": mem_region},
                        )

                # ── LLM token usage (answer / rerank / embedding /
                #    arc_query_optimizer / arc_entity_selector / method_one_sa)
                elif event_type in (
                    "memory.llm.answer.token_usage",
                    "memory.llm.rerank.token_usage",
                    "memory.llm.embedding.token_usage",
                    "memory.arc.query_optimizer.token_usage",
                    "memory.arc.entity_selector.token_usage",
                    "memory.method_one.sa.token_usage",
                ):
                    purpose = self._safe_str(mem_payload.get("purpose"))
                    llm_model = self._safe_str(
                        mem_payload.get("llm_model") or mem_payload.get("embedding_model")
                    )
                    for token_field, token_type in (
                        ("prompt_tokens", "prompt"),
                        ("completion_tokens", "completion"),
                        ("total_tokens", "total"),
                    ):
                        token_value = mem_payload.get(token_field)
                        if isinstance(token_value, (int, float)) and token_value >= 0:
                            self.increment(
                                "memory_llm_tokens_total",
                                value=float(token_value),
                                labels={
                                    "tenant_id": mem_tenant,
                                    "region": mem_region,
                                    "purpose": purpose,
                                    "llm_model": llm_model,
                                    "token_type": token_type,
                                },
                            )
                    llm_lat = mem_payload.get("latency_ms")
                    if isinstance(llm_lat, (int, float)) and llm_lat >= 0:
                        self.observe(
                            "memory_llm_call_duration_ms",
                            float(llm_lat),
                            labels={
                                "tenant_id": mem_tenant,
                                "region": mem_region,
                                "purpose": purpose,
                                "llm_model": llm_model,
                            },
                        )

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

            # ── Canvas extended events (project.created/.failed, journeys,
            #    sessions, task assign_failed). Producer emits the bare
            #    event_type names (project.*, journey.*, journey_step.*,
            #    session.*); they may arrive on the canvas topic with or
            #    without the "canvas." prefix, so handle both shapes.
            _canvas_event = (
                event_type[len("canvas."):] if event_type.startswith("canvas.") else event_type
            )

            if _canvas_event == "project.created":
                self.increment(
                    "canvas_project_created_total",
                    labels={"tenant_id": tenant_id_label, "region": region_label},
                )
            if _canvas_event == "project.failed":
                self.increment(
                    "canvas_project_failed_total",
                    labels={"tenant_id": tenant_id_label, "region": region_label},
                )

            if _canvas_event == "journey.created":
                self.increment(
                    "canvas_journey_created_total",
                    labels={"tenant_id": tenant_id_label, "region": region_label},
                )
                phase_count = payload.get("phase_count")
                if isinstance(phase_count, (int, float)) and phase_count >= 0:
                    self.observe(
                        "canvas_journey_phase_count",
                        float(phase_count),
                        labels={"tenant_id": tenant_id_label, "region": region_label},
                    )
                step_count = payload.get("step_count")
                if isinstance(step_count, (int, float)) and step_count >= 0:
                    self.observe(
                        "canvas_journey_step_count",
                        float(step_count),
                        labels={"tenant_id": tenant_id_label, "region": region_label},
                    )

            if _canvas_event in ("journey_phase.added", "journey_phase.updated"):
                self.increment(
                    "canvas_journey_phase_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "action": _canvas_event.split(".", 1)[1],
                    },
                )

            if _canvas_event in (
                "journey_step.added",
                "journey_step.updated",
                "journey_step.removed",
            ):
                self.increment(
                    "canvas_journey_step_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "action": _canvas_event.split(".", 1)[1],
                    },
                )

            if _canvas_event in (
                "journey_step.team_member.added",
                "journey_step.team_member.removed",
            ):
                self.increment(
                    "canvas_journey_step_members_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "action": _canvas_event.rsplit(".", 1)[1],
                    },
                )

            if _canvas_event == "journey_step.creation_failed":
                self.increment(
                    "canvas_journey_step_failures_total",
                    labels={"tenant_id": tenant_id_label, "region": region_label},
                )

            if _canvas_event == "task.assign_failed":
                self.increment(
                    "canvas_task_assign_failed_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "task_type": self._safe_str(payload.get("task_type")),
                    },
                )

            if _canvas_event in ("session.created", "session.updated"):
                self.increment(
                    "canvas_sessions_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "session_type": self._safe_str(payload.get("session_type")),
                        "action": _canvas_event.split(".", 1)[1],
                    },
                )
            if _canvas_event == "session.create_failed":
                self.increment(
                    "canvas_session_failures_total",
                    labels={
                        "tenant_id": tenant_id_label,
                        "region": region_label,
                        "session_type": self._safe_str(payload.get("session_type")),
                    },
                )

            # Marketplace KPIs
            # DISABLED — backing marketplace.asset.* / marketplace.agent.* events
            # are not flowing yet. End-to-end lag is still recorded via
            # marketplace_event_end_to_end_lag_ms.
            # if event_type in ("marketplace.agent.installed", "marketplace.asset.installed"):
            #     self.increment("marketplace_asset_installed_total")
            # if event_type in ("marketplace.agent.rollback", "marketplace.asset.rollback"):
            #     self.increment("marketplace_asset_rollback_total")
            # if event_type in ("marketplace.agent.approved", "marketplace.asset.approved"):
            #     self.increment("marketplace_asset_approved_total")
            # if event_type == "marketplace.asset.deprecated":
            #     self.increment("marketplace_asset_deprecated_total")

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

