"""
Kafka Event Consumer

Batch-commit pipeline with two validation gates:
  Stage 1 – Pydantic envelope validation         (EventValidator)
  Stage 2 – Combined schema validation           (SchemaValidator):
              • module JSON Schema (ModuleSchemaValidator)
              • per-event-type Pydantic payload model (PayloadSchemaValidator)
              In strict mode → unknown event_types are rejected.

If any gate fails the event is published to the per-module DLQ topic
(`{module}.dlq`) and the Kafka offset is committed so the consumer never stalls
on a bad message. If both gates pass the event is normalised, anomaly-checked,
and enqueued for batch commit. The committer loop writes:
  • event_fact               (shared ledger)
  • {module}_event_details   (module-specific typed table)
  • normalized_events        (legacy table kept for backward compat)
  • anomalies
"""

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaError
from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.propagate import extract
from opentelemetry.trace import Status, StatusCode

from reinvention_ai_control_tower.anomaly import get_engine
from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.core.metrics import MetricsCollector
from reinvention_ai_control_tower.db_operations.anomalies_db import (
    AnomaliesDB,
)
from reinvention_ai_control_tower.db_operations.database import (
    AsyncSessionLocal,
)
from reinvention_ai_control_tower.db_operations.event_fact_db import EventFactDB
from reinvention_ai_control_tower.db_operations.module_detail_db import ModuleDetailDB
from reinvention_ai_control_tower.db_operations.llm_usage_db import LlmUsageDB
from reinvention_ai_control_tower.ingestion.processors.token_pricing import is_token_usage_event
# === LEGACY normalized_events writer (commented, table retained) ===
# from reinvention_ai_control_tower.db_operations.normalized_events_db import (
#     NormalizedEventsDB,
# )
# === END LEGACY ===
from reinvention_ai_control_tower.ingestion.dlq_publisher import DLQPublisher
from reinvention_ai_control_tower.ingestion.event_validator import (
    EventValidator,
)
from reinvention_ai_control_tower.ingestion.normalizers import (
    event_normalizer,
)
from reinvention_ai_control_tower.ingestion.schema_validator import (
    SchemaValidationError,
    SchemaValidator,
)
from reinvention_ai_control_tower.ingestion.storage.raw_archive import (
    RawArchive,
)

logger = logging.getLogger(__name__)
tracer = trace.get_tracer(__name__)


# Columns that exist on NormalizedEvent (used to filter merged dicts).
_NORMALIZED_EVENT_COLS = frozenset({
    "event_time", "tenant_id", "region", "event_id", "event_type",
    "event_category", "schema_version", "trace_id", "run_id", "step_id",
    "invocation_id", "workflow_id", "tool_id", "connector_id", "artifact_id",
    "memory_id", "asset_id", "document_id", "action_id", "export_id",
    "anomaly_id", "user_id", "actor_type", "status", "error_code",
    "error_message", "latency_ms", "token_count", "byte_count",
    "payload_summary", "ingested_at", "raw_event_ref",
})


def _build_normalized_event_data(
    fact_fields: dict[str, Any],
    detail_fields: dict[str, Any],
) -> dict[str, Any]:
    """
    Merge fact + detail into the flat dict expected by NormalizedEventsDB.

    Renames module_name → event_category and drops columns that aren't on the
    NormalizedEvent ORM model (e.g. raw payload).
    """
    merged = {**fact_fields, **detail_fields}
    merged["event_category"] = merged.pop(
        "module_name", merged.get("event_category")
    )
    return {k: v for k, v in merged.items() if k in _NORMALIZED_EVENT_COLS}


@dataclass
class PendingBatchItem:
    """
    Work unit for the committer loop.

    fact_fields   → event_fact table
    detail_fields → {module}_event_details table (+ NormalizedEvent merge)
    anomaly_data  → anomalies table
    kafka_msg     → Kafka offset commit handle
    parent_ctx    → OTel context captured during _process_message_body so
                    DB INSERTs done later in the committer loop become
                    children of the originating producer's trace.
    """

    fact_fields: dict[str, Any]
    detail_fields: dict[str, Any]
    anomaly_data: list[dict[str, Any]]
    kafka_msg: Any  # confluent_kafka.Message
    parent_ctx: Context | None = None


class EventConsumer:
    """Kafka event consumer for Control Tower"""

    def __init__(
        self,
        topics: list[str],
        validator: EventValidator,
        normalizer: event_normalizer.EventNormalizer,
        raw_archive: RawArchive,
        metrics_collector: MetricsCollector,
    ):
        self.topics = topics
        self.validator = validator
        self.normalizer = normalizer
        self.raw_archive = raw_archive
        self.metrics = metrics_collector
        self.consumer = None
        self.running = False

        # DB operations
        # === LEGACY normalized_events writer (commented, table retained) ===
        # self.events_db = NormalizedEventsDB()
        # === END LEGACY ===
        self.event_fact_db = EventFactDB()
        self.module_detail_db = ModuleDetailDB()
        self.llm_usage_db = LlmUsageDB()

        # Combined Stage-2/3 schema validator (module JSON schema +
        # per-event-type Pydantic payload, strict on unknown event_types).
        self.schema_validator = SchemaValidator(strict_payload=True)

        # Per-module DLQ producer. Lazily created on first failure so a
        # consumer that never sees a bad event never opens a Kafka producer.
        # Module name is derived from the first event_type prefix encountered.
        self._dlq_by_module: dict[str, DLQPublisher] = {}

        # Anomaly detection will be initialized on first use
        self.anomaly_engine = None

        # Batch commit: pending queue and committer task
        self._pending_queue: asyncio.Queue[PendingBatchItem | None] = (
            asyncio.Queue()
        )
        self._committer_task: asyncio.Task[None] | None = None
        # DISABLED — offset-lag poller. Re-enable alongside _lag_poll_loop().
        # self._lag_poll_task: asyncio.Task[None] | None = None
        # self._resubscribe_task: asyncio.Task[None] | None = None  # Not needed for simple topic names

        # Performance tracking
        self.first_event_time = None
        self.last_event_time = None
        self.events_processed_count = 0
        self.anomaly_detection_total_time = 0
        self.validate_normalize_total_time = 0
        self.total_time_to_process_events = 0
        # Timing for "everything else" (poll, commits)
        self.kafka_poll_total_time = 0.0
        self.kafka_commit_total_time = 0.0
        self.db_commit_total_time = 0.0

    async def start(self):
        """Start consuming events from Kafka"""
        config = {
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": settings.KAFKA_CONSUMER_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }

        self.consumer = Consumer(config)
        self.consumer.subscribe(self.topics)
        self.running = True

        logger.info(
            f"Started consuming from topics: {self.topics} "
            f"(batch commit: N={settings.BATCH_COMMIT_SIZE}, "
            f"T={settings.BATCH_COMMIT_MAX_WAIT_S}s)"
        )

        self._committer_task = asyncio.create_task(self._committer_loop())
        # DISABLED — offset-lag poller.
        # self._lag_poll_task = asyncio.create_task(self._lag_poll_loop())
        # self._resubscribe_task = asyncio.create_task(self._resubscribe_loop())  # Not needed for simple topic names

        try:
            while self.running:
                # Time Kafka poll
                poll_start = time.time()
                msg = await asyncio.to_thread(self.consumer.poll, 1.0)
                self.kafka_poll_total_time += time.time() - poll_start

                if msg is None:
                    continue

                error = msg.error()
                if error:
                    if error.code() == KafkaError._PARTITION_EOF:
                        continue
                    if error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        logger.debug(f"Topic not yet available (will retry): {error}")
                        continue
                    logger.error(f"Consumer error: {error}")
                    continue

                value = msg.value()
                if value is not None:
                    await self._process_message(value, msg)
                    # Kafka offset is committed by committer
                    # after batch is persisted

        except Exception as e:
            logger.error(f"Consumer error: {e}", exc_info=True)
        finally:
            self.running = False
            # if self._resubscribe_task:  # Not needed for simple topic names
            #     self._resubscribe_task.cancel()
            #     try:
            #         await self._resubscribe_task
            #     except asyncio.CancelledError:
            #         pass
            # DISABLED — offset-lag poller cleanup.
            # if self._lag_poll_task:
            #     self._lag_poll_task.cancel()
            #     try:
            #         await self._lag_poll_task
            #     except asyncio.CancelledError:
            #         pass
            if self._committer_task:
                await self._committer_task
            await self.stop()

    # Not needed for simple topic names (no regex patterns)
    # async def _resubscribe_loop(self):
    #     """
    #     Periodically resubscribe to topics to pick up newly created topics
    #     that match the regex pattern. This is necessary because confluent-kafka
    #     doesn't automatically detect new topics matching regex patterns.
    #     """
    #     try:
    #         while self.running:
    #             await asyncio.sleep(30)  # Resubscribe every 30 seconds
    #             if self.consumer and self.running:
    #                 try:
    #                     # Resubscribe to the same topic patterns
    #                     await asyncio.to_thread(self.consumer.subscribe, self.topics)
    #                     logger.debug(f"Resubscribed to topics: {self.topics}")
    #                 except Exception as e:
    #                     logger.warning(f"Failed to resubscribe to topics: {e}")
    #     except asyncio.CancelledError:
    #         logger.debug("Resubscribe loop cancelled")
    #         raise

    # ── DLQ helpers ──────────────────────────────────────────────────────────

    def _get_dlq(self, module_name: str) -> DLQPublisher:
        """Lazily construct one DLQ publisher per distinct module."""
        if module_name not in self._dlq_by_module:
            self._dlq_by_module[module_name] = DLQPublisher(module_name)
        return self._dlq_by_module[module_name]

    def _build_source_meta(self, kafka_msg: Any) -> dict[str, Any]:
        return {
            "source_topic": kafka_msg.topic(),
            "source_partition": kafka_msg.partition(),
            "source_offset": kafka_msg.offset(),
            "consumer_group": settings.KAFKA_CONSUMER_GROUP,
        }

    @staticmethod
    def _extract_event_id(original_event: Any) -> str:
        """Return a readable event identifier for logging and DLQ tracing."""
        if isinstance(original_event, dict):
            event_id = original_event.get("event_id")
            return str(event_id) if event_id is not None else "unknown"
        return "unknown"

    def _publish_to_dlq(
        self,
        module_name: str,
        original_event: Any,
        stage: str,
        error_type: str,
        error_detail: str,
        kafka_msg: Any,
    ) -> None:
        event_id = self._extract_event_id(original_event)
        logger.warning(
            "[REJECTED] event_id=%s module=%s stage=%s error_type=%s -> dlq",
            event_id,
            module_name,
            stage,
            error_type,
        )

        # Stamp the active kafka.consume span with rejection metadata so the
        # gate that failed is visible directly in Jaeger (no log dive needed).
        span = trace.get_current_span()
        if span and span.is_recording():
            span.set_attribute("ct.reject.stage", stage)
            span.set_attribute("ct.reject.error_type", error_type)
            span.set_attribute("ct.reject.detail", (error_detail or "")[:500])
            span.set_attribute("ct.reject.module", module_name)
            span.set_status(
                Status(
                    StatusCode.ERROR,
                    description=f"{stage}:{error_type}",
                )
            )

        dlq = self._get_dlq(module_name)
        dlq.publish(
            original_event=original_event,
            stage=stage,
            error_type=error_type,
            error_detail=error_detail,
            source_meta=self._build_source_meta(kafka_msg),
        )
        self.metrics.record_error(
            product="control_tower",
            error_type=f"{stage}:{error_type}",
        )

    # ── Main per-message pipeline ────────────────────────────────────────────
    @staticmethod
    def _extract_kafka_trace_context(kafka_msg: Any):
        """
        Build an OTel Context from a Kafka message's headers so the consumer
        span continues the producer's distributed trace. Returns an empty
        Context when no traceparent header is present (a fresh root span is
        started in that case).
        """
        if not kafka_msg:
            return extract({})
        raw_headers = kafka_msg.headers() or []
        headers = {
            k: (v.decode("utf-8", errors="replace") if isinstance(v, (bytes, bytearray)) else v)
            for k, v in raw_headers
        }
        return extract(headers)

    async def _process_message(self, message: bytes, kafka_msg: Any):
        """
        Process a single message through three validation gates:
          Stage 1 — Pydantic envelope validation
          Stage 2 — Module-level JSON schema (^module\\. pattern + required keys)
          Stage 3 — Per-event-type payload Pydantic schema

        Any gate failure → publish to DLQ topic `{module}.dlq`, commit Kafka
        offset, return (no DB write). On full success → normalize → anomaly →
        enqueue for batch commit.

        A `kafka.consume` span wraps the entire body so every log line emitted
        during processing carries the active trace_id/span_id (stamped onto
        the LogRecord by opentelemetry-instrumentation-logging). When the
        producer included a W3C `traceparent` header, the span continues that
        trace; otherwise a fresh root span is started.
        """
        parent_ctx = self._extract_kafka_trace_context(kafka_msg)
        span_attrs = {
            "messaging.system": "kafka",
            "messaging.operation": "process",
            "messaging.destination.name": kafka_msg.topic() if kafka_msg else "",
            "messaging.kafka.partition": kafka_msg.partition() if kafka_msg else -1,
            "messaging.kafka.offset": kafka_msg.offset() if kafka_msg else -1,
        }
        with tracer.start_as_current_span(
            "kafka.consume",
            context=parent_ctx,
            kind=trace.SpanKind.CONSUMER,
            attributes=span_attrs,
        ):
            await self._process_message_body(message, kafka_msg)

    async def _process_message_body(self, message: bytes, kafka_msg: Any):
        start_time = time.time()

        # Track first event
        if self.first_event_time is None:
            self.first_event_time = start_time
            logger.info(
                "First event received - starting timer at "
                f"{self.first_event_time}"
            )

        event_type = "unknown"
        status = "error"
        fact_fields: dict[str, Any] = {}
        event: dict[str, Any] = {}
        module_name = ""

        try:
            validate_normalized_start = time.time()
            try:
                event = json.loads(message.decode("utf-8"))
            except Exception as exc:
                # Malformed JSON — cannot route to a module DLQ, use 'unknown'.
                self._publish_to_dlq(
                    module_name="unknown",
                    original_event=message,
                    stage="envelope_validation",
                    error_type="MalformedJSON",
                    error_detail=str(exc),
                    kafka_msg=kafka_msg,
                )
                logger.warning("[REJECTED] stage=envelope (malformed JSON): %s", exc)
                return

            payload_trace_id = event.get("trace_id")
            logger.info(
                "[EVENT-RECEIVED] event_id=%s event_type=%s tenant=%s region=%s "
                "run_id=%s trace_id=%s | kafka topic=%s partition=%s offset=%s",
                event.get("event_id", "?"),
                event.get("event_type", "unknown"),
                event.get("tenant_id", "?"),
                event.get("region", "?"),
                event.get("run_id", "?"),
                payload_trace_id or "<none>",
                kafka_msg.topic() if kafka_msg else "?",
                kafka_msg.partition() if kafka_msg else -1,
                kafka_msg.offset() if kafka_msg else -1,
            )
            event_type = event.get("event_type", "unknown")
            module_name = event_type.split(".")[0] if "." in event_type else ""

            # ─── Stage 1: Pydantic envelope validation ──────────────────────
            try:
                validated_event = await self.validator.validate(event)
            except Exception as exc:
                self._publish_to_dlq(
                    module_name=module_name or "unknown",
                    original_event=event,
                    stage="envelope_validation",
                    error_type=type(exc).__name__,
                    error_detail=str(exc),
                    kafka_msg=kafka_msg,
                )
                logger.warning(
                    "[REJECTED] stage=envelope module=%s event_type=%s error=%s",
                    module_name, event_type, exc,
                )
                return

            # ─── Stage 2: Combined schema validation ────────────────────────
            # Runs module JSON Schema + per-event-type Pydantic payload model
            # in one call. SchemaValidationError.sub_stage tells us which
            # sub-check failed so the DLQ envelope keeps the precise reason.
            try:
                self.schema_validator.validate(validated_event, module_name)
            except SchemaValidationError as exc:
                self._publish_to_dlq(
                    module_name=module_name or "unknown",
                    original_event=event,
                    stage="schema_validation",
                    error_type=f"{exc.sub_stage}:{exc.error_type}",
                    error_detail=exc.detail,
                    kafka_msg=kafka_msg,
                )
                logger.warning(
                    "[REJECTED] stage=schema sub=%s module=%s event_type=%s error=%s",
                    exc.sub_stage, module_name, event_type, exc.detail,
                )
                return

            # ─── Normalize: returns {fact_fields, detail_fields} ────────────
            normalized = await self.normalizer.normalize(validated_event)
            fact_fields = normalized["fact_fields"]
            detail_fields = normalized["detail_fields"]

            self.validate_normalize_total_time += (
                time.time() - validate_normalized_start
            )

            # Anomalies in memory; committer persists in batch.
            anomaly_input = _build_normalized_event_data(
                fact_fields, detail_fields
            )

            anomaly_data: list[dict[str, Any]] = []
            if settings.ANOMALY_DETECTION_ENABLED:
                if self.anomaly_engine is None:
                    self.anomaly_engine = await get_engine()
                detect_start = time.time()
                anomaly_data = self.anomaly_engine.get_anomalies(anomaly_input)
                self.anomaly_detection_total_time += (
                    time.time() - detect_start
                )

            # Enqueue for batch commit (no DB or Kafka commit here).
            # Capture the current OTel context so the committer loop can
            # re-attach this item's DB writes to the producer's trace.
            await self._pending_queue.put(
                PendingBatchItem(
                    fact_fields=fact_fields,
                    detail_fields=detail_fields,
                    anomaly_data=anomaly_data,
                    kafka_msg=kafka_msg,
                    parent_ctx=otel_context.get_current(),
                )
            )

            status = "success"

            self.last_event_time = time.time()
            self.events_processed_count += 1

            # Milestone logging
            if self.events_processed_count % 100 == 0:
                self.total_time_to_process_events = (
                    self.last_event_time - self.first_event_time
                )
                throughput = (
                    self.events_processed_count
                    / self.total_time_to_process_events
                )

                logger.info(
                    f"{'=' * 80}\n\n"
                    f"MILESTONE: {self.events_processed_count} "
                    "EVENTS PROCESSED (batch commit)\n"
                    f"{'=' * 80}\n"
                    f"Total Time: {self.total_time_to_process_events:.2f}s | "
                    f"Throughput: {throughput:.0f} events/sec\n"
                    f"Validate + Normalize: "
                    f"{self.validate_normalize_total_time:.2f}s\n"
                    f"Anomaly Detection: "
                    f"{self.anomaly_detection_total_time:.2f}s\n"
                    "DB Store: (in committer)\n"
                    f"Kafka Poll: {self.kafka_poll_total_time:.2f}s\n"
                    f"Kafka Commit (offset): "
                    f"{self.kafka_commit_total_time:.2f}s\n"
                    f"DB Commit: {self.db_commit_total_time:.2f}s\n"
                    f"{'=' * 80}\n\n"
                )

        except Exception as e:
            # Catch-all for unexpected failures *outside* validation gates
            # (e.g. normalizer crash, queue full). Route to DLQ as best effort.
            logger.error(f"Error processing message: {e}", exc_info=True)
            try:
                self._publish_to_dlq(
                    module_name=module_name or "unknown",
                    original_event=event or message,
                    stage="processing_error",
                    error_type=type(e).__name__,
                    error_detail=str(e),
                    kafka_msg=kafka_msg,
                )
            except Exception:
                logger.exception("DLQ publish failed for processing_error")
            self.metrics.record_error(
                product="control_tower", error_type=type(e).__name__
            )

        finally:
            duration = time.time() - start_time
            self.metrics.record_request(
                product="control_tower",
                operation="ingestion",
                status=status,
                duration=duration,
            )

            if status == "success":
                business_status = "unknown"
                if fact_fields:
                    business_status = fact_fields.get("status", "unknown")

                self.metrics.increment(
                    "events_processed_total",
                    labels={"type": event_type, "status": business_status},
                )

    # DISABLED — offset-lag poller. Re-enable together with the gauges in
    # metrics.py (kafka_consumer_lag, kafka_consumer_lag_total) plus the
    # _lag_poll_task wiring in __init__/start/finally.
    # async def _lag_poll_loop(self) -> None:
    #     """
    #     Periodically compute Kafka consumer lag (high watermark - committed
    #     offset) per assigned topic-partition and publish it as a Prometheus
    #     gauge. Runs alongside the committer; never raises.
    #     """
    #     LAG_POLL_INTERVAL_S = 10
    #     try:
    #         while self.running:
    #             await asyncio.sleep(LAG_POLL_INTERVAL_S)
    #             try:
    #                 await self._update_lag_metrics()
    #             except Exception as e:
    #                 logger.warning(f"Failed to update Kafka lag metrics: {e}")
    #     except asyncio.CancelledError:
    #         logger.debug("Lag poll loop cancelled")
    #         raise
    #
    # async def _update_lag_metrics(self) -> None:
    #     """One pass: read assignment, committed offsets, and watermarks."""
    #     if not self.consumer:
    #         return
    #
    #     assigned = await asyncio.to_thread(self.consumer.assignment)
    #     if not assigned:
    #         return
    #
    #     # Batched committed() call for all assigned partitions.
    #     committed = await asyncio.to_thread(self.consumer.committed, assigned, 5)
    #
    #     topic_totals: dict[str, int] = {}
    #     for tp in committed:
    #         try:
    #             _low, high = await asyncio.to_thread(
    #                 self.consumer.get_watermark_offsets, tp, 5, True
    #             )
    #         except Exception:
    #             continue
    #
    #         # OFFSET_INVALID (-1001) means no commit yet — treat as 0.
    #         committed_offset = tp.offset if tp.offset is not None and tp.offset >= 0 else 0
    #         lag = max(int(high) - int(committed_offset), 0)
    #
    #         self.metrics.set_gauge(
    #             "kafka_consumer_lag",
    #             float(lag),
    #             labels={"topic": tp.topic, "partition": str(tp.partition)},
    #         )
    #         topic_totals[tp.topic] = topic_totals.get(tp.topic, 0) + lag
    #
    #     for topic, total in topic_totals.items():
    #         self.metrics.set_gauge(
    #             "kafka_consumer_lag_total",
    #             float(total),
    #             labels={"topic": topic},
    #         )

    # event_category → per-module Prometheus metric name.
    _MODULE_LAG_METRIC = {
        "hub":          "hub_event_end_to_end_lag_ms",
        "canvas":       "canvas_event_end_to_end_lag_ms",
        "tools":        "tools_event_end_to_end_lag_ms",
        "connectors":   "connectors_event_end_to_end_lag_ms",
        "memory":       "memory_event_end_to_end_lag_ms",
        "marketplace":  "marketplace_event_end_to_end_lag_ms",
        "controltower": "controltower_event_end_to_end_lag_ms",
    }

    def _record_message_lag(
        self,
        merged_event: dict[str, Any],
        now_ms: float,
    ) -> None:
        """
        End-to-end lag in milliseconds: now - event.event_time, observed into
        the per-module histogram (e.g. canvas_event_end_to_end_lag_ms).
        Errors are swallowed — lag instrumentation must never break ingestion.
        """
        try:
            event_time = merged_event.get("event_time")
            if not event_time:
                return
            # event_time is ISO-8601 with trailing Z (UTC); make it parseable.
            if isinstance(event_time, str):
                iso = event_time.replace("Z", "+00:00")
                event_dt = datetime.fromisoformat(iso)
            else:
                event_dt = event_time
            if event_dt.tzinfo is None:
                event_dt = event_dt.replace(tzinfo=timezone.utc)
            e2e_ms = max(now_ms - event_dt.timestamp() * 1000.0, 0.0)

            event_category = merged_event.get("event_category", "unknown")
            metric_name = self._MODULE_LAG_METRIC.get(event_category)
            if metric_name is None:
                logger.debug(f"e2e lag skipped: unknown event_category={event_category!r}")
                return
            self.metrics.observe(metric_name, e2e_ms)
        except Exception as e:
            logger.debug(f"event_end_to_end_lag_ms skipped: {e}")

    async def _committer_loop(self) -> None:
        """
        Single committer: drain pending queue, flush when batch
        size >= N or time >= T or on shutdown.

        Per batch, one DB transaction writes:
          1. event_fact            (new – module-agnostic shared ledger)
          2. {module}_event_details (new – typed module detail table)
          3. normalized_events      (legacy – backward compat for API queries)
          4. anomalies

        Kafka offset is committed only after successful DB commit.
        """
        N = settings.BATCH_COMMIT_SIZE
        T = settings.BATCH_COMMIT_MAX_WAIT_S
        batch: list[PendingBatchItem] = []
        last_commit_time = time.time()
        anomalies_db = AnomaliesDB()

        logger.info(f"Committer loop started (N={N}, T={T}s)")

        while self.running or not self._pending_queue.empty() or batch:
            # Get one item (short timeout so we can check
            # time-based flush)
            try:
                item = await asyncio.wait_for(
                    self._pending_queue.get(), timeout=0.5
                )
            except TimeoutError:
                item = None

            if item is not None:
                batch.append(item)

            # Drain queue up to N
            while len(batch) < N:
                try:
                    item = self._pending_queue.get_nowait()
                    if item is not None:
                        batch.append(item)
                except asyncio.QueueEmpty:
                    break

            now = time.time()
            should_flush = (
                len(batch) >= N
                or (now - last_commit_time >= T and len(batch) > 0)
                or (not self.running and len(batch) > 0)
            )

            if should_flush and batch:
              with tracer.start_as_current_span(
                  "kafka.commit_batch",
                  attributes={
                      "messaging.system": "kafka",
                      "messaging.operation": "commit",
                      "messaging.batch.size": len(batch),
                  },
              ):
                try:
                    db_commit_start = time.time()

                    logger.debug(
                        f"Committing batch of {len(batch)} items..."
                    )

                    async with AsyncSessionLocal() as session:
                        all_anomaly_data: list[dict[str, Any]] = []
                        for pending in batch:
                            module = pending.fact_fields.get("module_name", "")

                            # Re-attach this item's DB writes to its originating
                            # producer trace. Falls back to the surrounding
                            # kafka.commit_batch span when no parent was captured.
                            persist_attrs = {
                                "messaging.system": "kafka",
                                "messaging.operation": "persist",
                                "ct.module_name": module,
                                "ct.event_type": pending.fact_fields.get("event_type", ""),
                                "ct.event_id": str(pending.fact_fields.get("event_id", "")),
                                "ct.trace_id": str(pending.fact_fields.get("trace_id", "") or ""),
                            }
                            with tracer.start_as_current_span(
                                "ct.persist",
                                context=pending.parent_ctx,
                                kind=trace.SpanKind.CONSUMER,
                                attributes=persist_attrs,
                            ):
                                # 1. Shared ledger (new)
                                await self.event_fact_db.store(
                                    session, pending.fact_fields
                                )

                                # 2. Module-specific detail table (new)
                                if self.module_detail_db.supports_module(module):
                                    await self.module_detail_db.store(
                                        session, module, pending.detail_fields
                                    )
                                else:
                                    logger.debug(
                                        "Skipping module detail insert for unsupported module: %s",
                                        module,
                                    )

                                # 2b. Cross-cutting LLM usage table (token events only)
                                if is_token_usage_event(pending.fact_fields.get("event_type")):
                                    await self.llm_usage_db.store(
                                        session, pending.fact_fields, pending.detail_fields
                                    )

                                # Force SQLAlchemy to flush the INSERTs to the DB
                                # while THIS span is still active, so the auto-
                                # instrumented INSERT spans become children of
                                # ct.persist and join the producer's trace. The
                                # outer session.commit() below only commits the
                                # transaction (no extra SQL).
                                await session.flush()

                            # 3. Legacy normalized_events (backward compat)
                            # === LEGACY normalized_events writer (commented, table retained) ===
                            # legacy_data = _build_normalized_event_data(
                            #     pending.fact_fields, pending.detail_fields
                            # )
                            # await self.events_db.store_event(
                            #     session=session,
                            #     event_data=legacy_data,
                            # )
                            # === END LEGACY ===

                            all_anomaly_data.extend(pending.anomaly_data)

                        if all_anomaly_data:
                            await anomalies_db.batch_create_anomalies(
                                session, all_anomaly_data
                            )

                        await session.commit()

                    self.db_commit_total_time += (
                        time.time() - db_commit_start
                    )

                    # Kafka: commit offset of last message in batch
                    # (only if we have a consumer)
                    kafka_commit_start = time.time()
                    if self.consumer and batch:
                        last_msg = batch[-1].kafka_msg
                        self.consumer.commit(last_msg)
                    self.kafka_commit_total_time += (
                        time.time() - kafka_commit_start
                    )

                    # Fire Prometheus metrics only after the Kafka offset is
                    # committed. Emitting before would double-count metrics if
                    # the offset commit fails or the process crashes and Kafka
                    # replays the same batch on restart.
                    now_ms = time.time() * 1000.0
                    for pending in batch:
                        merged = _build_normalized_event_data(
                            pending.fact_fields, pending.detail_fields
                        )
                        self.metrics.process_event(merged)
                        self.metrics.record_event_kpis(merged)
                        self._record_message_lag(merged, now_ms)

                    logger.debug(
                        f"Committer flushed batch of {len(batch)} items"
                    )
                    batch = []
                    last_commit_time = time.time()

                except Exception as e:
                    logger.error(
                        f"Error in committer batch flush: {e}",
                        exc_info=True,
                    )
                    # Clear batch to avoid reprocessing bad data
                    batch = []
                    last_commit_time = time.time()

        logger.info(
            "Committer loop exited (queue empty and batch flushed)"
        )

    async def stop(self):
        """Stop consuming events"""
        self.running = False
        if self.consumer:
            self.consumer.close()
        # Flush any pending DLQ messages so we don't lose rejections on shutdown.
        for dlq in self._dlq_by_module.values():
            dlq.flush()
        logger.info("Stopped consuming events")
