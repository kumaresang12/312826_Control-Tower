"""
Kafka Event Consumer

Supports batch commit (count + time): N=20, T=2s for fewer DB
commits and better throughput.
"""

import asyncio
import json
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
)

from reinvention_ai_control_tower.anomaly import get_engine
from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.core.metrics import MetricsCollector
from reinvention_ai_control_tower.db_operations.anomalies_db import (
    AnomaliesDB,
)
from reinvention_ai_control_tower.db_operations.database import (
    AsyncSessionLocal,
)
from reinvention_ai_control_tower.db_operations.normalized_events_db import (
    NormalizedEventsDB,
)
from reinvention_ai_control_tower.ingestion.event_validator import (
    EventValidator,
)
from reinvention_ai_control_tower.ingestion.normalizers import (
    event_normalizer,
)
from reinvention_ai_control_tower.ingestion.storage.raw_archive import (
    RawArchive,
)

logger = logging.getLogger(__name__)


@dataclass
class PendingBatchItem:
    """
    One message's work to persist: event + anomalies.
    Kafka msg used for offset commit after flush.
    """

    normalized_event: dict[str, Any]
    anomaly_data: list[dict[str, Any]]
    kafka_msg: Any  # confluent_kafka.Message


OTEL_LOGS_TOPIC = "otel-logs"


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
        self.events_db = NormalizedEventsDB()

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
                logger.info(f"Received message: {value}")
                if value is not None:
                    # otel-logs topic carries OTLP/protobuf batches (one
                    # Kafka msg → N inner log records). Unwrap each record's
                    # body (JSON) and feed it through the normal pipeline.
                    if msg.topic() == OTEL_LOGS_TOPIC:
                        for inner in self._unwrap_otel_logs(value):
                            await self._process_message(inner, msg)
                    else:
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

    def _unwrap_otel_logs(self, raw: bytes) -> Iterator[bytes]:
        """
        Decode an OTLP/protobuf log batch and yield each inner log body as
        JSON-encoded bytes, suitable for the existing _process_message path.

        The OTel collector's kafka exporter (encoding=otlp_proto) writes one
        ExportLogsServiceRequest per Kafka message; that envelope can carry
        many log records. Each record's body must be a JSON event matching
        the EventValidator schema.

        OTel trace_id from the record is merged into the event payload if the
        producer did not already provide one — this is how end-to-end stitching
        works when events originate via logger.info().
        """
        try:
            req = ExportLogsServiceRequest()
            req.ParseFromString(raw)
        except Exception as e:
            logger.warning(f"Failed to decode OTLP-protobuf message: {e}")
            return

        for rl in req.resource_logs:
            for sl in rl.scope_logs:
                for rec in sl.log_records:
                    body_str = rec.body.string_value
                    if not body_str:
                        continue
                    try:
                        event = json.loads(body_str)
                    except (json.JSONDecodeError, TypeError) as e:
                        logger.debug(
                            f"Skipping non-JSON OTel log body: {e}"
                        )
                        continue
                    if rec.trace_id and not event.get("trace_id"):
                        event["trace_id"] = rec.trace_id.hex()
                    yield json.dumps(event).encode("utf-8")

    @staticmethod
    def _trace_id_from_kafka_headers(kafka_msg: Any) -> str | None:
        """
        Extract the W3C trace_id from a Kafka message's traceparent header.

        Format: "00-<trace_id_32hex>-<span_id_16hex>-<flags_2hex>". Returns the
        32-char trace_id hex string when present and valid, else None.

        This is how trace context flows when a producer is auto-instrumented
        with opentelemetry-instrumentation-kafka-python / -confluent-kafka.
        """
        headers = kafka_msg.headers() if kafka_msg else None
        if not headers:
            return None
        for k, v in headers:
            if k == "traceparent" and v:
                try:
                    parts = v.decode("ascii").split("-")
                except Exception:
                    return None
                if len(parts) >= 3 and len(parts[1]) == 32:
                    return parts[1]
                return None
        return None

    async def _process_message(self, message: bytes, kafka_msg: Any):
        """
        Process a single message: validate, normalize, detect critical
        (in memory), enqueue for batch commit.
        """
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

        try:
            validate_normalized_start = time.time()
            event = json.loads(message.decode("utf-8"))
            # The W3C traceparent injected by producer-side OTel kafka
            # instrumentation is the authoritative distributed trace_id.
            # When present, it overrides any payload-level fallback the
            # producer may have generated (e.g. a fresh UUID).
            header_trace_id = self._trace_id_from_kafka_headers(kafka_msg)
            payload_trace_id = event.get("trace_id")
            logger.info(
                "TRACE-DEBUG topic=%s event_type=%s event_id=%s | "
                "header_traceparent_trace_id=%s | payload_trace_id=%s | "
                "final_trace_id=%s",
                kafka_msg.topic() if kafka_msg else "?",
                event.get("event_type", "unknown"),
                event.get("event_id", "?"),
                header_trace_id or "<none>",
                payload_trace_id or "<none>",
                header_trace_id or payload_trace_id or "<none>",
            )
            if header_trace_id:
                event["trace_id"] = header_trace_id
            event_type = event.get("event_type", "unknown")

            # Validate event
            validated_event = await self.validator.validate(event)

            # Normalize event
            normalized_event = await self.normalizer.normalize(
                validated_event
            )
            self.validate_normalize_total_time += (
                time.time() - validate_normalized_start
            )

            # Anomalies in memory; committer persists in batch
            anomaly_data: list[dict[str, Any]] = []
            if settings.ANOMALY_DETECTION_ENABLED:
                if self.anomaly_engine is None:
                    self.anomaly_engine = await get_engine()
                detect_start = time.time()
                anomaly_data = self.anomaly_engine.get_anomalies(
                    normalized_event
                )
                self.anomaly_detection_total_time += (
                    time.time() - detect_start
                )
                # Note: Anomalies will be logged at milestone intervals

            # Enqueue for batch commit (no DB or Kafka commit here)
            await self._pending_queue.put(
                PendingBatchItem(
                    normalized_event=normalized_event,
                    anomaly_data=anomaly_data,
                    kafka_msg=kafka_msg,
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
            logger.error(f"Error processing message: {e}", exc_info=True)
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
                if "normalized_event" in locals() and normalized_event:
                    business_status = normalized_event.get(
                        "status", "unknown"
                    )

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

    def _record_message_lag(self, pending: PendingBatchItem, now_ms: float) -> None:
        """
        End-to-end lag in milliseconds: now - event.event_time, observed into
        the per-module histogram (e.g. canvas_event_end_to_end_lag_ms).
        Errors are swallowed — lag instrumentation must never break ingestion.
        """
        try:
            event_time = pending.normalized_event.get("event_time")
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

            event_category = pending.normalized_event.get("event_category", "unknown")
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
        One DB transaction per batch; Kafka offset
        committed after each batch persist.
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
                try:
                    db_commit_start = time.time()

                    logger.debug(
                        f"Committing batch of {len(batch)} items..."
                    )

                    async with AsyncSessionLocal() as session:
                        all_anomaly_data: list[dict[str, Any]] = []
                        for pending in batch:
                            await self.events_db.store_event(
                                session=session,
                                event_data=pending.normalized_event,
                            )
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
                        self.metrics.process_event(pending.normalized_event)
                        self.metrics.record_event_kpis(pending.normalized_event)
                        self._record_message_lag(pending, now_ms)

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
        logger.info("Stopped consuming events")