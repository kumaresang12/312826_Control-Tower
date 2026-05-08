"""
Kafka Event Consumer

Supports batch commit (count + time): N=20, T=2s for fewer DB
commits and better throughput.
"""

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError
from opentelemetry import metrics, trace
from opentelemetry.propagate import extract
from opentelemetry.trace import SpanKind, StatusCode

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

_tracer = trace.get_tracer("control-tower.consumer")
_meter = metrics.get_meter("control-tower.consumer")
_kafka_messages_counter = _meter.create_counter(
    "kafka.messages.processed",
    description="Number of Kafka messages processed",
)
_kafka_duration_histogram = _meter.create_histogram(
    "kafka.message.processing.duration",
    description="Kafka message processing duration in milliseconds",
    unit="ms",
)


@dataclass
class PendingBatchItem:
    """
    One message's work to persist: event + anomalies.
    Kafka msg used for offset commit after flush.
    """

    normalized_event: dict[str, Any]
    anomaly_data: list[dict[str, Any]]
    kafka_msg: Any  # confluent_kafka.Message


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
        normalized_event: dict[str, Any] = {}

        # Extract OTel trace context propagated from the Kafka message producer
        headers = {
            k: v.decode() if isinstance(v, bytes) else v
            for k, v in (kafka_msg.headers() or [])
        }
        ctx = extract(headers)

        with _tracer.start_as_current_span(
            f"kafka receive {kafka_msg.topic()}",
            context=ctx,
            kind=SpanKind.CONSUMER,
            attributes={
                "messaging.system": "kafka",
                "messaging.destination.name": kafka_msg.topic(),
                "messaging.operation": "receive",
            },
        ) as span:
            try:
                validate_normalized_start = time.time()
                event = json.loads(message.decode("utf-8"))
                event_type = event.get("event_type", "unknown")
                span.set_attribute("event.type", event_type)

                # Validate event
                validated_event = await self.validator.validate(event)

                # Normalize event
                normalized_event = await self.normalizer.normalize(
                    validated_event
                )
                self.validate_normalize_total_time += (
                    time.time() - validate_normalized_start
                )

                # Enrich span with business context from normalized event
                span.set_attribute("tenant.id", normalized_event.get("tenant_id") or "unknown")
                span.set_attribute("run.id", normalized_event.get("run_id") or "")
                span.set_attribute("event.category", normalized_event.get("event_category") or "")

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
                span.record_exception(e)
                span.set_status(StatusCode.ERROR, str(e))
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

                metric_attrs = {
                    "event.type": event_type,
                    "tenant.id": normalized_event.get("tenant_id") or "unknown",
                    "status": status,
                }
                _kafka_messages_counter.add(1, metric_attrs)
                _kafka_duration_histogram.record(duration * 1000, metric_attrs)

                if status == "success":
                    business_status = normalized_event.get("status", "unknown")
                    self.metrics.increment(
                        "events_processed_total",
                        labels={"type": event_type, "status": business_status},
                    )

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
                    for pending in batch:
                        self.metrics.process_event(pending.normalized_event)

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