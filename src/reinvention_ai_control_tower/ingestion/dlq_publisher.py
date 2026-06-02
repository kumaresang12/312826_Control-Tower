"""
Dead Letter Queue publisher.

Wraps a single Kafka producer that publishes rejected events to a per-module
DLQ topic. Used by the consumer when an event fails any validation stage
(envelope / module schema / payload schema) or the batch commit step.

DLQ topic convention: "{module_topic}.dlq"
    tools  → tools.dlq
    memory → memory.dlq
    canvas → canvas.dlq
    hub    → hub.dlq
    connectors  → connectors.dlq
    marketplace → marketplace.dlq

Failure to publish to the DLQ is logged but NEVER raised — losing one DLQ
message must not crash the consumer.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Optional

from confluent_kafka import Producer

from reinvention_ai_control_tower.config import settings

logger = logging.getLogger(__name__)


class DLQPublisher:
    """Publishes rejected events to a per-module Dead Letter Queue topic."""

    def __init__(self, module_name: str) -> None:
        self._module = module_name or "unknown"
        self._topic = f"{self._module}.dlq"
        try:
            self._producer = Producer(
                {
                    "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                    "client.id": f"ct-{self._module}-dlq-producer",
                }
            )
        except Exception:
            logger.exception(
                "Failed to construct DLQ Kafka producer for topic %s; "
                "DLQ publishing will be a no-op for this consumer.",
                self._topic,
            )
            self._producer = None

    def publish(
        self,
        original_event: dict[str, Any] | bytes | str,
        stage: str,
        error_type: str,
        error_detail: str,
        source_meta: Optional[dict[str, Any]] = None,
        retry_count: int = 0,
    ) -> None:
        """
        Wrap the rejected event with error metadata and send to the DLQ.

        Args:
            original_event: The original raw event (dict, bytes, or string).
            stage:        One of "envelope_validation", "module_schema_validation",
                          "payload_schema_validation", "batch_commit".
            error_type:   Exception class name or short error code.
            error_detail: Human-readable error message.
            source_meta:  Kafka provenance: source_topic, source_partition,
                          source_offset, consumer_group.
            retry_count:  Number of retries attempted (0 for validation
                          rejections; > 0 only for batch-commit failures).
        """
        if self._producer is None:
            return  # construction failed at startup — already logged

        # Coerce original_event into a JSON-friendly form. Bytes are kept as-is
        # via UTF-8 decode for forensic readability in the DLQ.
        if isinstance(original_event, (bytes, bytearray)):
            try:
                original = json.loads(original_event.decode("utf-8"))
            except Exception:
                original = {"raw_bytes": original_event.decode("utf-8", errors="replace")}
        elif isinstance(original_event, str):
            try:
                original = json.loads(original_event)
            except Exception:
                original = {"raw_string": original_event}
        else:
            original = original_event

        event_id = "unknown"
        if isinstance(original, dict):
            original_event_id = original.get("event_id")
            if original_event_id is not None:
                event_id = str(original_event_id)

        envelope = {
            "original_event": original,
            "event_id": event_id,
            "rejection_stage": stage,
            "error_type": error_type,
            "error_detail": error_detail,
            "module_name": self._module,
            "retry_count": retry_count,
            "rejected_at": datetime.now(timezone.utc).isoformat(),
            **(source_meta or {}),
        }

        try:
            self._producer.produce(
                self._topic,
                value=json.dumps(envelope, default=str).encode("utf-8"),
            )
            self._producer.poll(0)  # serve delivery callbacks without blocking
            logger.warning(
                "[DLQ] published rejection event_id=%s to %s stage=%s error_type=%s",
                event_id,
                self._topic,
                stage,
                error_type,
            )
        except Exception:
            # DLQ publish must never crash the consumer
            logger.exception(
                "Failed to publish to DLQ topic %s (stage=%s, error_type=%s)",
                self._topic,
                stage,
                error_type,
            )

    def flush(self, timeout_s: float = 2.0) -> None:
        """Block briefly to flush pending DLQ messages on shutdown."""
        if self._producer is None:
            return
        try:
            self._producer.flush(timeout_s)
        except Exception:
            logger.exception("DLQ flush failed for topic %s", self._topic)
