"""
Kafka service - Generic async event publishing.

Topic naming convention (matches control-tower consumer regex patterns)
───────────────────────────────────────────────────────────────────────
The Kafka topic is derived **directly from the event_type string**, not from
a separately configured ``topic_prefix``.  The first dot-segment of the
event_type is the module category and becomes the topic name:

    event_type                 →  topic
    ─────────────────────────────────────────────────────
    "connectors.call.started"  →  "connectors.call.started"
    "canvas.session.started"   →  "canvas.session.started"
    "hub.run.created"          →  "hub.run.created"
    "tools.exec.completed"     →  "tools.exec.completed"

The consumer (control-tower) subscribes using per-module regex patterns:
    ^connectors\\..*
    ^canvas\\..*
    ^hub\\..*
    ^tools\\..*
    ^memory\\..*
    ^marketplace\\..*

Because the topic equals the event_type, every event automatically lands on
the correct module-specific topic — no manual topic_prefix configuration
needed from any calling module.

``topic_prefix`` is still accepted in the constructor for backwards-compat
but is only used as a fallback when the event_type has no dots.
"""

import logging
import json
import asyncio
from threading import Lock
from typing import Dict, Any, List, Optional, Tuple
from kafka import KafkaProducer
from kafka.errors import KafkaError

logger = logging.getLogger(__name__)


# Known module categories — must match EventCategory in control-tower
_KNOWN_CATEGORIES = {"hub", "tools", "connectors", "memory", "canvas", "marketplace"}


def _default_bootstrap_servers() -> str:
    """Lazy-load connectors settings so other packages are never forced to import them."""
    try:
        from event_library.config import settings  # noqa: PLC0415
        return settings.KAFKA_BOOTSTRAP_SERVERS
    except Exception:
        return "localhost:9092"


def _default_topic_prefix() -> str:
    try:
        from event_library.config import settings  # noqa: PLC0415
        return settings.KAFKA_TOPIC_PREFIX
    except Exception:
        return "events"


def _topic_from_event_type(event_type: str, fallback_prefix: str) -> str:
    """
    Derive the Kafka topic name from an event_type string.

    Rules
    ─────
    1. The topic equals the full event_type  (e.g. "canvas.session.started").
    2. The leading segment (category) must be one of the known module categories.
    3. If the category is unrecognised or event_type has no dots, fall back to
       ``<fallback_prefix>.<event_type>`` and log a warning.

    This ensures every message lands on a topic that matches the consumer's
    per-module regex subscription (``^canvas\\..*``, ``^connectors\\..*``, …).
    """
    parts = event_type.split(".", 1)

    if len(parts) >= 2:
        category = parts[0].lower()
        if category in _KNOWN_CATEGORIES:
            # Topic == full event_type — already correct for the consumer regex
            return event_type
        else:
            # Unknown category: prefix with fallback and warn
            topic = f"{fallback_prefix}.{event_type}"
            logger.warning(
                "event_type '%s' has unrecognised category '%s' "
                "(expected one of %s). Publishing to fallback topic '%s'. "
                "Update the event_type prefix to match a known module category.",
                event_type, category, sorted(_KNOWN_CATEGORIES), topic,
            )
            return topic
    else:
        # No dots at all — not a valid namespaced event_type
        topic = f"{fallback_prefix}.{event_type}"
        logger.warning(
            "event_type '%s' is not namespaced (expected 'category.entity.action'). "
            "Publishing to fallback topic '%s'.",
            event_type, topic,
        )
        return topic


class KafkaPublishService:
    """
    Infrastructure-level Kafka producer service.

    All constructor parameters are optional — defaults fall back to the
    connectors package settings, so existing call-sites need zero changes.
    Any other module can supply its own values and use this class independently.
    """

    _producer: Optional[KafkaProducer] = None
    _producer_lock: Lock = Lock()

    def __init__(
        self,
        bootstrap_servers: Optional[str] = None,
        topic_prefix: Optional[str] = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers or _default_bootstrap_servers()
        self.topic_prefix = topic_prefix or _default_topic_prefix()

    def _create_producer(self) -> KafkaProducer:
        try:
            producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8") if k else None,
                retries=5,
                acks="all",
                linger_ms=5,
            )
            logger.info(f"Connected to Kafka at {self.bootstrap_servers}")
            return producer
        except KafkaError:
            logger.exception("Failed to create Kafka producer")
            raise

    def _get_producer(self) -> KafkaProducer:
        if KafkaPublishService._producer:
            return KafkaPublishService._producer

        with KafkaPublishService._producer_lock:
            if not KafkaPublishService._producer:
                KafkaPublishService._producer = self._create_producer()
            return KafkaPublishService._producer


    @staticmethod
    def _encode_headers(
        headers: Optional[Dict[str, str]],
    ) -> Optional[List[Tuple[str, bytes]]]:
        """
        Convert a plain ``{str: str}`` headers dict into the
        ``List[Tuple[str, bytes]]`` format that kafka-python's
        ``KafkaProducer.send()`` expects.

        Header values that are already ``bytes`` are passed through unchanged.
        ``None`` values are skipped so callers don't need to filter them out.
        """
        if not headers:
            return None
        encoded: List[Tuple[str, bytes]] = []
        for k, v in headers.items():
            if v is None:
                continue
            encoded.append((k, v.encode("utf-8") if isinstance(v, str) else v))
        return encoded or None

    async def publish(
        self,
        event_type: str,
        event: Dict[str, Any],
        key: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        """
        Publish event asynchronously to Kafka.

        The topic name is derived from ``event_type`` — the first dot-segment
        (module category) determines which topic the message lands on.
        See ``_topic_from_event_type`` for the full rules.

        ``headers`` is an optional ``{str: str}`` dict.  Values are encoded to
        UTF-8 bytes automatically.  Headers are sent alongside the message so
        consumers can route/correlate without deserialising the payload.
        """

        topic_name = _topic_from_event_type(event_type, self.topic_prefix)
        encoded_headers = self._encode_headers(headers)

        logger.debug(
            "Publishing event | event_type=%s topic=%s headers=%s",
            event_type, topic_name, list(headers.keys()) if headers else [],
        )

        producer = self._get_producer()

        try:
            loop = asyncio.get_running_loop()

            future = producer.send(
                topic=topic_name,
                key=key,
                value=event,
                headers=encoded_headers,
            )

            record_metadata = await loop.run_in_executor(
                None,
                lambda: future.get(timeout=10),
            )

            logger.info(
                f"Published event | "
                f"topic={record_metadata.topic} "
                f"partition={record_metadata.partition} "
                f"offset={record_metadata.offset}"
            )

        except KafkaError:
            logger.exception(
                "Failed to publish event | event_type=%s topic=%s", event_type, topic_name
            )
            raise

    async def close(self) -> None:
        producer = KafkaPublishService._producer
        if not producer:
            return

        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(None, producer.flush)
            await loop.run_in_executor(None, producer.close)
            logger.info("Kafka producer closed")
        except Exception:
            logger.exception("Failed to close Kafka producer cleanly")
        finally:
            with KafkaPublishService._producer_lock:
                if KafkaPublishService._producer is producer:
                    KafkaPublishService._producer = None