"""Bridge: Kafka export-status topic → Redis Pub/Sub channels for SSE fan-out.

Architecture (multi-instance safe)::

    ExportWorker  ──►  Kafka (controltower.evidence.export.status)
                               │
                      [ExportEventBridge]        ← one per app process
                      Kafka Consumer
                    (separate consumer group)
                               │
               Redis PUBLISH("export.status.{export_id}")
               Redis LPUSH ("export.history.{export_id}")   ← replay ring-buffer
                               │
              ┌────────────────┴─────────────────┐
          Instance-A                         Instance-B
       SUBSCRIBE(channel)               SUBSCRIBE(channel)
              │                               │
      SSE client A                     SSE client B

Key properties
--------------
- **Multi-instance safe**: all processes publish to Redis; every SSE subscriber
  on every instance receives the event regardless of which process consumed it
  from Kafka.
- **Reconnect support**: the ring-buffer history list lets reconnecting clients
  replay up to ``_HISTORY_MAX_LEN`` past events.
- **Tenant isolation**: enforced in the SSE endpoint by comparing the
  ``tenant_id`` field inside each event against the authenticated user.
- **Best-effort**: publish failures are logged but never propagate to the
  export pipeline.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import redis.asyncio as aioredis
from confluent_kafka import Consumer, KafkaError

from reinvention_ai_control_tower.config import settings

logger = logging.getLogger(__name__)

# Redis namespace constants
_CHANNEL_PREFIX = "export.status."
_HISTORY_KEY_PREFIX = "export.history."

# Ring-buffer ceiling: at most 50 events stored per export_id
_HISTORY_MAX_LEN = 50

# History TTL: 2 hours (exports typically complete in minutes)
_HISTORY_TTL_S = 7_200

# Kafka poll timeout (seconds) – short so the loop reacts quickly to stop()
_POLL_S = 1.0


def channel_for(export_id: str) -> str:
    """Return the Redis Pub/Sub channel name for a given export."""
    return f"{_CHANNEL_PREFIX}{export_id}"


def history_key_for(export_id: str) -> str:
    """Return the Redis list key used to store ring-buffer history."""
    return f"{_HISTORY_KEY_PREFIX}{export_id}"


class ExportEventBridge:
    """Consumes the Kafka export-status topic and fans events out via Redis Pub/Sub.

    One instance runs per app process.  Multiple app instances each run their
    own bridge and all publish to the same Redis channels, so every SSE
    subscriber on every instance receives every event.

    Usage::

        bridge = ExportEventBridge()
        await bridge.start()   # call once during app startup
        …
        await bridge.stop()    # call once during app shutdown
    """

    def __init__(self) -> None:
        self._task: asyncio.Task[None] | None = None
        self._running = False
        self._redis: aioredis.Redis | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start the bridge background task.  Idempotent – safe to call twice."""
        if self._running:
            return

        self._redis = aioredis.from_url(
            settings.REDIS_URL, decode_responses=True
        )
        await self._redis.ping()
        self._running = True
        self._task = asyncio.create_task(
            self._consume_loop(), name="export-event-bridge"
        )
        logger.info(
            "ExportEventBridge started | topic=%s group=%s",
            settings.EVIDENCE_EXPORT_NOTIFICATION_TOPIC,
            settings.EVIDENCE_EXPORT_STREAM_CONSUMER_GROUP,
        )

    async def stop(self) -> None:
        """Gracefully stop the bridge and release all resources."""
        self._running = False

        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

        if self._redis:
            await self._redis.close()
            self._redis = None

        logger.info("ExportEventBridge stopped")

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _consume_loop(self) -> None:
        """Poll Kafka indefinitely; forward each message to Redis."""
        consumer = Consumer(
            {
                "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                "group.id": settings.EVIDENCE_EXPORT_STREAM_CONSUMER_GROUP,
                # "latest" → only new events from this moment forward.
                # Events that occurred before the bridge started are served
                # to the UI via the DB status check at SSE-connect time, and
                # from the Redis history ring-buffer for partial progress.
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            }
        )
        consumer.subscribe([settings.EVIDENCE_EXPORT_NOTIFICATION_TOPIC])

        try:
            while self._running:
                msg = await asyncio.to_thread(consumer.poll, _POLL_S)
                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error(
                            "ExportEventBridge Kafka error: %s", msg.error()
                        )
                    continue

                try:
                    raw: str = msg.value().decode("utf-8")
                    event: dict[str, Any] = json.loads(raw)
                    export_id: str = event.get("export_id") or ""
                    if not export_id:
                        logger.warning(
                            "ExportEventBridge: received event with no export_id; skipping"
                        )
                        continue

                    await self._forward(export_id, raw)
                    logger.debug(
                        "ExportEventBridge forwarded | export_id=%s status=%s",
                        export_id,
                        event.get("status"),
                    )
                except Exception:
                    logger.exception(
                        "ExportEventBridge: failed to forward Kafka message"
                    )
        finally:
            consumer.close()

    async def _forward(self, export_id: str, raw: str) -> None:
        """Publish to the Redis Pub/Sub channel and update the history ring-buffer.

        Uses a Redis pipeline (no transaction) for atomic fan-out + history
        update in a single round-trip.
        """
        if self._redis is None:
            return

        channel = channel_for(export_id)
        history_key = history_key_for(export_id)

        
        pipe = self._redis.pipeline(transaction=False)
        pipe.publish(channel, raw)              # live fan-out to SSE subscribers
        pipe.lpush(history_key, raw)            # prepend to ring-buffer (newest first)
        pipe.ltrim(history_key, 0, _HISTORY_MAX_LEN - 1)
        pipe.expire(history_key, _HISTORY_TTL_S)
        await pipe.execute()


# Module-level singleton – imported by __main__.py lifespan and the SSE endpoint.
export_event_bridge = ExportEventBridge()
