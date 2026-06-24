"""
LiteLLM Spend Poller Service

APScheduler-based service that periodically polls LiteLLM's SpendLogs table,
transforms records to Control Tower events, and publishes to Kafka.
"""

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Optional

import redis.asyncio as redis
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger

from event_library import EventContext, send_event

from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal
from reinvention_ai_control_tower.db_operations.litellm_db import LiteLLMDatabase
from reinvention_ai_control_tower.db_operations.models import LiteLLMPollingState
from reinvention_ai_control_tower.ingestion.processors.litellm_spend_transformer import (
    LiteLLMSpendTransformer,
)

logger = logging.getLogger(__name__)


class LiteLLMSpendPollerService:
    """Poll LiteLLM SpendLogs and emit Control Tower events."""

    def __init__(self):
        self.logger = logging.getLogger(__name__)
        self.litellm_db = LiteLLMDatabase()
        self.redis_client: Optional[redis.Redis] = None
        self.scheduler: Optional[AsyncIOScheduler] = None
        self.running = False

        # Parse tenant mapping from JSON
        self.tenant_mapping = self._parse_tenant_mapping()

    def _parse_tenant_mapping(self) -> dict[str, str]:
        """Parse LITELLM_TENANT_MAPPING JSON to dict."""
        try:
            mapping = json.loads(settings.LITELLM_TENANT_MAPPING)
            self.logger.info(
                f"Loaded LiteLLM tenant mapping: {list(mapping.keys())}"
            )
            return mapping
        except json.JSONDecodeError as e:
            self.logger.warning(
                f"Failed to parse LITELLM_TENANT_MAPPING: {e}. Using default."
            )
            return {}

    async def start(self) -> None:
        """Initialize connections and start APScheduler."""
        try:
            # Connect to LiteLLM DB
            await self.litellm_db.connect()

            # Connect to Redis
            self.redis_client = redis.from_url(
                settings.REDIS_URL,
                encoding="utf-8",
                decode_responses=True,
            )
            await self.redis_client.ping()
            self.logger.info("Connected to Redis")

            # Initialize scheduler
            self.scheduler = AsyncIOScheduler()
            self.running = True

            # Add polling job for each tenant
            tenant_ids = self._get_tenant_ids()
            interval_sec = settings.LITELLM_SPEND_POLLING_INTERVAL_SECONDS

            for tenant_id in tenant_ids:
                self.scheduler.add_job(
                    func=self._poll_tenant_wrapper,
                    trigger=IntervalTrigger(seconds=interval_sec),
                    args=[tenant_id],
                    id=f"litellm_poll_{tenant_id}",
                    max_instances=1,
                    misfire_grace_time=30,
                )
                self.logger.info(
                    f"Scheduled polling for tenant: {tenant_id} "
                    f"(interval: {interval_sec}s)"
                )

            self.scheduler.start()
            self.logger.info("LiteLLM spend poller service started")

        except Exception as e:
            self.logger.error(
                f"Error starting LiteLLM spend poller: {e}", exc_info=True
            )
            raise

    async def stop(self) -> None:
        """Graceful shutdown."""
        self.running = False

        if self.scheduler:
            self.scheduler.shutdown()
            self.logger.info("Scheduler stopped")

        if self.redis_client:
            await self.redis_client.close()
            self.logger.info("Redis client closed")

        await self.litellm_db.disconnect()
        self.logger.info("LiteLLM spend poller service stopped")

    def _get_tenant_ids(self) -> list[str]:
        """Get list of tenant IDs to poll."""
        if self.tenant_mapping:
            return list(self.tenant_mapping.values())
        return [settings.DEFAULT_LITELLM_TENANT]

    async def _poll_tenant_wrapper(self, tenant_id: str) -> None:
        """Wrap _poll_tenant with error handling and logging."""
        try:
            await self._poll_tenant(tenant_id)
        except Exception as e:
            self.logger.error(
                f"Error polling tenant {tenant_id}: {e}", exc_info=True
            )
            await self._write_polling_state(
                tenant_id,
                last_polled_at=datetime.now(timezone.utc),
                error_message=str(e),
            )
            # Don't crash the scheduler; continue to next cycle

    async def _poll_tenant(self, tenant_id: str) -> None:
        """
        Main polling logic for a single tenant.

        1. Get last polled timestamp from Redis
        2. Query LiteLLM SpendLogs since that time
        3. Transform to KafkaEvents
        4. Publish to Kafka
        5. Update Redis cursor and write audit row to litellm_polling_state
        """
        # Step 1: Get last polled timestamp
        last_polled = await self._get_last_polled(tenant_id)
        if last_polled is None:
            # First run: use lookback_days
            last_polled = datetime.now(timezone.utc) - timedelta(
                days=settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS
            )
            self.logger.info(
                f"First poll for tenant {tenant_id}: starting from {last_polled}"
            )

        # Step 2: Query LiteLLM SpendLogs scoped to this tenant's team partition
        logs = await self.litellm_db.query_spend_logs(
            since_timestamp=last_polled,
            limit=settings.LITELLM_SPEND_POLLER_BATCH_SIZE,
            team_id=tenant_id,
        )

        if not logs:
            self.logger.debug(f"No new spend logs for tenant {tenant_id}")
            return

        self.logger.info(
            f"Polled {len(logs)} spend logs for tenant {tenant_id} "
            f"since {last_polled}"
        )

        # Step 3: Transform to KafkaEvents
        events = []
        for log in logs:
            try:
                event = LiteLLMSpendTransformer.transform(log, tenant_id)
                events.append(event)
            except Exception as e:
                self.logger.error(
                    f"Error transforming spend log {log.get('id')}: {e}"
                )
                # Skip this log, continue with others

        if not events:
            self.logger.warning(f"No events generated for tenant {tenant_id}")
            return

        # Step 4: Publish using event library send_event
        published_count = 0
        for event in events:
            try:
                await send_event(
                    event_type="litellm.spend.recorded",
                    context=EventContext(
                        tenant_id=event["tenant_id"],
                        region=event["region"],
                        trace_id=event["trace_id"],
                        user_id=event["user_id"],
                        actor_type=event.get("actor_type", "system"),
                        status=event.get("status", "success"),
                        latency_ms=event.get("latency_ms"),
                        schema_version=event.get("schema_version", "v1.0.0"),
                    ),
                    payload=event["payload"],
                )
                published_count += 1
            except Exception as e:
                self.logger.error(
                    f"Error publishing event to Kafka: {e}", exc_info=True
                )

        if published_count == 0:
            self.logger.warning(
                f"Failed to publish any events for tenant {tenant_id}"
            )
            return

        self.logger.info(
            f"Published {published_count} events to Kafka for tenant {tenant_id}"
        )

        # Step 5: Update Redis cursor and write audit row
        valid_timestamps = [log["startTime"] for log in logs if log.get("startTime")]
        if valid_timestamps:
            new_timestamp = max(valid_timestamps)
            await self._set_last_polled(
                tenant_id, new_timestamp, event_count=published_count
            )
            await self._write_polling_state(
                tenant_id,
                last_polled_at=new_timestamp,
                event_count=published_count,
            )

    async def _write_polling_state(
        self,
        tenant_id: str,
        last_polled_at: datetime,
        event_count: int = 0,
        error_message: str | None = None,
    ) -> None:
        """Append a row to litellm_polling_state for audit and debugging."""
        try:
            async with AsyncSessionLocal() as session:
                state = LiteLLMPollingState(
                    tenant_id=tenant_id,
                    last_polled_at=last_polled_at,
                    event_count_since_last_poll=event_count,
                    error_message=error_message,
                )
                session.add(state)
                await session.commit()
        except Exception as e:
            self.logger.error(
                f"Error writing polling state for {tenant_id}: {e}", exc_info=True
            )

    async def _get_last_polled(self, tenant_id: str) -> Optional[datetime]:
        """
        Get last polled timestamp from Redis.

        Key format: ct:litellm_spend:last_polled:{tenant_id}
        Value: JSON with {timestamp: ISO8601, event_count: int}
        """
        if not self.redis_client:
            return None

        try:
            key = f"ct:litellm_spend:last_polled:{tenant_id}"
            value = await self.redis_client.get(key)

            if value:
                data = json.loads(value)
                timestamp_str = data.get("timestamp")
                if timestamp_str:
                    dt = datetime.fromisoformat(timestamp_str)
                    # Add 1 microsecond to avoid re-fetching the same record
                    return dt + timedelta(microseconds=1)

            return None
        except Exception as e:
            self.logger.error(f"Error getting last_polled from Redis: {e}")
            return None

    async def _set_last_polled(
        self, tenant_id: str, timestamp: datetime, event_count: int = 0
    ) -> None:
        """
        Update last polled timestamp in Redis with 7-day TTL.

        Key format: ct:litellm_spend:last_polled:{tenant_id}
        Value: JSON with {timestamp: ISO8601, event_count: int}
        """
        if not self.redis_client:
            return

        try:
            key = f"ct:litellm_spend:last_polled:{tenant_id}"
            value = json.dumps(
                {
                    "timestamp": timestamp.isoformat(),
                    "event_count": event_count,
                }
            )
            # 7-day TTL
            ttl_seconds = 7 * 24 * 60 * 60
            await self.redis_client.setex(key, ttl_seconds, value)

            self.logger.debug(
                f"Updated last_polled for {tenant_id}: {timestamp} "
                f"({event_count} events)"
            )
        except Exception as e:
            self.logger.error(f"Error setting last_polled in Redis: {e}")
