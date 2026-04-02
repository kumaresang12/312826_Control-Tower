"""
Redis Client - Cache and idempotency
"""

import json
from typing import Any, Optional

import redis.asyncio as redis

from reinvention_ai_control_tower.config import settings


class RedisClient:
    """Async Redis wrapper for Control Tower cache and idempotency operations."""

    def __init__(self) -> None:
        self.redis: Optional[redis.Redis] = None

    async def connect(self) -> None:
        """Initialize the Redis connection pool."""
        if self.redis is None:
            self.redis = redis.from_url(
                settings.REDIS_URL,
                encoding="utf-8",
                decode_responses=True,
            )

    async def disconnect(self) -> None:
        """Close the Redis connection pool."""
        if self.redis is not None:
            await self.redis.close()
            self.redis = None

    async def get(self, key: str) -> Optional[Any]:
        """Fetch and JSON-decode a value from Redis. Returns None if the key is absent."""
        await self.connect()
        raw_value = await self.redis.get(key)
        if raw_value is None:
            return None
        return json.loads(raw_value)

    async def set(
        self,
        key: str,
        value: Any,
        ttl: Optional[int] = None,
    ) -> None:
        """JSON-encode and store a value in Redis with an optional TTL."""
        await self.connect()

        payload = (
            value.model_dump(mode="json")
            if hasattr(value, "model_dump")
            else value
        )

        ttl_seconds = ttl if ttl is not None else settings.REDIS_CACHE_TTL
        await self.redis.set(key, json.dumps(payload), ex=ttl_seconds)

    async def delete(self, key: str) -> None:
        """Delete a key from Redis."""
        await self.connect()
        await self.redis.delete(key)

    async def get_cached_query_result(self, query_key: str) -> Optional[Any]:
        """Compatibility wrapper for query caching."""
        return await self.get(query_key)

    async def cache_query_result(
        self,
        query_key: str,
        result: Any,
        ttl: int = 300,
    ) -> None:
        """Compatibility wrapper for query caching."""
        await self.set(query_key, result, ttl=ttl)