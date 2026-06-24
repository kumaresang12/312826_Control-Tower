"""
LiteLLM Database Operations

Connects to LiteLLM's PostgreSQL database to query SpendLogs table.
Provides async methods for querying token usage and spend records.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

from reinvention_ai_control_tower.config import settings

logger = logging.getLogger(__name__)


class LiteLLMDatabase:
    """Async connection to LiteLLM PostgreSQL database."""

    def __init__(self):
        self.engine: AsyncEngine | None = None
        self.AsyncSessionLocal: sessionmaker | None = None

    async def connect(self) -> None:
        """Initialize async connection pool to LiteLLM database."""
        litellm_url = (
            f"postgresql+asyncpg://{settings.LITELLM_DB_USER}:"
            f"{settings.LITELLM_DB_PASSWORD}@{settings.LITELLM_DB_HOST}:"
            f"{settings.LITELLM_DB_PORT}/{settings.LITELLM_DB_NAME}"
        )

        try:
            self.engine = create_async_engine(
                litellm_url,
                pool_size=settings.LITELLM_DB_POOL_SIZE,
                max_overflow=settings.LITELLM_DB_MAX_OVERFLOW,
                echo=settings.DEBUG,
            )
            self.AsyncSessionLocal = sessionmaker(
                self.engine,
                class_=AsyncSession,
                expire_on_commit=False,
            )
            logger.info(
                f"Connected to LiteLLM database at {settings.LITELLM_DB_HOST}:"
                f"{settings.LITELLM_DB_PORT}/{settings.LITELLM_DB_NAME}"
            )
        except Exception as e:
            logger.error(f"Failed to connect to LiteLLM database: {e}")
            raise

    async def disconnect(self) -> None:
        """Close database connection pool."""
        if self.engine:
            await self.engine.dispose()
            logger.info("Disconnected from LiteLLM database")

    async def query_spend_logs(
        self,
        since_timestamp: datetime,
        limit: int = 100,
        team_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """
        Query LiteLLM_SpendLogs table for entries created since the given timestamp.

        Args:
            since_timestamp: Query for rows with startTime >= this timestamp
            limit: Maximum number of rows to return
            team_id: When set, restricts results to this LiteLLM team partition

        Returns:
            List of dictionaries with spend log data (model, spend_usd, tokens, etc.)
        """
        if not self.engine:
            logger.error("Database not connected")
            return []

        try:
            async with self.AsyncSessionLocal() as session:
                # Strip timezone for compatibility with timestamp without time zone columns.
                if since_timestamp.tzinfo is not None:
                    since_timestamp = since_timestamp.replace(tzinfo=None)

                team_filter = "AND team_id = :team_id" if team_id else ""
                query = text(f"""
                    SELECT
                        request_id,
                        call_type,
                        model,
                        custom_llm_provider,
                        prompt_tokens,
                        completion_tokens,
                        total_tokens,
                        spend,
                        "startTime",
                        "endTime",
                        "user",
                        end_user,
                        organization_id,
                        team_id,
                        session_id,
                        status,
                        request_duration_ms,
                        request_tags,
                        metadata,
                        api_key,
                        cache_hit
                    FROM "LiteLLM_SpendLogs"
                    WHERE "startTime" >= :since_timestamp
                    {team_filter}
                    ORDER BY "startTime" ASC
                    LIMIT :limit
                """)

                params: dict[str, Any] = {
                    "since_timestamp": since_timestamp,
                    "limit": limit,
                }
                if team_id:
                    params["team_id"] = team_id
                result = await session.execute(query, params)
                rows = result.fetchall()

                # Convert Row objects to dictionaries
                logs = [
                    {
                        "request_id": row.request_id,
                        "call_type": row.call_type,
                        "model": row.model,
                        "custom_llm_provider": row.custom_llm_provider,
                        "prompt_tokens": row.prompt_tokens,
                        "completion_tokens": row.completion_tokens,
                        "total_tokens": row.total_tokens,
                        "spend": row.spend,
                        "startTime": row.startTime,
                        "endTime": row.endTime,
                        "user": row.user,
                        "end_user": row.end_user,
                        "organization_id": row.organization_id,
                        "team_id": row.team_id,
                        "session_id": row.session_id,
                        "status": row.status,
                        "request_duration_ms": row.request_duration_ms,
                        "request_tags": row.request_tags,
                        "metadata": row.metadata,
                        "api_key": row.api_key,
                        "cache_hit": row.cache_hit,
                    }
                    for row in rows
                ]

                logger.debug(
                    f"Queried {len(logs)} spend logs since {since_timestamp}"
                    + (f" for team_id={team_id}" if team_id else "")
                )
                return logs

        except Exception as e:
            logger.error(
                f"Error querying LiteLLM_SpendLogs: {e}", exc_info=True
            )
            return []

    async def query_latest_spend_timestamp(self) -> datetime | None:
        """
        Get the latest startTime timestamp from LiteLLM_SpendLogs.

        Returns:
            Latest startTime timestamp or None if table is empty
        """
        if not self.engine:
            logger.error("Database not connected")
            return None

        try:
            async with self.AsyncSessionLocal() as session:
                query = text("""
                    SELECT MAX("startTime") as latest_timestamp
                    FROM "LiteLLM_SpendLogs"
                """)

                result = await session.execute(query)
                row = result.fetchone()

                if row and row.latest_timestamp:
                    logger.debug(f"Latest spend timestamp: {row.latest_timestamp}")
                    return row.latest_timestamp
                else:
                    logger.debug("No spend logs found in LiteLLM database")
                    return None

        except Exception as e:
            logger.error(
                f"Error querying latest spend timestamp: {e}", exc_info=True
            )
            return None
