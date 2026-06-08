"""
Database operations for the SRE monitor dashboard tables.

Three small CRUD classes — one per table — to keep the public API surface
focused. All methods take an `AsyncSession` so the caller controls
transaction scope (matches the pattern used by `AnomaliesDB`, `EventFactDB`,
etc.).

These tables are created by `init_db()` via SQLAlchemy's `create_all()`.
`monitor_metadata` is now the runtime source of truth for the monitor
catalog (Option A): the assembler reads it through
`api_endpoints/monitors/catalog_store.py`, and the write endpoints use
`upsert` / `insert_if_absent` / `delete` here.
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import (
    Deploy,
    MonitorMetadata,
    User,
)

logger = logging.getLogger(__name__)


# ─── users ────────────────────────────────────────────────────────────────

class UsersDB:
    """CRUD for the `users` table."""

    async def upsert(
        self,
        session: AsyncSession,
        *,
        id: str,
        name: str | None = None,
        short_name: str | None = None,
        avatar_url: str | None = None,
        slack_handle: str | None = None,
    ) -> None:
        """Insert or update on conflict (id)."""
        stmt = pg_insert(User).values(
            id=id,
            name=name,
            short_name=short_name,
            avatar_url=avatar_url,
            slack_handle=slack_handle,
        ).on_conflict_do_update(
            index_elements=["id"],
            set_={
                "name": name,
                "short_name": short_name,
                "avatar_url": avatar_url,
                "slack_handle": slack_handle,
            },
        )
        await session.execute(stmt)

    async def get(self, session: AsyncSession, user_id: str) -> User | None:
        result = await session.execute(select(User).where(User.id == user_id))
        return result.scalar_one_or_none()

    async def list_all(self, session: AsyncSession) -> list[User]:
        result = await session.execute(select(User).order_by(User.id))
        return list(result.scalars())


# ─── monitor_metadata ─────────────────────────────────────────────────────

class MonitorMetadataDB:
    """CRUD for the `monitor_metadata` table."""

    async def upsert(
        self,
        session: AsyncSession,
        *,
        rule_id: str,
        title: str | None = None,
        description: str | None = None,
        team: str | None = None,
        priority: str | None = None,
        category: str | None = None,
        owner_user_id: str | None = None,
        owner_name: str | None = None,
        owner_short: str | None = None,
        runbook_url: str | None = None,
        expr: str | None = None,
        unit: str | None = None,
        service: str | None = None,
        env: str | None = None,
        region: str | None = None,
        cluster: str | None = None,
        threshold_value: float | None = None,
        threshold_comparator: str | None = None,
        evaluated_every_ms: int = 60_000,
        show_on_dashboard: bool = True,
    ) -> None:
        """Insert or update on conflict (rule_id). `updated_at` auto-refreshes."""
        values = {
            "rule_id": rule_id,
            "title": title,
            "description": description,
            "team": team,
            "priority": priority,
            "category": category,
            "owner_user_id": owner_user_id,
            "owner_name": owner_name,
            "owner_short": owner_short,
            "runbook_url": runbook_url,
            "expr": expr,
            "unit": unit,
            "service": service,
            "env": env,
            "region": region,
            "cluster": cluster,
            "threshold_value": threshold_value,
            "threshold_comparator": threshold_comparator,
            "evaluated_every_ms": evaluated_every_ms,
            "show_on_dashboard": show_on_dashboard,
        }
        stmt = pg_insert(MonitorMetadata).values(**values).on_conflict_do_update(
            index_elements=["rule_id"],
            set_={k: v for k, v in values.items() if k != "rule_id"},
        )
        await session.execute(stmt)

    async def insert_if_absent(
        self, session: AsyncSession, **values: Any,
    ) -> bool:
        """
        Create-only insert. Returns True if a row was inserted, False if a row
        with this rule_id already existed (so POST can return 409). Backs the
        POST /v1/monitors create endpoint, vs. upsert() for PUT.
        """
        values.setdefault("evaluated_every_ms", 60_000)
        stmt = (
            pg_insert(MonitorMetadata)
            .values(**values)
            .on_conflict_do_nothing(index_elements=["rule_id"])
        )
        result = await session.execute(stmt)
        return (result.rowcount or 0) > 0

    async def get(
        self, session: AsyncSession, rule_id: str
    ) -> MonitorMetadata | None:
        result = await session.execute(
            select(MonitorMetadata).where(MonitorMetadata.rule_id == rule_id)
        )
        return result.scalar_one_or_none()

    async def list_all(
        self, session: AsyncSession,
    ) -> list[MonitorMetadata]:
        result = await session.execute(
            select(MonitorMetadata).order_by(MonitorMetadata.rule_id)
        )
        return list(result.scalars())

    async def delete(self, session: AsyncSession, rule_id: str) -> int:
        """Returns the row count deleted (0 if rule_id not found, 1 otherwise)."""
        result = await session.execute(
            delete(MonitorMetadata).where(MonitorMetadata.rule_id == rule_id)
        )
        return result.rowcount or 0


# ─── deploys ──────────────────────────────────────────────────────────────

class DeploysDB:
    """CRUD for the `deploys` table — keyed by short release ID / SHA."""

    async def record(
        self,
        session: AsyncSession,
        *,
        id: str,
        service: str,
        deployed_at: datetime,
        version: str | None = None,
        deployed_by: str | None = None,
    ) -> None:
        """
        Idempotent insert — re-running with the same `id` is a no-op.
        Deploys are immutable events, so we don't overwrite on conflict.
        """
        stmt = pg_insert(Deploy).values(
            id=id, service=service, version=version,
            deployed_by=deployed_by, deployed_at=deployed_at,
        ).on_conflict_do_nothing(index_elements=["id"])
        await session.execute(stmt)

    async def recent_for_service(
        self,
        session: AsyncSession,
        service: str,
        *,
        limit: int = 10,
        since: datetime | None = None,
    ) -> list[Deploy]:
        """
        Return the most recent deploys for `service`, newest first. Uses the
        `idx_deploys_service_time` index (service, deployed_at DESC).
        """
        stmt = select(Deploy).where(Deploy.service == service)
        if since is not None:
            stmt = stmt.where(Deploy.deployed_at >= since)
        stmt = stmt.order_by(Deploy.deployed_at.desc()).limit(limit)
        result = await session.execute(stmt)
        return list(result.scalars())


# ─── Convenience singletons (mirror the pattern other modules use) ───────

users_db = UsersDB()
monitor_metadata_db = MonitorMetadataDB()
deploys_db = DeploysDB()
