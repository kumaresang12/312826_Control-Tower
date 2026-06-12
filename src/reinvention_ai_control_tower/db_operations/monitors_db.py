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

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from sqlalchemy import func

from uuid import uuid4

from reinvention_ai_control_tower.db_operations.models import (
    Deploy,
    MaintenanceWindow,
    MonitorHistory,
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
        notification_channels: list | None = None,
        escalation_policy: dict | None = None,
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
            "notification_channels": notification_channels,
            "escalation_policy": escalation_policy,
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

    async def set_mute(
        self,
        session: AsyncSession,
        *,
        rule_id: str,
        muted_until: datetime,
        muted_by: str | None = None,
        reason: str | None = None,
    ) -> bool:
        """Mute a monitor until `muted_until`. Returns False if rule_id absent."""
        result = await session.execute(
            update(MonitorMetadata)
            .where(MonitorMetadata.rule_id == rule_id)
            .values(muted_until=muted_until, muted_by=muted_by, mute_reason=reason)
        )
        return (result.rowcount or 0) > 0

    async def clear_mute(self, session: AsyncSession, rule_id: str) -> bool:
        """Un-mute a monitor. Returns False if rule_id absent."""
        result = await session.execute(
            update(MonitorMetadata)
            .where(MonitorMetadata.rule_id == rule_id)
            .values(muted_until=None, muted_by=None, mute_reason=None)
        )
        return (result.rowcount or 0) > 0

    async def delete_not_in(
        self, session: AsyncSession, keep_ids: list[str],
    ) -> int:
        """
        Delete every monitor whose rule_id is NOT in `keep_ids`. Used by the
        seed to reconcile the table to the catalog (drop retired monitors).
        Returns the number of rows removed.
        """
        result = await session.execute(
            delete(MonitorMetadata).where(MonitorMetadata.rule_id.notin_(keep_ids))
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


# ─── maintenance_windows ──────────────────────────────────────────────────

class MaintenanceWindowsDB:
    """CRUD for scheduled maintenance windows (auto-mute by time range)."""

    async def create(
        self,
        session: AsyncSession,
        *,
        rule_id: str,
        starts_at: datetime,
        ends_at: datetime,
        reason: str | None = None,
        created_by: str | None = None,
    ) -> MaintenanceWindow:
        win = MaintenanceWindow(
            rule_id=rule_id, starts_at=starts_at, ends_at=ends_at,
            reason=reason, created_by=created_by,
        )
        session.add(win)
        await session.flush()   # populate win.id
        return win

    async def list_for_monitor(
        self, session: AsyncSession, rule_id: str,
    ) -> list[MaintenanceWindow]:
        """Active + upcoming windows (ends_at >= now), newest end last."""
        result = await session.execute(
            select(MaintenanceWindow)
            .where(MaintenanceWindow.rule_id == rule_id)
            .where(MaintenanceWindow.ends_at >= func.now())
            .order_by(MaintenanceWindow.starts_at)
        )
        return list(result.scalars())

    async def delete(self, session: AsyncSession, window_id: int) -> bool:
        result = await session.execute(
            delete(MaintenanceWindow).where(MaintenanceWindow.id == window_id)
        )
        return (result.rowcount or 0) > 0

    async def active_for_monitor(
        self, session: AsyncSession, rule_id: str,
    ) -> MaintenanceWindow | None:
        """The currently-active window for a monitor (now between start/end)."""
        result = await session.execute(
            select(MaintenanceWindow)
            .where(MaintenanceWindow.rule_id == rule_id)
            .where(MaintenanceWindow.starts_at <= func.now())
            .where(MaintenanceWindow.ends_at >= func.now())
            .order_by(MaintenanceWindow.ends_at.desc())
            .limit(1)
        )
        return result.scalar_one_or_none()

    async def active_map(self, session: AsyncSession) -> dict[str, datetime]:
        """{rule_id: latest ends_at} for all monitors currently in a window.
        One query — used by the list endpoint to avoid N per-monitor lookups."""
        result = await session.execute(
            select(MaintenanceWindow.rule_id, MaintenanceWindow.ends_at)
            .where(MaintenanceWindow.starts_at <= func.now())
            .where(MaintenanceWindow.ends_at >= func.now())
        )
        out: dict[str, datetime] = {}
        for rule_id, ends_at in result.all():
            if rule_id not in out or ends_at > out[rule_id]:
                out[rule_id] = ends_at
        return out


# ─── monitor_history ──────────────────────────────────────────────────────

class MonitorHistoryDB:
    """
    Write + read for the `monitor_history` timeline (the monitor screen's
    History tab). Append-only. `record` is the single write path used by the
    monitor CRUD endpoints, the incident lifecycle (mirrored state/ack/pagerduty
    events), and deploy sync.
    """

    async def record(
        self,
        session: AsyncSession,
        *,
        rule_id: str,
        kind: str,
        summary: str,
        actor: str | None = None,
        source: str = "control_tower",
        occurred_at: datetime | None = None,
        tenant_id: str | None = None,
        external_id: str | None = None,
        details: dict | None = None,
    ) -> str | None:
        """
        Append one history row. When `external_id` is supplied it is deduped:
        if a row already exists for this (rule_id, external_id) the existing
        history_id is returned and nothing is inserted — so re-syncing an
        idempotent source (deploys, PagerDuty log entries) never duplicates.
        Returns the history_id (new or existing), or None when rule_id is empty.
        """
        if not rule_id:
            return None

        if external_id:
            existing = await session.execute(
                select(MonitorHistory.history_id).where(
                    MonitorHistory.rule_id == rule_id,
                    MonitorHistory.external_id == external_id,
                )
            )
            found = existing.scalar_one_or_none()
            if found is not None:
                return str(found)

        history_id = uuid4()
        session.add(
            MonitorHistory(
                history_id=history_id,
                rule_id=rule_id,
                tenant_id=tenant_id,
                kind=kind,
                summary=summary,
                actor=actor,
                source=source,
                external_id=external_id,
                occurred_at=occurred_at or datetime.now(),
                details_json=details or {},
            )
        )
        return str(history_id)

    async def list_for_monitor(
        self,
        session: AsyncSession,
        rule_id: str,
        *,
        tenant_id: str | None = None,
        limit: int = 200,
    ) -> list[MonitorHistory]:
        """
        Return a monitor's timeline, newest first. When `tenant_id` is given,
        incident-derived rows are isolated to that tenant while tenant-agnostic
        rows (catalog config + deploys, stored with tenant_id NULL) are always
        included.
        """
        stmt = select(MonitorHistory).where(MonitorHistory.rule_id == rule_id)
        if tenant_id is not None:
            stmt = stmt.where(
                (MonitorHistory.tenant_id == tenant_id)
                | (MonitorHistory.tenant_id.is_(None))
            )
        stmt = stmt.order_by(MonitorHistory.occurred_at.desc()).limit(limit)
        result = await session.execute(stmt)
        return list(result.scalars())


# ─── Convenience singletons (mirror the pattern other modules use) ───────

users_db = UsersDB()
monitor_metadata_db = MonitorMetadataDB()
deploys_db = DeploysDB()
maintenance_windows_db = MaintenanceWindowsDB()
monitor_history_db = MonitorHistoryDB()
