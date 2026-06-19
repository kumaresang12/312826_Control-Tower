"""
DB-backed monitor catalog (Option A).

The monitor catalog is the source of truth for both the list and detail
views. It used to be a hand-written Python dict in `catalog.py`; it now
lives in the Postgres `monitor_metadata` table so monitors can be added /
edited at runtime (POST/PUT/DELETE /v1/monitors) without a code deploy.

This module is the single read path the assembler uses. It:
  - loads every row from `monitor_metadata` and maps it to the same
    `catalog.Monitor` dataclass the rest of the code already speaks, so the
    assembler didn't need a new type;
  - caches the assembled dict in-process for a short TTL so the list
    endpoint (which walks the whole catalog) doesn't re-SELECT on every
    request — the per-monitor Prometheus fan-out is the real cost, not this;
  - falls back to the static `catalog.MONITORS` dict when the table is empty
    or the DB is unreachable, so the cutover is non-breaking (before the
    backfill runs, behaviour is identical to the old code path).

Writes call `invalidate()` so the next read reflects the change immediately.
"""
from __future__ import annotations

import logging
import os
import time

from reinvention_ai_control_tower.api_endpoints.monitors.catalog import (
    MONITORS as STATIC_MONITORS,
    Monitor,
    Threshold,
)
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal
from reinvention_ai_control_tower.db_operations.models import MonitorMetadata
from reinvention_ai_control_tower.db_operations.monitors_db import monitor_metadata_db

logger = logging.getLogger(__name__)

# Short TTL: the catalog changes rarely (only on create/edit/delete, which
# invalidate explicitly), but a TTL bounds staleness across api replicas that
# don't share the in-process cache.
CATALOG_CACHE_TTL_S = float(os.getenv("MONITORS_CATALOG_TTL_S", "30"))

_cache: dict[str, Monitor] | None = None
_cache_ts: float = 0.0


def _row_to_monitor(r: MonitorMetadata) -> Monitor:
    """Map a `monitor_metadata` row to the `Monitor` dataclass the code uses."""
    threshold = None
    if r.threshold_value is not None and r.threshold_comparator:
        threshold = Threshold(
            value=float(r.threshold_value),
            comparator=r.threshold_comparator,
        )
    return Monitor(
        id=r.rule_id,
        title=r.title or r.rule_id,
        description=r.description or "",
        expr=r.expr or "",
        unit=r.unit or "short",
        priority=r.priority or "P3",
        category=r.category or "Infra",
        service=r.service or "",
        env=r.env or "",
        region=r.region or "",
        cluster=r.cluster or "",
        team=r.team or "",
        owner_name=r.owner_name or "",
        owner_short=r.owner_short or "",
        threshold=threshold,
        evaluated_every_ms=r.evaluated_every_ms or 60_000,
        show_on_dashboard=(r.show_on_dashboard if r.show_on_dashboard is not None else True),
        muted_until=r.muted_until,
        muted_by=r.muted_by,
        mute_reason=r.mute_reason,
        # related_monitor_ids intentionally not set — correlated monitors are
        # discovered dynamically at read time, not stored. Defaults to [].
    )


def invalidate() -> None:
    """Drop the cached catalog so the next read reloads from the DB."""
    global _cache, _cache_ts
    _cache = None
    _cache_ts = 0.0


async def get_catalog(*, force: bool = False) -> dict[str, Monitor]:
    """
    Return the full monitor catalog as {rule_id: Monitor}, DB-backed with a
    short in-process TTL cache. Falls back to the static catalog.py dict when
    the table is empty or the DB read fails.
    """
    global _cache, _cache_ts
    now = time.time()
    if not force and _cache is not None and (now - _cache_ts) < CATALOG_CACHE_TTL_S:
        return _cache

    try:
        async with AsyncSessionLocal() as session:
            rows = await monitor_metadata_db.list_all(session)
        if rows:
            catalog = {r.rule_id: _row_to_monitor(r) for r in rows}
        else:
            # Table exists but hasn't been backfilled yet — use the seed dict.
            logger.info(
                "monitor_metadata is empty; falling back to static catalog.py "
                "(%d monitors). Run bootstrap_monitor_metadata to populate.",
                len(STATIC_MONITORS),
            )
            catalog = dict(STATIC_MONITORS)
    except Exception as exc:
        # DB hiccup must not take the dashboard down — serve the static seed.
        logger.warning(
            "monitor_metadata read failed (%s); falling back to static catalog.py",
            exc,
        )
        catalog = dict(STATIC_MONITORS)

    _cache = catalog
    _cache_ts = now
    return catalog


async def get_monitor(monitor_id: str) -> Monitor | None:
    """
    Convenience single-monitor lookup off the cached catalog.
    Returns the monitor regardless of show_on_dashboard status — filtering
    is only for the list view. Detail/insights/history endpoints need access
    to all monitors, not just dashboard-visible ones.
    """
    catalog = await get_catalog()
    return catalog.get(monitor_id)
