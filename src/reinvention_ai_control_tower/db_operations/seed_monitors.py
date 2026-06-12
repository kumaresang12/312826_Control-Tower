"""
Seed the `monitor_metadata` (and `users`) tables from the Python catalog.

This is the production-path backfill for the monitor catalog. It lives under
`src/` (not `tests/`) so it ships inside the container image and can run as a
Kubernetes Job / initContainer:

    python -m reinvention_ai_control_tower.db_operations.seed_monitors

Run AFTER `init_db()` has created the tables (the api pod does this on
startup). Re-running is safe — every write is an idempotent upsert, so the
Job can run on every deploy and simply re-syncs the table to whatever
`catalog.py` currently holds.

Note: the assembler reads monitors from `monitor_metadata` at runtime and
falls back to the static `catalog.py` dict when the table is empty, so the
dashboard works even before this seed runs — but new environments should run
it so the table is the source of truth (and so runtime-added monitors live
alongside the curated ones).
"""
from __future__ import annotations

import asyncio
import logging
import re

from reinvention_ai_control_tower.api_endpoints.monitors.catalog import MONITORS
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal
from reinvention_ai_control_tower.db_operations.monitors_db import (
    monitor_metadata_db,
    users_db,
)

logger = logging.getLogger(__name__)


def _user_id_from_name(full_name: str) -> str:
    """
    Turn "Tomás Castro" → "tomas.castro". Used as a stable User.id when we
    don't have one yet (real systems would use the Keycloak sub / SSO ID).
    """
    ascii_name = (
        full_name.lower()
        .replace("á", "a").replace("é", "e").replace("í", "i")
        .replace("ó", "o").replace("ú", "u").replace("ñ", "n")
    )
    return re.sub(r"[^a-z0-9]+", ".", ascii_name).strip(".")


async def seed() -> int:
    """
    Walk the catalog → upsert users → upsert monitor_metadata (full
    definition: operational metadata + PromQL expr + threshold + tags).
    Returns the number of monitors seeded.
    """
    catalog_monitors = list(MONITORS.values())
    logger.info("Found %d monitors in catalog.py", len(catalog_monitors))

    # 1. One user per unique owner_name, keyed by a derived stable id.
    unique_owners: dict[str, tuple[str, str]] = {}
    for m in catalog_monitors:
        uid = _user_id_from_name(m.owner_name)
        unique_owners[uid] = (m.owner_name, m.owner_short)

    logger.info("Upserting %d unique users", len(unique_owners))
    async with AsyncSessionLocal() as session:
        for uid, (name, short) in sorted(unique_owners.items()):
            await users_db.upsert(session, id=uid, name=name, short_name=short)
        await session.commit()

    # 2. One row per monitor — the FULL definition (Option A source of truth).
    #    related_monitor_ids is intentionally NOT seeded: correlated monitors
    #    are discovered dynamically at read time, never stored per-row.
    logger.info("Upserting %d monitor_metadata rows", len(catalog_monitors))
    async with AsyncSessionLocal() as session:
        for m in catalog_monitors:
            await monitor_metadata_db.upsert(
                session,
                rule_id=m.id,
                title=m.title,
                description=m.description,
                team=m.team,
                priority=m.priority,
                category=m.category,
                owner_user_id=_user_id_from_name(m.owner_name),
                owner_name=m.owner_name,
                owner_short=m.owner_short,
                runbook_url=None,
                expr=m.expr,
                unit=m.unit,
                service=m.service,
                env=m.env,
                region=m.region,
                cluster=m.cluster,
                threshold_value=m.threshold.value if m.threshold else None,
                threshold_comparator=m.threshold.comparator if m.threshold else None,
                evaluated_every_ms=m.evaluated_every_ms,
                show_on_dashboard=m.show_on_dashboard,
            )
        await session.commit()

    # 3. Reconcile: drop any monitor_metadata rows no longer in the catalog,
    #    so a full re-seed makes the table exactly match catalog.py.
    keep_ids = [m.id for m in catalog_monitors]
    async with AsyncSessionLocal() as session:
        removed = await monitor_metadata_db.delete_not_in(session, keep_ids)
        await session.commit()
    if removed:
        logger.info("Reconcile: removed %d retired monitors", removed)

    logger.info("Seed complete: %d monitors (%d removed).", len(catalog_monitors), removed)
    return len(catalog_monitors)


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    await seed()


if __name__ == "__main__":
    asyncio.run(main())
