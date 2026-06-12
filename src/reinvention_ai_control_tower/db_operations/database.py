"""
Database connection and session management
"""

import logging
from collections.abc import AsyncGenerator

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy import text
from reinvention_ai_control_tower.config import settings

logger = logging.getLogger(__name__)

# Create async engine
# Note: For TimescaleDB, use asyncpg driver
engine = create_async_engine(
    settings.DATABASE_URL.replace("postgresql://", "postgresql+asyncpg://") if settings.DATABASE_URL.startswith("postgresql://") else settings.DATABASE_URL,
    pool_size=settings.DB_POOL_SIZE,
    max_overflow=settings.DB_MAX_OVERFLOW,
    echo=settings.DEBUG,
)

# Create session factory
AsyncSessionLocal = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)

# Base class for models is now defined in models.py to avoid circular imports
# Import it here for backward compatibility
from reinvention_ai_control_tower.db_operations.models import Base


async def set_rls_context(session: AsyncSession, tenant_id: str, region: str | None = None) -> None:
    """Apply tenant/region RLS config keys to an existing session."""
    await session.execute(
        text(
            "SELECT "
            "set_config('app.current_tenant_id', :tenant_id, false), "
            "set_config('app.current_region',    :region,    false)"
        ),
        {"tenant_id": tenant_id, "region": region or ""},
    )


async def get_db(tenant_id: str = None, region: str = None) -> AsyncGenerator[AsyncSession, None]:
    """
    Database session dependency for FastAPI.

    Sets tenant and region context for Row-Level Security (RLS) in a single
    round-trip. Both values originate from validated JWTs — never from raw user
    input.

    - tenant_id present → RLS restricts rows to that tenant.
    - region present    → RLS further restricts rows to that region.
    - region absent     → empty string is stored; the SQL COALESCE guard treats
                          '' as "not set" and skips the region check, so all
                          regions for that tenant remain accessible (backward-
                          compatible with tokens that carry no region claim).
    """
    async with AsyncSessionLocal() as session:
        if tenant_id:
            await set_rls_context(session, tenant_id, region)
        yield session
        await session.commit()


async def init_db():
    """
    Initialize database: create tables and register TimescaleDB hypertables.

    Each step runs in its own transaction so a single DDL failure does not
    cascade-abort the rest (PostgreSQL aborts the whole txn on any error).
    All errors are logged so problems surface in container logs.
    """
    from reinvention_ai_control_tower.db_operations.models import Base

    # ── Step 1: create base tables (idempotent) ────────────────────────────
    declared = sorted(Base.metadata.tables.keys())
    logger.info(
        "Declared %d tables in Base.metadata: %s", len(declared), declared
    )

    # SQLAlchemy's create_all() does check-then-create, which is NOT atomic.
    # Eight containers (api + 6 consumers + scheduler) call init_db() at the
    # same time → races on pg_type / pg_class unique indexes. The race only
    # ever produces UniqueViolation on system catalog rows AFTER another
    # container already created the table, so swallowing it leaves the DB
    # in the right state. Real errors (connection, syntax, permissions)
    # surface on the *next* DDL step or on the first actual write.
    async with engine.begin() as conn:
        try:
            await conn.run_sync(Base.metadata.create_all)
            logger.info("Base.metadata.create_all completed")
        except IntegrityError as exc:
            logger.warning(
                "create_all hit concurrent-create race (another container "
                "won); continuing: %s",
                exc.orig if hasattr(exc, "orig") else exc,
            )
        except Exception as exc:
            logger.error("create_all failed: %s", exc, exc_info=True)
            raise

    # ── Step 2: enable TimescaleDB extension ───────────────────────────────
    async with engine.begin() as conn:
        try:
            await conn.execute(
                text("CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE")
            )
            logger.info("TimescaleDB extension ensured")
        except Exception as exc:
            logger.warning("TimescaleDB extension setup failed: %s", exc)

    # ── Step 2b: add new columns to existing tables (idempotent) ──────────────
    _ADD_COLUMNS: list[tuple[str, str, str]] = [
        # (table, column, definition)
        ("tools_event_details",        "event_type", "VARCHAR(128)"),
        ("memory_event_details",       "event_type", "VARCHAR(128)"),
        ("canvas_event_details",       "event_type", "VARCHAR(128)"),
        ("hub_event_details",          "event_type", "VARCHAR(128)"),
        ("connectors_event_details",   "event_type", "VARCHAR(128)"),
        ("marketplace_event_details",  "event_type", "VARCHAR(128)"),
        # monitor_metadata: query-definition columns added when the monitor
        # catalog moved from catalog.py into Postgres (Option A). The table
        # pre-exists with only the operational-metadata columns, and
        # create_all() never ALTERs an existing table — so add them here.
        ("monitor_metadata", "owner_user_id",        "TEXT"),
        ("monitor_metadata", "title",                "TEXT"),
        ("monitor_metadata", "owner_name",           "TEXT"),
        ("monitor_metadata", "owner_short",          "TEXT"),
        ("monitor_metadata", "runbook_url",          "TEXT"),
        ("monitor_metadata", "expr",                 "TEXT"),
        ("monitor_metadata", "unit",                 "TEXT"),
        ("monitor_metadata", "service",              "TEXT"),
        ("monitor_metadata", "env",                  "TEXT"),
        ("monitor_metadata", "region",               "TEXT"),
        ("monitor_metadata", "cluster",              "TEXT"),
        ("monitor_metadata", "threshold_value",      "DOUBLE PRECISION"),
        ("monitor_metadata", "threshold_comparator", "TEXT"),
        ("monitor_metadata", "evaluated_every_ms",   "INTEGER NOT NULL DEFAULT 60000"),
        ("monitor_metadata", "show_on_dashboard",    "BOOLEAN NOT NULL DEFAULT true"),
        # Conditions-tab columns (GET /v1/monitors/{id}/conditions + /yaml).
        ("monitor_metadata", "monitor_type",            "TEXT DEFAULT 'metric'"),
        ("monitor_metadata", "aggregation",             "TEXT DEFAULT 'rate'"),
        ("monitor_metadata", "evaluation_window_ms",    "INTEGER DEFAULT 300000"),
        ("monitor_metadata", "threshold_warn",          "DOUBLE PRECISION"),
        ("monitor_metadata", "threshold_critical",      "DOUBLE PRECISION"),
        ("monitor_metadata", "recovery_threshold",      "DOUBLE PRECISION"),
        ("monitor_metadata", "no_data_policy",          "TEXT DEFAULT 'ignore'"),
        ("monitor_metadata", "flapping_required_evals", "INTEGER DEFAULT 3"),
        ("monitor_metadata", "flapping_window_ms",      "INTEGER DEFAULT 300000"),
        ("monitor_metadata", "edit_team",               "TEXT"),
        ("monitor_metadata", "edit_scope",              "TEXT"),
        ("monitor_metadata", "mute_team",               "TEXT"),
        ("monitor_metadata", "mute_scope",              "TEXT"),
        ("monitor_metadata", "muted_until",             "TIMESTAMPTZ"),
        ("monitor_metadata", "muted_by",                "TEXT"),
        ("monitor_metadata", "mute_reason",             "TEXT"),
        # Notification routing + escalation policy — diffed into monitor_history
        # CONFIG rows on edit (GET /v1/monitors/{id}/history).
        ("monitor_metadata", "notification_channels",   "JSONB"),
        ("monitor_metadata", "escalation_policy",       "JSONB"),
    ]
    for table, col, defn in _ADD_COLUMNS:
        async with engine.begin() as conn:
            try:
                await conn.execute(
                    text(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col} {defn}")
                )
                logger.debug("Column ensured: %s.%s", table, col)
            except Exception as exc:
                logger.warning("add_column(%s.%s) failed: %s", table, col, exc)

    # ── Step 3: register hypertables (separate txn each, no cascading abort)
    _HYPERTABLES: list[tuple[str, int]] = [
        ("event_fact",                 180),
        ("tools_event_details",        120),
        ("memory_event_details",       120),
        ("canvas_event_details",       120),
        ("hub_event_details",          120),
        ("connectors_event_details",   120),
        ("marketplace_event_details",  120),
        ("llm_usage",                  180),
    ]

    for table, retention_days in _HYPERTABLES:
        # Hypertable conversion
        async with engine.begin() as conn:
            try:
                await conn.execute(
                    text(
                        f"SELECT create_hypertable("
                        f"  '{table}', 'event_time', if_not_exists => TRUE);"
                    )
                )
                logger.info("Hypertable ensured: %s", table)
            except Exception as exc:
                logger.warning("create_hypertable(%s) failed: %s", table, exc)

        # Compression policy
        compress_after = "24 hours" if retention_days == 180 else "48 hours"
        async with engine.begin() as conn:
            try:
                await conn.execute(
                    text(
                        f"ALTER TABLE {table} SET ("
                        f"  timescaledb.compress, "
                        f"  timescaledb.compress_segmentby = 'tenant_id');"
                    )
                )
                await conn.execute(
                    text(
                        f"SELECT add_compression_policy("
                        f"  '{table}', INTERVAL '{compress_after}', "
                        f"  if_not_exists => TRUE);"
                    )
                )
                logger.debug("Compression policy ensured: %s", table)
            except Exception as exc:
                logger.warning("compression(%s) failed: %s", table, exc)

        # Retention policy
        async with engine.begin() as conn:
            try:
                await conn.execute(
                    text(
                        f"SELECT add_retention_policy("
                        f"  '{table}', INTERVAL '{retention_days} days', "
                        f"  if_not_exists => TRUE);"
                    )
                )
                logger.debug("Retention policy ensured: %s", table)
            except Exception as exc:
                logger.warning("retention(%s) failed: %s", table, exc)

    logger.info("init_db: finished")



async def close_db():
    """Close database connection"""
    await engine.dispose()

