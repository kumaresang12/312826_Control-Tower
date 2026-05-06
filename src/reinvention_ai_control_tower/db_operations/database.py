"""
Database connection and session management
"""

from collections.abc import AsyncGenerator

from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy import text
from reinvention_ai_control_tower.config import settings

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
    """Initialize database connection, create tables, and setup TimescaleDB"""
    from reinvention_ai_control_tower.db_operations.models import Base
    
    async with engine.begin() as conn:
        # 1. Create tables
        try:
            await conn.run_sync(Base.metadata.create_all)
        except Exception:
            # Handle race conditions where multiple services try to create tables
            pass
        
        # 2. Enable TimescaleDB extension
        try:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE"))
        except Exception:
            # Swallow extension errors (might already exist or user lacks permission)
            pass
            
        # 3. Setup hypertables
        try:
            await conn.execute(text("""
                SELECT create_hypertable('normalized_events', 'event_time', if_not_exists => TRUE);
            """))
        except Exception:
            # Swallow hypertable errors (might not be a TimescaleDB instance)
            pass



async def close_db():
    """Close database connection"""
    await engine.dispose()

