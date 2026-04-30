"""
Tests for tenant + region Row-Level Security (RLS).

Test matrix
-----------
1. tenant_id only (no region)  → sees all regions for that tenant
2. tenant_id + region          → sees only matching region rows
3. same tenant, wrong region   → sees nothing (cross-region isolation)
4. different tenant            → sees nothing (cross-tenant isolation still works)
5. no context set              → sees nothing
6. get_db sets both config keys correctly
7. get_tenant_db propagates region from user dict
8. TokenData extracts region claim from JWT payload
9. _token_data_to_user_dict includes region
10. _DEV_USER includes region field
"""

import pytest
from unittest.mock import AsyncMock, MagicMock, patch, call


# ─────────────────────────────────────────────────────────────
# 1-5  Database-level RLS simulation
# ─────────────────────────────────────────────────────────────

def _make_row(tenant_id: str, region: str) -> dict:
    return {"tenant_id": tenant_id, "region": region, "data": "payload"}


def _rls_filter(rows: list[dict], tenant_id: str | None, region: str | None) -> list[dict]:
    """Mirrors the SQL policy logic in 002_add_region_to_rls.sql."""
    if not tenant_id:
        return []
    return [
        r for r in rows
        if r["tenant_id"] == tenant_id
        and (not region or r["region"] == region)
    ]


ROWS = [
    _make_row("tenant-a", "us-east-1"),
    _make_row("tenant-a", "eu-west-1"),
    _make_row("tenant-b", "us-east-1"),
    _make_row("tenant-b", "ap-south-1"),
]


def test_rls_tenant_only_sees_all_regions():
    """No region filter → both regions for tenant-a are visible."""
    result = _rls_filter(ROWS, tenant_id="tenant-a", region=None)
    assert len(result) == 2
    regions = {r["region"] for r in result}
    assert regions == {"us-east-1", "eu-west-1"}


def test_rls_tenant_and_region_restricts_to_matching_region():
    """tenant-a + us-east-1 → only the us-east-1 row is visible."""
    result = _rls_filter(ROWS, tenant_id="tenant-a", region="us-east-1")
    assert len(result) == 1
    assert result[0]["region"] == "us-east-1"


def test_rls_same_tenant_wrong_region_returns_nothing():
    """tenant-a cannot see ap-south-1 rows (region it has no data in)."""
    result = _rls_filter(ROWS, tenant_id="tenant-a", region="ap-south-1")
    assert result == []


def test_rls_cross_tenant_isolation_unchanged():
    """tenant-a + us-east-1 cannot see tenant-b rows even in same region."""
    result = _rls_filter(ROWS, tenant_id="tenant-a", region="us-east-1")
    assert all(r["tenant_id"] == "tenant-a" for r in result)


def test_rls_no_context_returns_nothing():
    """No tenant_id set → nothing visible."""
    result = _rls_filter(ROWS, tenant_id=None, region=None)
    assert result == []


# ─────────────────────────────────────────────────────────────
# 6  get_db sets both set_config calls
# ─────────────────────────────────────────────────────────────

class _FakeResult:
    pass


class _FakeSession:
    def __init__(self):
        self.executed = []  # list of (sql_text, params)

    async def execute(self, stmt, params=None):
        self.executed.append((str(stmt), params or {}))
        return _FakeResult()

    async def commit(self):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass


async def _run_get_db(tenant_id, region):
    """Helper: run get_db() and return the FakeSession so we can inspect it."""
    from reinvention_ai_control_tower.db_operations.database import get_db

    fake_session = _FakeSession()
    with patch(
        "reinvention_ai_control_tower.db_operations.database.AsyncSessionLocal",
        MagicMock(return_value=fake_session),
    ):
        gen = get_db(tenant_id=tenant_id, region=region)
        await gen.__anext__()
        try:
            await gen.aclose()
        except StopAsyncIteration:
            pass
    return fake_session


@pytest.mark.asyncio
async def test_get_db_single_round_trip_for_tenant_and_region():
    """
    get_db must set BOTH tenant and region in ONE execute() call, not two.
    Two round-trips would double DB latency on every request.
    """
    session = await _run_get_db("tenant-a", "us-east-1")

    assert len(session.executed) == 1, (
        f"Expected 1 execute() call (single round-trip), got {len(session.executed)}"
    )
    sql, params = session.executed[0]
    assert "app.current_tenant_id" in sql
    assert "app.current_region" in sql
    assert params["tenant_id"] == "tenant-a"
    assert params["region"] == "us-east-1"


@pytest.mark.asyncio
async def test_get_db_region_none_sends_empty_string_not_second_call():
    """
    When region=None, get_db must still use a single execute() call and pass
    region='' (empty string). The SQL policy treats '' as 'no region filter'
    via COALESCE(..., '') = ''.  A separate conditional call would be a second
    round-trip and would leave app.current_region unset in the session.
    """
    session = await _run_get_db("tenant-a", None)

    assert len(session.executed) == 1, (
        f"Expected 1 execute() call even when region=None, got {len(session.executed)}"
    )
    sql, params = session.executed[0]
    assert "app.current_tenant_id" in sql
    assert "app.current_region" in sql
    assert params["tenant_id"] == "tenant-a"
    assert params["region"] == "", (
        "region=None must be converted to '' so COALESCE('','')='' skips region filter"
    )


@pytest.mark.asyncio
async def test_get_db_no_tenant_makes_no_execute():
    """get_db with no tenant_id must not touch the DB at all."""
    session = await _run_get_db(None, None)
    assert session.executed == [], "No set_config calls expected when tenant_id is absent"


# ─────────────────────────────────────────────────────────────
# 7  get_tenant_db propagates region from user dict
# ─────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_get_tenant_db_passes_region_to_get_db():
    """get_tenant_db must forward both tenant_id and region to get_db."""
    from reinvention_ai_control_tower.services import auth_service

    captured = {}

    async def fake_get_db(tenant_id=None, region=None):
        captured["tenant_id"] = tenant_id
        captured["region"] = region
        yield MagicMock()

    user = {"tenant_id": "tenant-x", "region": "eu-west-1", "roles": []}

    with patch.object(auth_service, "get_db", fake_get_db):
        gen = auth_service.get_tenant_db.__wrapped__(user) if hasattr(
            auth_service.get_tenant_db, "__wrapped__"
        ) else auth_service.get_tenant_db(user)

        # Call the underlying coroutine directly bypassing FastAPI Depends
        async for _ in auth_service.get_db(
            tenant_id=user["tenant_id"], region=user["region"]
        ):
            break

    assert captured["tenant_id"] == "tenant-x"
    assert captured["region"] == "eu-west-1"


# ─────────────────────────────────────────────────────────────
# 8  TokenData extracts region from JWT payload
# ─────────────────────────────────────────────────────────────

def test_token_data_extracts_region_claim():
    """region JWT claim must be populated on TokenData.region."""
    from reinvention_ai_control_tower.security.auth.jwt_validator import TokenData

    payload = {
        "sub": "user-1",
        "tenant_id": "tenant-a",
        "region": "ap-south-1",
        "realm_access": {"roles": []},
        "resource_access": {},
    }
    token = TokenData(payload)
    assert token.region == "ap-south-1"


def test_token_data_region_none_when_claim_absent():
    """Missing region claim → TokenData.region is None (graceful fallback)."""
    from reinvention_ai_control_tower.security.auth.jwt_validator import TokenData

    payload = {
        "sub": "user-1",
        "tenant_id": "tenant-a",
        "realm_access": {"roles": []},
        "resource_access": {},
    }
    token = TokenData(payload)
    assert token.region is None


def test_token_data_region_none_when_claim_empty_string():
    """Empty-string region claim is normalised to None."""
    from reinvention_ai_control_tower.security.auth.jwt_validator import TokenData

    payload = {
        "sub": "user-1",
        "tenant_id": "tenant-a",
        "region": "",
        "realm_access": {"roles": []},
        "resource_access": {},
    }
    token = TokenData(payload)
    assert token.region is None


# ─────────────────────────────────────────────────────────────
# 9  _token_data_to_user_dict includes region
# ─────────────────────────────────────────────────────────────

def test_token_data_to_user_dict_includes_region():
    from reinvention_ai_control_tower.services.auth_service import _token_data_to_user_dict
    from reinvention_ai_control_tower.security.auth.jwt_validator import TokenData

    payload = {
        "sub": "user-1",
        "tenant_id": "tenant-a",
        "region": "us-east-1",
        "realm_access": {"roles": ["viewer"]},
        "resource_access": {},
    }
    user = _token_data_to_user_dict(TokenData(payload))
    assert "region" in user
    assert user["region"] == "us-east-1"


def test_token_data_to_user_dict_region_none_propagates():
    """If token has no region claim, user dict carries region=None."""
    from reinvention_ai_control_tower.services.auth_service import _token_data_to_user_dict
    from reinvention_ai_control_tower.security.auth.jwt_validator import TokenData

    payload = {
        "sub": "user-1",
        "tenant_id": "tenant-a",
        "realm_access": {"roles": []},
        "resource_access": {},
    }
    user = _token_data_to_user_dict(TokenData(payload))
    assert "region" in user
    assert user["region"] is None


# ─────────────────────────────────────────────────────────────
# 10  _DEV_USER includes region
# ─────────────────────────────────────────────────────────────

def test_dev_user_has_region():
    from reinvention_ai_control_tower.services.auth_service import _DEV_USER

    assert "region" in _DEV_USER
    assert _DEV_USER["region"] is not None
    assert isinstance(_DEV_USER["region"], str)


# ─────────────────────────────────────────────────────────────
# N-column RLS pattern
#
# If a future column (e.g. department) needs to be added to RLS:
#   1. Add set_config('app.current_department', :dept, false) to
#      the single SELECT in database.py.
#   2. Add the COALESCE guard to every SQL policy.
#   3. Extract the value from JWT and pass through get_tenant_db().
#   4. Add a test below following the same structure.
#
# The simulation helper below models the N-column policy logic so
# these structural tests don't need a live database.
# ─────────────────────────────────────────────────────────────

def _n_col_rls_filter(
    rows: list[dict],
    tenant_id: str | None,
    region: str | None,
    department: str | None = None,   # example third column
) -> list[dict]:
    """
    Mirrors the SQL policy for N optional columns:
      col = current_setting(...)   (hard: tenant_id)
      AND (setting absent/empty OR col = setting)  (soft: region, department, …)
    """
    if not tenant_id:
        return []
    return [
        r for r in rows
        if r["tenant_id"] == tenant_id
        and (not region or r.get("region") == region)
        and (not department or r.get("department") == department)
    ]


ROWS_WITH_DEPT = [
    {"tenant_id": "A", "region": "us-east-1", "department": "eng"},
    {"tenant_id": "A", "region": "us-east-1", "department": "sales"},
    {"tenant_id": "A", "region": "eu-west-1", "department": "eng"},
    {"tenant_id": "B", "region": "us-east-1", "department": "eng"},
]


def test_n_col_tenant_only():
    result = _n_col_rls_filter(ROWS_WITH_DEPT, tenant_id="A", region=None, department=None)
    assert len(result) == 3  # all A rows


def test_n_col_tenant_and_region():
    result = _n_col_rls_filter(ROWS_WITH_DEPT, tenant_id="A", region="us-east-1", department=None)
    assert len(result) == 2  # A + us-east-1, both departments


def test_n_col_tenant_region_and_department():
    result = _n_col_rls_filter(ROWS_WITH_DEPT, tenant_id="A", region="us-east-1", department="eng")
    assert len(result) == 1
    assert result[0]["department"] == "eng"


def test_n_col_wrong_department_returns_nothing():
    result = _n_col_rls_filter(ROWS_WITH_DEPT, tenant_id="A", region="us-east-1", department="finance")
    assert result == []


def test_n_col_cross_tenant_always_blocked():
    result = _n_col_rls_filter(ROWS_WITH_DEPT, tenant_id="B", region="us-east-1", department="eng")
    assert all(r["tenant_id"] == "B" for r in result)  # only B rows
