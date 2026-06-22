"""
Tests for Keycloak JWT validation (RS256/JWKS + VERIFY_TOKEN_SIGNATURE toggle).

Covers the behaviour ported from the Tools service:
1. tenant_id falls back to DEFAULT_TENANT_ID when the claim is absent
2. an explicit tenant_id claim is preserved
3. VERIFY_TOKEN_SIGNATURE=false decodes claims WITHOUT verifying the signature
4. a token missing `sub` is rejected (401)
5. _get_signing_key raises 401 when no JWKS key matches the token's kid
"""

import pytest
from unittest.mock import patch
from fastapi import HTTPException
from jose import jwt

from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.security.auth.jwt_validator import (
    TokenData,
    validate_keycloak_token,
    _get_signing_key,
)


def _make_jwt(claims: dict) -> str:
    """Build a structurally valid JWT. The signature is irrelevant for the
    unverified-decode path (VERIFY_TOKEN_SIGNATURE=false)."""
    return jwt.encode(claims, "test-secret", algorithm="HS256")


# ─────────────────────────────────────────────────────────────
# 1-2  TokenData tenant_id fallback
# ─────────────────────────────────────────────────────────────

def test_tenant_id_falls_back_to_default_when_absent():
    """No tenant_id claim → TokenData.tenant_id uses DEFAULT_TENANT_ID."""
    with patch.object(settings, "DEFAULT_TENANT_ID", "all"):
        token = TokenData(
            {"sub": "u1", "realm_access": {"roles": []}, "resource_access": {}}
        )
    assert token.tenant_id == "all"


def test_tenant_id_uses_claim_when_present():
    """An explicit tenant_id claim is preserved over the default."""
    with patch.object(settings, "DEFAULT_TENANT_ID", "all"):
        token = TokenData(
            {"sub": "u1", "tenant_id": "tenant-x", "realm_access": {"roles": []}}
        )
    assert token.tenant_id == "tenant-x"


# ─────────────────────────────────────────────────────────────
# 3  VERIFY_TOKEN_SIGNATURE = False (dev/sandbox)
# ─────────────────────────────────────────────────────────────

def test_unverified_decode_reads_claims_without_signature():
    """With verification off, claims are read straight from the token."""
    token_str = _make_jwt(
        {
            "sub": "user-1",
            "tenant_id": "tenant-a",
            "region": "us-east-1",
            "realm_access": {"roles": ["viewer"]},
            "resource_access": {},
        }
    )
    with patch.object(settings, "VERIFY_TOKEN_SIGNATURE", False), patch.object(
        settings, "DEFAULT_TENANT_ID", "all"
    ):
        result = validate_keycloak_token(token_str)

    assert result.sub == "user-1"
    assert result.tenant_id == "tenant-a"
    assert result.region == "us-east-1"
    assert result.realm_roles == ["viewer"]


def test_unverified_decode_applies_tenant_fallback():
    """Sandbox decode of a token with no tenant_id falls back to the default."""
    token_str = _make_jwt(
        {"sub": "user-2", "realm_access": {"roles": []}, "resource_access": {}}
    )
    with patch.object(settings, "VERIFY_TOKEN_SIGNATURE", False), patch.object(
        settings, "DEFAULT_TENANT_ID", "all"
    ):
        result = validate_keycloak_token(token_str)

    assert result.tenant_id == "all"


# ─────────────────────────────────────────────────────────────
# 4  Missing subject is rejected
# ─────────────────────────────────────────────────────────────

def test_missing_sub_raises_401():
    token_str = _make_jwt({"tenant_id": "tenant-a"})
    with patch.object(settings, "VERIFY_TOKEN_SIGNATURE", False):
        with pytest.raises(HTTPException) as exc:
            validate_keycloak_token(token_str)
    assert exc.value.status_code == 401


# ─────────────────────────────────────────────────────────────
# 5  JWKS key lookup
# ─────────────────────────────────────────────────────────────

def test_get_signing_key_no_match_raises_401():
    """A token kid with no matching JWKS key is rejected (401)."""
    fake_jwks = {"keys": [{"kid": "known-key"}]}
    with patch(
        "reinvention_ai_control_tower.security.auth.jwt_validator._fetch_jwks",
        return_value=fake_jwks,
    ):
        with pytest.raises(HTTPException) as exc:
            _get_signing_key("unknown-key")
    assert exc.value.status_code == 401
