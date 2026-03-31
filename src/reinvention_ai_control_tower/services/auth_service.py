"""
Authentication service

Production path: decodes and validates the Bearer JWT using the local
secret key (HS256) or Keycloak JWKS, depending on what is configured.

Dev / local path: when JWT_SECRET_KEY is not set, any bearer token is
accepted and a hardcoded dev-user context is returned so that API
endpoints can be exercised without a real Keycloak instance.
"""

import logging

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.security.auth.jwt_validator import (
    validate_keycloak_token,
    TokenData,
)

logger = logging.getLogger(__name__)
security = HTTPBearer()

# Dev-mode user returned when JWT_SECRET_KEY is not configured.
# Includes every role so all permission checks pass locally.
_DEV_USER: dict = {
    "tenant_id": "tenant-dev",
    "user_id": "dev-user",
    "roles": [
        "control_tower_viewer",
        "control_tower_operator",
        "control_tower_admin",
        "control_tower_security_admin",
    ],
}


def _is_dev_mode() -> bool:
    """Return True when JWT validation is intentionally disabled (no secret configured)."""
    return not settings.JWT_SECRET_KEY


def _token_data_to_user_dict(token: TokenData) -> dict:
    """Convert TokenData into the dict shape expected by RBAC / service layer."""
    all_roles = list(set(token.realm_roles + token.client_roles))
    return {
        "tenant_id": token.tenant_id,
        "user_id": token.sub,
        "roles": all_roles,
    }


async def get_current_tenant(
    credentials: HTTPAuthorizationCredentials = Depends(security),
) -> str:
    """
    Extract and validate JWT token, return tenant_id.
    This is a FastAPI dependency for authentication.
    """
    if _is_dev_mode():
        logger.debug("Dev mode: JWT validation skipped, returning dev tenant_id")
        return _DEV_USER["tenant_id"]

    token: TokenData = validate_keycloak_token(credentials.credentials)
    tenant_id = token.tenant_id
    if not tenant_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="tenant_id claim missing from token",
        )
    return tenant_id


async def get_current_user(
    credentials: HTTPAuthorizationCredentials = Depends(security),
) -> dict:
    """
    Extract and validate JWT token, return full user context dict.

    Returns a dict with:
      - tenant_id: str
      - user_id:   str  (JWT ``sub`` claim)
      - roles:     list[str]  (realm + client roles combined)

    In dev mode (JWT_SECRET_KEY not set) returns a hardcoded admin user
    so that any bearer token (including "dummy") works for local testing.
    """
    if _is_dev_mode():
        logger.debug("Dev mode: JWT validation skipped, returning dev user context")
        return _DEV_USER

    token: TokenData = validate_keycloak_token(credentials.credentials)
    return _token_data_to_user_dict(token)

