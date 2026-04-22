"""
Authentication service. Uses JWKS-based validation — no static key.
Dev mode: when AUTH_DEV_MODE=true + non-prod env + KEYCLOAK_ISSUER not set.
"""
import logging
from typing import AsyncGenerator

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.security.auth.jwt_validator import _validate_token, TokenData
from reinvention_ai_control_tower.db_operations.database import get_db

logger = logging.getLogger(__name__)
security = HTTPBearer()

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
    non_prod_envs = {"dev", "local", "test"}
    return (
        settings.AUTH_DEV_MODE
        and settings.APP_ENV.lower() in non_prod_envs
        and not settings.KEYCLOAK_ISSUER
    )


def _token_data_to_user_dict(token: TokenData) -> dict:
    return {
        "tenant_id": token.tenant_id,
        "user_id": token.sub,
        "roles": list(set(token.realm_roles + token.client_roles)),
    }


async def get_current_tenant(
    credentials: HTTPAuthorizationCredentials = Depends(security),
) -> str:
    if _is_dev_mode():
        return _DEV_USER["tenant_id"]
    token: TokenData = await _validate_token(credentials.credentials)
    if not token.tenant_id:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="tenant_id claim missing")
    return token.tenant_id


async def get_current_user(
    credentials: HTTPAuthorizationCredentials = Depends(security),
) -> dict:
    if _is_dev_mode():
        return _DEV_USER
    token: TokenData = await _validate_token(credentials.credentials)
    return _token_data_to_user_dict(token)



async def get_tenant_db(
    current_user: dict = Depends(get_current_user),
) -> AsyncGenerator[AsyncSession, None]:
    """
    FastAPI dependency that yields an AsyncSession with RLS enforced for the
    authenticated user's tenant. Chains get_current_user → get_db(tenant_id=...).

    Security: tenant_id originates from the validated JWT — not from raw request
    input. get_db() passes it via a parameterised query; no injection risk.
    """
    async for session in get_db(tenant_id=current_user.get("tenant_id")):
        yield session