"""
Authentication service. Validates Keycloak JWTs via the realm's public JWKS
(RS256) when VERIFY_TOKEN_SIGNATURE is true; otherwise decodes claims without
signature verification (dev/sandbox). Issuer and audience are verified against
KEYCLOAK_ISSUER and KEYCLOAK_AUDIENCE settings.
Dev mode: when AUTH_DEV_MODE=true + non-prod env + JWT_SECRET_KEY not set.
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
security = HTTPBearer(auto_error=False)

_DEV_USER: dict = {
    "tenant_id": "riai-sec",
    "user_id": "dev-user",
    "region": "us-east-1",
    "roles": [
        "control_tower_viewer",
        "control_tower_operator",
        "control_tower_admin",
        "control_tower_security_admin",
    ],
}


def _is_dev_mode() -> bool:
    """Return True only for explicitly enabled non-production auth bypass."""
    env = settings.APP_ENV.lower()
    non_prod = any(
        env == name.lower() or env.startswith(name.lower() + "-")
        for name in settings.NON_PROD_ENVS
    )
    return (
        settings.AUTH_DEV_MODE
        and non_prod
        and not settings.JWT_SECRET_KEY
    )


def _token_data_to_user_dict(token: TokenData) -> dict:
    return {
        "tenant_id": token.tenant_id,
        "user_id": token.sub,
        "region": token.region,
        "roles": list(set(token.realm_roles + token.client_roles)),
    }


async def get_current_tenant(
    credentials: HTTPAuthorizationCredentials | None = Depends(security),
) -> str:
    if _is_dev_mode():
        return _DEV_USER["tenant_id"]
    if credentials is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Not authenticated")
    token: TokenData = await _validate_token(credentials.credentials)
    if not token.tenant_id:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="tenant_id claim missing")
    return token.tenant_id


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(security),
) -> dict:
    if _is_dev_mode():
        return _DEV_USER
    if credentials is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Not authenticated")
    token: TokenData = await _validate_token(credentials.credentials)
    return _token_data_to_user_dict(token)



async def get_tenant_db(
    current_user: dict = Depends(get_current_user),
) -> AsyncGenerator[AsyncSession, None]:
    """
    FastAPI dependency that yields an AsyncSession with RLS enforced for the
    authenticated user's tenant and region. Chains get_current_user → get_db().

    Security: tenant_id and region both originate from the validated JWT — not
    from raw request input. get_db() passes them via parameterised queries; no
    injection risk. If the JWT carries no region claim, region RLS is skipped
    (all regions for that tenant remain accessible — backward compatible).
    """
    async for session in get_db(
        tenant_id=current_user.get("tenant_id"),
        region=current_user.get("region"),
    ):
        yield session
