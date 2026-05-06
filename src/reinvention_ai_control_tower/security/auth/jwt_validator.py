from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
import logging

from reinvention_ai_control_tower.config import settings

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="not_used")
logger = logging.getLogger(__name__)


class TokenData:
    def __init__(self, payload: dict):
        self.payload = payload
        self.sub: str = payload.get("sub")
        self.scope: str = payload.get("scope", "")
        self.tenant_id: str = payload.get("tenant_id")
        # region claim is optional; None means no region-scoped RLS filtering
        self.region: str | None = payload.get("region") or None
        self.realm_roles = payload.get("realm_access", {}).get("roles", [])
        self.client_roles = (
            payload.get("resource_access", {})
            .get(settings.KEYCLOAK_AUDIENCE, {})
            .get("roles", [])
        )


# ----------------------------------------------------
# CORE VALIDATOR
# ----------------------------------------------------
def validate_keycloak_token(
    token: str = Depends(oauth2_scheme),
) -> TokenData:
    if not settings.JWT_SECRET_KEY:
        logger.error("Authentication misconfiguration: JWT_SECRET_KEY missing")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service is not configured",
        )

    if not settings.KEYCLOAK_ISSUER:
        logger.error("Authentication misconfiguration: KEYCLOAK_ISSUER missing")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service is not configured",
        )

    if not settings.KEYCLOAK_AUDIENCE:
        logger.error("Authentication misconfiguration: KEYCLOAK_AUDIENCE missing")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service is not configured",
        )

    try:
        payload = jwt.decode(
            token,
            settings.JWT_SECRET_KEY,
            algorithms=[settings.JWT_ALGORITHM],
            audience=settings.KEYCLOAK_AUDIENCE,
            issuer=settings.KEYCLOAK_ISSUER,
            options={
                "verify_exp": True,
                "verify_aud": True,
                "verify_iss": True,
            },
        )

    except JWTError as e:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid token: {e!s}",
            headers={"WWW-Authenticate": "Bearer"},
        ) from e

    if "sub" not in payload:
        raise HTTPException(401, "Token missing subject")

    if "tenant_id" not in payload:
        raise HTTPException(401, "tenant_id claim missing")

    return TokenData(payload)


# ----------------------------------------------------
# ROLE CHECKERS
# ----------------------------------------------------
def require_roles(required_roles: list[str]):
    def checker(token: TokenData = Depends(validate_keycloak_token)):

        all_roles = set(token.realm_roles + token.client_roles)

        if not all(role in all_roles for role in required_roles):
            raise HTTPException(
                status_code=403,
                detail=f"Missing required roles: {required_roles}",
            )

        return token

    return checker


# ----------------------------------------------------
# SCOPE CHECKERS
# ----------------------------------------------------
def require_scopes(required_scopes: list[str]):
    def checker(token: TokenData = Depends(validate_keycloak_token)):

        token_scopes = token.scope.split()

        if not all(scope in token_scopes for scope in required_scopes):
            raise HTTPException(
                status_code=403,
                detail=f"Missing required scopes: {required_scopes}",
            )

        return token

    return checker


# ----------------------------------------------------
# TENANT CHECK
# ----------------------------------------------------
def require_tenant(tenant_id: str):
    def checker(token: TokenData = Depends(validate_keycloak_token)):

        if token.tenant_id != tenant_id:
            raise HTTPException(
                status_code=403,
                detail="Invalid tenant",
            )

        return token

    return checker


async def _validate_token(token: str) -> TokenData:
    """Async wrapper around validate_keycloak_token for use from auth_service."""
    return validate_keycloak_token(token)
