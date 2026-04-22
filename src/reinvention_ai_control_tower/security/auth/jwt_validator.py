"""
JWT Validator using JWKS endpoint.
Public keys are fetched dynamically from Keycloak — no static key needed.
Key rotation is handled automatically via kid-based cache refresh.
"""
import logging
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from jose import JWTError, jwt
import httpx

from reinvention_ai_control_tower.config import settings

_security = HTTPBearer()
logger = logging.getLogger(__name__)
_jwks_cache: dict = {}


class TokenData:
    def __init__(self, payload: dict):
        self.payload = payload
        self.sub: str = payload.get("sub")
        self.scope: str = payload.get("scope", "")
        # self.tenant_id: str = payload.get("tenant_id")
        self.tenant_id: str = payload.get("tenant_id") or payload.get("iss", "").split("/realms/")[-1] or None
        self.realm_roles = payload.get("realm_access", {}).get("roles", [])
        # Use azp claim dynamically — works for any client without config coupling
        azp = payload.get("azp", "")
        self.client_roles = (
            payload.get("resource_access", {})
            .get(azp, {})
            .get("roles", [])
        )


async def _fetch_jwks() -> None:
    """Fetch public keys from Keycloak JWKS endpoint. One realm = one key set."""
    jwks_url = f"{settings.KEYCLOAK_ISSUER}/protocol/openid-connect/certs"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.get(jwks_url)
            response.raise_for_status()
            for key in response.json().get("keys", []):
                _jwks_cache[key["kid"]] = key
    except Exception as exc:
        logger.error("Failed to fetch JWKS from %s: %s", jwks_url, exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service unavailable",
        )


async def _get_signing_key(kid: str) -> dict:
    """Return cached key by kid, auto-refreshing on rotation."""
    if kid not in _jwks_cache:
        await _fetch_jwks()
    if kid not in _jwks_cache:
        _jwks_cache.clear()
        await _fetch_jwks()
    if kid not in _jwks_cache:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Unknown token signing key",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return _jwks_cache[kid]


async def _validate_token(token: str) -> TokenData:
    """Core RS256 validation using JWKS. Fails closed on any error."""
    if not settings.KEYCLOAK_ISSUER or not settings.KEYCLOAK_AUDIENCE:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service is not configured",
        )
    try:
        unverified_header = jwt.get_unverified_header(token)
    except JWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid token header: {exc!s}",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    signing_key = await _get_signing_key(unverified_header.get("kid"))

    try:
        payload = jwt.decode(
            token,
            signing_key,
            algorithms=["RS256"],
            audience=settings.KEYCLOAK_AUDIENCE,
            issuer=settings.KEYCLOAK_ISSUER,
            options={"verify_exp": True, "verify_aud": True, "verify_iss": True},
        )
    except JWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid token: {exc!s}",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    if "sub" not in payload:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token missing subject")

    return TokenData(payload)


async def validate_keycloak_token(
    credentials: HTTPAuthorizationCredentials = Depends(_security),
) -> TokenData:
    """FastAPI dependency — validates Bearer token via JWKS."""
    return await _validate_token(credentials.credentials)


def require_roles(required_roles: list[str]):
    async def checker(token: TokenData = Depends(validate_keycloak_token)):
        all_roles = set(token.realm_roles + token.client_roles)
        if not all(role in all_roles for role in required_roles):
            raise HTTPException(status_code=403, detail=f"Missing required roles: {required_roles}")
        return token
    return checker


def require_scopes(required_scopes: list[str]):
    async def checker(token: TokenData = Depends(validate_keycloak_token)):
        token_scopes = token.scope.split()
        if not all(scope in token_scopes for scope in required_scopes):
            raise HTTPException(status_code=403, detail=f"Missing required scopes: {required_scopes}")
        return token
    return checker


def require_tenant(tenant_id: str):
    async def checker(token: TokenData = Depends(validate_keycloak_token)):
        if token.tenant_id != tenant_id:
            raise HTTPException(status_code=403, detail="Invalid tenant")
        return token
    return checker