"""
JWT Validator using JWKS endpoint.
Public keys are fetched dynamically from Keycloak — no static key needed.
Key rotation is handled automatically via kid-based cache refresh.
Issuer (realm) is resolved dynamically from the token's own 'iss' claim,
but only for realms hosted under the configured KEYCLOAK_ISSUER base URL.
If KEYCLOAK_ISSUER points to a specific realm issuer, validation is limited
to that realm; broader multi-realm support requires configuring a shared base.
"""
import logging
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from jose import JWTError, jwt
import httpx

from reinvention_ai_control_tower.config import settings

_security = HTTPBearer()
logger = logging.getLogger(__name__)
# Per-realm JWKS cache: { issuer_url: { kid: key } }
_jwks_cache: dict[str, dict] = {}


class TokenData:
    def __init__(self, payload: dict):
        self.payload = payload
        self.sub: str = payload.get("sub")
        self.scope: str = payload.get("scope", "")
        self.tenant_id: str = payload.get("tenant_id") or payload.get("iss", "").split("/realms/")[-1] or None
        # region claim is optional; None means no region-scoped RLS filtering
        self.region: str | None = payload.get("region") or None
        self.realm_roles = payload.get("realm_access", {}).get("roles", [])
        # Use azp claim dynamically — works for any client without config coupling
        azp = payload.get("azp", "")
        self.client_roles = (
            payload.get("resource_access", {})
            .get(azp, {})
            .get("roles", [])
        )


async def _fetch_jwks(issuer_url: str) -> None:
    """Fetch JWKS for the given realm issuer URL into the per-realm cache."""
    if settings.KEYCLOAK_JWKS_BASE_URL:
        # Use the Docker-internal base URL but preserve the /realms/{realm} path
        realm_name = issuer_url.split("/realms/", 1)[1]
        jwks_url = f"{settings.KEYCLOAK_JWKS_BASE_URL.rstrip('/')}/realms/{realm_name}/protocol/openid-connect/certs"
    else:
        jwks_url = f"{issuer_url}/protocol/openid-connect/certs"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.get(jwks_url)
            response.raise_for_status()
            realm_keys = _jwks_cache.setdefault(issuer_url, {})
            for key in response.json().get("keys", []):
                realm_keys[key["kid"]] = key
    except Exception as exc:
        logger.error("Failed to fetch JWKS from %s: %s", jwks_url, exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service unavailable",
        )


async def _get_signing_key(kid: str, issuer_url: str) -> dict:
    """Return cached key by (issuer, kid), auto-refreshing on rotation."""
    realm_cache = _jwks_cache.get(issuer_url, {})
    if kid not in realm_cache:
        await _fetch_jwks(issuer_url)
        realm_cache = _jwks_cache.get(issuer_url, {})
    if kid not in realm_cache:
        # Key may have rotated — clear this realm's cache and retry once
        _jwks_cache.pop(issuer_url, None)
        await _fetch_jwks(issuer_url)
        realm_cache = _jwks_cache.get(issuer_url, {})
    if kid not in realm_cache:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Unknown token signing key",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return realm_cache[kid]


async def _validate_token(token: str) -> TokenData:
    """Core RS256 validation using JWKS. Issuer is derived from the token's
    own 'iss' claim so realms can be selected dynamically within the trusted
    KEYCLOAK_ISSUER namespace. The issuer must still match or sit under the
    configured KEYCLOAK_ISSUER base URL."""
    keycloak_base = settings.KEYCLOAK_ISSUER
    if not keycloak_base:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service is not configured",
        )
    try:
        unverified_header = jwt.get_unverified_header(token)
        unverified_claims = jwt.get_unverified_claims(token)
    except JWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid token header: {exc!s}",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    token_issuer = unverified_claims.get("iss", "")
    if not token_issuer:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token missing issuer claim",
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Only accept tokens from the configured Keycloak host
    normalized_base = keycloak_base.rstrip("/")
    if not (token_issuer == normalized_base or token_issuer.startswith(normalized_base + "/")):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token issuer not trusted",
            headers={"WWW-Authenticate": "Bearer"},
        )

    if "/realms/" not in token_issuer:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token issuer must contain /realms/ path",
            headers={"WWW-Authenticate": "Bearer"},
        )

    kid = unverified_header.get("kid")
    if not kid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token missing kid header",
            headers={"WWW-Authenticate": "Bearer"},
        )

    signing_key = await _get_signing_key(kid, token_issuer)

    # Derive expected audience dynamically from the token's aud claim.
    # aud can be a string ("tools-backend-core") or a list (["control-tower-backend-core", "account"]).
    # python-jose requires a string; pick the first non-generic entry from the list.
    # OPA validates the full azp+audience policy combination per tenant.
    raw_aud = unverified_claims.get("aud")
    if not raw_aud:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token missing aud claim",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if isinstance(raw_aud, list):
        primary_aud = next((a for a in raw_aud if a != "account"), raw_aud[0])
    else:
        primary_aud = raw_aud

    try:
        payload = jwt.decode(
            token,
            signing_key,
            algorithms=["RS256"],
            audience=primary_aud,
            issuer=token_issuer,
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