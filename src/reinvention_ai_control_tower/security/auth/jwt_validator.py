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
import logging
import time

from reinvention_ai_control_tower.config import settings

_security = HTTPBearer()
logger = logging.getLogger(__name__)
# Per-realm JWKS cache: { issuer_url: { kid: key } }
_jwks_cache: dict[str, dict] = {}

# ── JWKS key cache (Keycloak public signing keys) ───────────────────────────
# Mirrors the Tools service: fetch the realm's public keys once, cache for a
# TTL, and refresh on a key-id miss (handles Keycloak key rotation).
_jwks_cache: dict = {}
_JWKS_CACHE_TTL = 300  # seconds


def _jwks_url() -> str:
    return (
        settings.KEYCLOAK_JWKS_URL
        or f"{settings.KEYCLOAK_ISSUER}/protocol/openid-connect/certs"
    )


def _fetch_jwks() -> dict:
    """Fetch and cache JWKS keys from Keycloak."""
    now = time.monotonic()
    if _jwks_cache.get("keys") and now - _jwks_cache.get("fetched_at", 0) < _JWKS_CACHE_TTL:
        return _jwks_cache
    resp = httpx.get(_jwks_url(), timeout=10.0)
    resp.raise_for_status()
    data = resp.json()
    _jwks_cache["keys"] = data.get("keys", [])
    _jwks_cache["fetched_at"] = now
    return _jwks_cache


def _get_signing_key(kid: str) -> dict:
    """Return the JWK matching `kid`, refreshing the cache once on a miss."""
    jwks = _fetch_jwks()
    for key in jwks.get("keys", []):
        if key.get("kid") == kid:
            return key
    # kid not found — keys may have rotated; force-refresh once and retry.
    _jwks_cache.clear()
    jwks = _fetch_jwks()
    for key in jwks.get("keys", []):
        if key.get("kid") == kid:
            return key
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="No matching JWKS key for token kid",
        headers={"WWW-Authenticate": "Bearer"},
    )

# ── JWKS key cache (Keycloak public signing keys) ───────────────────────────
# Mirrors the Tools service: fetch the realm's public keys once, cache for a
# TTL, and refresh on a key-id miss (handles Keycloak key rotation).
_jwks_cache: dict = {}
_JWKS_CACHE_TTL = 300  # seconds


def _jwks_url() -> str:
    return (
        settings.KEYCLOAK_JWKS_URL
        or f"{settings.KEYCLOAK_ISSUER}/protocol/openid-connect/certs"
    )


def _fetch_jwks() -> dict:
    """Fetch and cache JWKS keys from Keycloak."""
    now = time.monotonic()
    if _jwks_cache.get("keys") and now - _jwks_cache.get("fetched_at", 0) < _JWKS_CACHE_TTL:
        return _jwks_cache
    resp = httpx.get(_jwks_url(), timeout=10.0)
    resp.raise_for_status()
    data = resp.json()
    _jwks_cache["keys"] = data.get("keys", [])
    _jwks_cache["fetched_at"] = now
    return _jwks_cache


def _get_signing_key(kid: str) -> dict:
    """Return the JWK matching `kid`, refreshing the cache once on a miss."""
    jwks = _fetch_jwks()
    for key in jwks.get("keys", []):
        if key.get("kid") == kid:
            return key
    # kid not found — keys may have rotated; force-refresh once and retry.
    _jwks_cache.clear()
    jwks = _fetch_jwks()
    for key in jwks.get("keys", []):
        if key.get("kid") == kid:
            return key
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="No matching JWKS key for token kid",
        headers={"WWW-Authenticate": "Bearer"},
    )


class TokenData:
    def __init__(self, payload: dict):
        self.payload = payload
        self.sub: str = payload.get("sub")
        self.scope: str = payload.get("scope", "")
        # Tenant resolution order:
        #   1. an explicit tenant_id claim (when a Keycloak mapper provides one);
        #   2. the realm segment of the issuer URL (".../realms/<realm>") — each
        #      tenant is modelled as its own Keycloak realm, so the realm IS the
        #      tenant (e.g. iss ".../realms/riai-sec" -> tenant "riai-sec");
        #   3. the configured DEFAULT_TENANT_ID fallback.
        self.tenant_id: str = (
            payload.get("tenant_id")
            or self._tenant_from_issuer(payload.get("iss"))
            or settings.DEFAULT_TENANT_ID
        )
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

    @staticmethod
    def _tenant_from_issuer(iss: str | None) -> str | None:
        """Extract the Keycloak realm (== tenant) from an issuer URL of the form
        '<base>/realms/<realm>'. Returns None when no realm segment is present."""
        if not iss:
            return None
        marker = "/realms/"
        idx = iss.find(marker)
        if idx == -1:
            return None
        realm = iss[idx + len(marker):].split("/", 1)[0].strip()
        return realm or None


# ----------------------------------------------------
# CORE VALIDATOR
# ----------------------------------------------------
def validate_keycloak_token(
    token: str = Depends(oauth2_scheme),
) -> TokenData:
    try:
        if settings.VERIFY_TOKEN_SIGNATURE:
            # Production: verify the RS256 signature against Keycloak's JWKS.
            if not settings.KEYCLOAK_ISSUER or not settings.KEYCLOAK_AUDIENCE:
                logger.error(
                    "Authentication misconfiguration: KEYCLOAK_ISSUER/AUDIENCE missing"
                )
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Authentication service is not configured",
                )
            header = jwt.get_unverified_header(token)
            signing_key = _get_signing_key(header.get("kid"))
            payload = jwt.decode(
                token,
                signing_key,
                algorithms=[settings.KEYCLOAK_ALGORITHM],
                audience=settings.KEYCLOAK_AUDIENCE,
                issuer=settings.KEYCLOAK_ISSUER,
                options={
                    "verify_exp": True,
                    "verify_aud": True,
                    "verify_iss": True,
                },
            )
        else:
            # Dev/sandbox: decode the claims without verifying the signature.
            payload = jwt.get_unverified_claims(token)

    except HTTPException:
        raise
    except JWTError as e:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid token: {exc!s}",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    if "sub" not in payload:
        raise HTTPException(401, "Token missing subject")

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