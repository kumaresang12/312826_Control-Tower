"""
RBAC Service - Role-based access control and Decision API integration
"""

import json
from typing import Dict, Set
from fastapi import Depends, HTTPException, status, Request
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.integration.security_spine.security_spine_client import (
    SecuritySpineClient,
)

_client = SecuritySpineClient()
_security = HTTPBearer()

# Maps both Keycloak roles (ct_admin/ct_executor) and dev-mode roles
# to CT permission strings used by admin/evidence handlers
ROLE_PERMISSIONS: Dict[str, Set[str]] = {
    # Production Keycloak client roles
    "ct_executor": {"control_tower:viewer"},
    "ct_admin": {
        "control_tower:viewer",
        "control_tower:operator",
        "control_tower:admin",
        "control_tower:security_admin",
    },
    # Dev-mode roles (from _DEV_USER in auth_service)
    "control_tower_viewer": {"control_tower:viewer"},
    "control_tower_operator": {"control_tower:viewer", "control_tower:operator"},
    "control_tower_admin": {
        "control_tower:viewer",
        "control_tower:operator",
        "control_tower:admin",
    },
    "control_tower_security_admin": {
        "control_tower:viewer",
        "control_tower:operator",
        "control_tower:admin",
        "control_tower:security_admin",
    },
}

# Actions that require a second approval before execution
APPROVAL_REQUIRED_ACTIONS = {
    "disable_connector",
    "disable_tool",
    "disable_asset_version",
    "pause_workflows",
}


# After — CT never validates JWT, Decision API does
def _is_dev_mode() -> bool:
    non_prod_envs = {"dev", "local", "test"}
    return (
        settings.AUTH_DEV_MODE
        and settings.APP_ENV.lower() in non_prod_envs
    )


def check_approval_required(action_type: str) -> bool:
    """
    Check whether a given admin action requires a second approval.
    Returns True if approval workflow must be triggered before execution.
    """
    return action_type in APPROVAL_REQUIRED_ACTIONS


def require_permission(user: dict, permission: str) -> None:
    """
    Check if user dict has the required CT permission.
    Raises HTTP 403 if permission denied.
    Called directly inside handler functions after get_current_user Depends.

    Security: Checks roles sourced from validated JWT claims only.
    """
    user_roles = user.get("roles", [])
    user_permissions: Set[str] = set()
    for role in user_roles:
        user_permissions.update(ROLE_PERMISSIONS.get(role, set()))

    if permission not in user_permissions:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Access denied by policy",
        )


def require_decision(api_uri: str, api_verb: str):
    async def _check(
        request: Request,
        credentials: HTTPAuthorizationCredentials = Depends(_security),
    ):
        if _is_dev_mode():
            return {"decision": "allow", "dev_mode": True}
        raw_token = credentials.credentials

        # Read body for OPA payload context — request.body() is cached by Starlette
        request_context = None
        if request.method in ("POST", "PUT", "PATCH"):
            try:
                body_bytes = await request.body()
                if body_bytes:
                    request_context = json.loads(body_bytes)
            except Exception as exc:
                import logging
                logging.getLogger(__name__).warning(
                    "require_decision: could not parse request body: %s", exc
                )

        import logging
        logging.getLogger(__name__).debug(
            "require_decision: request_context=%r", request_context
        )

        result = await _client.evaluate_policy(
            user_token=raw_token,
            api_uri=api_uri,
            api_verb=api_verb,
            request_context=request_context,
        )
        if result.get("decision") != "allow":
            raise HTTPException(status_code=403, detail="Access denied by policy")
        return result
    return _check