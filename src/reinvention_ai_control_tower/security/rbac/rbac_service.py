"""
RBAC Service - Role-based access control
"""

from typing import Dict, Any
from fastapi import HTTPException, status


class RBACService:
    """Service for RBAC enforcement"""
    
    # Role definitions
    ROLES = {
        "control_tower_viewer": ["control_tower:viewer"],
        "control_tower_operator": ["control_tower:viewer", "control_tower:operator"],
        "control_tower_admin": ["control_tower:viewer", "control_tower:operator", "control_tower:admin"],
        "control_tower_security_admin": ["control_tower:viewer", "control_tower:operator", "control_tower:admin", "control_tower:security_admin"],
    }
    
    def __init__(self):
        pass
    
    def require_permission(
        self,
        user: Dict[str, Any],
        permission: str,
    ) -> bool:
        """
        Check if user has required permission.
        Raises HTTPException if permission denied.
        
        TODO: Implement permission check:
        1. Get user roles
        2. Check if any role has permission
        3. Raise exception if denied
        """
        user_roles = user.get("roles", [])
        user_permissions = set()
        
        for role in user_roles:
            if role in self.ROLES:
                user_permissions.update(self.ROLES[role])
        
        if permission not in user_permissions:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied: {permission}"
            )
        
        return True
    
    def check_approval_required(
        self,
        action_type: str,
        tenant_id: str,
    ) -> bool:
        """
        Check if action requires approval.
        
        TODO: Implement approval check:
        1. Check action type (high-impact actions require approval)
        2. Check tenant classification (regulated tenants require approval)
        3. Return True if approval required
        """
        # TODO: Implement approval check
        high_impact_actions = [
            "disable_connector",
            "disable_tool",
            "disable_asset_version",
            "pause_scheduled_workflows",
        ]
        
        return action_type in high_impact_actions


def require_permission(user: Dict[str, Any], permission: str) -> bool:
    """Convenience function for permission checks"""
    rbac_service = RBACService()
    return rbac_service.require_permission(user, permission)


def check_approval_required(action_type: str, tenant_id: str) -> bool:
    """Convenience function for approval checks"""
    rbac_service = RBACService()
    return rbac_service.check_approval_required(action_type, tenant_id)

