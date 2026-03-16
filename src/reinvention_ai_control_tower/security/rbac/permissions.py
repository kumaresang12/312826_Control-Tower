"""
Permission Definitions
"""

from enum import Enum


class Permission(str, Enum):
    """Control Tower permissions"""
    # Viewer permissions
    VIEWER = "control_tower:viewer"
    
    # Operator permissions
    OPERATOR = "control_tower:operator"
    
    # Admin permissions
    ADMIN = "control_tower:admin"
    
    # Security admin permissions
    SECURITY_ADMIN = "control_tower:security_admin"


# Permission to action mapping
PERMISSION_ACTIONS = {
    Permission.VIEWER: [
        "view_posture",
        "view_health",
        "query_telemetry",
        "export_evidence",
        "view_actions",
    ],
    Permission.OPERATOR: [
        "update_budgets",
        "toggle_alerts",
    ],
    Permission.ADMIN: [
        "disable_connector",
        "enable_connector",
        "disable_tool",
        "disable_asset_version",
        "pause_workflows",
        "approve_actions",
    ],
    Permission.SECURITY_ADMIN: [
        "emergency_kill_switch",
        "bypass_approval",
    ],
}

