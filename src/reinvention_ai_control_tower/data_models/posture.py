"""
Posture Data Models (Pydantic)
"""

from datetime import datetime
from typing import List, Dict, Any, Optional
from pydantic import BaseModel


class PostureSnapshot(BaseModel):
    """Posture snapshot"""
    snapshot_id: str
    tenant_id: str
    region: str
    snapshot_time: datetime
    connectors: List[Dict[str, Any]]
    installed_assets: List[Dict[str, Any]]
    hub_settings: Dict[str, Any]
    memory_settings: Dict[str, Any]
    tools_settings: Dict[str, Any]
    change_since_last: Optional[Dict[str, Any]] = None


class PostureChange(BaseModel):
    """Posture change"""
    change_id: str
    tenant_id: str
    region: str
    change_time: datetime
    change_type: str
    resource_type: str
    resource_id: str
    previous_state: Dict[str, Any]
    new_state: Dict[str, Any]
    changed_by_user_id: Optional[str] = None
    changed_by_role: Optional[str] = None
    action_id: Optional[str] = None

