"""
Admin Data Models (Pydantic)
"""

from datetime import datetime
from typing import List, Optional, Dict, Any
from enum import Enum
from pydantic import BaseModel, Field


class TenantPostureResponse(BaseModel):
    """Tenant posture response"""
    tenant_id: str
    region: str
    snapshot_time: datetime
    connectors: List[Dict[str, Any]]
    installed_assets: List[Dict[str, Any]]
    hub_settings: Dict[str, Any]
    memory_settings: Dict[str, Any]
    tools_settings: Dict[str, Any]


class PostureHistoryResponse(BaseModel):
    """Posture history response"""
    tenant_id: str
    changes: List[Dict[str, Any]]


class DisableConnectorRequest(BaseModel):
    """Disable connector request"""
    connector_id: str
    justification: str = Field(..., min_length=10, max_length=500)
    bypass_approval: bool = Field(False, description="Security admin only, incident declared")
    incident_id: Optional[str] = None


class EnableConnectorRequest(BaseModel):
    """Enable connector request"""
    connector_id: str
    justification: str = Field(..., min_length=10)


class DisableAssetVersionRequest(BaseModel):
    """Disable asset version request"""
    asset_id: str
    version: str
    justification: str = Field(..., min_length=10)


class DisableToolRequest(BaseModel):
    """Disable tool request"""
    tool_id: str
    justification: str = Field(..., min_length=10)


class PauseScheduledWorkflowsRequest(BaseModel):
    """Pause scheduled workflows request"""
    justification: str = Field(..., min_length=10)
    pause_duration_hours: Optional[int] = Field(None, ge=1, le=168)


class EmergencyKillSwitchRequest(BaseModel):
    """Emergency kill switch request"""
    incident_id: str = Field(..., description="Active incident ID (required)")
    justification: str = Field(..., min_length=20)


class AdminActionResultResponse(BaseModel):
    """Admin action result response"""
    action_id: str
    action_type: str
    status: str
    executed_at: datetime
    executed_by: str
    message: str
    rollback_available: bool
    rollback_action_id: Optional[str] = None


class PendingApprovalResponse(BaseModel):
    """Pending approval response"""
    approval_id: str
    action_id: str
    action_type: str
    status: str
    requested_by: str
    requested_at: datetime
    expires_at: datetime
    approvers: List[str]
    message: str


class TenantBudgetsResponse(BaseModel):
    """Tenant budgets response"""
    tenant_id: str
    hub: Dict[str, Any]
    connectors: Dict[str, Any]
    memory: Dict[str, Any]


class TenantBudgetsUpdateRequest(BaseModel):
    """Tenant budgets update request"""
    hub: Optional[Dict[str, Any]] = None
    connectors: Optional[Dict[str, Any]] = None
    memory: Optional[Dict[str, Any]] = None


class ApprovalListResponse(BaseModel):
    """Approval list response"""
    approvals: List[Dict[str, Any]]


class ApproveRequest(BaseModel):
    """Approve request"""
    comment: Optional[str] = Field(None, max_length=500)


class DenyRequest(BaseModel):
    """Deny request"""
    reason: str = Field(..., min_length=10)


class AdminActionListResponse(BaseModel):
    """Admin action list response"""
    actions: List[Dict[str, Any]]
    total: int

