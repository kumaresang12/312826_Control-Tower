"""
Admin API endpoints
"""

from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, status, Query
from fastapi.security import HTTPBearer

from reinvention_ai_control_tower.data_models.admin import (
    TenantPostureResponse,
    PostureHistoryResponse,
    DisableConnectorRequest,
    EnableConnectorRequest,
    DisableAssetVersionRequest,
    DisableToolRequest,
    PauseScheduledWorkflowsRequest,
    EmergencyKillSwitchRequest,
    TenantBudgetsResponse,
    TenantBudgetsUpdateRequest,
    AdminActionResultResponse,
    PendingApprovalResponse,
    ApprovalListResponse,
    ApproveRequest,
    DenyRequest,
    AdminActionListResponse,
)
from reinvention_ai_control_tower.services.admin.posture_service import PostureService
from reinvention_ai_control_tower.services.admin.control_service import ControlService
from reinvention_ai_control_tower.services.admin.budget_service import BudgetService
from reinvention_ai_control_tower.services.admin.approval_service import ApprovalService
from reinvention_ai_control_tower.services.auth_service import get_current_tenant, get_current_user
from reinvention_ai_control_tower.security.rbac.rbac_service import require_decision, require_permission

router = APIRouter()
security = HTTPBearer()


@router.get("/tenants/{tenant_id}/posture", response_model=TenantPostureResponse)
async def get_tenant_posture(
    tenant_id: str,
    include_deprecated: bool = Query(False, description="Include deprecated assets/versions"),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*/posture", "GET")),
):
    """
    Get tenant posture snapshot including enabled connectors, installed assets,
    Hub settings, Memory settings, and Tools configuration.
    
    Required Role: control_tower_viewer
    """
    require_permission(current_user, "control_tower:viewer")
    
    posture_service = PostureService()
    try:
        posture = await posture_service.get_tenant_posture(
            tenant_id=tenant_id,
            include_deprecated=include_deprecated,
        )
        if not posture:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Tenant {tenant_id} not found"
            )
        return posture
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.get("/tenants/{tenant_id}/posture/history", response_model=PostureHistoryResponse)
async def get_tenant_posture_history(
    tenant_id: str,
    start_time: str = Query(..., description="Start time (ISO-8601)"),
    end_time: str = Query(..., description="End time (ISO-8601)"),
    limit: int = Query(100, ge=1, le=1000),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*/posture/history", "GET")),
):
    """
    Get tenant posture change history for audit purposes.
    
    Required Role: control_tower_viewer
    """
    require_permission(current_user, "control_tower:viewer")
    
    posture_service = PostureService()
    try:
        history = await posture_service.get_posture_history(
            tenant_id=tenant_id,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
        )
        return history
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/tenants/{tenant_id}:disableConnector", response_model=AdminActionResultResponse)
async def disable_connector(
    tenant_id: str,
    request: DisableConnectorRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*:disableConnector", "POST")),
):
    """
    Disable a connector for tenant.
    
    Required Role: control_tower_admin
    Approval Required: Yes (regulated tenants)
    Audit: Yes
    
    This is a HIGH-IMPACT action.
    """
    require_permission(current_user, "control_tower:admin")
    
    control_service = ControlService()
    try:
        result = await control_service.disable_connector(
            tenant_id=tenant_id,
            request=request,
            requester=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/tenants/{tenant_id}:enableConnector", response_model=AdminActionResultResponse)
async def enable_connector(
    tenant_id: str,
    request: EnableConnectorRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*:enableConnector", "POST")),
):
    """
    Re-enable a previously disabled connector.
    
    Required Role: control_tower_admin
    Audit: Yes
    """
    require_permission(current_user, "control_tower:admin")
    
    control_service = ControlService()
    try:
        result = await control_service.enable_connector(
            tenant_id=tenant_id,
            request=request,
            requester=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/tenants/{tenant_id}:disableAssetVersion", response_model=AdminActionResultResponse)
async def disable_asset_version(
    tenant_id: str,
    request: DisableAssetVersionRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*:disableAssetVersion", "POST")),
):
    """
    Disable a marketplace asset version for tenant.
    
    Required Role: control_tower_admin
    Approval Required: Yes (regulated tenants)
    Audit: Yes
    """
    require_permission(current_user, "control_tower:admin")
    
    control_service = ControlService()
    try:
        result = await control_service.disable_asset_version(
            tenant_id=tenant_id,
            request=request,
            requester=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/tenants/{tenant_id}:disableTool", response_model=AdminActionResultResponse)
async def disable_tool(
    tenant_id: str,
    request: DisableToolRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*:disableTool", "POST")),
):
    """
    Disable a tool for tenant.
    
    Required Role: control_tower_admin
    Approval Required: Yes (regulated tenants)
    Audit: Yes
    """
    require_permission(current_user, "control_tower:admin")
    
    control_service = ControlService()
    try:
        result = await control_service.disable_tool(
            tenant_id=tenant_id,
            request=request,
            requester=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/tenants/{tenant_id}:pauseScheduledWorkflows", response_model=AdminActionResultResponse)
async def pause_scheduled_workflows(
    tenant_id: str,
    request: PauseScheduledWorkflowsRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*:pauseScheduledWorkflows", "POST")),
):
    """
    Pause all scheduled/recurring workflows for tenant.
    Currently running workflows are not affected.
    
    Required Role: control_tower_admin
    Approval Required: Yes
    Audit: Yes
    
    Note: GA feature; requires Hub integration.
    """
    require_permission(current_user, "control_tower:admin")
    
    control_service = ControlService()
    try:
        result = await control_service.pause_scheduled_workflows(
            tenant_id=tenant_id,
            request=request,
            requester=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/tenants/{tenant_id}:emergencyKillSwitch", response_model=AdminActionResultResponse)
async def emergency_kill_switch(
    tenant_id: str,
    request: EmergencyKillSwitchRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*:emergencyKillSwitch", "POST")),
):
    """
    EMERGENCY USE ONLY
    
    Immediately halts all platform activity for tenant:
    - Pauses all workflows
    - Disables all connectors
    - Disables all tool invocations
    - Blocks new runs
    
    Required Role: control_tower_security_admin
    Requires: Active incident declaration
    Audit: Yes (enhanced logging)
    """
    require_permission(current_user, "control_tower:security_admin")
    
    control_service = ControlService()
    try:
        result = await control_service.emergency_kill_switch(
            tenant_id=tenant_id,
            request=request,
            requester=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.get("/tenants/{tenant_id}/budgets", response_model=TenantBudgetsResponse)
async def get_tenant_budgets(
    tenant_id: str,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*/budgets", "GET")),
):
    """
    Get tenant budget configuration.
    
    Required Role: control_tower_viewer
    """
    require_permission(current_user, "control_tower:viewer")
    
    budget_service = BudgetService()
    try:
        budgets = await budget_service.get_tenant_budgets(tenant_id=tenant_id)
        if not budgets:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Tenant {tenant_id} not found"
            )
        return budgets
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.put("/tenants/{tenant_id}/budgets", response_model=AdminActionResultResponse)
async def update_tenant_budgets(
    tenant_id: str,
    request: TenantBudgetsUpdateRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/tenants/*/budgets", "PUT")),
):
    """
    Update tenant budget configuration.
    Changes take effect immediately.
    
    Required Role: control_tower_operator
    Audit: Yes
    """
    require_permission(current_user, "control_tower:operator")
    
    budget_service = BudgetService()
    try:
        result = await budget_service.update_tenant_budgets(
            tenant_id=tenant_id,
            request=request,
            requester=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.get("/approvals", response_model=ApprovalListResponse)
async def list_pending_approvals(
    status_filter: Optional[str] = Query(None, alias="status", enum=["pending", "approved", "denied", "expired"]),
    limit: int = Query(50, ge=1, le=200),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/approvals", "GET")),
):
    """
    List pending approval requests for the authenticated user.
    
    Required Role: control_tower_admin or control_tower_security_admin
    """
    require_permission(current_user, "control_tower:admin")
    
    approval_service = ApprovalService()
    try:
        approvals = await approval_service.list_approvals(
            user_id=current_user.get("user_id"),
            status_filter=status_filter,
            limit=limit,
        )
        return approvals
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/approvals/{approval_id}:approve", response_model=AdminActionResultResponse)
async def approve_request(
    approval_id: str,
    request: ApproveRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/approvals/*:approve", "POST")),
):
    """
    Approve a pending action request. The action will be executed immediately.
    
    Required Role: Depends on action type
    """
    approval_service = ApprovalService()
    try:
        result = await approval_service.approve_request(
            approval_id=approval_id,
            request=request,
            approver=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/approvals/{approval_id}:deny")
async def deny_request(
    approval_id: str,
    request: DenyRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/approvals/*:deny", "POST")),
):
    """
    Deny a pending action request.
    
    Required Role: Depends on action type
    """
    approval_service = ApprovalService()
    try:
        result = await approval_service.deny_request(
            approval_id=approval_id,
            request=request,
            approver=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.get("/actions", response_model=AdminActionListResponse)
async def list_actions(
    tenant_id: Optional[str] = Query(None),
    action_type: Optional[str] = Query(None),
    status_filter: Optional[str] = Query(None, alias="status", enum=["pending", "completed", "failed", "denied"]),
    start_time: Optional[str] = Query(None),
    end_time: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/actions", "GET")),
):
    """
    List admin actions for audit purposes.
    
    Required Role: control_tower_viewer
    """
    require_permission(current_user, "control_tower:viewer")
    
    control_service = ControlService()
    try:
        actions = await control_service.list_actions(
            tenant_id=tenant_id,
            action_type=action_type,
            status_filter=status_filter,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
        )
        return actions
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


