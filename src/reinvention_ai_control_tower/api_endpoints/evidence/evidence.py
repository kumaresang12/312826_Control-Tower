"""
Evidence API endpoints
"""

from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, status, Query
from fastapi.security import HTTPBearer

from reinvention_ai_control_tower.data_models.evidence import (
    EvidenceExportRequest,
    EvidenceExportResultResponse,
    EvidenceExportStatusResponse,
    EvidenceExportListResponse,
    EvidenceDownloadResponse,
    VerificationRequest,
    VerificationResultResponse,
    ExportTemplateListResponse,
)
from reinvention_ai_control_tower.services.evidence.export_service import EvidenceExportService
from reinvention_ai_control_tower.services.auth_service import get_current_tenant, get_current_user
from reinvention_ai_control_tower.security.rbac.rbac_service import require_permission

router = APIRouter()
security = HTTPBearer()


@router.post(":export", response_model=EvidenceExportResultResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_evidence_export(
    request: EvidenceExportRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    Request evidence export.
    Large exports are processed asynchronously.
    
    RPC-style endpoint: POST /v1/evidence:export
    
    Required Role: control_tower_viewer
    Audit: Yes
    Rate Limit: 10 exports/hour per tenant
    """
    require_permission(current_user, "control_tower:viewer")
    
    export_service = EvidenceExportService()
    try:
        result = await export_service.create_export(
            request=request,
            requester=current_user,
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.get("/exports/{export_id}")
async def get_export_status(
    export_id: str,
    current_user: dict = Depends(get_current_user),
):
    """
    Get export status and result.
    When complete, includes download URLs.
    
    Required Role: control_tower_viewer
    """
    require_permission(current_user, "control_tower:viewer")
    
    export_service = EvidenceExportService()
    try:
        export = await export_service.get_export_status(
            export_id=export_id,
            tenant_id=current_user.get("tenant_id"),
        )
        if not export:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Export {export_id} not found"
            )
        return export
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.get("/exports", response_model=EvidenceExportListResponse)
async def list_exports(
    status_filter: Optional[str] = Query(None, alias="status", enum=["pending", "processing", "completed", "failed"]),
    export_type: Optional[str] = Query(None),
    start_time: Optional[str] = Query(None),
    end_time: Optional[str] = Query(None),
    limit: int = Query(50, ge=1, le=200),
    current_user: dict = Depends(get_current_user),
):
    """
    List evidence exports for the tenant.
    
    Required Role: control_tower_viewer
    """
    require_permission(current_user, "control_tower:viewer")
    
    export_service = EvidenceExportService()
    try:
        exports = await export_service.list_exports(
            tenant_id=current_user.get("tenant_id"),
            status_filter=status_filter,
            export_type=export_type,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
        )
        return exports
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.get("/exports/{export_id}/download", response_model=EvidenceDownloadResponse)
async def download_export(
    export_id: str,
    format: Optional[str] = Query(None, enum=["json", "csv", "pdf"]),
    current_user: dict = Depends(get_current_user),
):
    """
    Get signed download URL for evidence bundle.
    URL is valid for 1 hour.
    
    Required Role: control_tower_viewer
    Audit: Yes (download logged)
    """
    require_permission(current_user, "control_tower:viewer")
    
    export_service = EvidenceExportService()
    try:
        download = await export_service.get_download_url(
            export_id=export_id,
            tenant_id=current_user.get("tenant_id"),
            format=format,
        )
        if not download:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Export {export_id} not found or not ready"
            )
        return download
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.post("/verify", response_model=VerificationResultResponse)
async def verify_evidence(
    request: VerificationRequest,
    current_user: dict = Depends(get_current_user),
):
    """
    Verify evidence integrity using cryptographic signature (GA feature).
    
    Verification checks:
    1. Checksum matches content
    2. Signature is valid
    3. Signing certificate is trusted
    4. Export was generated by this Control Tower instance
    """
    from reinvention_ai_control_tower.evidence.verification.verification_service import VerificationService
    
    verification_service = VerificationService()
    try:
        result = await verification_service.verify_evidence(
            request=request,
            tenant_id=current_user.get("tenant_id"),
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


@router.get("/templates", response_model=ExportTemplateListResponse)
async def list_export_templates(
    current_user: dict = Depends(get_current_user),
):
    """
    List available export templates with required and optional fields.
    
    Required Role: control_tower_viewer
    """
    require_permission(current_user, "control_tower:viewer")
    
    from reinvention_ai_control_tower.evidence.templates.template_loader import TemplateLoader
    
    template_loader = TemplateLoader()
    try:
        templates = await template_loader.list_templates()
        return ExportTemplateListResponse(templates=templates)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )

