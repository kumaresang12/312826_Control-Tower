"""
Evidence API endpoints
"""
import asyncio
import json
import time
from typing import AsyncGenerator, Optional
from uuid import UUID

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, HTTPException, status, Query
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.data_models.evidence import (
    EvidenceExportRequest,
    EvidenceExportStatusResponse,
    EvidenceExportListResponse,
    EvidenceDownloadResponse,
    ExportFormat,
    VerificationRequest,
    VerificationResultResponse,
    ExportTemplateListResponse,
)
from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.services.evidence.export_service import EvidenceExportService
from reinvention_ai_control_tower.services.evidence.export_event_bridge import (
    channel_for,
    history_key_for,
)
from reinvention_ai_control_tower.services.auth_service import get_current_user, get_tenant_db
from reinvention_ai_control_tower.security.rbac.rbac_service import require_decision

router = APIRouter()


@router.post(":export", response_model=EvidenceExportStatusResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_evidence_export(
    request: EvidenceExportRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/evidence:export", "POST")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Request evidence export.
    Large exports are queued and processed asynchronously.

    RPC-style endpoint: POST /v1/evidence:export

    Required Role: ct_admin (Decision API enforced)
    Audit: Yes
    Rate Limit: 10 exports/hour per tenant
    """
    export_service = EvidenceExportService()
    try:
        result = await export_service.create_export(
            request=request,
            requester=current_user,
            session=db,
        )
        return result
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e),
        )


@router.get("/exports/{export_id}")
async def get_export_status(
    export_id: UUID,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/evidence/exports/*", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Get export status and result.
    When complete, includes download URLs.

    Required Role: ct_admin, ct_executor (Decision API enforced)
    """
    export_service = EvidenceExportService()
    try:
        export = await export_service.get_export_status(
            export_id=str(export_id),
            tenant_id=current_user.get("tenant_id"),
            session=db,
        )
        if not export:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Export {export_id} not found",
            )
        return export
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e),
        )


@router.get("/exports", response_model=EvidenceExportListResponse)
async def list_exports(
    status_filter: Optional[str] = Query(None, alias="status", enum=["pending", "processing", "completed", "failed"]),
    export_type: Optional[str] = Query(None),
    start_time: Optional[str] = Query(None),
    end_time: Optional[str] = Query(None),
    limit: int = Query(50, ge=1, le=200),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/evidence/exports", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    List evidence exports for the tenant.

    Required Role: ct_admin, ct_executor (Decision API enforced)
    """
    export_service = EvidenceExportService()
    try:
        exports = await export_service.list_exports(
            tenant_id=current_user.get("tenant_id"),
            status_filter=status_filter,
            export_type=export_type,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
            session=db,
        )
        return exports
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e),
        )


@router.get(
    "/exports/{export_id}/stream",
    summary="Stream live export status updates (SSE)",
    response_class=StreamingResponse,
)
async def stream_export_status(
    export_id: UUID,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/evidence/exports/*", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
) -> StreamingResponse:
    """
    Server-Sent Events (SSE) stream for a single evidence export.

    Connect with the browser ``EventSource`` API::

        const src = new EventSource('/v1/evidence/exports/{export_id}/stream');
        src.onmessage = (e) => {
            const event = JSON.parse(e.data);
            updateProgressBar(event.progress_percent);
            if (event.status === 'completed') {
                src.close();
                triggerDownload(event.export_id);
            }
        };

    Each SSE ``data:`` frame carries a JSON payload that matches the export
    notification schema (``event_id``, ``event_type``, ``event_time``,
    ``tenant_id``, ``export_id``, ``export_type``, ``status``,
    ``progress_percent``, ``current_step``, ``message``, ``metadata``).

    The stream ends automatically once the export reaches a terminal state
    (``completed`` or ``failed``).  A comment keepalive is sent every 20 s
    so proxies and load-balancers do not drop idle connections.

    **Reconnect support**: if the client reconnects after a brief network
    hiccup it will replay up to 50 recent events stored in the Redis
    ring-buffer so no progress update is lost.

    Required Role: ct_admin, ct_executor (Decision API enforced)
    """
    tenant_id: str = current_user.get("tenant_id") or ""

    # Security: verify the export belongs to this tenant before opening
    # the stream. Prevents unauthenticated enumeration of export IDs.
    export_service = EvidenceExportService()
    export = await export_service.get_export_status(
        export_id=str(export_id), tenant_id=tenant_id, session=db
    )
    if not export:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Export {export_id} not found",
        )

    async def _event_generator() -> AsyncGenerator[str, None]:
        """Async generator that yields SSE-formatted strings."""
        redis = aioredis.from_url(
            settings.REDIS_URL, decode_responses=True
        )
        pubsub = redis.pubsub()

        # Subscribe BEFORE reading history to avoid a race between the
        # history read and the subscribe (events that arrive in between
        # would be missed without the early subscribe).
        export_id_str = str(export_id)
        await pubsub.subscribe(channel_for(export_id_str))

        try:
            # ── 1. Replay ring-buffer history (oldest → newest) ──────────
            # Dedup set prevents sending the same event twice when an event
            # appears in both history and the live stream.
            seen: set[str] = set()
            last_keepalive_at = time.monotonic()
            history = await redis.lrange(
                history_key_for(export_id_str), 0, -1
            )
            for raw in reversed(history):   # list is newest-first; reverse → oldest-first
                try:
                    evt = json.loads(raw)
                except json.JSONDecodeError:
                    continue

                # Tenant isolation: never forward another tenant's event.
                if evt.get("tenant_id") != tenant_id:
                    continue

                event_id = evt.get("event_id", "")
                if event_id:
                    seen.add(event_id)

                yield f"data: {raw}\n\n"

                if evt.get("status") in ("completed", "failed"):
                    return   # already terminal; no need to wait for live events

            # ── 2. Stream live events until terminal state ────────────────
            while True:
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=1.0,
                )

                if message is None:
                    # Keepalive comment: keeps the HTTP connection alive
                    # through proxies that close idle connections, but only
                    # at a controlled interval so the stream does not flood.
                    if time.monotonic() - last_keepalive_at >= 20.0:
                        yield ": keepalive\n\n"
                        last_keepalive_at = time.monotonic()
                    await asyncio.sleep(0.05)
                    continue

                raw = message.get("data") or ""
                if not raw:
                    continue

                try:
                    evt = json.loads(raw)
                except json.JSONDecodeError:
                    continue

                # Tenant isolation: drop events for other tenants.
                if evt.get("tenant_id") != tenant_id:
                    continue

                # Dedup: skip events already sent via history replay.
                event_id = evt.get("event_id", "")
                if event_id and event_id in seen:
                    continue
                if event_id:
                    seen.add(event_id)

                yield f"data: {raw}\n\n"
                last_keepalive_at = time.monotonic()

                if evt.get("status") in ("completed", "failed"):
                    return   # gracefully close the stream

        finally:
            await pubsub.unsubscribe(channel_for(export_id_str))
            await redis.close()

    return StreamingResponse(
        _event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            # Disable nginx proxy buffering so each frame is flushed immediately.
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


@router.get("/exports/{export_id}/download", response_model=EvidenceDownloadResponse)
async def download_export(
    export_id: UUID,
    format: ExportFormat = Query(ExportFormat.JSON),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/evidence/exports/*", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Get signed download URL for evidence bundle in requested format.

    Supported formats: json, csv, pdf.
    Default: json.

    URL is valid for 1 hour.

    Required Role: ct_admin, ct_executor (Decision API enforced)
    Audit: Yes (download logged)
    """
    export_service = EvidenceExportService()
    try:
        export = await export_service.get_export_status(
            export_id=str(export_id),
            tenant_id=current_user.get("tenant_id"),
            session=db,
        )
        if not export or export.status != "completed":
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Export {export_id} not found or not completed",
            )

        # Check if requested format is available when metadata is present.
        # Some legacy rows may not have available_formats populated.
        available_formats = getattr(export, "available_formats", []) or []
        if available_formats and format.value not in available_formats:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Format '{format.value}' not available. Available: {', '.join(available_formats)}",
            )

        download = await export_service.get_download_url(
            export_id=str(export_id),
            tenant_id=current_user.get("tenant_id"),
            format=format.value,
            session=db,
        )
        if not download:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Export {export_id} not found or not ready",
            )
        return download
    except HTTPException:
        raise
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e),
        )


@router.post("/verify", response_model=VerificationResultResponse)
async def verify_evidence(
    request: VerificationRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/evidence/verify", "POST")),
):
    """
    Verify evidence integrity using cryptographic signature (GA feature).

    Verification checks:
    1. Checksum matches content
    2. Signature is valid
    3. Signing certificate is trusted
    4. Export was generated by this Control Tower instance

    Required Role: ct_admin, ct_executor (Decision API enforced)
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
            detail=str(e),
        )


@router.get("/templates", response_model=ExportTemplateListResponse)
async def list_export_templates(
    _: object = Depends(require_decision("/v1/evidence/templates", "GET")),
):
    """
    List available export templates with required and optional fields.

    Required Role: ct_admin, ct_executor (Decision API enforced)
    """
    from reinvention_ai_control_tower.evidence.templates.template_loader import TemplateLoader

    template_loader = TemplateLoader()
    try:
        templates = await template_loader.list_templates()
        return ExportTemplateListResponse(templates=templates)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e),
        )