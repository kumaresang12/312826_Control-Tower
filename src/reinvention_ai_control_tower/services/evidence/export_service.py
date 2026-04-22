"""
Evidence Export Service
"""
from datetime import datetime, timedelta, timezone

from typing import Optional, List
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.data_models.evidence import (
    EvidenceExportRequest,
    EvidenceExportStatusResponse,
    EvidenceExportListResponse,
    EvidenceDownloadResponse,
)
from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.db_operations.evidence_exports_db import EvidenceExportsDB
from reinvention_ai_control_tower.evidence.generators.audit_timeline_generator import AuditTimelineGenerator
from reinvention_ai_control_tower.evidence.generators.residency_report_generator import ResidencyReportGenerator
from reinvention_ai_control_tower.evidence.generators.access_changes_generator import AccessChangesGenerator
from reinvention_ai_control_tower.evidence.generators.install_active_generator import InstallActiveGenerator
from reinvention_ai_control_tower.storage.s3_client import S3Client
from reinvention_ai_control_tower.services.audit_service import AuditService
from reinvention_ai_control_tower.services.evidence.export_notification_service import (
    ExportNotificationService,
)
from reinvention_ai_control_tower.services.evidence.export_worker import export_worker


class EvidenceExportService:
    """Service for evidence export generation"""

    SUPPORTED_FORMATS = {"json", "csv", "pdf"}
    
    def __init__(self):
        self.exports_db = EvidenceExportsDB()
        self.audit_timeline_generator = AuditTimelineGenerator()
        self.residency_report_generator = ResidencyReportGenerator()
        self.access_changes_generator = AccessChangesGenerator()
        self.install_active_generator = InstallActiveGenerator()
        self.s3_client = S3Client()
        self.audit_service = AuditService()
        self.notification_service = ExportNotificationService()

    
    def _storage_location_for_format(
        self,
        *,
        row: dict,
        tenant_id: str,
        export_id: str,
        fmt: str,
    ) -> tuple[str, str]:
        """Resolve bucket/key for a specific export format."""
        storage_path = row.get("storage_path")
        if storage_path:
            _, remainder = storage_path.split("s3://", 1)
            bucket, key = remainder.split("/", 1)
            if "." in key:
                key = f"{key.rsplit('.', 1)[0]}.{fmt}"
            return bucket, key

        safe_tenant = tenant_id.lower().replace("_", "-")
        bucket = f"{settings.EVIDENCE_STORAGE_BUCKET}-{safe_tenant}"[:63]
        key = f"exports/{export_id}.{fmt}"
        return bucket, key

    
    async def _detect_available_formats(
        self,
        *,
        row: dict,
        tenant_id: str,
        export_id: str,
    ) -> List[str]:
        """Detect formats available in object storage for a completed export."""
        available_formats = row.get("available_formats") or []
        if row.get("status") != "completed":
            return available_formats

        detected = set(str(fmt).lower() for fmt in available_formats if fmt)
        for fmt in ("json", "csv", "pdf"):
            bucket, key = self._storage_location_for_format(
                row=row,
                tenant_id=tenant_id,
                export_id=export_id,
                fmt=fmt,
            )
            try:
                if await self.s3_client.object_exists(bucket=bucket, key=key):
                    detected.add(fmt)
            except Exception:
                # Keep API resilient even if object HEAD checks fail temporarily.
                continue

        return sorted(detected)
    
    async def create_export(
        self,
        request: EvidenceExportRequest,
        requester: dict,
        session: AsyncSession,
    ) -> EvidenceExportStatusResponse:
        """
        Create evidence export request and queue async processing.

        Phase 1:
        - Validate time window <= configured max days.
        - Insert pending record and return export_id.
        - Queue request payload to Kafka.
        """
        start = request.time_window.start
        end = request.time_window.end

        if (start.tzinfo is None) != (end.tzinfo is None):
            raise ValueError(
                "time_window.start and time_window.end must both be timezone-aware or both be naive"
            )

        start_dt = start.astimezone(timezone.utc) if start.tzinfo is not None else start
        end_dt = end.astimezone(timezone.utc) if end.tzinfo is not None else end

        if end_dt <= start_dt:
            raise ValueError("time_window.end must be after time_window.start")

        window_days = (end_dt - start_dt).total_seconds() / 86400
        if window_days > settings.EVIDENCE_EXPORT_RETENTION_DAYS:
            raise ValueError(
                "time_window must be <= "
                f"{settings.EVIDENCE_EXPORT_RETENTION_DAYS} days"
            )

        tenant_id = requester.get("tenant_id")
        if not tenant_id:
            raise ValueError("tenant_id missing in requester context")

        region = requester.get("region") or settings.REGION
        user_id = requester.get("user_id") or requester.get("sub") or "unknown"
        role = requester.get("role")
        if not role:
            roles = requester.get("roles") or []
            if isinstance(roles, list) and roles:
                role = roles[0]
            else:
                role = "unknown"

        export_data = {
            "export_type": request.export_type.value,
            "tenant_id": tenant_id,
            "region": region,
            "time_window_start": request.time_window.start,
            "time_window_end": request.time_window.end,
            "filters": request.filters or {},
            "requester_user_id": str(user_id),
            "requester_role": str(role),
            "purpose": request.purpose,
            "status": "pending",
            "progress_percent": 0,
            "current_step": "queued",
        }

        export_id = await self.exports_db.create_export(session, export_data)
        # flush makes the INSERT visible within this transaction without committing;
        # get_db() commits at the end of the request lifecycle.
        await session.flush()

        created = await self.exports_db.get_export(
            session=session,
            export_id=export_id,
            tenant_id=tenant_id,
        )

        assert created is not None

        await export_worker.enqueue(
            {
                "export_id": export_id,
                "tenant_id": tenant_id,
                "region": region,
                "request": {
                    "export_type": request.export_type.value,
                    "time_window": {
                        "start": request.time_window.start.isoformat(),
                        "end": request.time_window.end.isoformat(),
                    },
                    "filters": request.filters or {},
                    "formats": [fmt.value for fmt in request.formats] if request.formats else ["json"],
                    "purpose": request.purpose,
                },
            }
        )
        await self.notification_service.publish_export_status(
            tenant_id=tenant_id,
            export_id=export_id,
            export_type=request.export_type.value,
            status="pending",
            progress_percent=0,
            current_step="queued",
            message="Export queued",
            metadata={
                "purpose": request.purpose,
                "requested_formats": [fmt.value for fmt in request.formats] if request.formats else ["json"],
            },
        )

        return EvidenceExportStatusResponse(
            export_id=export_id,
            export_type=request.export_type.value,
            status="pending",
            created_at=created["created_at"],
            progress={
                "progress_percent": 0,
                "current_step": "queued",
                "message": "Export queued",
            },
        )
    
    async def get_export_status(
        self,
        export_id: str,
        tenant_id: str,
        session: AsyncSession,
    ) -> EvidenceExportStatusResponse:
        """
        Get export status.
        """
        row = await self.exports_db.get_export(
            session=session,
            export_id=export_id,
            tenant_id=tenant_id,
        )

        if row is None:
            return None  # type: ignore[return-value]

        available_formats = await self._detect_available_formats(
            row=row,
            tenant_id=tenant_id,
            export_id=export_id,
        )

        return EvidenceExportStatusResponse(
            export_id=row["export_id"],
            export_type=row["export_type"],
            status=row["status"],
            created_at=row["created_at"],
            progress={
                "progress_percent": row.get("progress_percent", 0),
                "current_step": row.get("current_step"),
            },
            error=row.get("error_message"),
            available_formats=available_formats,
        )
    
    async def list_exports(
        self,
        tenant_id: str,
        session: AsyncSession,
        status_filter: Optional[str] = None,
        export_type: Optional[str] = None,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        limit: int = 50,
    ) -> EvidenceExportListResponse:
        """
        List evidence exports.
        """
        parsed_start = (
            datetime.fromisoformat(start_time) if start_time else None
        )
        parsed_end = datetime.fromisoformat(end_time) if end_time else None

        rows, total = await self.exports_db.list_exports(
            session=session,
            tenant_id=tenant_id,
            status_filter=status_filter,
            export_type=export_type,
            start_time=parsed_start,
            end_time=parsed_end,
            limit=limit,
        )

        return EvidenceExportListResponse(
            exports=rows,
            total=total,
        )
    
    async def get_download_url(
        self,
        export_id: str,
        tenant_id: str,
        session: AsyncSession,
        format: Optional[str] = None,
    ) -> EvidenceDownloadResponse:
        """
        Get signed download URL for evidence bundle.
        """
        row = await self.exports_db.get_export(
            session=session,
            export_id=export_id,
            tenant_id=tenant_id,
        )

        if row is None or row.get("status") != "completed":
            return None  # type: ignore[return-value]

        requested_format = (format or "json").lower()
        if requested_format not in self.SUPPORTED_FORMATS:
            raise ValueError(f"Unsupported format '{requested_format}'")

        available_formats = [
            str(fmt).lower() for fmt in (row.get("available_formats") or []) if fmt
        ]
        if available_formats and requested_format not in available_formats:
            return None  # type: ignore[return-value]

        bucket, key = self._storage_location_for_format(
            row=row,
            tenant_id=tenant_id,
            export_id=export_id,
            fmt=requested_format,
        )

        if not await self.s3_client.object_exists(bucket=bucket, key=key):
            return None  # type: ignore[return-value]

        url = await self.s3_client.generate_presigned_url(
            bucket=bucket,
            key=key,
            expiration=3600,
        )

        expires_at = datetime.now(timezone.utc) + timedelta(hours=1)
        return EvidenceDownloadResponse(
            download_url=url,
            expires_at=expires_at,
            format=requested_format,
            size_bytes=row.get("size_bytes") or 0,
            checksum_sha256=row.get("checksum_sha256") or "",
        )