"""
Evidence Exports Database Operations
"""

import logging
from typing import List, Optional, Dict, Any
from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import and_, desc, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import EvidenceExport

logger = logging.getLogger(__name__)


class EvidenceExportsDB:
    """Database operations for evidence exports"""
    
    async def create_export(
        self,
        session: AsyncSession,
        export_data: Dict[str, Any],
    ) -> str:
        """
        Create evidence export record.
        """
        export = EvidenceExport(**export_data)
        session.add(export)
        await session.flush()
        return str(export.export_id)
    
    async def get_export(
        self,
        session: AsyncSession,
        export_id: str,
        tenant_id: str,
    ) -> Optional[Dict[str, Any]]:
        """
        Get evidence export by ID.
        """
        try:
            export_uuid = self._to_uuid(export_id)
        except ValueError:
            return None

        stmt = select(EvidenceExport).where(
            and_(
                EvidenceExport.export_id == export_uuid,
                EvidenceExport.tenant_id == tenant_id,
            )
        )
        result = await session.execute(stmt)
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return self._to_dict(row)

    async def get_export_by_id(
        self,
        session: AsyncSession,
        export_id: str,
    ) -> Optional[Dict[str, Any]]:
        """Get evidence export by ID without tenant scoping (internal use only)."""
        try:
            export_uuid = self._to_uuid(export_id)
        except ValueError:
            return None

        stmt = select(EvidenceExport).where(EvidenceExport.export_id == export_uuid)
        result = await session.execute(stmt)
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return self._to_dict(row)
    
    async def list_exports(
        self,
        session: AsyncSession,
        tenant_id: str,
        status_filter: Optional[str] = None,
        export_type: Optional[str] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        limit: int = 50,
    ) -> tuple[List[Dict[str, Any]], int]:
        """
        List evidence exports with filters.
        """
        filters = [EvidenceExport.tenant_id == tenant_id]

        if status_filter:
            filters.append(EvidenceExport.status == status_filter)
        if export_type:
            filters.append(EvidenceExport.export_type == export_type)
        if start_time:
            filters.append(EvidenceExport.created_at >= start_time)
        if end_time:
            filters.append(EvidenceExport.created_at <= end_time)

        stmt = select(EvidenceExport).where(and_(*filters))

        count_stmt = select(func.count()).select_from(stmt.subquery())
        count_result = await session.execute(count_stmt)
        total = count_result.scalar() or 0

        stmt = stmt.order_by(desc(EvidenceExport.created_at)).limit(limit)
        result = await session.execute(stmt)
        rows = result.scalars().all()
        return [self._to_dict(row) for row in rows], total
    
    async def update_export_status(
        self,
        session: AsyncSession,
        export_id: str,
        tenant_id: Optional[str],
        status: str,
        progress: Optional[Dict[str, Any]] = None,
        result: Optional[Dict[str, Any]] = None,
    ) -> None:
        """
        Update evidence export status.
        """
        update_data: Dict[str, Any] = {
            "status": status,
        }

        if progress is not None:
            if "progress_percent" in progress:
                update_data["progress_percent"] = progress[
                    "progress_percent"
                ]
            if "current_step" in progress:
                update_data["current_step"] = progress["current_step"]

        if result is not None:
            update_data.update(result)

        if status == "completed":
            update_data["completed_at"] = datetime.now(timezone.utc)

        try:
            export_uuid = self._to_uuid(export_id)
        except ValueError:
            logger.warning("Skipping export status update for invalid export_id: %s", export_id)
            return

        stmt = update(EvidenceExport).where(EvidenceExport.export_id == export_uuid)
        if tenant_id is not None:
            stmt = stmt.where(EvidenceExport.tenant_id == tenant_id)

        stmt = stmt.values(**update_data)
        await session.execute(stmt)

    @staticmethod
    def _to_uuid(value: str) -> UUID:
        return UUID(str(value))

    @staticmethod
    def _to_dict(row: EvidenceExport) -> Dict[str, Any]:
        return {
            "export_id": str(row.export_id),
            "export_type": row.export_type,
            "tenant_id": row.tenant_id,
            "region": row.region,
            "time_window_start": row.time_window_start,
            "time_window_end": row.time_window_end,
            "filters": row.filters,
            "requester_user_id": row.requester_user_id,
            "requester_role": row.requester_role,
            "purpose": row.purpose,
            "status": row.status,
            "progress_percent": row.progress_percent,
            "current_step": row.current_step,
            "record_count": row.record_count,
            "checksum_sha256": row.checksum_sha256,
            "available_formats": row.available_formats,
            "storage_path": row.storage_path,
            "size_bytes": row.size_bytes,
            "created_at": row.created_at,
            "completed_at": row.completed_at,
            "error_message": row.error_message,
        }

