"""
Anomalies Database Operations
"""

from datetime import datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import and_, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.db_operations.models import Anomaly


class AnomaliesDB:
    """Database operations for anomalies"""

    async def create_anomaly(
        self,
        session: AsyncSession,
        anomaly_data: dict[str, Any],
    ) -> str:
        """
        Create anomaly record in database.

        Args:
            session: Database session
            anomaly_data: Anomaly data dictionary with keys:
                - rule_id: Rule identifier (e.g., "CTW-AR-E001")
                - rule_name: Human-readable rule name
                - tenant_id: Tenant identifier
                - region: Region
                - severity: "critical", "warning", or "info"
                - description: Anomaly description
                - detected_at: Detection timestamp
                - window_start: Time window start
                - window_end: Time window end
                - threshold_value: Expected threshold (optional)
                - actual_value: Actual value that exceeded threshold (optional)
                - context: Additional context as dict (optional)
                - sample_event_ids: List of event UUIDs (optional)

        Returns:
            anomaly_id: UUID string of created anomaly
        """
        anomaly_id = uuid4()

        anomaly = Anomaly(
            anomaly_id=anomaly_id,
            rule_id=anomaly_data["rule_id"],
            rule_name=anomaly_data["rule_name"],
            tenant_id=anomaly_data["tenant_id"],
            region=anomaly_data["region"],
            severity=anomaly_data["severity"],
            description=anomaly_data["description"],
            detected_at=anomaly_data["detected_at"],
            window_start=anomaly_data["window_start"],
            window_end=anomaly_data["window_end"],
            threshold_value=(
                str(anomaly_data.get("threshold_value"))
                if anomaly_data.get("threshold_value") is not None
                else None
            ),
            actual_value=(
                str(anomaly_data.get("actual_value"))
                if anomaly_data.get("actual_value") is not None
                else None
            ),
            context=anomaly_data.get("context", {}),
            sample_event_ids=anomaly_data.get("sample_event_ids", []),
            actions_taken=[],  # Will be updated when alerts are sent
            status="open",
        )

        session.add(anomaly)
        # Note: No flush() needed - commit() will handle it

        return str(anomaly_id)

    async def batch_create_anomalies(
        self,
        session: AsyncSession,
        anomalies_data: list[dict[str, Any]],
    ) -> list[str]:
        """
        Create multiple anomaly records in a single batch operation.

        This is much faster than calling create_anomaly() multiple times
        because it uses a single SQL INSERT with multiple VALUES.

        Args:
            session: Database session
            anomalies_data: List of anomaly data dictionaries
             (same format as create_anomaly)

        Returns:
            List of anomaly_id strings (UUIDs) for created anomalies
        """
        if not anomalies_data:
            return []

        # Prepare all anomaly objects
        anomalies = []
        anomaly_ids = []

        for anomaly_data in anomalies_data:
            anomaly_id = uuid4()
            anomaly_ids.append(str(anomaly_id))

            anomaly = Anomaly(
                anomaly_id=anomaly_id,
                rule_id=anomaly_data["rule_id"],
                rule_name=anomaly_data["rule_name"],
                tenant_id=anomaly_data["tenant_id"],
                region=anomaly_data["region"],
                severity=anomaly_data["severity"],
                description=anomaly_data["description"],
                detected_at=anomaly_data["detected_at"],
                window_start=anomaly_data["window_start"],
                window_end=anomaly_data["window_end"],
                threshold_value=(
                    str(anomaly_data.get("threshold_value"))
                    if anomaly_data.get("threshold_value") is not None
                    else None
                ),
                actual_value=(
                    str(anomaly_data.get("actual_value"))
                    if anomaly_data.get("actual_value") is not None
                    else None
                ),
                context=anomaly_data.get("context", {}),
                sample_event_ids=anomaly_data.get("sample_event_ids", []),
                actions_taken=[],
                status="open",
            )
            anomalies.append(anomaly)

        # Batch insert all anomalies in a single SQL statement
        session.add_all(anomalies)
        # Note: No flush() needed - commit() will handle it

        return anomaly_ids

    async def get_anomaly(
        self,
        session: AsyncSession,
        anomaly_id: str,
        tenant_id: str,
    ) -> dict[str, Any] | None:
        """
        Get anomaly by ID.

        Args:
            session: Database session
            anomaly_id: Anomaly UUID
            tenant_id: Tenant ID (for RLS)

        Returns:
            Anomaly dictionary or None if not found
        """
        try:
            anomaly_uuid = UUID(anomaly_id)
        except ValueError:
            return None

        stmt = select(Anomaly).where(
            and_(
                Anomaly.anomaly_id == anomaly_uuid,
                Anomaly.tenant_id == tenant_id,
            )
        )

        result = await session.execute(stmt)
        anomaly = result.scalar_one_or_none()

        if not anomaly:
            return None

        return self._anomaly_to_dict(anomaly)

    async def list_anomalies(
        self,
        session: AsyncSession,
        tenant_id: str,
        rule_id: str | None = None,
        severity: str | None = None,
        status: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """
        List anomalies with filters.

        Args:
            session: Database session
            tenant_id: Tenant ID (required for RLS)
            rule_id: Filter by rule ID (optional)
            severity: Filter by severity (optional)
            status: Filter by status (optional)
            start_time: Filter by detected_at >= start_time (optional)
            end_time: Filter by detected_at <= end_time (optional)
            limit: Max results (default 100)
            offset: Pagination offset (default 0)

        Returns:
            Tuple of (anomalies list, total count)
        """
        # Build WHERE clause
        conditions = [Anomaly.tenant_id == tenant_id]

        if rule_id:
            conditions.append(Anomaly.rule_id == rule_id)

        if severity:
            conditions.append(Anomaly.severity == severity)

        if status:
            conditions.append(Anomaly.status == status)

        if start_time:
            conditions.append(Anomaly.detected_at >= start_time)

        if end_time:
            conditions.append(Anomaly.detected_at <= end_time)

        # Count query
        count_stmt = (
            select(func.count())
            .select_from(Anomaly)
            .where(and_(*conditions))
        )
        count_result = await session.execute(count_stmt)
        total_count = count_result.scalar()

        # Data query
        stmt = (
            select(Anomaly)
            .where(and_(*conditions))
            .order_by(Anomaly.detected_at.desc())
            .limit(limit)
            .offset(offset)
        )

        result = await session.execute(stmt)
        anomalies = result.scalars().all()

        return (
            [self._anomaly_to_dict(a) for a in anomalies],
            total_count or 0,
        )

    async def update_anomaly_status(
        self,
        session: AsyncSession,
        anomaly_id: str,
        status: str,
        resolution: dict[str, Any] | None = None,
    ) -> None:
        """
        Update anomaly status (e.g., resolve, acknowledge).

        Args:
            session: Database session
            anomaly_id: Anomaly UUID
            status: New status ("open", "acknowledged", "resolved")
            resolution: Resolution details (optional):
                - resolution_type: "auto_recovered", "manual_action",
                 "false_positive"
                - resolution_notes: Free text notes
                - resolved_by: User ID who resolved it
        """
        try:
            anomaly_uuid = UUID(anomaly_id)
        except ValueError:
            return

        update_data = {
            "status": status,
            "updated_at": datetime.utcnow(),
        }

        if resolution:
            update_data["resolution_type"] = resolution.get(
                "resolution_type"
            )
            update_data["resolution_notes"] = resolution.get(
                "resolution_notes"
            )
            update_data["resolved_by"] = resolution.get("resolved_by")

            if status == "resolved":
                update_data["resolved_at"] = datetime.utcnow()

        stmt = (
            update(Anomaly)
            .where(Anomaly.anomaly_id == anomaly_uuid)
            .values(**update_data)
        )

        await session.execute(stmt)

    async def update_actions_taken(
        self,
        session: AsyncSession,
        anomaly_id: str,
        action: dict[str, Any],
    ) -> None:
        """
        Append action to actions_taken list.

        Args:
            session: Database session
            anomaly_id: Anomaly UUID
            action: Action dict:
                - action: "alert_pagerduty", "alert_slack", etc.
                - status: "success" or "failed"
                - timestamp: ISO timestamp
                - error: Error message if failed (optional)
        """
        try:
            anomaly_uuid = UUID(anomaly_id)
        except ValueError:
            return

        # Get current anomaly
        stmt = select(Anomaly).where(Anomaly.anomaly_id == anomaly_uuid)
        result = await session.execute(stmt)
        anomaly = result.scalar_one_or_none()

        if not anomaly:
            return

        # Append action
        actions = anomaly.actions_taken or []
        actions.append(action)

        # Update
        update_stmt = (
            update(Anomaly)
            .where(Anomaly.anomaly_id == anomaly_uuid)
            .values(actions_taken=actions, updated_at=datetime.utcnow())
        )

        await session.execute(update_stmt)

    async def get_recent_anomalies_by_rule(
        self,
        session: AsyncSession,
        tenant_id: str,
        rule_id: str,
        minutes: int = 15,
    ) -> list[dict[str, Any]]:
        """
        Get recent anomalies for a specific rule (for deduplication).

        Args:
            session: Database session
            tenant_id: Tenant ID
            rule_id: Rule ID
            minutes: Look back window in minutes (default 15)

        Returns:
            List of recent anomaly dictionaries
        """
        cutoff_time = datetime.utcnow() - timedelta(minutes=minutes)

        stmt = (
            select(Anomaly)
            .where(
                and_(
                    Anomaly.tenant_id == tenant_id,
                    Anomaly.rule_id == rule_id,
                    Anomaly.detected_at >= cutoff_time,
                )
            )
            .order_by(Anomaly.detected_at.desc())
        )

        result = await session.execute(stmt)
        anomalies = result.scalars().all()

        return [self._anomaly_to_dict(a) for a in anomalies]

    async def get_anomaly_counts(
        self,
        session: AsyncSession,
        tenant_id: str,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> dict[str, int]:
        """
        Get anomaly counts by severity and status.

        Args:
            session: Database session
            tenant_id: Tenant ID
            start_time: Filter start time (optional)
            end_time: Filter end time (optional)

        Returns:
            Dictionary with counts:
            {
                'total': 100,
                'by_severity': {'critical': 50, 'warning': 40, 'info': 10},
                'by_status': {'open': 60, 'acknowledged': 30, 'resolved': 10}
            }
        """
        conditions = [Anomaly.tenant_id == tenant_id]

        if start_time:
            conditions.append(Anomaly.detected_at >= start_time)
        if end_time:
            conditions.append(Anomaly.detected_at <= end_time)

        # Total count
        total_stmt = (
            select(func.count())
            .select_from(Anomaly)
            .where(and_(*conditions))
        )
        total_result = await session.execute(total_stmt)
        total_count = total_result.scalar() or 0

        # By severity
        severity_stmt = (
            select(Anomaly.severity, func.count())
            .where(and_(*conditions))
            .group_by(Anomaly.severity)
        )
        severity_result = await session.execute(severity_stmt)
        by_severity = {row[0]: row[1] for row in severity_result}

        # By status
        status_stmt = (
            select(Anomaly.status, func.count())
            .where(and_(*conditions))
            .group_by(Anomaly.status)
        )
        status_result = await session.execute(status_stmt)
        by_status = {row[0]: row[1] for row in status_result}

        return {
            "total": total_count,
            "by_severity": by_severity,
            "by_status": by_status,
        }

    def _anomaly_to_dict(self, anomaly: Anomaly) -> dict[str, Any]:
        """Convert Anomaly model to dictionary"""
        return {
            "anomaly_id": str(anomaly.anomaly_id),
            "rule_id": anomaly.rule_id,
            "rule_name": anomaly.rule_name,
            "tenant_id": anomaly.tenant_id,
            "region": anomaly.region,
            "severity": anomaly.severity,
            "description": anomaly.description,
            "detected_at": (
                anomaly.detected_at.isoformat()
                if anomaly.detected_at
                else None
            ),
            "window_start": (
                anomaly.window_start.isoformat()
                if anomaly.window_start
                else None
            ),
            "window_end": (
                anomaly.window_end.isoformat()
                if anomaly.window_end
                else None
            ),
            "threshold_value": anomaly.threshold_value,
            "actual_value": anomaly.actual_value,
            "context": anomaly.context or {},
            "sample_event_ids": [
                str(eid) for eid in (anomaly.sample_event_ids or [])
            ],
            "actions_taken": anomaly.actions_taken or [],
            "status": anomaly.status,
            "resolved_at": (
                anomaly.resolved_at.isoformat()
                if anomaly.resolved_at
                else None
            ),
            "resolution_type": anomaly.resolution_type,
            "resolution_notes": anomaly.resolution_notes,
            "resolved_by": anomaly.resolved_by,
            "created_at": (
                anomaly.created_at.isoformat()
                if anomaly.created_at
                else None
            ),
            "updated_at": (
                anomaly.updated_at.isoformat()
                if anomaly.updated_at
                else None
            ),
        }
