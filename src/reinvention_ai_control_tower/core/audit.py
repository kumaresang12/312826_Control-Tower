"""Audit Logger - Audit logging for compliance."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import uuid4

import structlog

from reinvention_ai_control_tower.models.types import AuditEvent, AuditAction

logger = structlog.get_logger(__name__)


class AuditLogger:
    """Logger for audit events."""

    def __init__(self, retention_days: int = 90) -> None:
        self.retention_days = retention_days
        self._events: list[AuditEvent] = []

    def log(
        self,
        action: AuditAction,
        actor: str,
        resource: str,
        resource_type: str,
        details: dict[str, Any] | None = None,
        outcome: str = "success",
    ) -> AuditEvent:
        """Log an audit event."""
        event = AuditEvent(
            id=str(uuid4()),
            action=action,
            actor=actor,
            resource=resource,
            resource_type=resource_type,
            details=details or {},
            outcome=outcome,
            timestamp=datetime.utcnow(),
        )

        self._events.append(event)

        # Log to structured logger
        logger.info(
            "Audit event",
            event_id=event.id,
            action=action.value,
            actor=actor,
            resource=resource,
            resource_type=resource_type,
            outcome=outcome,
        )

        return event

    def log_access(
        self,
        actor: str,
        resource: str,
        resource_type: str,
        details: dict[str, Any] | None = None,
    ) -> AuditEvent:
        """Log an access event."""
        return self.log(
            action=AuditAction.ACCESS,
            actor=actor,
            resource=resource,
            resource_type=resource_type,
            details=details,
        )

    def log_create(
        self,
        actor: str,
        resource: str,
        resource_type: str,
        details: dict[str, Any] | None = None,
    ) -> AuditEvent:
        """Log a create event."""
        return self.log(
            action=AuditAction.CREATE,
            actor=actor,
            resource=resource,
            resource_type=resource_type,
            details=details,
        )

    def log_update(
        self,
        actor: str,
        resource: str,
        resource_type: str,
        changes: dict[str, Any] | None = None,
    ) -> AuditEvent:
        """Log an update event."""
        return self.log(
            action=AuditAction.UPDATE,
            actor=actor,
            resource=resource,
            resource_type=resource_type,
            details={"changes": changes} if changes else None,
        )

    def log_delete(
        self,
        actor: str,
        resource: str,
        resource_type: str,
        details: dict[str, Any] | None = None,
    ) -> AuditEvent:
        """Log a delete event."""
        return self.log(
            action=AuditAction.DELETE,
            actor=actor,
            resource=resource,
            resource_type=resource_type,
            details=details,
        )

    def query(
        self,
        actor: str | None = None,
        resource_type: str | None = None,
        action: AuditAction | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[AuditEvent]:
        """Query audit events."""
        events = self._events

        if actor:
            events = [e for e in events if e.actor == actor]
        if resource_type:
            events = [e for e in events if e.resource_type == resource_type]
        if action:
            events = [e for e in events if e.action == action]
        if start_time:
            events = [e for e in events if e.timestamp >= start_time]
        if end_time:
            events = [e for e in events if e.timestamp <= end_time]

        # Sort by timestamp descending
        events = sorted(events, key=lambda e: e.timestamp, reverse=True)
        return events[:limit]

    def get_event(self, event_id: str) -> AuditEvent | None:
        """Get an audit event by ID."""
        for event in self._events:
            if event.id == event_id:
                return event
        return None

    def count(self) -> int:
        """Get total number of audit events."""
        return len(self._events)

