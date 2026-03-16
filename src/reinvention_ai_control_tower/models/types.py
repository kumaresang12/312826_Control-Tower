"""Type definitions for Control Tower."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any


class AlertSeverity(Enum):
    """Alert severity levels."""

    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class MetricType(Enum):
    """Metric types."""

    COUNTER = "counter"
    GAUGE = "gauge"
    HISTOGRAM = "histogram"
    SUMMARY = "summary"


class AuditAction(Enum):
    """Audit action types."""

    ACCESS = "access"
    CREATE = "create"
    UPDATE = "update"
    DELETE = "delete"
    EXECUTE = "execute"
    LOGIN = "login"
    LOGOUT = "logout"
    EXPORT = "export"


@dataclass
class Alert:
    """An alert notification."""

    id: str
    title: str
    message: str
    severity: AlertSeverity
    source: str
    created_at: datetime
    metadata: dict[str, Any] = field(default_factory=dict)
    acknowledged: bool = False
    acknowledged_at: datetime | None = None
    acknowledged_by: str | None = None
    resolved: bool = False
    resolved_at: datetime | None = None
    resolution: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary."""
        return {
            "id": self.id,
            "title": self.title,
            "message": self.message,
            "severity": self.severity.value,
            "source": self.source,
            "created_at": self.created_at.isoformat(),
            "acknowledged": self.acknowledged,
            "resolved": self.resolved,
        }


@dataclass
class Metric:
    """A metric data point."""

    name: str
    type: MetricType
    value: float
    labels: dict[str, str] = field(default_factory=dict)
    timestamp: datetime = field(default_factory=datetime.utcnow)


@dataclass
class ComponentHealth:
    """Health status of a component."""

    name: str
    type: str
    status: str
    last_check: datetime
    details: dict[str, Any] = field(default_factory=dict)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary."""
        return {
            "name": self.name,
            "type": self.type,
            "status": self.status,
            "last_check": self.last_check.isoformat(),
            "details": self.details,
            "error": self.error,
        }


@dataclass
class SystemStatus:
    """Overall system status."""

    overall_health: str
    components: list[ComponentHealth]
    last_update: datetime
    active_alerts: int


@dataclass
class AuditEvent:
    """An audit log event."""

    id: str
    action: AuditAction
    actor: str
    resource: str
    resource_type: str
    details: dict[str, Any]
    outcome: str
    timestamp: datetime

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary."""
        return {
            "id": self.id,
            "action": self.action.value,
            "actor": self.actor,
            "resource": self.resource,
            "resource_type": self.resource_type,
            "details": self.details,
            "outcome": self.outcome,
            "timestamp": self.timestamp.isoformat(),
        }

