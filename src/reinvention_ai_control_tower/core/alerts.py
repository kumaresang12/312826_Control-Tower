"""Alert Manager - Manage alerts and notifications."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Callable
from uuid import uuid4

import structlog

from reinvention_ai_control_tower.models.types import Alert, AlertSeverity

logger = structlog.get_logger(__name__)


class AlertManager:
    """Manager for alerts and notifications."""

    def __init__(self) -> None:
        self._alerts: dict[str, Alert] = {}
        self._handlers: list[Callable[[Alert], None]] = []
        self._rules: dict[str, AlertRule] = {}

    def create_alert(
        self,
        title: str,
        message: str,
        severity: AlertSeverity,
        source: str,
        metadata: dict[str, Any] | None = None,
    ) -> Alert:
        """Create and fire a new alert."""
        alert = Alert(
            id=str(uuid4()),
            title=title,
            message=message,
            severity=severity,
            source=source,
            created_at=datetime.utcnow(),
            metadata=metadata or {},
        )

        self._alerts[alert.id] = alert
        self._notify_handlers(alert)

        logger.warning(
            "Alert created",
            alert_id=alert.id,
            title=title,
            severity=severity.value,
            source=source,
        )

        return alert

    def acknowledge_alert(self, alert_id: str, acknowledged_by: str) -> bool:
        """Acknowledge an alert."""
        alert = self._alerts.get(alert_id)
        if not alert:
            return False

        alert.acknowledged = True
        alert.acknowledged_at = datetime.utcnow()
        alert.acknowledged_by = acknowledged_by

        logger.info("Alert acknowledged", alert_id=alert_id, by=acknowledged_by)
        return True

    def resolve_alert(self, alert_id: str, resolution: str | None = None) -> bool:
        """Resolve an alert."""
        alert = self._alerts.get(alert_id)
        if not alert:
            return False

        alert.resolved = True
        alert.resolved_at = datetime.utcnow()
        if resolution:
            alert.resolution = resolution

        logger.info("Alert resolved", alert_id=alert_id)
        return True

    def get_alert(self, alert_id: str) -> Alert | None:
        """Get an alert by ID."""
        return self._alerts.get(alert_id)

    def get_active_alerts(self, severity: AlertSeverity | None = None) -> list[Alert]:
        """Get all active (unresolved) alerts."""
        alerts = [a for a in self._alerts.values() if not a.resolved]
        if severity:
            alerts = [a for a in alerts if a.severity == severity]
        return sorted(alerts, key=lambda a: a.created_at, reverse=True)

    def get_alerts_by_source(self, source: str) -> list[Alert]:
        """Get alerts from a specific source."""
        return [a for a in self._alerts.values() if a.source == source]

    def add_handler(self, handler: Callable[[Alert], None]) -> Callable[[], None]:
        """Add an alert handler."""
        self._handlers.append(handler)
        return lambda: self._handlers.remove(handler)

    def _notify_handlers(self, alert: Alert) -> None:
        """Notify all handlers of a new alert."""
        for handler in self._handlers:
            try:
                handler(alert)
            except Exception as e:
                logger.error("Alert handler error", error=str(e))

    def get_alert_count(self, include_resolved: bool = False) -> dict[str, int]:
        """Get alert counts by severity."""
        alerts = self._alerts.values()
        if not include_resolved:
            alerts = [a for a in alerts if not a.resolved]

        counts = {s.value: 0 for s in AlertSeverity}
        for alert in alerts:
            counts[alert.severity.value] += 1

        return counts


class AlertRule:
    """A rule for automatically creating alerts."""

    def __init__(
        self,
        name: str,
        condition: Callable[[Any], bool],
        severity: AlertSeverity,
        message_template: str,
    ) -> None:
        self.name = name
        self.condition = condition
        self.severity = severity
        self.message_template = message_template
        self.enabled = True

    def evaluate(self, data: Any) -> bool:
        """Evaluate the rule condition."""
        if not self.enabled:
            return False
        return self.condition(data)

    def get_message(self, data: Any) -> str:
        """Get the alert message."""
        return self.message_template.format(**data) if isinstance(data, dict) else self.message_template

