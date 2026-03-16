"""Dashboard - Central control dashboard."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import structlog

from reinvention_ai_control_tower.models.types import SystemStatus, ComponentHealth

logger = structlog.get_logger(__name__)


class Dashboard:
    """Central dashboard for monitoring AI operations."""

    def __init__(self) -> None:
        self._components: dict[str, ComponentHealth] = {}
        self._last_update = datetime.utcnow()

    def register_component(self, name: str, component_type: str) -> None:
        """Register a component for monitoring."""
        self._components[name] = ComponentHealth(
            name=name,
            type=component_type,
            status="unknown",
            last_check=datetime.utcnow(),
        )
        logger.info("Component registered", name=name, type=component_type)

    def update_component_status(
        self,
        name: str,
        status: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Update the status of a component."""
        if name not in self._components:
            logger.warning("Unknown component", name=name)
            return

        self._components[name].status = status
        self._components[name].last_check = datetime.utcnow()
        if details:
            self._components[name].details = details

        self._last_update = datetime.utcnow()

    def get_system_status(self) -> SystemStatus:
        """Get overall system status."""
        components = list(self._components.values())

        # Determine overall health
        if not components:
            overall = "unknown"
        elif all(c.status == "healthy" for c in components):
            overall = "healthy"
        elif any(c.status == "critical" for c in components):
            overall = "critical"
        elif any(c.status == "warning" for c in components):
            overall = "warning"
        else:
            overall = "degraded"

        return SystemStatus(
            overall_health=overall,
            components=components,
            last_update=self._last_update,
            active_alerts=0,  # Would be populated from AlertManager
        )

    def get_component_health(self, name: str) -> ComponentHealth | None:
        """Get health status of a specific component."""
        return self._components.get(name)

    def get_all_components(self) -> list[ComponentHealth]:
        """Get all component health statuses."""
        return list(self._components.values())

    def to_dict(self) -> dict[str, Any]:
        """Convert dashboard state to dictionary."""
        status = self.get_system_status()
        return {
            "overall_health": status.overall_health,
            "components": [c.to_dict() for c in status.components],
            "last_update": status.last_update.isoformat(),
            "active_alerts": status.active_alerts,
        }

