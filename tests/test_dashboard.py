"""Tests for Dashboard."""

import pytest

from reinvention_ai_control_tower import Dashboard


@pytest.fixture
def dashboard() -> Dashboard:
    """Create a dashboard instance."""
    return Dashboard()


def test_register_component(dashboard: Dashboard) -> None:
    """Test registering a component."""
    dashboard.register_component("canvas-web", "frontend")

    components = dashboard.get_all_components()
    assert len(components) == 1
    assert components[0].name == "canvas-web"


def test_update_component_status(dashboard: Dashboard) -> None:
    """Test updating component status."""
    dashboard.register_component("api", "backend")
    dashboard.update_component_status("api", "healthy", {"response_time": 50})

    health = dashboard.get_component_health("api")
    assert health is not None
    assert health.status == "healthy"
    assert health.details["response_time"] == 50


def test_system_status(dashboard: Dashboard) -> None:
    """Test overall system status."""
    dashboard.register_component("service-a", "backend")
    dashboard.register_component("service-b", "backend")

    dashboard.update_component_status("service-a", "healthy")
    dashboard.update_component_status("service-b", "healthy")

    status = dashboard.get_system_status()
    assert status.overall_health == "healthy"


def test_system_status_degraded(dashboard: Dashboard) -> None:
    """Test degraded system status."""
    dashboard.register_component("service-a", "backend")
    dashboard.register_component("service-b", "backend")

    dashboard.update_component_status("service-a", "healthy")
    dashboard.update_component_status("service-b", "warning")

    status = dashboard.get_system_status()
    assert status.overall_health == "warning"

