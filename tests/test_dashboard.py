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

def test_system_status_unknown_when_no_components():
    dashboard = Dashboard()
    status = dashboard.get_system_status()
    assert status.overall_health == "unknown"
    assert status.components == []


def test_system_status_critical_when_any_component_critical():
    dashboard = Dashboard()
    dashboard.register_component("ingestor", "service")
    dashboard.register_component("processor", "service")
    dashboard.update_component_status("ingestor", "healthy")
    dashboard.update_component_status("processor", "critical")

    status = dashboard.get_system_status()
    assert status.overall_health == "critical"


def test_system_status_degraded_for_mixed_states():
    dashboard = Dashboard()
    dashboard.register_component("ingestor", "service")
    dashboard.register_component("processor", "service")
    dashboard.update_component_status("ingestor", "healthy")
    dashboard.update_component_status("processor", "unknown")

    status = dashboard.get_system_status()
    assert status.overall_health == "degraded"


def test_get_component_health_missing_returns_none():
    dashboard = Dashboard()
    assert dashboard.get_component_health("missing") is None


def test_get_all_components_empty():
    dashboard = Dashboard()
    assert dashboard.get_all_components() == []


def test_update_nonexistent_component_is_noop():
    dashboard = Dashboard()
    old_last_update = dashboard._last_update

    dashboard.update_component_status("missing", "healthy", {"k": "v"})

    assert dashboard.get_component_health("missing") is None
    assert dashboard._last_update == old_last_update


def test_to_dict_contains_expected_structure():
    dashboard = Dashboard()
    dashboard.register_component("consumer", "kafka")
    dashboard.update_component_status("consumer", "healthy", {"lag": 0})

    output = dashboard.to_dict()
    assert set(output.keys()) == {
        "overall_health",
        "components",
        "last_update",
        "active_alerts",
    }
    assert output["overall_health"] == "healthy"
    assert isinstance(output["components"], list)
    assert output["active_alerts"] == 0
