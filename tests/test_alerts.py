from reinvention_ai_control_tower.core.alerts import AlertManager, AlertRule
from reinvention_ai_control_tower.models.types import AlertSeverity


def _get_two_severities():
    severities = list(AlertSeverity)
    if len(severities) < 2:
        return severities[0], severities[0]
    return severities[0], severities[1]


def test_create_alert_defaults_and_lookup():
    manager = AlertManager()
    sev, _ = _get_two_severities()

    alert = manager.create_alert("CPU High", "CPU crossed threshold", sev, "scheduler")

    assert alert.title == "CPU High"
    assert alert.message == "CPU crossed threshold"
    assert alert.metadata == {}
    assert manager.get_alert(alert.id) is not None


def test_acknowledge_alert_success_and_not_found():
    manager = AlertManager()
    sev, _ = _get_two_severities()
    alert = manager.create_alert("A", "B", sev, "svc")

    assert manager.acknowledge_alert(alert.id, "alice") is True
    updated = manager.get_alert(alert.id)
    assert updated.acknowledged is True
    assert updated.acknowledged_by == "alice"
    assert updated.acknowledged_at is not None

    assert manager.acknowledge_alert("missing-id", "alice") is False


def test_resolve_alert_with_and_without_resolution():
    manager = AlertManager()
    sev, _ = _get_two_severities()
    a1 = manager.create_alert("A1", "B1", sev, "svc")
    a2 = manager.create_alert("A2", "B2", sev, "svc")

    assert manager.resolve_alert(a1.id, "fixed") is True
    assert manager.get_alert(a1.id).resolved is True
    assert manager.get_alert(a1.id).resolution == "fixed"

    assert manager.resolve_alert(a2.id) is True
    assert manager.get_alert(a2.id).resolved is True

    assert manager.resolve_alert("missing-id") is False


def test_get_active_alerts_and_severity_filter():
    manager = AlertManager()
    sev1, sev2 = _get_two_severities()

    a1 = manager.create_alert("A1", "B1", sev1, "svc")
    a2 = manager.create_alert("A2", "B2", sev2, "svc")
    manager.resolve_alert(a1.id)

    active = manager.get_active_alerts()
    assert len(active) == 1
    assert active[0].id == a2.id

    filtered = manager.get_active_alerts(severity=sev2)
    assert len(filtered) == 1
    assert filtered[0].severity == sev2


def test_get_alerts_by_source():
    manager = AlertManager()
    sev, _ = _get_two_severities()

    manager.create_alert("A1", "B1", sev, "source-a")
    manager.create_alert("A2", "B2", sev, "source-b")
    manager.create_alert("A3", "B3", sev, "source-a")

    source_a = manager.get_alerts_by_source("source-a")
    assert len(source_a) == 2
    assert all(a.source == "source-a" for a in source_a)


def test_add_handler_notify_and_unsubscribe():
    manager = AlertManager()
    sev, _ = _get_two_severities()
    seen = []

    def handler(alert):
        seen.append(alert.id)

    unsubscribe = manager.add_handler(handler)
    a1 = manager.create_alert("A1", "B1", sev, "svc")
    assert seen == [a1.id]

    unsubscribe()
    manager.create_alert("A2", "B2", sev, "svc")
    assert seen == [a1.id]


def test_handler_exception_does_not_stop_other_handlers():
    manager = AlertManager()
    sev, _ = _get_two_severities()
    seen = []

    def bad_handler(_):
        raise RuntimeError("handler failed")

    def good_handler(alert):
        seen.append(alert.id)

    manager.add_handler(bad_handler)
    manager.add_handler(good_handler)

    alert = manager.create_alert("A", "B", sev, "svc")
    assert seen == [alert.id]


def test_get_alert_count_include_resolved():
    manager = AlertManager()
    sev1, sev2 = _get_two_severities()

    a1 = manager.create_alert("A1", "B1", sev1, "svc")
    manager.create_alert("A2", "B2", sev2, "svc")
    manager.resolve_alert(a1.id)

    active_counts = manager.get_alert_count()
    all_counts = manager.get_alert_count(include_resolved=True)

    assert sum(active_counts.values()) == 1
    assert sum(all_counts.values()) == 2


def test_alert_rule_evaluate_and_message():
    rule = AlertRule(
        name="high-latency",
        condition=lambda data: data.get("latency", 0) > 100,
        severity=list(AlertSeverity)[0],
        message_template="Latency is {latency}",
    )

    assert rule.evaluate({"latency": 200}) is True
    assert rule.evaluate({"latency": 50}) is False

    rule.enabled = False
    assert rule.evaluate({"latency": 1000}) is False

    assert rule.get_message({"latency": 123}) == "Latency is 123"
    assert rule.get_message("not-a-dict") == "Latency is {latency}"