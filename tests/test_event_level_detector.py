from datetime import datetime

import pytest
from reinvention_ai_control_tower.anomaly.event_level_detector import (
    EventLevelDetector,
)

# ============ Fixtures ============


@pytest.fixture
def detector():
    """Shared EventLevelDetector instance for tests."""
    return EventLevelDetector()


@pytest.fixture
def sample_rules():
    """Sample rules for testing."""
    return [
        {
            "id": "r1",
            "name": "Test Rule 1",
            "event_types": ["hub.install.disabled"],
            "severity": "HIGH",
            "tenant_id": "t1",
        }
    ]


@pytest.fixture
def mock_config(monkeypatch, detector, sample_rules):
    """Mock config loader methods."""
    monkeypatch.setattr(detector.config, "load_rules", lambda: sample_rules)
    monkeypatch.setattr(
        detector.config, "get_event_level_rules", lambda: sample_rules
    )
    return detector


# ============ Test Classes ============


class TestEventLevelDetector:
    @pytest.mark.asyncio
    async def test_initialize(self, mock_config):
        """Test initialize method - loads rules and sets initialized flag."""
        det = mock_config

        await det.initialize()
        assert det.initialized is True
        assert len(det.rules) > 0

        # Double initialization should return early
        await det.initialize()
        assert det.initialized is True

    @pytest.mark.asyncio
    async def test_start(self, detector):
        """Test start method - raises error if not initialized."""
        # Without initialization - raises RuntimeError
        with pytest.raises(RuntimeError):
            await detector.start()

        # With initialization - succeeds
        detector.initialized = True
        await detector.start()

    @pytest.mark.asyncio
    async def test_stop(self, detector):
        """Test stop method - no-op, completes without error."""
        await detector.stop()

    def test_get_anomalies(self, detector):
        """Test get_anomalies method - returns anomalies for matching events."""
        # None event_type returns empty list
        assert detector.get_anomalies({"event_type": None}) == []

        # Setup index
        detector.event_type_index = {
            "hub.install.disabled": [
                {
                    "id": "CTW-TEST",
                    "name": "test_rule",
                    "event_types": ["hub.install.disabled"],
                    "severity": "warning",
                    "enabled": True,
                }
            ]
        }

        # Matching event_type returns anomalies
        result = detector.get_anomalies(
            {"event_type": "hub.install.disabled", "tenant_id": "test-tenant"}
        )
        assert len(result) == 1

        # Non-matching event_type returns empty list
        result = detector.get_anomalies(
            {"event_type": "hub.install.enabled", "tenant_id": "test-tenant"}
        )
        assert result == []

    def test_build_indexes(self, detector):
        """Test _build_indexes method - maps event_types to rules correctly."""
        detector.rules = [
            {
                "id": "r1",
                "name": "rule1",
                "event_types": ["hub.login", "hub.logout"],
                "enabled": True,
            },
            {
                "id": "r2",
                "name": "rule2",
                "event_types": ["hub.login"],
                "enabled": True,
            },
            {
                "id": "r3",
                "name": "rule3_disabled",
                "event_types": ["hub.error"],
                "enabled": False,
            },
        ]

        detector._build_indexes()

        assert len(detector.event_type_index["hub.login"]) == 2
        assert len(detector.event_type_index["hub.logout"]) == 1
        assert "hub.error" not in detector.event_type_index

        # Verify clears existing index on rebuild
        detector.event_type_index["old.event"] = [{"id": "old"}]
        detector.rules = [
            {
                "id": "r1",
                "name": "new_rule",
                "event_types": ["new.event"],
                "enabled": True,
            }
        ]
        detector._build_indexes()

        assert "old.event" not in detector.event_type_index
        assert "new.event" in detector.event_type_index

    def test_build_anomaly_data_list(self, detector):
        """Test _build_anomaly_data_list method - builds anomaly data correctly."""
        rules = [{"id": "r1", "name": "rule1", "severity": "HIGH"}]

        # With datetime event_time
        event = {
            "event_type": "LOGIN",
            "tenant_id": "t1",
            "event_id": "e1",
            "event_time": datetime.utcnow(),
        }
        result = detector._build_anomaly_data_list(event, rules)
        assert result[0]["tenant_id"] == "t1"
        assert result[0]["severity"] == "HIGH"
        assert result[0]["rule_id"] == "r1"

        # With string event_time (ISO format)
        event["event_time"] = "2026-03-29T10:00:00Z"
        result = detector._build_anomaly_data_list(event, rules)
        assert len(result) == 1

        # With no event_time (uses utcnow)
        event.pop("event_time")
        result = detector._build_anomaly_data_list(event, rules)
        assert result[0]["detected_at"] is not None

    def test_check_rule(self, detector, monkeypatch):
        """Test _check_rule method - checks event_type and field_conditions."""
        rule_with_conditions = {
            "id": "r1",
            "name": "rule1",
            "event_types": ["LOGIN"],
            "severity": "HIGH",
            "field_conditions": {"status": "error"},
        }
        rule_no_conditions = {
            "id": "r2",
            "name": "rule2",
            "event_types": ["LOGOUT"],
            "severity": "LOW",
        }

        monkeypatch.setattr(
            detector, "_check_field_conditions", lambda *args: True
        )

        # Matching event_type with field_conditions
        assert (
            detector._check_rule(
                {"event_type": "LOGIN"}, rule_with_conditions
            )
            is True
        )

        # Non-matching event_type
        assert (
            detector._check_rule(
                {"event_type": "LOGOUT"}, rule_with_conditions
            )
            is False
        )

        # Matching event_type without field_conditions
        assert (
            detector._check_rule({"event_type": "LOGOUT"}, rule_no_conditions)
            is True
        )

    @pytest.mark.parametrize(
        "event,conditions,expected",
        [
            # Plain equality
            ({"latency_ms": "300"}, {"latency_ms": "300"}, True),
            ({"latency_ms": "3000"}, {"latency_ms": "300"}, False),
            ({"latency_ms": "300.0"}, {"latency_ms": "300"}, True),
            ({"latency_ms": 300}, {"latency_ms": "300"}, True),
            ({"status": "error"}, {"status": "error"}, True),
            ({"status": "success"}, {"status": "error"}, False),
            # == operator
            ({"latency_ms": "300"}, {"latency_ms": "==300"}, True),
            ({"latency_ms": "3000"}, {"latency_ms": "==300"}, False),
            # > operator
            ({"latency_ms": "3000"}, {"latency_ms": ">300"}, True),
            ({"latency_ms": "3000"}, {"latency_ms": ">3000"}, False),
            ({"latency_ms": "100"}, {"latency_ms": ">300"}, False),
            # < operator
            ({"latency_ms": "100"}, {"latency_ms": "<300"}, True),
            ({"latency_ms": "3000"}, {"latency_ms": "<300.0"}, False),
            ({"latency_ms": "300"}, {"latency_ms": "<300"}, False),
            # >= operator
            ({"latency_ms": "500"}, {"latency_ms": ">=300"}, True),
            ({"latency_ms": "300"}, {"latency_ms": ">=300"}, True),
            ({"latency_ms": "3000"}, {"latency_ms": ">=30000"}, False),
            # <= operator
            ({"latency_ms": "100"}, {"latency_ms": "<=300"}, True),
            ({"latency_ms": "300"}, {"latency_ms": "<=300"}, True),
            ({"latency_ms": "3000"}, {"latency_ms": "<=300"}, False),
            # Edge cases
            ({"latency_ms": None}, {"latency_ms": ">=30000"}, False),
            ({}, {"latency_ms": ">=300"}, False),
            # Multiple conditions
            (
                {"latency_ms": "500", "status": "error"},
                {"latency_ms": ">=300", "status": "error"},
                True,
            ),
            (
                {"latency_ms": "100", "status": "error"},
                {"latency_ms": ">=300", "status": "error"},
                False,
            ),
        ],
    )
    def test_check_field_conditions(
        self, detector, event, conditions, expected
    ):
        """Test _check_field_conditions method - all comparison operators."""
        assert detector._check_field_conditions(event, conditions) == expected

    @pytest.mark.asyncio
    async def test_reload_config(self, detector, monkeypatch):
        """Test reload_config method - reloads rules and rebuilds index."""
        new_rules = [
            {
                "id": "reloaded_rule",
                "name": "reloaded",
                "event_types": ["hub.reloaded"],
                "enabled": True,
            }
        ]

        monkeypatch.setattr(detector.config, "reload", lambda: None)
        monkeypatch.setattr(
            detector.config, "get_event_level_rules", lambda: new_rules
        )

        await detector.reload_config()

        assert detector.rules == new_rules
        assert "hub.reloaded" in detector.event_type_index

        # Error handling
        monkeypatch.setattr(
            detector.config,
            "reload",
            lambda: (_ for _ in ()).throw(Exception("Config reload failed")),
        )
        with pytest.raises(Exception, match="Config reload failed"):
            await detector.reload_config()

    def test_get_status(self, detector):
        """Test get_status method - returns correct status dict."""
        test_cases = [
            (
                False,
                [],
                {"initialized": False, "active": False, "rules_loaded": 0},
            ),
            (
                True,
                [{"id": "r1"}, {"id": "r2"}],
                {"initialized": True, "active": True, "rules_loaded": 2},
            ),
            (
                True,
                [],
                {"initialized": True, "active": False, "rules_loaded": 0},
            ),
        ]

        for initialized, rules, expected in test_cases:
            detector.initialized = initialized
            detector.rules = rules
            status = detector.get_status()

            assert status["initialized"] == expected["initialized"]
            assert status["event_detector"]["active"] == expected["active"]
            assert (
                status["event_detector"]["rules_loaded"]
                == expected["rules_loaded"]
            )


class TestModuleFunctions:
    """Tests for module-level functions: get_engine, shutdown_engine."""

    @pytest.mark.asyncio
    async def test_get_engine_and_shutdown_engine(self, monkeypatch):
        """Test get_engine and shutdown_engine module functions."""
        from reinvention_ai_control_tower.anomaly import (
            event_level_detector,
            config_loader,
        )

        # Reset singletons
        monkeypatch.setattr(event_level_detector, "_detector_instance", None)
        monkeypatch.setattr(config_loader, "_config_instance", None)

        # Mock config loader
        class MockConfigLoader:
            def load_rules(self):
                return {"event_level_rules": []}

            def get_event_level_rules(self):
                return []

            def reload(self):
                pass

        monkeypatch.setattr(
            config_loader,
            "get_config_loader",
            lambda **kwargs: MockConfigLoader(),
        )

        # Test get_engine creates singleton with domain
        engine = await event_level_detector.get_engine(domain="hub")
        assert engine is not None and engine.initialized is True

        # Second call returns same instance
        assert await event_level_detector.get_engine() is engine

        # shutdown_engine clears singleton
        await event_level_detector.shutdown_engine()
        assert event_level_detector._detector_instance is None

        # shutdown when None doesn't raise
        await event_level_detector.shutdown_engine()

        # get_engine without domain (covers else branch)
        engine = await event_level_detector.get_engine()
        assert engine.initialized is True
        await event_level_detector.shutdown_engine()


class TestEventLevelDetectorInit:
    """Tests for EventLevelDetector __init__ and edge cases."""

    def test_init_with_domain(self):
        """Test __init__ with domain parameter."""
        det = EventLevelDetector(domain="connectors")
        assert det.domain == "connectors"
        assert det.initialized is False

    def test_init_without_domain(self, monkeypatch):
        """Test __init__ without domain (uses DOMAIN env var or None)."""
        monkeypatch.delenv("DOMAIN", raising=False)
        det = EventLevelDetector()
        assert det.domain is None

    def test_init_with_env_domain(self, monkeypatch):
        """Test __init__ uses DOMAIN env var when no domain passed."""
        monkeypatch.setenv("DOMAIN", "tools")
        assert EventLevelDetector().domain == "tools"

    @pytest.mark.asyncio
    async def test_initialize_error_handling(self, detector, monkeypatch):
        """Test initialize raises exception on config load error."""
        monkeypatch.setattr(
            detector.config,
            "load_rules",
            lambda: (_ for _ in ()).throw(
                ValueError("Config file not found")
            ),
        )

        with pytest.raises(ValueError, match="Config file not found"):
            await detector.initialize()

        assert detector.initialized is False


class TestBuildAnomalyDataListEdgeCases:
    """Edge case tests for _build_anomaly_data_list."""

    def test_with_all_context_fields(self, detector):
        """Test all optional context fields are included when present."""
        event = {
            "event_type": "hub.error",
            "tenant_id": "tenant-123",
            "event_id": "evt-001",
            "event_category": "security",
            "connector_id": "conn-1",
            "tool_id": "tool-1",
            "workflow_id": "wf-1",
            "run_id": "run-1",
            "step_id": "step-1",
            "user_id": "user-1",
            "status": "failed",
            "error_code": "E001",
            "error_message": "Something went wrong",
            "latency_ms": 1500,
            "region": "us-east-1",
        }
        rules = [
            {
                "id": "r1",
                "name": "rule1",
                "severity": "critical",
                "description": "Custom description",
            }
        ]

        result = detector._build_anomaly_data_list(event, rules)[0]

        # Verify all context fields
        for field in [
            "connector_id",
            "tool_id",
            "workflow_id",
            "run_id",
            "step_id",
            "user_id",
            "status",
            "error_code",
            "error_message",
            "latency_ms",
        ]:
            assert field in result["context"]

        assert result["region"] == "us-east-1"
        assert result["description"] == "Custom description"
        assert result["sample_event_ids"] == ["evt-001"]

    def test_without_optional_fields(self, detector):
        """Test with minimal event - fallbacks are used."""
        event = {"event_type": "hub.error", "tenant_id": "tenant-123"}
        rules = [{"id": "r1", "name": "test_rule", "severity": "warning"}]

        result = detector._build_anomaly_data_list(event, rules)[0]

        assert result["description"] == "Rule test_rule triggered"
        assert result["region"] == "unknown"
        assert result["sample_event_ids"] == []
        assert "connector_id" not in result["context"]

    def test_with_none_context_field(self, detector):
        """Test that None values in optional fields are skipped."""
        event = {
            "event_type": "hub.error",
            "tenant_id": "t1",
            "event_id": None,
            "connector_id": None,
            "status": "active",
        }
        rules = [{"id": "r1", "name": "rule1", "severity": "low"}]

        result = detector._build_anomaly_data_list(event, rules)[0]

        assert "connector_id" not in result["context"]
        assert result["context"]["status"] == "active"
        assert result["sample_event_ids"] == []

    def test_multiple_rules(self, detector):
        """Test building anomaly data for multiple matched rules."""
        event = {
            "event_type": "hub.error",
            "tenant_id": "t1",
            "event_id": "evt-001",
        }
        rules = [
            {"id": "r1", "name": "rule1", "severity": "high"},
            {"id": "r2", "name": "rule2", "severity": "critical"},
            {"id": "r3", "name": "rule3", "severity": "low"},
        ]

        result = detector._build_anomaly_data_list(event, rules)

        assert len(result) == 3
        assert [r["rule_id"] for r in result] == ["r1", "r2", "r3"]
