"""
Tests for PatternLevelDetector and get_pattern_detector.
"""

import pytest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, AsyncMock, patch
from reinvention_ai_control_tower.anomaly.pattern_level_detector import (
    PatternLevelDetector,
)

# ============ Fixtures ============


@pytest.fixture
def detector(monkeypatch):
    """Shared PatternLevelDetector instance with mocked dependencies."""
    # Mock config loader
    mock_config = MagicMock()
    mock_config.load_pattern_rules = MagicMock(return_value={})
    mock_config.get_pattern_level_rules = MagicMock(return_value=[])
    mock_config.reload = MagicMock()

    with patch(
        "reinvention_ai_control_tower.anomaly.pattern_level_detector.get_config_loader",
        return_value=mock_config,
    ):
        det = PatternLevelDetector()
        det.config = mock_config
        return det


@pytest.fixture
def sample_rules():
    """Sample pattern rules for testing."""
    return [
        {
            "id": "p1",
            "name": "high_error_rate",
            "description": "Error rate exceeded threshold",
            "severity": "critical",
            "category": "rate",
            "domain": "hub",
            "query": "SELECT * FROM events",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.1,
            },
            "params": {"window": "5 minutes"},
        },
        {
            "id": "p2",
            "name": "latency_spike",
            "description": "Latency spike detected",
            "severity": "warning",
            "query": "SELECT * FROM events",
            "threshold": {
                "column": "p99_latency",
                "operator": ">",
                "value": 1000,
            },
        },
    ]


@pytest.fixture
def mock_row():
    """Create a mock SQLAlchemy Row object."""
    row = MagicMock()
    row.error_rate = 0.15
    row.p99_latency = 1500
    row.total_count = 100
    row.region = "us-west-2"
    row._mapping = MagicMock()
    row._mapping.keys.return_value = [
        "error_rate",
        "p99_latency",
        "total_count",
        "region",
    ]
    return row


# ============ Test Classes ============


class TestPatternLevelDetectorInit:
    """Tests for PatternLevelDetector __init__."""

    def test_init_sets_defaults(self, detector):
        """Test __init__ sets default values."""
        assert detector.rules == []
        assert detector.initialized is False

    def test_init_creates_config(self, detector):
        """Test __init__ creates config loader."""
        assert detector.config is not None


class TestInitialize:
    """Tests for initialize method."""

    @pytest.mark.asyncio
    async def test_initialize_loads_rules(self, detector, sample_rules):
        """Test initialize loads pattern rules."""
        detector.config.get_pattern_level_rules.return_value = sample_rules

        await detector.initialize()

        assert detector.initialized is True
        assert detector.rules == sample_rules
        detector.config.load_pattern_rules.assert_called_once()

    @pytest.mark.asyncio
    async def test_initialize_double_init_returns_early(self, detector):
        """Test double initialization returns early."""
        detector.initialized = True

        await detector.initialize()

        detector.config.load_pattern_rules.assert_not_called()

    @pytest.mark.asyncio
    async def test_initialize_error_handling(self, detector):
        """Test initialize raises exception on error."""
        detector.config.load_pattern_rules.side_effect = Exception(
            "Load failed"
        )

        with pytest.raises(Exception, match="Load failed"):
            await detector.initialize()

        assert detector.initialized is False


class TestCheckRule:
    """Tests for check_rule method."""

    @pytest.mark.asyncio
    async def test_check_rule_no_results(self, detector, sample_rules):
        """Test check_rule returns empty when no query results."""
        rule = sample_rules[0]

        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.fetchall.return_value = []
        mock_session.execute = AsyncMock(return_value=mock_result)

        with patch(
            "reinvention_ai_control_tower.anomaly.pattern_level_detector.AsyncSessionLocal",
            return_value=AsyncMock(
                __aenter__=AsyncMock(return_value=mock_session),
                __aexit__=AsyncMock(),
            ),
        ):
            result = await detector.check_rule(rule, "tenant-1")

        assert result == []

    @pytest.mark.asyncio
    async def test_check_rule_threshold_exceeded(
        self, detector, sample_rules, mock_row
    ):
        """Test check_rule returns anomalies when threshold exceeded."""
        rule = sample_rules[0]

        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.fetchall.return_value = [mock_row]
        mock_session.execute = AsyncMock(return_value=mock_result)

        with patch(
            "reinvention_ai_control_tower.anomaly.pattern_level_detector.AsyncSessionLocal",
            return_value=AsyncMock(
                __aenter__=AsyncMock(return_value=mock_session),
                __aexit__=AsyncMock(),
            ),
        ):
            result = await detector.check_rule(rule, "tenant-1")

        assert len(result) == 1
        assert result[0]["rule_id"] == "p1"
        assert result[0]["tenant_id"] == "tenant-1"

    @pytest.mark.asyncio
    async def test_check_rule_threshold_not_exceeded(
        self, detector, sample_rules, mock_row
    ):
        """Test check_rule returns empty when threshold not exceeded."""
        rule = sample_rules[0]
        mock_row.error_rate = 0.05  # Below threshold of 0.1

        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.fetchall.return_value = [mock_row]
        mock_session.execute = AsyncMock(return_value=mock_result)

        with patch(
            "reinvention_ai_control_tower.anomaly.pattern_level_detector.AsyncSessionLocal",
            return_value=AsyncMock(
                __aenter__=AsyncMock(return_value=mock_session),
                __aexit__=AsyncMock(),
            ),
        ):
            result = await detector.check_rule(rule, "tenant-1")

        assert result == []

    @pytest.mark.asyncio
    async def test_check_rule_error_handling(self, detector, sample_rules):
        """Test check_rule returns empty on error."""
        rule = sample_rules[0]

        with patch(
            "reinvention_ai_control_tower.anomaly.pattern_level_detector.AsyncSessionLocal",
            side_effect=Exception("DB error"),
        ):
            result = await detector.check_rule(rule, "tenant-1")

        assert result == []


class TestExceedsThreshold:
    """Tests for _exceeds_threshold method."""

    def test_exceeds_threshold_true(self, detector, mock_row):
        """Test threshold exceeded returns True."""
        rule = {
            "id": "p1",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.1,
            },
        }
        mock_row.error_rate = 0.15

        assert detector._exceeds_threshold(mock_row, rule) is True

    def test_exceeds_threshold_false(self, detector, mock_row):
        """Test threshold not exceeded returns False."""
        rule = {
            "id": "p1",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.5,
            },
        }
        mock_row.error_rate = 0.15

        assert detector._exceeds_threshold(mock_row, rule) is False

    def test_exceeds_threshold_column_not_found(self, detector, mock_row):
        """Test returns False when column not found."""
        rule = {
            "id": "p1",
            "threshold": {
                "column": "nonexistent",
                "operator": ">=",
                "value": 0.1,
            },
        }
        mock_row.nonexistent = None

        assert detector._exceeds_threshold(mock_row, rule) is False

    def test_exceeds_threshold_with_additional_conditions_pass(
        self, detector, mock_row
    ):
        """Test additional conditions all pass."""
        rule = {
            "id": "p1",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.1,
            },
            "additional_conditions": [
                {"column": "total_count", "operator": ">=", "value": 50}
            ],
        }
        mock_row.error_rate = 0.15
        mock_row.total_count = 100

        assert detector._exceeds_threshold(mock_row, rule) is True

    def test_exceeds_threshold_with_additional_conditions_fail(
        self, detector, mock_row
    ):
        """Test returns False when additional condition fails."""
        rule = {
            "id": "p1",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.1,
            },
            "additional_conditions": [
                {"column": "total_count", "operator": ">=", "value": 200}
            ],
        }
        mock_row.error_rate = 0.15
        mock_row.total_count = 100

        assert detector._exceeds_threshold(mock_row, rule) is False

    def test_exceeds_threshold_additional_column_not_found(
        self, detector, mock_row
    ):
        """Test returns False when additional condition column not found."""
        rule = {
            "id": "p1",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.1,
            },
            "additional_conditions": [
                {"column": "missing_col", "operator": ">=", "value": 50}
            ],
        }
        mock_row.error_rate = 0.15
        mock_row.missing_col = None

        assert detector._exceeds_threshold(mock_row, rule) is False


class TestCheckOperator:
    """Tests for _check_operator method."""

    @pytest.mark.parametrize(
        "actual,operator,threshold,expected",
        [
            # >= operator
            (10, ">=", 5, True),
            (5, ">=", 5, True),
            (3, ">=", 5, False),
            # > operator
            (10, ">", 5, True),
            (5, ">", 5, False),
            (3, ">", 5, False),
            # <= operator
            (3, "<=", 5, True),
            (5, "<=", 5, True),
            (10, "<=", 5, False),
            # < operator
            (3, "<", 5, True),
            (5, "<", 5, False),
            (10, "<", 5, False),
            # == operator
            (5, "==", 5, True),
            (10, "==", 5, False),
            # != operator
            (10, "!=", 5, True),
            (5, "!=", 5, False),
            # Unknown operator
            (10, "??", 5, False),
        ],
    )
    def test_check_operator(
        self, detector, actual, operator, threshold, expected
    ):
        """Test _check_operator with all operators."""
        assert (
            detector._check_operator(actual, operator, threshold) == expected
        )


class TestBuildAnomalyData:
    """Tests for _build_anomaly_data method."""

    def test_build_anomaly_data_all_fields(self, detector, mock_row):
        """Test anomaly data contains all required fields."""
        rule = {
            "id": "p1",
            "name": "test_rule",
            "description": "Test description",
            "severity": "critical",
            "category": "pattern",
            "domain": "hub",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.1,
            },
            "params": {"window": "1 hour"},
        }

        result = detector._build_anomaly_data(mock_row, rule, "tenant-1")

        assert result["rule_id"] == "p1"
        assert result["rule_name"] == "test_rule"
        assert result["tenant_id"] == "tenant-1"
        assert result["severity"] == "critical"
        assert result["description"] == "Test description"
        assert result["threshold_value"] == 0.1
        assert result["actual_value"] == 0.15
        assert result["context"]["rule_category"] == "pattern"
        assert result["context"]["rule_domain"] == "hub"
        assert result["region"] == "us-west-2"
        assert "detected_at" in result
        assert "window_start" in result
        assert "window_end" in result

    def test_build_anomaly_data_default_category_domain(
        self, detector, mock_row
    ):
        """Test default category and domain when not specified."""
        rule = {
            "id": "p1",
            "name": "test_rule",
            "description": "Test",
            "severity": "low",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.1,
            },
        }

        result = detector._build_anomaly_data(mock_row, rule, "tenant-1")

        assert result["context"]["rule_category"] == "pattern"
        assert result["context"]["rule_domain"] == "unknown"

    def test_build_anomaly_data_datetime_in_context(self, detector, mock_row):
        """Test datetime values in context are converted to strings."""
        mock_row.created_at = datetime(2026, 3, 29, 10, 0, 0)
        mock_row.duration = timedelta(hours=1)
        mock_row._mapping.keys.return_value = [
            "error_rate",
            "created_at",
            "duration",
            "region",
        ]

        rule = {
            "id": "p1",
            "name": "test",
            "description": "Test",
            "severity": "low",
            "threshold": {
                "column": "error_rate",
                "operator": ">=",
                "value": 0.1,
            },
        }

        result = detector._build_anomaly_data(mock_row, rule, "tenant-1")

        assert isinstance(result["context"]["created_at"], str)
        assert isinstance(result["context"]["duration"], str)


class TestParseWindow:
    """Tests for _parse_window method."""

    @pytest.mark.parametrize(
        "window_str,expected_minutes",
        [
            ("5 minutes", 5),
            ("1 minute", 1),
            ("30 minutes", 30),
            ("1 hour", 60),
            ("2 hours", 120),
            ("1 day", 1440),
            ("7 days", 10080),
        ],
    )
    def test_parse_window_valid(self, detector, window_str, expected_minutes):
        """Test valid window strings are parsed correctly."""
        result = detector._parse_window(window_str)
        assert result == timedelta(minutes=expected_minutes)

    def test_parse_window_invalid_format(self, detector):
        """Test invalid format returns default 15 minutes."""
        result = detector._parse_window("invalid")
        assert result == timedelta(minutes=15)

    def test_parse_window_unknown_unit(self, detector):
        """Test unknown unit uses value as minutes."""
        result = detector._parse_window("5 weeks")
        assert result == timedelta(minutes=5)

    def test_parse_window_non_numeric_value(self, detector):
        """Test non-numeric value returns default 15 minutes."""
        result = detector._parse_window("abc hours")
        assert result == timedelta(minutes=15)


class TestReloadConfig:
    """Tests for reload_config method."""

    @pytest.mark.asyncio
    async def test_reload_config_success(self, detector, sample_rules):
        """Test reload_config reloads rules successfully."""
        detector.config.get_pattern_level_rules.return_value = sample_rules

        await detector.reload_config()

        detector.config.reload.assert_called_once()
        assert detector.rules == sample_rules

    @pytest.mark.asyncio
    async def test_reload_config_error(self, detector):
        """Test reload_config raises exception on error."""
        detector.config.reload.side_effect = Exception("Reload failed")

        with pytest.raises(Exception, match="Reload failed"):
            await detector.reload_config()


class TestGetRules:
    """Tests for get_rules method."""

    def test_get_rules_returns_rules(self, detector, sample_rules):
        """Test get_rules returns loaded rules."""
        detector.rules = sample_rules

        assert detector.get_rules() == sample_rules

    def test_get_rules_empty(self, detector):
        """Test get_rules returns empty when no rules."""
        assert detector.get_rules() == []


class TestGetStatus:
    """Tests for get_status method."""

    def test_get_status_not_initialized(self, detector):
        """Test status when not initialized."""
        detector.initialized = False
        detector.rules = []

        status = detector.get_status()

        assert status["initialized"] is False
        assert status["pattern_detector"]["active"] is False
        assert status["pattern_detector"]["rules_loaded"] == 0

    def test_get_status_initialized_with_rules(self, detector, sample_rules):
        """Test status when initialized with rules."""
        detector.initialized = True
        detector.rules = sample_rules

        status = detector.get_status()

        assert status["initialized"] is True
        assert status["pattern_detector"]["active"] is True
        assert status["pattern_detector"]["rules_loaded"] == 2

    def test_get_status_initialized_no_rules(self, detector):
        """Test status when initialized but no rules."""
        detector.initialized = True
        detector.rules = []

        status = detector.get_status()

        assert status["initialized"] is True
        assert status["pattern_detector"]["active"] is False
        assert status["pattern_detector"]["rules_loaded"] == 0


class TestModuleFunctions:
    """Tests for module-level functions."""

    @pytest.mark.asyncio
    async def test_get_pattern_detector_and_shutdown(self, monkeypatch):
        """Test get_pattern_detector creates singleton and shutdown clears it."""
        from reinvention_ai_control_tower.anomaly import (
            pattern_level_detector as module,
        )

        # Reset singleton
        monkeypatch.setattr(module, "_detector_instance", None)

        # Mock dependencies
        mock_config = MagicMock()
        mock_config.load_pattern_rules = MagicMock()
        mock_config.get_pattern_level_rules = MagicMock(return_value=[])

        with patch.object(
            module, "get_config_loader", return_value=mock_config
        ):
            with patch.object(module, "AnomaliesDB"):
                # Get detector
                detector1 = await module.get_pattern_detector()
                assert detector1 is not None
                assert detector1.initialized is True

                # Second call returns same instance
                detector2 = await module.get_pattern_detector()
                assert detector2 is detector1

                # Shutdown
                await module.shutdown_pattern_detector()
                assert module._detector_instance is None

                # Shutdown when None doesn't raise
                await module.shutdown_pattern_detector()
                assert module._detector_instance is None
