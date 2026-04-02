"""
Tests for AnomalyConfigLoader and get_config_loader.
"""

import pytest
from reinvention_ai_control_tower.anomaly.config_loader import (
    AnomalyConfigLoader,
    get_config_loader,
)

# ============ Fixtures ============


@pytest.fixture
def config_loader():
    """Shared AnomalyConfigLoader instance for tests."""
    return AnomalyConfigLoader()


@pytest.fixture
def sample_event_rules():
    """Sample event-level rules YAML content."""
    return {
        "event_level_rules": [
            {
                "id": "r1",
                "name": "rule1",
                "event_types": ["hub.error"],
                "severity": "high",
                "enabled": True,
            },
            {
                "id": "r2",
                "name": "rule2",
                "event_types": ["hub.warning"],
                "severity": "low",
                "enabled": False,
            },
            {
                "id": "r3",
                "name": "rule3",
                "event_types": ["hub.info"],
                "severity": "medium",
                "enabled": True,
            },
        ]
    }


@pytest.fixture
def sample_pattern_rules():
    """Sample pattern-level rules YAML content."""
    return {
        "pattern_level_rules": [
            {
                "id": "p1",
                "name": "pattern1",
                "query": "SELECT *",
                "severity": "critical",
                "enabled": True,
            },
            {
                "id": "p2",
                "name": "pattern2",
                "query": "SELECT 1",
                "severity": "low",
                "enabled": False,
            },
        ]
    }


@pytest.fixture
def temp_config_dir(tmp_path, sample_event_rules, sample_pattern_rules):
    """Create temporary config directory with YAML files."""
    import yaml

    config_dir = tmp_path / "config"
    config_dir.mkdir()

    # Main rules file
    with open(config_dir / "anomaly-rules.yaml", "w") as f:
        yaml.dump(sample_event_rules, f)

    # Pattern rules file
    with open(config_dir / "pattern-rules.yaml", "w") as f:
        yaml.dump(sample_pattern_rules, f)

    # Domain-specific rules file
    hub_rules = {
        "event_level_rules": [
            {"id": "hub1", "name": "hub_rule", "enabled": True}
        ]
    }
    with open(config_dir / "hub-rules.yaml", "w") as f:
        yaml.dump(hub_rules, f)

    return config_dir


# ============ Test Classes ============


class TestAnomalyConfigLoaderInit:
    """Tests for AnomalyConfigLoader __init__."""

    def test_init_default_config_dir(self):
        """Test default config_dir points to anomaly/config."""
        loader = AnomalyConfigLoader()
        assert loader.config_dir.name == "config"
        assert loader.config_dir.parent.name == "anomaly"

    def test_init_custom_config_dir(self, tmp_path):
        """Test custom config_dir is used."""
        loader = AnomalyConfigLoader(config_dir=str(tmp_path))
        assert loader.config_dir == tmp_path

    def test_init_with_domain(self):
        """Test domain parameter is set."""
        loader = AnomalyConfigLoader(domain="hub")
        assert loader.domain == "hub"

    def test_init_without_domain_uses_env(self, monkeypatch):
        """Test DOMAIN env var is used when no domain passed."""
        monkeypatch.setenv("DOMAIN", "connectors")
        loader = AnomalyConfigLoader()
        assert loader.domain == "connectors"

    def test_init_without_domain_no_env(self, monkeypatch):
        """Test domain is None when no domain and no env var."""
        monkeypatch.delenv("DOMAIN", raising=False)
        loader = AnomalyConfigLoader()
        assert loader.domain is None

    def test_init_sets_file_paths(self, tmp_path):
        """Test rules_file and pattern_rules_file paths are set."""
        loader = AnomalyConfigLoader(config_dir=str(tmp_path))
        assert loader.rules_file == tmp_path / "anomaly-rules.yaml"
        assert loader.pattern_rules_file == tmp_path / "pattern-rules.yaml"


class TestLoadRules:
    """Tests for load_rules method."""

    def test_load_rules_with_domain(self, temp_config_dir):
        """Test load_rules loads domain-specific file when domain is set."""
        loader = AnomalyConfigLoader(
            config_dir=str(temp_config_dir), domain="hub"
        )
        result = loader.load_rules()

        assert "event_level_rules" in result
        assert result["event_level_rules"][0]["id"] == "hub1"

    def test_load_rules_without_domain(self, temp_config_dir):
        """Test load_rules loads main file when no domain."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        result = loader.load_rules()

        assert "event_level_rules" in result
        assert len(result["event_level_rules"]) == 3

    def test_load_rules_domain_all(self, temp_config_dir):
        """Test load_rules loads main file when domain is 'all'."""
        loader = AnomalyConfigLoader(
            config_dir=str(temp_config_dir), domain="all"
        )
        result = loader.load_rules()

        assert len(result["event_level_rules"]) == 3


class TestLoadDomainRules:
    """Tests for _load_domain_rules method."""

    def test_load_domain_rules_file_exists(self, temp_config_dir):
        """Test loading domain rules when file exists."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        result = loader._load_domain_rules("hub")

        assert result["event_level_rules"][0]["id"] == "hub1"
        assert loader._rules_config is not None

    def test_load_domain_rules_file_not_exists_fallback(
        self, temp_config_dir
    ):
        """Test fallback to main file when domain file doesn't exist."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        result = loader._load_domain_rules("nonexistent")

        # Should fallback to main rules file
        assert len(result["event_level_rules"]) == 3

    def test_load_domain_rules_yaml_error(self, temp_config_dir):
        """Test error handling when YAML parsing fails."""
        # Create invalid YAML file
        with open(temp_config_dir / "broken-rules.yaml", "w") as f:
            f.write("invalid: yaml: content: [")

        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        result = loader._load_domain_rules("broken")

        assert result == {"event_level_rules": []}


class TestLoadMainRulesFile:
    """Tests for _load_main_rules_file method."""

    def test_load_main_rules_file_exists(self, temp_config_dir):
        """Test loading main rules file when it exists."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        result = loader._load_main_rules_file()

        assert len(result["event_level_rules"]) == 3
        assert loader._rules_config is not None

    def test_load_main_rules_file_not_exists(self, tmp_path):
        """Test returns empty when main file doesn't exist."""
        loader = AnomalyConfigLoader(config_dir=str(tmp_path))
        result = loader._load_main_rules_file()

        assert result == {"event_level_rules": []}

    def test_load_main_rules_file_yaml_error(self, tmp_path):
        """Test error handling when YAML parsing fails."""
        # Create invalid YAML file
        with open(tmp_path / "anomaly-rules.yaml", "w") as f:
            f.write("invalid: yaml: [")

        loader = AnomalyConfigLoader(config_dir=str(tmp_path))
        result = loader._load_main_rules_file()

        assert result == {"event_level_rules": []}


class TestGetEventLevelRules:
    """Tests for get_event_level_rules method."""

    def test_get_event_level_rules_filters_disabled(self, temp_config_dir):
        """Test disabled rules are filtered out."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        rules = loader.get_event_level_rules()

        # Should have 2 rules (r1 and r3 enabled, r2 disabled)
        assert len(rules) == 2
        assert all(r.get("enabled", True) for r in rules)

    def test_get_event_level_rules_lazy_loads(self, temp_config_dir):
        """Test rules are lazy loaded if not already loaded."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        assert loader._rules_config is None

        rules = loader.get_event_level_rules()

        assert loader._rules_config is not None
        assert len(rules) == 2

    def test_get_event_level_rules_default_enabled(self, temp_config_dir):
        """Test rules without 'enabled' field are treated as enabled."""
        import yaml

        # Create rules without 'enabled' field
        rules_no_enabled = {
            "event_level_rules": [{"id": "r1", "name": "rule1"}]
        }
        with open(temp_config_dir / "anomaly-rules.yaml", "w") as f:
            yaml.dump(rules_no_enabled, f)

        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        rules = loader.get_event_level_rules()

        assert len(rules) == 1


class TestLoadPatternRules:
    """Tests for load_pattern_rules method."""

    def test_load_pattern_rules_file_exists(self, temp_config_dir):
        """Test loading pattern rules when file exists."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        result = loader.load_pattern_rules()

        assert len(result["pattern_level_rules"]) == 2
        assert loader._pattern_rules_config is not None

    def test_load_pattern_rules_file_not_exists(self, tmp_path):
        """Test returns empty when pattern file doesn't exist."""
        loader = AnomalyConfigLoader(config_dir=str(tmp_path))
        result = loader.load_pattern_rules()

        assert result == {"pattern_level_rules": []}

    def test_load_pattern_rules_yaml_error(self, tmp_path):
        """Test error handling when YAML parsing fails."""
        with open(tmp_path / "pattern-rules.yaml", "w") as f:
            f.write("invalid: yaml: [")

        loader = AnomalyConfigLoader(config_dir=str(tmp_path))
        result = loader.load_pattern_rules()

        assert result == {"pattern_level_rules": []}


class TestGetPatternLevelRules:
    """Tests for get_pattern_level_rules method."""

    def test_get_pattern_level_rules_filters_disabled(self, temp_config_dir):
        """Test disabled pattern rules are filtered out."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        rules = loader.get_pattern_level_rules()

        # Should have 1 rule (p1 enabled, p2 disabled)
        assert len(rules) == 1
        assert rules[0]["id"] == "p1"

    def test_get_pattern_level_rules_lazy_loads(self, temp_config_dir):
        """Test pattern rules are lazy loaded if not already loaded."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))
        assert loader._pattern_rules_config is None

        rules = loader.get_pattern_level_rules()

        assert loader._pattern_rules_config is not None
        assert len(rules) == 1


class TestReload:
    """Tests for reload method."""

    def test_reload_clears_and_reloads(self, temp_config_dir):
        """Test reload clears configs and reloads both rule types."""
        loader = AnomalyConfigLoader(config_dir=str(temp_config_dir))

        # Initial load
        loader.load_rules()
        loader.load_pattern_rules()
        assert loader._rules_config is not None
        assert loader._pattern_rules_config is not None

        # Reload
        loader.reload()

        # Should still have configs loaded
        assert loader._rules_config is not None
        assert loader._pattern_rules_config is not None


class TestGetConfigLoader:
    """Tests for get_config_loader singleton function."""

    def test_get_config_loader_creates_singleton(
        self, monkeypatch, temp_config_dir
    ):
        """Test get_config_loader creates and returns singleton."""
        from reinvention_ai_control_tower.anomaly import (
            config_loader as module,
        )

        # Reset singleton
        monkeypatch.setattr(module, "_config_instance", None)

        loader1 = get_config_loader(config_dir=str(temp_config_dir))
        loader2 = get_config_loader()

        assert loader1 is loader2

        # Cleanup
        monkeypatch.setattr(module, "_config_instance", None)

    def test_get_config_loader_with_domain(
        self, monkeypatch, temp_config_dir
    ):
        """Test get_config_loader passes domain to loader."""
        from reinvention_ai_control_tower.anomaly import (
            config_loader as module,
        )

        monkeypatch.setattr(module, "_config_instance", None)

        loader = get_config_loader(
            config_dir=str(temp_config_dir), domain="hub"
        )

        assert loader.domain == "hub"

        # Cleanup
        monkeypatch.setattr(module, "_config_instance", None)

    def test_get_config_loader_preloads_rules(
        self, monkeypatch, temp_config_dir
    ):
        """Test get_config_loader preloads rules on first call."""
        from reinvention_ai_control_tower.anomaly import (
            config_loader as module,
        )

        monkeypatch.setattr(module, "_config_instance", None)

        loader = get_config_loader(config_dir=str(temp_config_dir))

        # Rules should already be loaded
        assert loader._rules_config is not None

        # Cleanup
        monkeypatch.setattr(module, "_config_instance", None)
