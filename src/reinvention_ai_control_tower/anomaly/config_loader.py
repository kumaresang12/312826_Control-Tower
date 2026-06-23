"""
Anomaly Detection Configuration Loader

Loads YAML configuration for anomaly detection rules only (no alerting).
"""

import logging
import os
from pathlib import Path
from typing import Any

import yaml

logger = logging.getLogger(__name__)


class AnomalyConfigLoader:
    """
    Loads anomaly detection rules from YAML.

    Reads event-level rules from domain-specific rule files
    and pattern-level rules from pattern-rules.yaml.
    """

    def __init__(self, config_dir: str = None, domain: str = None):
        """
        Initialize configuration loader.

        Args:
            config_dir: Directory containing YAML config files. If None,
             uses anomaly/config/
            domain: Domain to load rules for (hub, tools, connectors, etc.).
             If None, loads from main file.
        """
        if config_dir is None:
            config_dir = Path(__file__).parent / "config"
        else:
            config_dir = Path(config_dir)

        self.config_dir = config_dir
        self.domain = domain or os.getenv("DOMAIN")
        self.rules_file = config_dir / "anomaly-rules.yaml"
        self.pattern_rules_file = config_dir / "pattern-rules.yaml"
        self._rules_config = None
        self._pattern_rules_config = None

    def load_rules(self) -> dict[str, Any]:
        """
        Load anomaly detection rules from YAML.

        If domain is set (e.g. hub, connectors),
         loads that domain's rule file.
        Otherwise loads from main anomaly-rules.yaml.
        """
        if self.domain and self.domain != "all":
            return self._load_domain_rules(self.domain)
        return self._load_main_rules_file()

    def _load_domain_rules(self, domain: str) -> dict[str, Any]:
        """
        Load rules for a specific domain (hub, tools, connectors, etc.)

        Args:
            domain: Domain name (hub, tools, connectors, canvas,
             memory, security)

        Returns:
            Dictionary with event_level_rules
        """
        domain_file = self.config_dir / f"{domain}-rules.yaml"

        if not domain_file.exists():
            logger.warning(
                f"Domain rules file not found: {domain_file}, "
                "trying main file"
            )
            # Fallback to main file
            return self._load_main_rules_file()

        try:
            with open(domain_file) as f:
                rules_config = yaml.safe_load(f)

            event_rules = rules_config.get("event_level_rules", [])

            logger.info(
                f"Loaded {len(event_rules)} event-level"
                f" rules for domain '{domain}'"
            )

            self._rules_config = {"event_level_rules": event_rules}

            return self._rules_config

        except Exception as e:
            logger.error(
                f"Error loading domain rules for '{domain}': {e}",
                exc_info=True,
            )
            self._rules_config = {"event_level_rules": []}
            return self._rules_config

    def _load_main_rules_file(self) -> dict[str, Any]:
        """
        Load rules from main anomaly-rules.yaml file (backward compatibility).
        """
        if not self.rules_file.exists():
            logger.error(f"Rules file not found: {self.rules_file}")
            self._rules_config = {"event_level_rules": []}
            return self._rules_config

        try:
            with open(self.rules_file) as f:
                self._rules_config = yaml.safe_load(f)

            event_count = len(
                self._rules_config.get("event_level_rules", [])
            )

            logger.info(
                f"Loaded {event_count} event-level rules from main file"
            )

            return self._rules_config

        except Exception as e:
            logger.error(f"Error loading rules config: {e}", exc_info=True)
            return {"event_level_rules": []}

    def get_event_level_rules(self) -> list[dict[str, Any]]:
        """
        Get all ENABLED event-level rules.

        Returns:
            List of rule dictionaries, each containing:
            - id: "CTW-AR-E001"
            - name: "budget_exceeded"
            - priority: "immediate" or "background"
            - event_types: ["hub.budget.exceeded"]
            - severity: "critical"
            - actions: ["alert_pagerduty", "alert_slack"]
            - enabled: true

        Why we need this:
        - Event Detector needs list of rules to check against incoming events
        - Filters out disabled rules (enabled: false)
        - Lazy loads config if not already loaded

        Example:
            config = AnomalyConfigLoader()
            rules = config.get_event_level_rules()

            for rule in rules:
                if event.event_type in rule['event_types']:
                    # Event matches this rule!
        """
        if self._rules_config is None:
            self.load_rules()
        if self._rules_config is None:
            return []

        rules = self._rules_config.get("event_level_rules", [])
        return [r for r in rules if r.get("enabled", True)]

    def load_pattern_rules(self) -> dict[str, Any]:
        """
        Load pattern-level rules from pattern-rules.yaml.

        Returns:
            Dictionary with pattern_level_rules list
        """
        if not self.pattern_rules_file.exists():
            logger.error(f"Pattern rules file not found: {self.pattern_rules_file}")
            return {"pattern_level_rules": []}

        try:
            with open(self.pattern_rules_file) as f:
                self._pattern_rules_config = yaml.safe_load(f)

            pattern_count = len(
                self._pattern_rules_config.get("pattern_level_rules", [])
            )

            logger.info(
                f"Loaded {pattern_count} pattern-level rules from pattern-rules.yaml"
            )

            return self._pattern_rules_config

        except Exception as e:
            logger.error(f"Error loading pattern rules config: {e}", exc_info=True)
            return {"pattern_level_rules": []}

    def get_pattern_level_rules(self) -> list[dict[str, Any]]:
        """
        Get all ENABLED pattern-level rules.

        Returns:
            List of rule dictionaries, each containing:
            - id: "CTW-AR-P001"
            - name: "consecutive_step_failures"
            - domain: "hub"
            - category: "pattern"
            - query: SQL query string
            - threshold: dict with column, operator, value
            - params: dict with query parameters
            - check_interval: "15m"
            - severity: "critical"
            - enabled: true

        Example:
            config = AnomalyConfigLoader()
            rules = config.get_pattern_level_rules()

            for rule in rules:
                # Execute SQL query periodically
                # Check threshold and create anomaly
        """
        if self._pattern_rules_config is None:
            self.load_pattern_rules()

        rules = self._pattern_rules_config.get("pattern_level_rules", [])
        return [r for r in rules if r.get("enabled", True)]

    def reload(self):
        """Reload rules from YAML without restarting."""
        logger.info("Reloading anomaly detection configuration...")
        self._rules_config = None
        self._pattern_rules_config = None
        self.load_rules()
        self.load_pattern_rules()
        logger.info("Configuration reloaded successfully")


_config_instance = None


def get_config_loader(
    config_dir: str = None, domain: str = None
) -> AnomalyConfigLoader:
    """
    Get singleton AnomalyConfigLoader. Pre-loads rules on first call.

    Args:
        config_dir: Directory containing YAML config files
        domain: Domain to load rules for (hub, tools, connectors, etc.)
    """
    global _config_instance

    if _config_instance is None:
        _config_instance = AnomalyConfigLoader(config_dir, domain=domain)
        _config_instance.load_rules()

    return _config_instance
