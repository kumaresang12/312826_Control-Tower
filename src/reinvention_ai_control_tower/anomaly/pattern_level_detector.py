"""
Pattern-Level Anomaly Detector

Runs scheduled SQL queries against event_fact (+ module detail JOINs in
rule SQL) to detect patterns, spikes, and regressions across time windows.
"""

import logging
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine.row import Row

from reinvention_ai_control_tower.anomaly.config_loader import get_config_loader
from reinvention_ai_control_tower.db_operations.anomalies_db import AnomaliesDB
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal

logger = logging.getLogger(__name__)


class PatternLevelDetector:
    """
    Pattern-level anomaly detector.

    Executes SQL queries periodically to detect patterns across events:
    - Rate spikes (sudden increase in failures)
    - Latency regressions (p99 exceeds threshold)
    - Error rates (percentage of failures)
    - Absence patterns (missing expected events)
    - Sequential patterns (consecutive failures)
    """

    def __init__(self):
        """Initialize pattern detector."""
        self.config = get_config_loader()
        self.anomalies_db = AnomaliesDB()
        self.rules: list[dict[str, Any]] = []
        self.initialized = False
        logger.info("PatternLevelDetector created")

    async def initialize(self) -> None:
        """Load pattern rules from YAML."""
        if self.initialized:
            logger.warning("PatternLevelDetector already initialized")
            return

        try:
            self.config.load_pattern_rules()
            self.rules = self.config.get_pattern_level_rules()
            self.initialized = True
            logger.info(
                f"PatternLevelDetector initialized with {len(self.rules)} rules"
            )
        except Exception as e:
            logger.error(
                f"Error initializing PatternLevelDetector: {e}",
                exc_info=True,
            )
            raise

    async def check_rule(self, rule: dict[str, Any], tenant_id: str) -> list[dict[str, Any]]:
        """
        Execute pattern rule and return anomalies if threshold exceeded.

        Args:
            rule: Pattern rule dictionary from YAML
            tenant_id: Tenant ID to check rule for

        Returns:
            List of anomaly data dictionaries to create
        """
        rule_id = rule["id"]
        rule_name = rule["name"]

        try:
            logger.debug(f"Checking rule {rule_id} for tenant {tenant_id}")

            async with AsyncSessionLocal() as session:
                # Build query parameters
                params = {
                    "tenant_id": tenant_id,
                    **rule.get("params", {}),
                }

                # Execute query
                query = text(rule["query"])
                result = await session.execute(query, params)
                rows = result.fetchall()

                if not rows:
                    logger.debug(f"Rule {rule_id}: No results returned from query")
                    return []

                # Check each row against threshold
                anomalies_to_create = []

                for row in rows:
                    if self._exceeds_threshold(row, rule):
                        anomaly_data = self._build_anomaly_data(row, rule, tenant_id)
                        anomalies_to_create.append(anomaly_data)

                if anomalies_to_create:
                    logger.warning(
                        f"Rule {rule_id} ({rule_name}): "
                        f"Detected {len(anomalies_to_create)} anomalies for tenant {tenant_id}"
                    )
                else:
                    logger.debug(f"Rule {rule_id}: No anomalies detected for tenant {tenant_id}")

                return anomalies_to_create

        except Exception as e:
            logger.error(
                f"Error checking rule {rule_id} for tenant {tenant_id}: {e}",
                exc_info=True,
            )
            return []

    def _exceeds_threshold(self, row: Row, rule: dict[str, Any]) -> bool:
        """
        Check if row exceeds rule threshold.

        Args:
            row: SQLAlchemy Row object from query result
            rule: Pattern rule dictionary

        Returns:
            True if threshold exceeded, False otherwise
        """
        threshold_config = rule["threshold"]
        column = threshold_config["column"]
        operator = threshold_config["operator"]
        threshold_value = threshold_config["value"]

        # Get actual value from row
        actual_value = getattr(row, column, None)
        if actual_value is None:
            logger.debug(
                f"Rule {rule['id']}: Column '{column}' not found in result"
            )
            return False

        # Check main threshold
        result = self._check_operator(actual_value, operator, threshold_value)

        # Check additional conditions (e.g., minimum sample size)
        if result and "additional_conditions" in rule:
            for condition in rule["additional_conditions"]:
                cond_column = condition["column"]
                cond_operator = condition["operator"]
                cond_value = condition["value"]
                cond_actual = getattr(row, cond_column, None)

                if cond_actual is None:
                    logger.debug(
                        f"Rule {rule['id']}: Additional condition column "
                        f"'{cond_column}' not found"
                    )
                    return False

                if not self._check_operator(cond_actual, cond_operator, cond_value):
                    logger.debug(
                        f"Rule {rule['id']}: Additional condition not met "
                        f"({cond_column} {cond_operator} {cond_value})"
                    )
                    return False

        return result

    def _check_operator(
        self,
        actual_value: Any,
        operator: str,
        threshold_value: Any,
    ) -> bool:
        """Check if actual_value meets operator condition with threshold_value."""
        if operator == ">=":
            return actual_value >= threshold_value
        elif operator == ">":
            return actual_value > threshold_value
        elif operator == "<=":
            return actual_value <= threshold_value
        elif operator == "<":
            return actual_value < threshold_value
        elif operator == "==":
            return actual_value == threshold_value
        elif operator == "!=":
            return actual_value != threshold_value
        else:
            logger.warning(f"Unknown operator: {operator}")
            return False

    def _build_anomaly_data(
        self,
        row: Row,
        rule: dict[str, Any],
        tenant_id: str,
    ) -> dict[str, Any]:
        """
        Build anomaly_data dict from query result row.

        Args:
            row: SQLAlchemy Row object
            rule: Pattern rule dictionary
            tenant_id: Tenant ID

        Returns:
            Anomaly data dictionary for batch_create_anomalies
        """
        threshold_config = rule["threshold"]
        actual_value = getattr(row, threshold_config["column"])

        # Extract all columns from row as context
        context = {}
        for key in row._mapping.keys():
            value = getattr(row, key)
            # Convert to JSON-serializable types
            if isinstance(value, (datetime, timedelta)):
                context[key] = str(value)
            else:
                context[key] = value

        # Add rule metadata to context
        context["rule_category"] = rule.get("category", "pattern")
        context["rule_domain"] = rule.get("domain", "unknown")

        # Calculate window times (default to 1 hour if not specified)
        window_str = rule.get("params", {}).get("window", "1 hour")
        window_delta = self._parse_window(window_str)
        now = datetime.utcnow()

        # Extract region from context if available
        region = context.get("region", "us-east-1")

        return {
            "rule_id": rule["id"],
            "rule_name": rule["name"],
            "tenant_id": tenant_id,
            "region": region,
            "severity": rule["severity"],
            "description": rule["description"],
            "detected_at": now,
            "window_start": now - window_delta,
            "window_end": now,
            "threshold_value": float(threshold_config["value"]),
            "actual_value": float(actual_value),
            "context": context,
            "sample_event_ids": [],
        }

    def _parse_window(self, window_str: str) -> timedelta:
        """
        Parse window string to timedelta.

        Examples:
            '5 minutes' -> timedelta(minutes=5)
            '1 hour' -> timedelta(hours=1)
            '7 days' -> timedelta(days=7)
        """
        parts = window_str.strip().split()
        if len(parts) != 2:
            logger.warning(f"Invalid window format: {window_str}, using 15 minutes")
            return timedelta(minutes=15)

        try:
            value = int(parts[0])
            unit = parts[1].lower()

            if "minute" in unit:
                return timedelta(minutes=value)
            elif "hour" in unit:
                return timedelta(hours=value)
            elif "day" in unit:
                return timedelta(days=value)
            else:
                logger.warning(f"Unknown time unit: {unit}, using minutes")
                return timedelta(minutes=value)
        except (ValueError, IndexError) as e:
            logger.warning(f"Error parsing window '{window_str}': {e}, using 15 minutes")
            return timedelta(minutes=15)

    async def reload_config(self) -> None:
        """Reload pattern rules from YAML."""
        try:
            logger.info("Reloading pattern detection configuration...")
            self.config.reload()
            self.rules = self.config.get_pattern_level_rules()
            logger.info(
                f"Pattern rules reloaded: {len(self.rules)} rules active"
            )
        except Exception as e:
            logger.error(
                f"Error reloading pattern configuration: {e}",
                exc_info=True,
            )
            raise

    def get_rules(self) -> list[dict[str, Any]]:
        """Get list of loaded pattern rules."""
        return self.rules

    def get_status(self) -> dict[str, Any]:
        """Return detector status."""
        return {
            "initialized": self.initialized,
            "pattern_detector": {
                "active": self.initialized and len(self.rules) > 0,
                "rules_loaded": len(self.rules),
            },
        }


# Singleton instance
_detector_instance: PatternLevelDetector | None = None


async def get_pattern_detector() -> PatternLevelDetector:
    """
    Get singleton PatternLevelDetector instance.

    First call initializes the detector.
    """
    global _detector_instance
    if _detector_instance is None:
        _detector_instance = PatternLevelDetector()
        await _detector_instance.initialize()
        logger.info("Global PatternLevelDetector instance created")
    return _detector_instance


async def shutdown_pattern_detector() -> None:
    """Shutdown global pattern detector."""
    global _detector_instance
    if _detector_instance:
        _detector_instance = None
        logger.info("Global PatternLevelDetector instance stopped")
