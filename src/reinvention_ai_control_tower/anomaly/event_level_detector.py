"""
Event-Level Anomaly Detector

Single module for event-level anomaly detection: rule loading, indexed
matching, and anomaly data building. Persistence is done by the
consumer's committer (batch DB inserts).

Provides get_engine() / shutdown_engine() for singleton lifecycle.
"""

import logging
import os
from collections import defaultdict
from datetime import datetime
from typing import Any

from reinvention_ai_control_tower.anomaly.config_loader import (
    get_config_loader,
)

logger = logging.getLogger(__name__)


class EventLevelDetector:
    """
    Event-level anomaly detector: rules, indexed matching,
     anomaly data (no DB write).
    """

    def __init__(self, domain: str = None):
        """
        Create detector; call initialize() to load rules and build index.

        Args:
            domain: Domain to load rules for (hub, tools, connectors, etc.)
                   If None, uses DOMAIN env var or loads all rules.
        """
        self.domain = domain or os.getenv("DOMAIN")
        self.config = get_config_loader(domain=self.domain)
        self.rules: list[dict[str, Any]] = []
        self.event_type_index: dict[str, list[dict[str, Any]]] = (
            defaultdict(list)
        )
        self.initialized = False
        domain_msg = f" (domain: {self.domain})" if self.domain else ""
        logger.info(f"EventLevelDetector created{domain_msg}")

    async def initialize(self) -> None:
        """Load rules and build event_type index. Call once at startup."""
        if self.initialized:
            logger.warning("EventLevelDetector already initialized")
            return
        try:
            self.config.load_rules()
            self.rules = self.config.get_event_level_rules()
            self._build_indexes()
            self.initialized = True
            logger.info(
                f"EventLevelDetector ready: {len(self.rules)} rules, "
                f"{len(self.event_type_index)} indexed event types"
            )
        except Exception as e:
            logger.error(
                f"Error initializing EventLevelDetector: {e}",
                exc_info=True,
            )
            raise

    async def start(self) -> None:
        """No-op; kept for API compatibility with get_engine()."""
        if not self.initialized:
            raise RuntimeError(
                "Detector not initialized. Call initialize() first."
            )

    async def stop(self) -> None:
        """No-op; kept for API compatibility with shutdown_engine()."""
        logger.info("EventLevelDetector stopped")

    def get_anomalies(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        """
        Return anomaly data dicts for all matched rules (no DB write).
        Used by consumer: one detection per event,
         committer persists in batch.

        Args:
            event: Normalized event dictionary

        Returns:
            List of anomaly_data dicts for batch_create_anomalies.
        """
        event_type = event.get("event_type")
        if not event_type:
            return []
        candidates = self.event_type_index.get(event_type, [])
        matched_rules = [
            r for r in candidates if self._check_rule(event, r)
        ]
        if not matched_rules:
            return []
        return self._build_anomaly_data_list(event, matched_rules)

    def _build_indexes(self) -> None:
        """Build event_type -> rules index for O(1) lookup."""
        self.event_type_index.clear()
        for rule in self.rules:
            if rule.get("enabled", True):
                for event_type in rule.get("event_types", []):
                    self.event_type_index[event_type].append(rule)

    def _build_anomaly_data_list(
        self, event: dict[str, Any], matched_rules: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """
        Build list of anomaly_data dicts for given event and matched rules.
        """
        event_time = event.get("event_time")
        if isinstance(event_time, str):
            event_time = datetime.fromisoformat(
                event_time.replace("Z", "+00:00")
            )
        elif not isinstance(event_time, datetime):
            event_time = datetime.utcnow()

        context: dict[str, Any] = {
            "event_id": str(event.get("event_id", "")),
            "event_type": event["event_type"],
            "event_category": event.get("event_category"),
        }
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
            if field in event and event[field] is not None:
                context[field] = event[field]

        anomalies_to_create = []
        for rule in matched_rules:
            anomaly_data = {
                "rule_id": rule["id"],
                "rule_name": rule["name"],
                "tenant_id": event["tenant_id"],
                "region": event.get("region", "unknown"),
                "severity": rule["severity"],
                "description": rule.get(
                    "description",
                    f"Rule {rule['name']} triggered",
                ),
                "detected_at": event_time,
                "window_start": event_time,
                "window_end": event_time,
                "threshold_value": 1,
                "actual_value": 1,
                "context": context,
                "sample_event_ids": (
                    [event.get("event_id")]
                    if event.get("event_id")
                    else []
                ),
            }
            anomalies_to_create.append(anomaly_data)
        return anomalies_to_create

    def _check_rule(
        self, event: dict[str, Any], rule: dict[str, Any]
    ) -> bool:
        """
        Return True if event matches rule
         (event_types and optional field_conditions).
        """
        event_types_match = event["event_type"] in rule["event_types"]
        if rule.get("field_conditions"):
            field_ok = self._check_field_conditions(
                event, rule["field_conditions"]
            )
            return event_types_match and field_ok
        return event_types_match

    def _get_field_value(self, event: dict, field: str) -> Any:
        """Support dot-notation for nested fields: 'payload.retry_count'"""
        if "." in field:
            parts = field.split(".", 1)
            parent = event.get(parts[0])
            if isinstance(parent, dict):
                return parent.get(parts[1])
            return None
        return event.get(field)

    def _check_field_conditions(
        self, event: dict[str, Any], conditions: dict[str, str]
    ) -> bool:
        """
        Return True if all field conditions match.
        Supports >, <, >=, <=, ==, equality, exists, not_exists, in:, contains:.
        Dot-notation accesses nested fields: 'payload.retry_count'.
        """
        for field, condition in conditions.items():
            event_value = self._get_field_value(event, field)

            # Handle exists/not_exists before the None guard
            if condition == "not_exists":
                if event_value is not None:
                    return False
                continue
            if condition == "exists":
                if event_value is None:
                    return False
                continue

            if event_value is None:
                return False
            if condition.startswith(">="):
                if not (float(event_value) >= float(condition[2:])):
                    return False
            elif condition.startswith("<="):
                if not (float(event_value) <= float(condition[2:])):
                    return False
            elif condition.startswith(">"):
                if not (float(event_value) > float(condition[1:])):
                    return False
            elif condition.startswith("<"):
                if not (float(event_value) < float(condition[1:])):
                    return False
            elif condition.startswith("=="):
                if str(event_value) != condition[2:].strip():
                    return False
            elif condition.startswith("in:"):
                allowed = [v.strip() for v in condition[3:].split(",")]
                if str(event_value) not in allowed:
                    return False
            elif condition.startswith("contains:"):
                if condition[9:].strip() not in str(event_value):
                    return False
            else:
                # Plain equality - try numeric first, then string
                try:
                    if float(event_value) != float(condition):
                        return False
                except (ValueError, TypeError):
                    if str(event_value) != condition:
                        return False
        return True

    async def reload_config(self) -> None:
        """Hot reload YAML rules and rebuild index."""
        try:
            logger.info("Reloading anomaly detection configuration...")
            self.config.reload()
            self.rules = self.config.get_event_level_rules()
            self._build_indexes()
            logger.info(
                f"EventLevelDetector rules reloaded: {len(self.rules)}"
                " rules active"
            )
        except Exception as e:
            logger.error(
                f"Error reloading configuration: {e}", exc_info=True
            )
            raise

    def get_status(self) -> dict[str, Any]:
        """Return status dict: initialized, detector active, rules_loaded."""
        return {
            "initialized": self.initialized,
            "event_detector": {
                "active": self.initialized and len(self.rules) > 0,
                "rules_loaded": len(self.rules),
            },
        }


# Singleton
_detector_instance: EventLevelDetector | None = None


async def get_engine(domain: str = None) -> EventLevelDetector:
    """
    Get singleton EventLevelDetector. First call initializes and starts it.

    Args:
        domain: Domain to load rules for (hub, tools, connectors, etc.)
               If None, uses DOMAIN env var or loads all rules.
    """
    global _detector_instance
    if _detector_instance is None:
        _detector_instance = EventLevelDetector(domain=domain)
        await _detector_instance.initialize()
        await _detector_instance.start()
        domain_msg = f" for domain '{domain}'" if domain else ""
        logger.info(
            f"Global EventLevelDetector instance created and started"
            f"{domain_msg}"
        )
    return _detector_instance


async def shutdown_engine() -> None:
    """Shutdown global detector (e.g. on app shutdown)."""
    global _detector_instance
    if _detector_instance:
        await _detector_instance.stop()
        _detector_instance = None
        logger.info("Global EventLevelDetector instance stopped")
