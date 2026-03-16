"""
Anomaly Detection Module

Provides anomaly detection for Control Tower:
- Configuration (YAML-based rules)
- Event-level detection (real-time, single module)
"""

from reinvention_ai_control_tower.anomaly.config_loader import (
    AnomalyConfigLoader,
    get_config_loader,
)
from reinvention_ai_control_tower.anomaly.event_level_detector import (
    EventLevelDetector,
    get_engine,
    shutdown_engine,
)

# Backward compatibility
AnomalyDetectionEngine = EventLevelDetector

__all__ = [
    "AnomalyConfigLoader",
    "AnomalyDetectionEngine",
    "EventLevelDetector",
    "get_config_loader",
    "get_engine",
    "shutdown_engine",
]
