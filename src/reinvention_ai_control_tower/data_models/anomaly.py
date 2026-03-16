"""
Anomaly Data Models (Pydantic)
"""

from datetime import datetime
from typing import List, Optional, Dict, Any
from enum import Enum
from pydantic import BaseModel


class AnomalySeverity(str, Enum):
    """Anomaly severity levels"""
    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"


class AnomalyStatus(str, Enum):
    """Anomaly status"""
    OPEN = "open"
    ACKNOWLEDGED = "acknowledged"
    RESOLVED = "resolved"


class AnomalyResponse(BaseModel):
    """Anomaly response"""
    anomaly_id: str
    rule_id: str
    rule_name: str
    tenant_id: str
    region: str
    severity: AnomalySeverity
    description: str
    detected_at: datetime
    window_start: datetime
    window_end: datetime
    threshold_value: Optional[float] = None
    actual_value: Optional[float] = None
    context: Dict[str, Any]
    sample_event_ids: List[str]
    status: AnomalyStatus

