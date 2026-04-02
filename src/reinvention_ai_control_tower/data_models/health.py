"""
Health Polling Data Models (Pydantic)
"""

from datetime import datetime
from typing import List, Optional, Dict, Any
from enum import Enum
from pydantic import BaseModel, Field


class SubServiceHealth(BaseModel):
    """Represents health for a single downstream dependency of a module."""
    healthy: bool
    critical: bool

class ModuleApiHealth(BaseModel):
    """Represents the last API health response collected for a module."""
    endpoint: str
    http_code: Optional[int] = None
    latency_ms: Optional[int] = None
    error: Optional[str] = None
    sub_services: Dict[str, SubServiceHealth] = Field(default_factory=dict)
    critical_all_healthy: Optional[bool] = None
    non_critical_failures: List[str] = Field(default_factory=list)

class ModuleHealthItem(BaseModel):
    """Represents the cached health snapshot for one Control Tower module."""
    module: str
    status: str
    checked_at: Optional[datetime] = None
    latency_ms: Optional[int] = None
    consecutive_failures: int = 0
    last_success_at: Optional[datetime] = None
    api_health: Optional[ModuleApiHealth] = None

class ModulesHealthResponse(BaseModel):
    """Live module health snapshot served by Layer 4 from Redis only."""
    modules: List[ModuleHealthItem]