"""
Health Polling Data Models (Pydantic)
"""

from datetime import datetime
from typing import List, Optional, Dict
from pydantic import BaseModel, Field, field_validator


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
    sub_services: Optional[Dict[str, SubServiceHealth]] = Field(default_factory=dict)
    critical_all_healthy: Optional[bool] = None
    non_critical_failures: Optional[List[str]] = Field(default_factory=list)
    api_response: Optional[Dict] = None

    @field_validator('sub_services', mode='before')
    @classmethod
    def set_sub_services_default(cls, v):
        """Convert None to empty dict"""
        return v if v is not None else {}

    @field_validator('non_critical_failures', mode='before')
    @classmethod
    def set_non_critical_failures_default(cls, v):
        """Convert None to empty list"""
        return v if v is not None else []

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