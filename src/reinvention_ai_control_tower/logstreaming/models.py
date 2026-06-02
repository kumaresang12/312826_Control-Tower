"""
Pydantic models for log streaming
"""

from datetime import datetime
from typing import Optional, List
from pydantic import BaseModel, Field
from enum import Enum


class LogLevel(str, Enum):
    """Log levels"""
    ERROR = "ERROR"
    WARN = "WARN"
    WARNING = "WARNING"
    INFO = "INFO"
    DEBUG = "DEBUG"


class StreamFilters(BaseModel):
    """Filters for log streaming"""
    level: Optional[str] = Field(
        default="ERROR,WARN,INFO",
        description="Comma-separated log levels (ERROR,WARN,INFO,DEBUG)"
    )
    service: Optional[str] = Field(
        default=None,
        description="Specific service name to filter, null for all services"
    )
    namespace: Optional[str] = Field(
        default=None,
        description="Kubernetes namespace to filter"
    )
    search: Optional[str] = Field(
        default=None,
        description="Text search in log messages (case-insensitive)"
    )
    delay_for: int = Field(
        default=0,
        ge=0,
        le=5,
        description="Seconds to delay before starting stream (Loki tail allows 0-5)"
    )
    limit: int = Field(
        default=100,
        ge=1,
        le=1000,
        description="Max logs per Loki batch"
    )


class StreamLogEvent(BaseModel):
    """Single log event for streaming"""
    timestamp: str = Field(description="ISO 8601 timestamp")
    level: str = Field(description="Log level")
    service: str = Field(description="Service name")
    namespace: str = Field(default="unknown", description="Namespace")
    message: str = Field(description="Log message")
    trace_id: Optional[str] = Field(default=None, description="Trace ID if available")
    span_id: Optional[str] = Field(default=None, description="Span ID if available")
    pod: Optional[str] = Field(default=None, description="Pod name")
    container: Optional[str] = Field(default=None, description="Container name")
