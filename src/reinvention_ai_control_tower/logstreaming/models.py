"""
Pydantic models for log streaming and the logs UI.

This module merges the former ``logstreaming.models`` (real-time SSE streaming)
and ``logs_ui.models`` (search / context / details / traces) into a single
source of truth.
"""

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class LogLevel(str, Enum):
    """Log severity levels"""
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


# ── Streaming models (real-time SSE) ─────────────────────────────────────────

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


# ── Logs UI models (search / context / traces) ───────────────────────────────

class LogEntry(BaseModel):
    """Single log entry"""
    timestamp: datetime
    level: LogLevel
    message: str
    service: str
    namespace: str
    pod: str
    container: Optional[str] = None
    node: Optional[str] = None
    trace_id: Optional[str] = None
    span_id: Optional[str] = None
    labels: Dict[str, Any] = Field(default_factory=dict)


class TimeRange(BaseModel):
    """Time range for queries"""
    start: datetime
    end: datetime


class LogFilters(BaseModel):
    """Filters for log search"""
    level: Optional[List[LogLevel]] = Field(default=None, description="Filter by log levels")
    service: Optional[str] = Field(default=None, description="Filter by service name")
    namespace: Optional[str] = Field(default=None, description="Filter by namespace")
    pod: Optional[str] = Field(default=None, description="Filter by pod name")
    search_text: Optional[str] = Field(default=None, description="Free-text search")


class PaginationParams(BaseModel):
    """Pagination parameters"""
    limit: int = Field(default=50, ge=1, le=500, description="Number of logs per page")
    cursor: Optional[str] = Field(default=None, description="Pagination cursor (nanosecond timestamp)")


class LogSearchRequest(BaseModel):
    """Request for searching logs"""
    filters: LogFilters
    time_range: TimeRange
    pagination: PaginationParams = Field(default_factory=PaginationParams)


class LogSearchResponse(BaseModel):
    """Response for log search"""
    logs: List[LogEntry]
    next_cursor: Optional[str] = Field(default=None, description="Cursor for next page")
    has_more: bool = Field(default=False, description="Whether more logs exist")
    total_approximate: Optional[int] = Field(default=None, description="Approximate total count")


class LogContextRequest(BaseModel):
    """Request for context logs around a timestamp"""
    timestamp: datetime
    service: str
    pod: Optional[str] = None
    window_minutes: int = Field(default=5, ge=1, le=60, description="Time window before/after")
    limit: int = Field(default=100, ge=1, le=500)


class LogContextResponse(BaseModel):
    """Response with context logs"""
    before: List[LogEntry] = Field(description="Logs before target")
    target: LogEntry = Field(description="The target log")
    after: List[LogEntry] = Field(description="Logs after target")


class SpanStatus(str, Enum):
    """Span status"""
    OK = "ok"
    ERROR = "error"
    UNSET = "unset"


class SpanBreakdown(BaseModel):
    """Breakdown of a span"""
    service: str
    operation: str
    duration_ms: float
    percentage: float
    status: SpanStatus
    error_message: Optional[str] = None


class SpanEvent(BaseModel):
    """Event within a span"""
    timestamp: datetime
    name: str
    attributes: Dict[str, Any] = Field(default_factory=dict)


class TraceSpan(BaseModel):
    """Single span in a trace"""
    span_id: str
    parent_span_id: Optional[str]
    name: str
    service: str
    start_time: datetime
    duration_ms: float
    status: SpanStatus
    attributes: Dict[str, Any] = Field(default_factory=dict)
    events: List[SpanEvent] = Field(default_factory=list)


class TraceSummary(BaseModel):
    """Summary of a trace"""
    total_spans: int
    duration_ms: float
    error_count: int
    services: List[str]
    breakdown: List[SpanBreakdown]


class TraceResponse(BaseModel):
    """Response with trace details"""
    trace_id: str
    root_span: TraceSpan
    summary: TraceSummary
    spans: List[TraceSpan]


# ── Event detail models (4-tab detail panel) ─────────────────────────────────

class ServiceInfo(BaseModel):
    service: str
    environment: Optional[str] = None
    namespace: Optional[str] = None
    host: Optional[str] = None
    pod: Optional[str] = None
    region: Optional[str] = None
    availability_zone: Optional[str] = None


class RequestInfo(BaseModel):
    method: Optional[str] = None
    path: Optional[str] = None
    status: Optional[int] = None
    latency_ms: Optional[float] = None
    user_agent: Optional[str] = None
    ip: Optional[str] = None


class ContextInfo(BaseModel):
    service_info: ServiceInfo
    request: Optional[RequestInfo] = None


class EventSummary(BaseModel):
    level: str
    service: str
    message: str
    occurred_at: datetime
    received_at: Optional[datetime] = None
    trace_id: Optional[str] = None
    span_id: Optional[str] = None
    parent_span_id: Optional[str] = None
    narrative: str
    source: Optional[str] = None


class PayloadInfo(BaseModel):
    raw: Dict[str, Any]


class SpanWaterfall(BaseModel):
    name: str
    service: str
    duration_ms: float
    offset_ms: float
    status: SpanStatus


class StackTrace(BaseModel):
    error_type: Optional[str] = None
    error_message: Optional[str] = None
    raw: Optional[str] = None


class TraceStackInfo(BaseModel):
    spans: List[SpanWaterfall]
    stack_trace: Optional[StackTrace] = None


class EventDetailResponse(BaseModel):
    event_summary: EventSummary
    context: ContextInfo
    payload: PayloadInfo
    trace_stack: Optional[TraceStackInfo] = None
