"""
Telemetry Data Models (Pydantic)
"""

from datetime import datetime
from typing import List, Optional, Dict, Any, Union
from enum import Enum
from pydantic import BaseModel, Field


class EventCategory(str, Enum):
    """Event categories"""

    HUB = "hub"
    TOOLS = "tools"
    CONNECTORS = "connectors"
    MEMORY = "memory"
    CANVAS = "canvas"
    MARKETPLACE = "marketplace"
    ADMIN = "admin"


class EventStatus(str, Enum):
    """Event status"""

    ACTIVE = "active"
    SUCCESS = "success"
    FAILURE = "failure"
    DENIED = "denied"
    PENDING = "pending"
    COMPLETED = "completed"


class TimeWindow(BaseModel):
    """Time window for queries"""

    start: datetime
    end: datetime


class TelemetryQueryRequest(BaseModel):
    """Telemetry query request"""

    time_window: TimeWindow
    filters: Optional[Dict[str, Any]] = Field(
        None, description="Query filters"
    )
    aggregations: Optional[Dict[str, Any]] = Field(
        None, description="Aggregation config"
    )
    pagination: Optional[Dict[str, int]] = Field(
        None, description="Pagination config"
    )


class TelemetryQueryFilters(BaseModel):
    """Typed filters for telemetry query endpoints."""

    module: Optional[str] = None
    event_categories: Optional[List[str]] = None
    event_types: Optional[List[str]] = None
    status: Optional[List[str]] = None
    run_id: Optional[str] = None
    trace_id: Optional[str] = None
    connector_id: Optional[str] = None
    tool_id: Optional[str] = None


class NormalizedEvent(BaseModel):
    """Normalized event response"""

    event_id: str
    event_type: str
    event_category: str
    event_time: datetime
    tenant_id: str
    region: str
    trace_id: Optional[str]
    run_id: Optional[str]
    step_id: Optional[str]
    invocation_id: Optional[str]
    status: Optional[str]
    latency_ms: Optional[int]
    error_code: Optional[str]
    payload_summary: Optional[Dict[str, Any]]


class TelemetryQueryResponse(BaseModel):
    """Telemetry query response"""

    query_id: str
    executed_at: datetime
    total_count: int
    returned_count: int
    events: List[Union[NormalizedEvent, Dict[str, Any]]]
    aggregations: Optional[Dict[str, Any]]


class RunTimelineResponse(BaseModel):
    """Run timeline response"""

    run_id: str
    workflow_id: Optional[str]
    tenant_id: str
    region: str
    status: str
    start_time: datetime
    end_time: Optional[datetime]
    duration_ms: Optional[int]
    event_count: int
    events: List[NormalizedEvent]
    steps: List[Dict[str, Any]]


class TraceTimelineResponse(BaseModel):
    """Trace timeline response"""

    trace_id: str
    span_count: int
    start_time: datetime
    end_time: Optional[datetime]
    duration_ms: Optional[int]
    events: List[NormalizedEvent]


class ConnectorHealthResponse(BaseModel):
    """Connector health response"""

    connector_id: str
    window: str
    metrics: Dict[str, Any]
    trending: List[Dict[str, Any]]


class ToolHealthResponse(BaseModel):
    """Tool health response"""

    tool_id: str
    window: str
    metrics: Dict[str, Any]
    by_version: List[Dict[str, Any]]


class MemoryHealthResponse(BaseModel):
    """Memory health response"""

    window: str
    metrics: Dict[str, Any]
    model_versions: List[Dict[str, Any]]
    index_versions: List[Dict[str, Any]]


class TelemetrySummaryResponse(BaseModel):
    """Telemetry summary response"""

    window: str
    by_category: Dict[str, Any]
    run_metrics: Dict[str, Any]
    anomalies: Dict[str, Any]


class SQLPromptRequest(BaseModel):
    prompt: str
    limit: Optional[int] = Field(
        None, ge=1, le=1000, description="Maximum rows to return"
    )
    offset: int = Field(0, ge=0, description="Number of rows to skip")
    stream: bool = Field(
        False, description="Stream results as NDJSON for large datasets"
    )


class SQLPromptResponse(BaseModel):
    sql: str


class LlmUsageEvent(BaseModel):
    """One row from llm_usage query results."""

    event_id: str
    event_time: Optional[datetime]
    event_type: str
    tenant_id: str
    region: str
    model_name: Optional[str]
    provider: Optional[str]
    input_tokens: Optional[int]
    output_tokens: Optional[int]
    total_tokens: Optional[int]
    total_cost_usd: Optional[float]
    module_name: Optional[str]
    operation_name: Optional[str]
    tool_id: Optional[str]


class LlmUsageQueryResponse(BaseModel):
    """Paginated response for GET /v1/telemetry/llm-usage."""

    query_id: str
    executed_at: datetime
    total_count: int
    returned_count: int
    events: List[LlmUsageEvent]
    aggregations: Optional[Dict[str, Any]] = None


class LlmUsageSummaryResponse(BaseModel):
    """Roll-up response for GET /v1/telemetry/llm-usage/summary."""

    total_cost_usd: float
    total_tokens: int
    event_count: int
    by_model: List[Dict[str, Any]]
    by_module: List[Dict[str, Any]]


class ModuleEventQueryResponse(BaseModel):
    """Response for GET /v1/telemetry/{module}/events."""

    module: str
    query_id: str
    executed_at: datetime
    total_count: int
    returned_count: int
    events: List[Dict[str, Any]]
    pagination: Dict[str, Any]
    allowed_filters: List[str]
