"""
FastAPI router for logs UI
"""

import asyncio
import logging
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, HTTPException, Query, status
from fastapi.responses import JSONResponse

from reinvention_ai_control_tower.config import Settings
from reinvention_ai_control_tower.logstreaming.loki_client import LokiClient
from reinvention_ai_control_tower.logstreaming.models import (
    ContextInfo,
    EventDetailResponse,
    EventSummary,
    LogContextRequest,
    LogContextResponse,
    LogSearchRequest,
    LogSearchResponse,
    PayloadInfo,
    RequestInfo,
    ServiceInfo,
    SpanWaterfall,
    StackTrace,
    TraceResponse,
    TraceStackInfo,
)
from reinvention_ai_control_tower.logstreaming.jaeger_client import JaegerClient

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["logs-ui"])

# Initialize settings
settings = Settings()

# Service URLs (should come from config)
LOKI_URL = settings.__dict__.get("LOKI_URL", "http://loki:3100")
JAEGER_URL = settings.__dict__.get("JAEGER_URL", "http://jaeger:16686")


@router.post(
    "/logs/search",
    response_model=LogSearchResponse,
    summary="Search logs with filters",
    description="Search and filter logs with pagination support. Returns errors and warnings by default.",
)
async def search_logs(request: LogSearchRequest):
    """
    Search logs with filters and pagination

    Args:
        request: LogSearchRequest with filters, time range, and pagination

    Returns:
        LogSearchResponse with logs and pagination info

    Raises:
        HTTPException: If query fails
    """
    try:
        async with LokiClient(LOKI_URL) as loki:
            logs, next_cursor, has_more = await loki.search_logs(
                filters=request.filters,
                time_range=request.time_range,
                limit=request.pagination.limit,
                cursor=request.pagination.cursor,
            )

            return LogSearchResponse(
                logs=logs,
                next_cursor=next_cursor,
                has_more=has_more,
                total_approximate=None,  # Loki doesn't provide accurate counts
            )

    except Exception as e:
        logger.error(f"Failed to search logs: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to search logs: {str(e)}",
        )


@router.get(
    "/logs/context",
    response_model=LogContextResponse,
    summary="Get context logs around a timestamp",
    description="Retrieve logs before and after a specific timestamp from the same service/pod.",
)
async def get_context_logs(
    timestamp: datetime = Query(..., description="Target timestamp"),
    service: str = Query(..., description="Service name"),
    pod: Optional[str] = Query(None, description="Pod name (optional, more precise)"),
    window_minutes: int = Query(5, ge=1, le=60, description="Time window before/after"),
    limit: int = Query(100, ge=1, le=500, description="Max logs per direction"),
):
    """
    Get context logs around a timestamp

    Args:
        timestamp: Target timestamp
        service: Service name
        pod: Pod name (optional)
        window_minutes: Time window before/after
        limit: Max logs to return

    Returns:
        LogContextResponse with before/after logs

    Raises:
        HTTPException: If query fails
    """
    try:
        async with LokiClient(LOKI_URL) as loki:
            logs_before, logs_after = await loki.get_context_logs(
                timestamp=timestamp,
                service=service,
                pod=pod,
                window_minutes=window_minutes,
                limit=limit,
            )

            # Find the target log (closest to timestamp)
            # For simplicity, we'll create a synthetic target from the request
            from reinvention_ai_control_tower.logstreaming.models import LogEntry, LogLevel

            target = LogEntry(
                timestamp=timestamp,
                level=LogLevel.ERROR,  # Placeholder
                message="Target log",
                service=service,
                namespace="unknown",
                pod=pod or "unknown",
            )

            # If we have logs, try to find the actual target
            all_logs = logs_before + logs_after
            if all_logs:
                # Find closest log to timestamp
                target = min(
                    all_logs,
                    key=lambda log: abs((log.timestamp - timestamp).total_seconds()),
                )

            return LogContextResponse(
                before=logs_before,
                target=target,
                after=logs_after,
            )

    except Exception as e:
        logger.error(f"Failed to get context logs: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to get context logs: {str(e)}",
        )


@router.get(
    "/traces/{trace_id}",
    response_model=TraceResponse,
    summary="Get trace details",
    description="Fetch and parse a distributed trace with summary and breakdown.",
)
async def get_trace(trace_id: str):
    """
    Get trace by ID

    Args:
        trace_id: Trace ID

    Returns:
        TraceResponse with trace details

    Raises:
        HTTPException: If trace not found or fetch fails
    """
    try:
        async with JaegerClient(JAEGER_URL) as jaeger:
            trace = await jaeger.get_trace(trace_id)

            if not trace:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Trace not found: {trace_id}",
                )

            return trace

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get trace {trace_id}: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to get trace: {str(e)}",
        )



@router.get(
    "/logs/details",
    summary="Get full log details with context and trace",
    description="Fetch all information for a single log: context logs and trace (if available).",
)
async def get_log_details(
    timestamp: datetime = Query(..., description="Log timestamp"),
    service: str = Query(..., description="Service name"),
    pod: Optional[str] = Query(None, description="Pod name"),
    trace_id: Optional[str] = Query(None, description="Trace ID"),
    window_minutes: int = Query(5, description="Context window"),
):
    """
    Get complete log details (context + trace)

    Fetches context logs (before/after) and trace details (if trace_id provided) in parallel.
    """
    try:
        async with LokiClient(LOKI_URL) as loki, JaegerClient(JAEGER_URL) as jaeger:

            tasks = [
                loki.get_context_logs(
                    timestamp=timestamp,
                    service=service,
                    pod=pod,
                    window_minutes=window_minutes,
                )
            ]

            if trace_id:
                tasks.append(jaeger.get_trace(trace_id))
            else:
                tasks.append(asyncio.sleep(0))

            results = await asyncio.gather(*tasks)

            logs_before, logs_after = results[0]
            trace = results[1] if trace_id else None

            from reinvention_ai_control_tower.logstreaming.models import LogEntry, LogLevel

            all_logs = logs_before + logs_after
            if all_logs:
                target_log = min(
                    all_logs,
                    key=lambda log: abs((log.timestamp - timestamp).total_seconds()),
                )
            else:
                target_log = LogEntry(
                    timestamp=timestamp,
                    level=LogLevel.ERROR,
                    message="Target log",
                    service=service,
                    namespace="unknown",
                    pod=pod or "unknown",
                    trace_id=trace_id,
                )

            return {
                "log": target_log,
                "context": {"before": logs_before, "after": logs_after},
                "trace": trace,
            }

    except Exception as e:
        logger.error(f"Failed to get log details: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to get log details: {str(e)}",
        )


# ── Event detail helpers ──────────────────────────────────────────────────────

def _extract_request_info(attributes: dict, duration_ms: float) -> RequestInfo:
    return RequestInfo(
        method=attributes.get("http.request.method") or attributes.get("http.method"),
        path=attributes.get("http.route") or attributes.get("url.path") or attributes.get("http.target"),
        status=attributes.get("http.response.status_code") or attributes.get("http.status_code"),
        latency_ms=round(duration_ms, 2),
        user_agent=attributes.get("user_agent.original") or attributes.get("http.user_agent"),
        ip=attributes.get("client.address") or attributes.get("http.client_ip") or attributes.get("network.peer.address"),
    )


def _build_narrative(level: str, service: str, message: str, req: Optional[RequestInfo]) -> str:
    if req and req.method and req.path:
        status_part = f" with status {req.status}" if req.status else ""
        latency_part = f" after {req.latency_ms:.0f}ms" if req.latency_ms else ""
        return f"{service} returned {req.method} {req.path}{status_part}{latency_part}."
    return f"{service} logged {level}: {message[:120]}{'...' if len(message) > 120 else ''}"


def _build_waterfall(spans, root_span) -> list:
    root_start = root_span.start_time
    result = []
    for span in spans:
        offset_ms = (span.start_time - root_start).total_seconds() * 1000
        result.append(SpanWaterfall(
            name=span.name,
            service=span.service,
            duration_ms=round(span.duration_ms, 2),
            offset_ms=round(max(0.0, offset_ms), 2),
            status=span.status,
        ))
    result.sort(key=lambda x: x.offset_ms)
    return result


def _extract_stack_trace(spans) -> Optional[StackTrace]:
    for span in spans:
        for event in span.events:
            if event.name == "exception":
                return StackTrace(
                    error_type=event.attributes.get("exception.type"),
                    error_message=event.attributes.get("exception.message"),
                    raw=event.attributes.get("exception.stacktrace"),
                )
    return None


@router.get(
    "/logs/event-detail",
    response_model=EventDetailResponse,
    summary="Get structured detail for all 4 tabs of the event detail panel",
)
async def get_event_detail(
    timestamp: datetime = Query(..., description="Log timestamp"),
    service: str = Query(..., description="Service name"),
    trace_id: Optional[str] = Query(None, description="Trace ID (omit for non-traced/Promtail logs)"),
    span_id: Optional[str] = Query(None, description="Span ID"),
    pod: Optional[str] = Query(None, description="Pod name — pins the log when there's no trace_id"),
):
    try:
        async with LokiClient(LOKI_URL) as loki, JaegerClient(JAEGER_URL) as jaeger:
            # Always resolve the log line; only query Jaeger when a trace_id exists
            # (Promtail logs have no OTel trace, so there's nothing to fetch).
            tasks = [loki.get_log_entry_by_trace(trace_id, timestamp, service=service, pod=pod)]
            if trace_id:
                tasks.append(jaeger.get_trace(trace_id))
            results = await asyncio.gather(*tasks, return_exceptions=True)
            loki_result = results[0]
            trace = results[1] if (trace_id and len(results) > 1) else None

        # ── Loki data ─────────────────────────────────────────────────────
        labels: dict = {}
        log_line: str = ""
        if isinstance(loki_result, tuple):
            labels, log_line = loki_result

        # received_at from OTel observed_timestamp (nanoseconds)
        received_at = None
        obs_ts = labels.get("observed_timestamp")
        if obs_ts:
            try:
                from datetime import timezone
                received_at = datetime.fromtimestamp(int(obs_ts) / 1_000_000_000, tz=timezone.utc)
            except (ValueError, OSError):
                pass

        # ── Jaeger data ───────────────────────────────────────────────────
        trace_data = trace if not isinstance(trace, Exception) else None

        # Find the span matching span_id for request info + parent
        matched_span = None
        if trace_data and span_id:
            for s in trace_data.spans:
                if s.span_id == span_id:
                    matched_span = s
                    break
        if matched_span is None and trace_data:
            matched_span = trace_data.root_span

        req_info = None
        parent_span_id = None
        if matched_span:
            req_info = _extract_request_info(matched_span.attributes, matched_span.duration_ms)
            parent_span_id = matched_span.parent_span_id

        # ── Event summary ─────────────────────────────────────────────────
        # OTLP "severity_text" (UPPER) | Promtail "level" | Loki "detected_level".
        level = (
            labels.get("severity_text")
            or labels.get("level")
            or labels.get("detected_level")
            or "INFO"
        ).upper()
        narrative = _build_narrative(level, service, log_line, req_info)

        event_summary = EventSummary(
            level=level,
            service=labels.get("service_name", service),
            message=log_line,
            occurred_at=timestamp,
            received_at=received_at,
            trace_id=labels.get("otelTraceID") or labels.get("trace_id") or trace_id,
            span_id=labels.get("otelSpanID") or labels.get("span_id") or span_id,
            parent_span_id=parent_span_id,
            narrative=narrative,
            source=labels.get("scope_name"),
        )

        # ── Context ───────────────────────────────────────────────────────
        context = ContextInfo(
            service_info=ServiceInfo(
                service=labels.get("service_name", service),
                environment=labels.get("deployment_environment"),
                namespace=labels.get("service_namespace") or labels.get("namespace") or labels.get("k8s_namespace_name"),
                host=labels.get("host_name") or labels.get("host.name") or labels.get("node") or labels.get("k8s_node_name"),
                pod=labels.get("k8s_pod_name") or labels.get("k8s.pod.name") or labels.get("pod"),
                region=labels.get("cloud_region") or labels.get("cloud.region"),
                availability_zone=labels.get("cloud_availability_zone") or labels.get("cloud.availability_zone"),
            ),
            request=req_info,
        )

        # ── Payload ───────────────────────────────────────────────────────
        raw_payload: dict = {**labels, "message": log_line}

        # ── Trace & stack ─────────────────────────────────────────────────
        trace_stack = None
        if trace_data:
            trace_stack = TraceStackInfo(
                spans=_build_waterfall(trace_data.spans, trace_data.root_span),
                stack_trace=_extract_stack_trace(trace_data.spans),
            )

        return EventDetailResponse(
            event_summary=event_summary,
            context=context,
            payload=PayloadInfo(raw=raw_payload),
            trace_stack=trace_stack,
        )

    except Exception as e:
        logger.error(f"Failed to get event detail: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to get event detail: {str(e)}",
        )


@router.get(
    "/health/logs-ui",
    summary="Health check for logs UI services",
    description="Check health of Loki and Jaeger services.",
)
async def health_check():
    """
    Health check for all logs UI dependencies

    Returns:
        Health status for each service
    """
    async with LokiClient(LOKI_URL) as loki, JaegerClient(JAEGER_URL) as jaeger:

        loki_health, jaeger_health = await asyncio.gather(
            loki.health_check(),
            jaeger.health_check(),
            return_exceptions=True,
        )

        loki_healthy = loki_health if isinstance(loki_health, bool) else False
        jaeger_healthy = jaeger_health if isinstance(jaeger_health, bool) else False

        all_healthy = loki_healthy and jaeger_healthy

        return JSONResponse(
            status_code=status.HTTP_200_OK if all_healthy else status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "healthy" if all_healthy else "degraded",
                "services": {
                    "loki": "up" if loki_healthy else "down",
                    "jaeger": "up" if jaeger_healthy else "down",
                },
            },
        )
