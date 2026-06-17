"""
Jaeger client for querying traces via the Jaeger HTTP query API.
"""

import logging
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Optional

import httpx

from reinvention_ai_control_tower.logstreaming.models import (
    SpanBreakdown,
    SpanEvent,
    SpanStatus,
    TraceSummary,
    TraceSpan,
    TraceResponse,
)

logger = logging.getLogger(__name__)


class JaegerClient:
    """Client for querying Jaeger traces via GET /api/traces/{traceID}."""

    def __init__(self, base_url: str, timeout: int = 30):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None

    async def __aenter__(self):
        self._client = httpx.AsyncClient(timeout=self.timeout)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._client:
            await self._client.aclose()

    def _parse_span_status(self, tags: List[Dict]) -> SpanStatus:
        """Derive OTel SpanStatus from Jaeger span tags."""
        for tag in tags:
            key = tag.get("key", "")
            val = tag.get("value")
            if key == "otel.status_code":
                if str(val).upper() == "ERROR":
                    return SpanStatus.ERROR
                if str(val).upper() == "OK":
                    return SpanStatus.OK
            # Legacy Jaeger boolean error tag
            if key == "error" and val is True:
                return SpanStatus.ERROR
        return SpanStatus.UNSET

    def _extract_tags(self, tags: List[Dict]) -> Dict[str, Any]:
        """Convert Jaeger [{key, type, value}] list to a flat dict."""
        return {t["key"]: t["value"] for t in tags if "key" in t}

    def _parse_trace_span(self, span: Dict, processes: Dict[str, Any]) -> TraceSpan:
        # Jaeger timestamps are in microseconds
        start_us = int(span["startTime"])
        duration_us = int(span["duration"])
        duration_ms = duration_us / 1000.0
        start_time = datetime.fromtimestamp(start_us / 1_000_000)

        span_id = span.get("spanID", "")

        # Parent is encoded in references
        parent_span_id: Optional[str] = None
        for ref in span.get("references", []):
            if ref.get("refType") == "CHILD_OF":
                parent_span_id = ref.get("spanID")
                break

        tags = span.get("tags", [])
        attrs = self._extract_tags(tags)

        # Service name comes from the process map
        process_id = span.get("processID", "")
        process = processes.get(process_id, {})
        service = process.get("serviceName", "unknown")
        process_attrs = self._extract_tags(process.get("tags", []))
        all_attrs = {**process_attrs, **attrs}

        status = self._parse_span_status(tags)

        # Jaeger calls span events "logs"
        events: List[SpanEvent] = []
        for log in span.get("logs", []):
            event_us = int(log.get("timestamp", 0))
            event_time = datetime.fromtimestamp(event_us / 1_000_000)
            fields = log.get("fields", [])
            event_attrs = self._extract_tags(fields)
            event_name = event_attrs.pop("event", fields[0].get("value", "") if fields else "")
            events.append(
                SpanEvent(
                    timestamp=event_time,
                    name=event_name,
                    attributes=event_attrs,
                )
            )

        return TraceSpan(
            span_id=span_id,
            parent_span_id=parent_span_id,
            name=span.get("operationName", ""),
            service=service,
            start_time=start_time,
            duration_ms=duration_ms,
            status=status,
            attributes=all_attrs,
            events=events,
        )

    def _summarize_trace(self, spans: List[TraceSpan], root_span: TraceSpan) -> TraceSummary:
        breakdown_data: Dict[str, Any] = defaultdict(
            lambda: {"duration_ms": 0.0, "count": 0, "errors": 0}
        )
        error_count = 0
        services: set = set()

        for span in spans:
            services.add(span.service)
            key = f"{span.service}:{span.name}"
            breakdown_data[key]["duration_ms"] += span.duration_ms
            breakdown_data[key]["count"] += 1
            if span.status == SpanStatus.ERROR:
                breakdown_data[key]["errors"] += 1
                error_count += 1

        total_duration = root_span.duration_ms
        breakdown: List[SpanBreakdown] = []

        for key, data in breakdown_data.items():
            service, operation = key.split(":", 1)
            percentage = (data["duration_ms"] / total_duration * 100) if total_duration > 0 else 0
            status = SpanStatus.ERROR if data["errors"] > 0 else SpanStatus.OK

            error_message: Optional[str] = None
            if status == SpanStatus.ERROR:
                for span in spans:
                    if (
                        span.service == service
                        and span.name == operation
                        and span.status == SpanStatus.ERROR
                    ):
                        for event in span.events:
                            if event.name == "exception":
                                error_message = event.attributes.get("exception.message", "Unknown error")
                                break
                        if not error_message:
                            error_message = span.attributes.get("error.message", "Unknown error")
                        break

            breakdown.append(
                SpanBreakdown(
                    service=service,
                    operation=operation,
                    duration_ms=round(data["duration_ms"], 2),
                    percentage=round(percentage, 1),
                    status=status,
                    error_message=error_message,
                )
            )

        breakdown.sort(key=lambda x: x.duration_ms, reverse=True)

        return TraceSummary(
            total_spans=len(spans),
            duration_ms=round(total_duration, 2),
            error_count=error_count,
            services=sorted(list(services)),
            breakdown=breakdown,
        )

    async def get_trace(self, trace_id: str) -> Optional[TraceResponse]:
        if not self._client:
            raise RuntimeError("JaegerClient must be used as async context manager")

        url = f"{self.base_url}/api/traces/{trace_id}"

        try:
            logger.info(f"Fetching trace: {trace_id}")
            response = await self._client.get(url)

            if response.status_code == 404:
                logger.warning(f"Trace not found: {trace_id}")
                return None

            response.raise_for_status()
            data = response.json()

            traces = data.get("data", [])
            if not traces:
                logger.warning(f"No trace data returned for: {trace_id}")
                return None

            trace_data = traces[0]
            processes = trace_data.get("processes", {})
            raw_spans = trace_data.get("spans", [])

            if not raw_spans:
                logger.warning(f"Trace has no spans: {trace_id}")
                return None

            spans: List[TraceSpan] = []
            root_span: Optional[TraceSpan] = None

            for raw_span in raw_spans:
                span = self._parse_trace_span(raw_span, processes)
                spans.append(span)
                if not span.parent_span_id:
                    root_span = span

            if not root_span:
                root_span = spans[0]
                logger.warning(f"No root span found for trace {trace_id}, using first span")

            summary = self._summarize_trace(spans, root_span)

            logger.info(
                f"Parsed trace {trace_id}: {summary.total_spans} spans, "
                f"{summary.duration_ms}ms, {summary.error_count} errors"
            )

            return TraceResponse(
                trace_id=trace_id,
                root_span=root_span,
                summary=summary,
                spans=spans,
            )

        except httpx.HTTPError as e:
            logger.error(f"Failed to fetch trace {trace_id}: {e}")
            raise RuntimeError(f"Failed to fetch trace: {e}") from e

    async def health_check(self) -> bool:
        if not self._client:
            raise RuntimeError("JaegerClient must be used as async context manager")

        try:
            response = await self._client.get(f"{self.base_url}/api/services")
            return response.status_code == 200
        except Exception as e:
            logger.error(f"Jaeger health check failed: {e}")
            return False
