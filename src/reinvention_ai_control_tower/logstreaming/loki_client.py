"""
Loki client for querying logs
"""

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Tuple
from urllib.parse import urlencode

import httpx

from reinvention_ai_control_tower.logstreaming.models import (
    LogEntry,
    LogFilters,
    LogLevel,
    TimeRange,
)

logger = logging.getLogger(__name__)


class LokiClient:
    """Client for querying Loki"""

    def __init__(self, base_url: str, timeout: int = 30):
        """
        Initialize Loki client

        Args:
            base_url: Loki base URL (e.g., http://loki:3100)
            timeout: Request timeout in seconds
        """
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None

    async def __aenter__(self):
        """Async context manager entry"""
        self._client = httpx.AsyncClient(timeout=self.timeout)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit"""
        if self._client:
            await self._client.aclose()

    def _build_logql_query(
        self,
        filters: LogFilters,
        time_range: TimeRange,
        cursor: Optional[str] = None,
    ) -> str:
        """
        Build LogQL query from filters

        Strategy:
        1. Use label matchers for indexed fields (fast)
        2. Apply line filters for text search
        3. Parse JSON for structured fields
        4. Use cursor for time-based pagination

        Args:
            filters: Log filters
            time_range: Time range for query
            cursor: Pagination cursor (nanosecond timestamp)

        Returns:
            LogQL query string
        """
        # Start with label matchers (most efficient)
        label_matchers = []

        # Always filter by service_name to avoid empty label matcher
        if filters.service:
            label_matchers.append(f'service_name="{filters.service}"')
        else:
            # Default to all services (deployed env has many: canvas-backend, …).
            # service_name=~".+" matches any non-empty value.
            label_matchers.append('service_name=~".+"')

        if filters.pod:
            label_matchers.append(f'pod="{filters.pod}"')

        # Construct base selector
        selector = "{" + ", ".join(label_matchers) + "}"

        # Build pipeline
        pipeline_parts = [selector]

        # NOTE: no "| json" — deployed logs have plain-text bodies. The fields we
        # filter/parse on are Loki labels / structured metadata, queryable
        # directly without JSON parsing.

        # Namespace filter: OTLP logs carry "service_namespace", Promtail logs
        # carry "namespace". Match either.
        if filters.namespace:
            ns = filters.namespace
            pipeline_parts.append(f'| service_namespace="{ns}" or namespace="{ns}"')

        # Level filter: OTLP logs use "severity_text" (UPPERCASE structured
        # metadata); Promtail logs use "level" (lowercase label). Match either,
        # case-insensitively, and treat WARN == WARNING.
        if filters.level:
            alts = set()
            for lv in filters.level:
                alts.add(lv.value)
                if lv == LogLevel.WARNING:
                    alts.add("WARN")
            level_regex = "|".join(sorted(alts))
            # severity_text (OTLP) | level (Promtail JSON) | detected_level
            # (Loki auto-detection, used for plain-text lines).
            pipeline_parts.append(
                f'| severity_text=~"(?i)({level_regex})" '
                f'or level=~"(?i)({level_regex})" '
                f'or detected_level=~"(?i)({level_regex})"'
            )

        # Add text search if provided (search in log message)
        if filters.search_text:
            # Use case-insensitive regex search
            escaped_text = filters.search_text.replace('"', '\\"')
            pipeline_parts.append(f'|~ "(?i){escaped_text}"')

        # Combine into final query
        query = " ".join(pipeline_parts)

        return query

    def _parse_log_entry(self, stream: dict, values: List) -> LogEntry:
        """
        Parse Loki stream entry into LogEntry model

        Args:
            stream: Stream labels
            values: Array of [timestamp_ns, log_line]

        Returns:
            LogEntry instance
        """
        timestamp_ns, log_line = values

        # Parse timestamp (nanoseconds to datetime)
        timestamp_seconds = int(timestamp_ns) / 1_000_000_000
        timestamp = datetime.fromtimestamp(timestamp_seconds, tz=timezone.utc)

        # Extract level: OTLP "severity_text" (UPPER) | Promtail "level" |
        # Loki-detected "detected_level" (plain-text lines). Normalize case and
        # treat WARN as WARNING.
        level_str = (
            stream.get("severity_text")
            or stream.get("level")
            or stream.get("detected_level")
            or "INFO"
        ).upper()
        if level_str == "WARN":
            level_str = "WARNING"
        try:
            level = LogLevel(level_str)
        except ValueError:
            level = LogLevel.INFO

        # Try to parse log_line as JSON to extract message
        message = log_line
        try:
            import json
            log_data = json.loads(log_line)
            message = log_data.get("body", log_line)
        except (json.JSONDecodeError, ValueError):
            # If not JSON, use the whole line
            pass

        # Build LogEntry
        return LogEntry(
            timestamp=timestamp,
            level=level,
            message=message,
            service=stream.get("service_name", stream.get("otelServiceName", "unknown")),
            namespace=stream.get("service_namespace") or stream.get("namespace") or "unknown",
            pod=stream.get("pod") or stream.get("k8s_pod_name") or "unknown",
            container=stream.get("container") or stream.get("k8s_container_name"),
            node=stream.get("node") or stream.get("k8s_node_name"),
            trace_id=stream.get("trace_id", stream.get("otelTraceID")),
            span_id=stream.get("span_id", stream.get("otelSpanID")),
            labels=stream,  # Keep all labels
        )

    async def search_logs(
        self,
        filters: LogFilters,
        time_range: TimeRange,
        limit: int = 50,
        cursor: Optional[str] = None,
    ) -> Tuple[List[LogEntry], Optional[str], bool]:
        """
        Search logs with filters and pagination

        Args:
            filters: Log filters
            time_range: Time range for query
            limit: Maximum number of logs to return
            cursor: Pagination cursor (nanosecond timestamp)

        Returns:
            Tuple of (logs, next_cursor, has_more)
        """
        if not self._client:
            raise RuntimeError("LokiClient must be used as async context manager")

        # Build query
        query = self._build_logql_query(filters, time_range, cursor)

        # Determine time bounds
        # If cursor provided, start from cursor; otherwise start from end
        if cursor:
            # Cursor is nanosecond timestamp
            end_ns = int(cursor)
            end_time = datetime.fromtimestamp(end_ns / 1_000_000_000)
        else:
            end_time = time_range.end

        start_time = max(time_range.start, end_time - timedelta(hours=1))

        # Build query parameters
        params = {
            "query": query,
            "start": int(start_time.timestamp() * 1_000_000_000),  # nanoseconds
            "end": int(end_time.timestamp() * 1_000_000_000),  # nanoseconds
            "limit": limit + 1,  # Fetch one extra to determine has_more
            "direction": "backward",  # Newest first
        }

        logger.info(f"Querying Loki: {query}")
        logger.debug(f"Time range: {start_time} to {end_time}")

        # Query Loki
        url = f"{self.base_url}/loki/api/v1/query_range"

        try:
            response = await self._client.get(url, params=params)
            response.raise_for_status()
            data = response.json()

            if data["status"] != "success":
                raise RuntimeError(f"Loki query failed: {data}")

            result = data["data"]["result"]

            # Parse log entries
            logs: List[LogEntry] = []
            for stream in result:
                stream_labels = stream["stream"]
                for values in stream["values"]:
                    logs.append(self._parse_log_entry(stream_labels, values))

            # Sort by timestamp (newest first)
            logs.sort(key=lambda x: x.timestamp, reverse=True)

            # Determine pagination
            has_more = len(logs) > limit
            if has_more:
                logs = logs[:limit]  # Trim to requested limit

            # Next cursor is the timestamp of the last log
            next_cursor = None
            if logs and has_more:
                last_timestamp = logs[-1].timestamp
                next_cursor = str(int(last_timestamp.timestamp() * 1_000_000_000))

            logger.info(f"Found {len(logs)} logs, has_more={has_more}")

            return logs, next_cursor, has_more

        except httpx.HTTPError as e:
            logger.error(f"Failed to query Loki: {e}")
            raise RuntimeError(f"Failed to query Loki: {e}") from e

    async def get_context_logs(
        self,
        timestamp: datetime,
        service: str,
        pod: Optional[str] = None,
        window_minutes: int = 5,
        limit: int = 100,
    ) -> Tuple[List[LogEntry], List[LogEntry]]:
        """
        Get logs before and after a specific timestamp from the same service/pod

        Args:
            timestamp: Target timestamp
            service: Service name
            pod: Pod name (if provided, more precise)
            window_minutes: Time window before/after target
            limit: Max logs to fetch per direction

        Returns:
            Tuple of (logs_before, logs_after)
        """
        if not self._client:
            raise RuntimeError("LokiClient must be used as async context manager")

        # Build label selector
        label_matchers = [f'service_name="{service}"']
        if pod:
            label_matchers.append(f'pod="{pod}"')

        selector = "{" + ", ".join(label_matchers) + "}"
        # No "| json" — bodies are plain text; fields come from structured metadata.
        query = selector

        # Calculate time windows
        window_delta = timedelta(minutes=window_minutes)
        before_start = timestamp - window_delta
        before_end = timestamp
        after_start = timestamp
        after_end = timestamp + window_delta

        # Query logs before target (in parallel)
        async def query_before():
            params = {
                "query": query,
                "start": int(before_start.timestamp() * 1_000_000_000),
                "end": int(before_end.timestamp() * 1_000_000_000),
                "limit": limit,
                "direction": "backward",  # Most recent before target
            }
            response = await self._client.get(
                f"{self.base_url}/loki/api/v1/query_range", params=params
            )
            response.raise_for_status()
            return response.json()

        # Query logs after target
        async def query_after():
            params = {
                "query": query,
                "start": int(after_start.timestamp() * 1_000_000_000),
                "end": int(after_end.timestamp() * 1_000_000_000),
                "limit": limit,
                "direction": "forward",  # Earliest after target
            }
            response = await self._client.get(
                f"{self.base_url}/loki/api/v1/query_range", params=params
            )
            response.raise_for_status()
            return response.json()

        try:
            # Execute queries in parallel
            before_data, after_data = await asyncio.gather(
                query_before(), query_after()
            )

            # Parse results
            logs_before: List[LogEntry] = []
            for stream in before_data["data"]["result"]:
                for values in stream["values"]:
                    logs_before.append(
                        self._parse_log_entry(stream["stream"], values)
                    )

            logs_after: List[LogEntry] = []
            for stream in after_data["data"]["result"]:
                for values in stream["values"]:
                    logs_after.append(
                        self._parse_log_entry(stream["stream"], values)
                    )

            # Sort: before (oldest to newest), after (oldest to newest)
            logs_before.sort(key=lambda x: x.timestamp)
            logs_after.sort(key=lambda x: x.timestamp)

            logger.info(
                f"Context logs: {len(logs_before)} before, {len(logs_after)} after"
            )

            return logs_before, logs_after

        except httpx.HTTPError as e:
            logger.error(f"Failed to get context logs: {e}")
            raise RuntimeError(f"Failed to get context logs: {e}") from e

    async def get_log_entry_by_trace(
        self,
        trace_id: Optional[str],
        timestamp: datetime,
        service: Optional[str] = None,
        pod: Optional[str] = None,
        window_seconds: int = 60,
    ) -> Optional[Tuple[dict, str]]:
        """
        Fetch the raw labels and log line for a specific log entry.

        - With a trace_id (OTLP logs): exact match via the trace_id
          structured-metadata filter on a base selector.
        - Without a trace_id (Promtail / non-traced logs): match by
          service_name (+ pod) within a tight window around the timestamp.

        Returns:
            (labels_dict, log_line) or None if not found
        """
        if not self._client:
            raise RuntimeError("LokiClient must be used as async context manager")

        from datetime import timedelta

        async def _query(logql: str, width_seconds: int) -> Optional[Tuple[dict, str]]:
            window = timedelta(seconds=width_seconds)
            params = {
                "query": logql,
                "start": int((timestamp - window).timestamp() * 1_000_000_000),
                "end": int((timestamp + window).timestamp() * 1_000_000_000),
                "limit": 1,
                "direction": "backward",
            }
            try:
                response = await self._client.get(
                    f"{self.base_url}/loki/api/v1/query_range", params=params
                )
                response.raise_for_status()
                data = response.json()
                results = data.get("data", {}).get("result", [])
                if not results:
                    return None
                stream = results[0]
                labels = stream.get("stream", {})
                values = stream.get("values", [])
                if not values:
                    return None
                return labels, values[0][1]
            except httpx.HTTPError as e:
                logger.warning(f"Loki query failed ({logql!r}): {e}")
                return None

        # Primary (OTLP): exact match by trace_id structured metadata. trace_id is
        # NOT an indexed label, so it must be a pipeline filter on a base selector.
        if trace_id:
            result = await _query(
                f'{{service_namespace=~".+"}} | trace_id="{trace_id}"', window_seconds
            )
            if result:
                return result

        # Without a trace_id (Promtail logs) — or as a fallback — locate the log
        # by service_name (+ pod) around the timestamp. Try a tight window first
        # to pin the clicked line, then widen.
        if service:
            matchers = [f'service_name="{service}"']
            if pod and pod != "unknown":
                matchers.append(f'pod="{pod}"')
            selector = "{" + ", ".join(matchers) + "}"
            logger.info(f"Looking up log by {selector} around {timestamp.isoformat()}")
            result = await _query(selector, 2) or await _query(selector, window_seconds)
            if result:
                return result

        logger.warning(
            f"No log entry found for trace_id={trace_id}, service={service}, pod={pod}"
        )
        return None

    async def health_check(self) -> bool:
        """
        Check if Loki is healthy

        Returns:
            True if healthy, False otherwise
        """
        if not self._client:
            raise RuntimeError("LokiClient must be used as async context manager")

        try:
            response = await self._client.get(f"{self.base_url}/ready")
            return response.status_code == 200
        except Exception as e:
            logger.error(f"Loki health check failed: {e}")
            return False
