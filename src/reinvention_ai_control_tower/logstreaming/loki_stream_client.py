"""
Loki tail API client for real-time log streaming via WebSocket
"""

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Optional, AsyncGenerator
from urllib.parse import urlencode
import websockets
from websockets.asyncio.client import connect

from reinvention_ai_control_tower.logstreaming.models import StreamFilters, StreamLogEvent

logger = logging.getLogger(__name__)


def _escape_lql_value(value: str) -> str:
    """
    Escape a user-supplied value before interpolating it into a LogQL
    double-quoted string. Order matters: backslash first, then quote.

    Without this, a value containing a double quote could break the query
    (Loki 400) or alter the label selector — a LogQL injection that could
    widen the stream beyond the intended namespace/service scope.
    """
    return value.replace("\\", "\\\\").replace('"', '\\"')


class LokiStreamClient:
    """Client for streaming logs from Loki tail API via WebSocket"""
    
    def __init__(self, loki_url: str):
        """
        Initialize Loki streaming client
        
        Args:
            loki_url: Base URL of Loki (e.g., http://loki:3100)
        """
        self.loki_url = loki_url.rstrip('/')
        # Convert http:// to ws:// for WebSocket
        if self.loki_url.startswith("http://"):
            self.ws_url = self.loki_url.replace("http://", "ws://")
        elif self.loki_url.startswith("https://"):
            self.ws_url = self.loki_url.replace("https://", "wss://")
        else:
            self.ws_url = self.loki_url
    
    def build_stream_query(self, filters: StreamFilters) -> str:
        """
        Build LogQL query for streaming
        
        Args:
            filters: Stream filters
        
        Returns:
            LogQL query string
        """
        # Build label matchers
        label_matchers = []
        
        if filters.service:
            # Specific service
            label_matchers.append(f'service_name="{_escape_lql_value(filters.service)}"')
        else:
            # All services (regex match any non-empty value)
            label_matchers.append('service_name=~".+"')

        # Build selector
        selector = "{" + ", ".join(label_matchers) + "}"

        # No "| json": deployed bodies are plain text; level/namespace come from
        # labels / structured metadata, not from parsing the line.
        pipeline = [selector]

        # Namespace: OTLP logs carry "service_namespace", Promtail logs carry
        # "namespace". Match either.
        if filters.namespace:
            ns = _escape_lql_value(filters.namespace)
            pipeline.append(f'| service_namespace="{ns}" or namespace="{ns}"')

        # Level filter: OTLP logs use "severity_text" (UPPERCASE structured
        # metadata); Promtail logs use "level" (lowercase label). Match either,
        # case-insensitively, treating WARN == WARNING.
        if filters.level:
            alts = set()
            for raw in filters.level.split(","):
                lv = raw.strip().upper()
                if not lv:
                    continue
                if lv in ("WARN", "WARNING"):
                    alts.update(["WARN", "WARNING"])
                else:
                    alts.add(lv)
            if alts:
                levels_regex = "|".join(sorted(alts))
                # severity_text (OTLP) | level (Promtail JSON) | detected_level
                # (Loki auto-detection, used for plain-text lines).
                pipeline.append(
                    f'| severity_text=~"(?i)({levels_regex})" '
                    f'or level=~"(?i)({levels_regex})" '
                    f'or detected_level=~"(?i)({levels_regex})"'
                )

        # Text search
        if filters.search:
            escaped_search = _escape_lql_value(filters.search)
            pipeline.append(f'|~ "(?i){escaped_search}"')
        
        query = " ".join(pipeline)
        logger.info(f"Built streaming query: {query}")
        
        return query
    
    async def stream_logs(
        self, 
        filters: StreamFilters
    ) -> AsyncGenerator[StreamLogEvent, None]:
        """
        Stream logs from Loki tail API via WebSocket
        
        Args:
            filters: Stream filters
        
        Yields:
            StreamLogEvent objects
        """
        query = self.build_stream_query(filters)

        # Reconnect with exponential backoff. Loki periodically closes tail
        # WebSocket connections (and they drop on transient network errors);
        # without this loop the "live" stream would silently stop for good.
        backoff = 1.0
        max_backoff = 30.0

        while True:
            # Rebuild params each attempt so `start` is "now" on every
            # (re)connect — avoids replaying the gap as a flood of old logs.
            params = {
                "query": query,
                "delay_for": filters.delay_for,
                "limit": filters.limit,
                "start": int(datetime.now(timezone.utc).timestamp() * 1_000_000_000)
            }

            ws_url = f"{self.ws_url}/loki/api/v1/tail?{urlencode(params)}"
            logger.info(f"Connecting to Loki tail WebSocket: {ws_url}")

            try:
                # max_size=None: a single tail frame can exceed the 1 MB
                # default when limit is large / log lines are verbose, which
                # would otherwise kill the connection.
                async with connect(ws_url, max_size=None) as websocket:
                    logger.info("WebSocket connected to Loki tail API")
                    backoff = 1.0  # reset after a successful connect

                    # Receive messages from WebSocket
                    async for message in websocket:
                        try:
                            # Parse Loki stream event (JSON)
                            event = json.loads(message)

                            # Surface rate-limit drops so clients aren't left
                            # silently missing data.
                            dropped = event.get("dropped_entries")
                            if dropped:
                                logger.warning(
                                    f"Loki dropped {len(dropped)} tail entries (rate limited)"
                                )

                            # Extract log entries from streams
                            for stream in event.get("streams", []):
                                stream_labels = stream.get("stream", {})

                                for values in stream.get("values", []):
                                    if len(values) < 2:
                                        continue

                                    timestamp_ns, log_line = values[0], values[1]

                                    # Parse log entry
                                    log_event = self._parse_stream_entry(
                                        stream_labels,
                                        timestamp_ns,
                                        log_line
                                    )

                                    yield log_event

                        except json.JSONDecodeError as e:
                            logger.warning(f"Failed to parse WebSocket message: {e}")
                            continue
                        except Exception as e:
                            logger.error(f"Error processing stream entry: {e}")
                            continue

                # Clean close by Loki — reconnect after a short pause so we
                # don't hot-loop if Loki keeps closing immediately.
                logger.info("Loki tail connection closed; reconnecting")
                await asyncio.sleep(1.0)

            except asyncio.CancelledError:
                # Client disconnected / generator closed — stop cleanly.
                logger.info("Log stream cancelled by client")
                raise
            except websockets.exceptions.WebSocketException as e:
                logger.warning(f"WebSocket error, reconnecting in {backoff:.0f}s: {e}")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)
            except Exception as e:
                logger.error(f"Stream error, reconnecting in {backoff:.0f}s: {e}")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)
    
    def _parse_stream_entry(
        self,
        stream_labels: dict,
        timestamp_ns: str,
        log_line: str
    ) -> StreamLogEvent:
        """
        Parse a single log entry from Loki stream
        
        Args:
            stream_labels: Stream labels from Loki
            timestamp_ns: Timestamp in nanoseconds
            log_line: Raw log line
        
        Returns:
            StreamLogEvent
        """
        # Convert nanoseconds to ISO timestamp
        timestamp_seconds = int(timestamp_ns) / 1_000_000_000
        timestamp = datetime.fromtimestamp(timestamp_seconds, tz=timezone.utc).isoformat()
        
        # Extract fields from labels. OTLP and Promtail use different names:
        #   level     → severity_text (OTLP, UPPER) | level (Promtail, lower)
        #   namespace → service_namespace (OTLP)    | namespace (Promtail)
        # trace_id/span_id are only present on OTLP logs (None for Promtail).
        level = (
            stream_labels.get("severity_text")
            or stream_labels.get("level")
            or stream_labels.get("detected_level")
            or "INFO"
        ).upper()
        service = stream_labels.get("service_name") or stream_labels.get("otelServiceName") or "unknown"
        namespace = stream_labels.get("service_namespace") or stream_labels.get("namespace") or "unknown"
        trace_id = stream_labels.get("otelTraceID") or stream_labels.get("trace_id")
        span_id = stream_labels.get("otelSpanID") or stream_labels.get("span_id")
        # OTLP logs enriched by the collector's k8sattributes processor carry
        # k8s_pod_name / k8s_container_name; Promtail logs use the short pod /
        # container labels.
        pod = stream_labels.get("pod") or stream_labels.get("k8s_pod_name")
        container = stream_labels.get("container") or stream_labels.get("k8s_container_name")
        
        # Try to parse log line as JSON to extract message
        message = log_line
        try:
            log_data = json.loads(log_line)
            message = log_data.get("body", log_data.get("message", log_line))
        except (json.JSONDecodeError, ValueError):
            # Not JSON, use raw line
            pass
        
        return StreamLogEvent(
            timestamp=timestamp,
            level=level,
            service=service,
            namespace=namespace,
            message=message,
            trace_id=trace_id,
            span_id=span_id,
            pod=pod,
            container=container
        )
