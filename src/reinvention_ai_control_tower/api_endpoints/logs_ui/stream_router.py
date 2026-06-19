"""
FastAPI router for log streaming endpoints
"""

import asyncio
import json
import logging
from typing import Optional
from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse

from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.logstreaming.models import StreamFilters
from reinvention_ai_control_tower.logstreaming.loki_stream_client import LokiStreamClient

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/logs")


@router.get("/stream")
async def stream_logs(
    level: Optional[str] = Query(
        default="ERROR,WARN,INFO",
        description="Comma-separated log levels (ERROR,WARN,INFO,DEBUG)"
    ),
    service: Optional[str] = Query(
        default=None,
        description="Specific service name, omit for all services"
    ),
    namespace: Optional[str] = Query(
        default=None,
        description="Kubernetes namespace filter"
    ),
    search: Optional[str] = Query(
        default=None,
        description="Text search in log messages"
    ),
    delay_for: int = Query(
        default=0,
        ge=0,
        le=5,
        description="Seconds to delay before starting stream (Loki tail allows 0-5)"
    ),
    limit: int = Query(
        default=100,
        ge=1,
        le=1000,
        description="Max logs per batch"
    )
):
    """
    Server-Sent Events (SSE) endpoint for real-time log streaming
    
    Returns a text/event-stream that continuously sends log events as they arrive.
    
    Example:
        curl -N http://localhost:8005/api/v1/logs/stream?level=ERROR,WARN&service=payment-svc
    
    Response format:
        data: {"timestamp":"2026-05-27T14:59:00Z","level":"ERROR","service":"payment-svc",...}
        
        data: {"timestamp":"2026-05-27T14:58:30Z","level":"WARN","service":"inventory",...}
    """
    # Build filters
    filters = StreamFilters(
        level=level,
        service=service,
        namespace=namespace,
        search=search,
        delay_for=delay_for,
        limit=limit
    )
    
    logger.info(f"Starting log stream with filters: {filters.model_dump()}")

    # Send a heartbeat comment if no log arrives within this window so that
    # proxies/load balancers don't close the idle connection.
    KEEPALIVE_SECONDS = 15.0
    _SENTINEL = object()

    async def event_generator():
        """Generate SSE events from Loki stream, with idle keepalives."""
        loki_client = LokiStreamClient(settings.LOKI_URL)
        queue: asyncio.Queue = asyncio.Queue(maxsize=1000)

        async def _pump():
            # Drain the Loki stream into a queue on a background task. This
            # decouples the keepalive timeout below from the live connection:
            # an idle timeout cancels only queue.get(), never the WebSocket.
            try:
                async for log_event in loki_client.stream_logs(filters):
                    await queue.put(log_event)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                await queue.put(e)
            finally:
                await queue.put(_SENTINEL)

        pump_task = asyncio.create_task(_pump())

        try:
            while True:
                try:
                    item = await asyncio.wait_for(queue.get(), timeout=KEEPALIVE_SECONDS)
                except asyncio.TimeoutError:
                    # SSE comment line — keeps the connection warm, ignored by clients.
                    yield ": keepalive\n\n"
                    continue

                if item is _SENTINEL:
                    break

                if isinstance(item, Exception):
                    logger.error(f"Stream error: {item}")
                    error_event = {"error": str(item), "type": "stream_error"}
                    yield f"data: {json.dumps(error_event)}\n\n"
                    break

                # Format as SSE event -> "data: <json>\n\n"
                yield f"data: {item.model_dump_json()}\n\n"
        finally:
            # Client disconnected or stream ended — tear down the pump.
            pump_task.cancel()
            try:
                await pump_task
            except asyncio.CancelledError:
                pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"  # Disable nginx buffering
        }
    )


@router.get("/stream/health")
async def stream_health():
    """
    Health check for streaming endpoint
    """
    return {
        "status": "healthy",
        "endpoint": "/api/v1/logs/stream",
        "loki_url": settings.LOKI_URL
    }
