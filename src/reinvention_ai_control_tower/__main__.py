"""Control Tower Service Entry Point."""

import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import uvicorn
from fastapi import Body, FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from prometheus_client import make_asgi_app

from reinvention_ai_control_tower import __version__
from reinvention_ai_control_tower.api_endpoints import (
    admin,
    events,
    evidence,
    telemetry,
)
from reinvention_ai_control_tower.api_endpoints.health.health import (
    router as health_router,
)
from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.core.metrics import MetricsCollector
from reinvention_ai_control_tower.services.evidence.export_worker import (
    export_worker,
)
from reinvention_ai_control_tower.services.evidence.export_event_bridge import (
    export_event_bridge,
)

# Ingestion components
from reinvention_ai_control_tower.ingestion.consumer import EventConsumer
from reinvention_ai_control_tower.ingestion.event_validator import (
    EventValidator,
)
from reinvention_ai_control_tower.ingestion.normalizers.event_normalizer import (
    EventNormalizer,
)
from reinvention_ai_control_tower.ingestion.storage.raw_archive import (
    RawArchive,
)

# Initialize logging
logging.basicConfig(
    level=logging.DEBUG,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

# Initialize Ingestion Components
event_validator = EventValidator()
event_normalizer = EventNormalizer()
raw_archive = RawArchive()
metrics_collector = MetricsCollector(namespace="reinvention_ai")

consumer = EventConsumer(
    topics=settings.KAFKA_TOPICS.split(","),
    validator=event_validator,
    normalizer=event_normalizer,
    raw_archive=raw_archive,
    metrics_collector=metrics_collector,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifecycle events for the application"""
    # 1. Initialize Database (Self-healing)
    from reinvention_ai_control_tower.db_operations.database import (
        close_db,
        init_db,
    )

    logger.info("Initializing database.")
    await init_db()

    # 2. Initialize S3 Storage (Self-healing)
    from reinvention_ai_control_tower.storage.s3_client import S3Client

    logger.info("Initializing storage buckets.")
    s3_client = S3Client()
    await s3_client.ensure_buckets_exist(
        [settings.S3_BUCKET, settings.EVIDENCE_STORAGE_BUCKET]
    )

    # 3. Start Ingestion Consumer in background (unless disabled)
    import os

    consumer_task = None
    if os.getenv("DISABLE_CONSUMER", "false").lower() == "true":
        logger.info("Consumer disabled via environment variable.")
    else:
        logger.info("Starting Control Tower telemetry consumer.")
        consumer_task = asyncio.create_task(consumer.start())

    # 4. Start Evidence Export worker (Kafka queue consumer)
    logger.info("Starting evidence export worker.")
    await export_worker.start()

    # 5. Start Export Event Bridge (Kafka → Redis Pub/Sub → SSE)
    logger.info(
        "Starting evidence export event bridge (Kafka → Redis → SSE)."
    )
    await export_event_bridge.start()

    yield

    # Shutdown
    logger.info("Shutting down Control Tower.")

    # Stop consumer
    await consumer.stop()
    await export_worker.stop()
    await export_event_bridge.stop()
    await close_db()
    if consumer_task:
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass


app = FastAPI(
    title="Reinvention.AI Control Tower",
    description="Centralized monitoring, management, and governance",
    version=__version__,
    lifespan=lifespan,
)

app.include_router(
    telemetry.router, prefix="/v1/telemetry", tags=["Telemetry"]
)
app.include_router(health_router, prefix="/v1/telemetry", tags=["Health"])
app.include_router(admin.router, prefix="/v1", tags=["Admin"])
app.include_router(
    evidence.router, prefix="/v1/evidence", tags=["Evidence"]
)
app.include_router(events.router, prefix="/v1/events", tags=["Events"])

# Mount Prometheus metrics. Disable prometheus_client's built-in gzip so
# GZipMiddleware below is the sole compressor — otherwise responses past
# the GZipMiddleware threshold get double-encoded, producing two
# Content-Encoding: gzip headers and a payload Prometheus can't parse.
metrics_app = make_asgi_app(disable_compression=True)
app.mount("/metrics", metrics_app)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.add_middleware(GZipMiddleware, minimum_size=1024)


@app.get("/")
async def root() -> dict:
    """Root endpoint."""
    return {
        "service": "control-tower",
        "version": __version__,
        "status": "running",
        "consumer_running": consumer.running,
    }


@app.get("/health")
async def health() -> dict:
    """Health check endpoint."""
    return {
        "status": "healthy",
        "service": "control-tower",
    }

@app.get("/health/consumer")
async def health_consumer() -> dict:
    """Health check endpoint."""
    return {
        "status": "healthy" if consumer.running else "unhealthy",
        "consumer_status": consumer.running,
    }


@app.post("/test-otel-log")
async def test_otel_log(payload: dict = Body(default={})) -> dict:
    """
    PoC: emit a log mirroring the EventValidator envelope so the OTel logs
    pipeline (auto-instr → collector → Kafka 'otel-logs') ends in the
    otel-logs-consumer. trace_id is left empty here — auto-instrumentation
    stamps it from the active span and _unwrap_otel_logs merges it back
    into the event before validation.
    """
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": payload.get("event_type", "controltower.test.fired"),
        "event_category": payload.get("event_category", "controltower"),
        "event_time": datetime.now(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z"),
        "schema_version": "1.0.0",
        "tenant_id": payload.get("tenant_id", "demo-tenant"),
        "region": payload.get("region", "us-east-1"),
        "trace_id": "",
        "run_id": str(uuid.uuid4()),
        "user_id": payload.get("user_id", "demo-user"),
        **payload,
    }
    logger.info(json.dumps(event))
    return {"status": "logged", "event_id": event["event_id"]}


if __name__ == "__main__":
    uvicorn.run(
        "reinvention_ai_control_tower.__main__:app",
        host="0.0.0.0",
        port=8005,
    )
