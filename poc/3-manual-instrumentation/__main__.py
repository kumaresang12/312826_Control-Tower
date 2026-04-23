"""Control Tower Service Entry Point."""

import asyncio
import logging
import time
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from opentelemetry import metrics, trace
from opentelemetry.trace import StatusCode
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

_tracer = trace.get_tracer("control-tower.api")
_meter = metrics.get_meter("control-tower.api")
_obs_test_counter = _meter.create_counter(
    "observability.test.calls",
    description="Number of times the observability test endpoint was called",
)
_obs_test_duration = _meter.create_histogram(
    "observability.test.duration",
    description="Duration of the observability test endpoint in milliseconds",
    unit="ms",
)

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
    logger.info("Starting evidence export event bridge (Kafka → Redis → SSE).")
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
app.include_router(
    health_router, prefix="/v1/telemetry", tags=["Health"]
)
app.include_router(admin.router, prefix="/v1", tags=["Admin"])
app.include_router(
    evidence.router, prefix="/v1/evidence", tags=["Evidence"]
)
app.include_router(events.router, prefix="/v1/events", tags=["Events"])

# Mount Prometheus metrics
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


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
        "consumer_running": consumer.running,
    }


@app.get("/observability/test")
async def observability_test(
    simulate_error: bool = False,
    tenant_id: str = "test-tenant",
) -> dict:
    """
    POC 3 — Manual instrumentation test endpoint.

    Emits logs, child spans, and metrics all linked to one trace.
    ?simulate_error=true  — records exception on span
    ?tenant_id=acme       — sets tenant.id on all spans (searchable in Dynatrace)
    """
    start = time.time()
    span = trace.get_current_span()
    ctx = span.get_span_context()
    trace_id = format(ctx.trace_id, "032x") if ctx.is_valid else "no-trace"

    # Set tenant context on the root span — searchable in Dynatrace
    span.set_attribute("tenant.id", tenant_id)
    span.set_attribute("service.component", "api")

    logger.info("observability test started — trace_id=%s tenant_id=%s simulate_error=%s", trace_id, tenant_id, simulate_error)

    # Child span: simulate a config/health check step
    with _tracer.start_as_current_span("check.consumer.status") as child:
        child.set_attribute("tenant.id", tenant_id)
        child.set_attribute("consumer.running", consumer.running)
        child.set_attribute("consumer.events_processed", consumer.events_processed_count)
        logger.info(
            "consumer status checked — tenant_id=%s running=%s events=%s",
            tenant_id,
            consumer.running,
            consumer.events_processed_count,
        )

    # Child span: simulate a cache lookup step
    with _tracer.start_as_current_span("check.cache.ping") as child:
        child.set_attribute("tenant.id", tenant_id)
        child.set_attribute("cache.target", "redis")
        logger.info("cache ping simulated — tenant_id=%s target=redis", tenant_id)

    # Child span: simulate an error path if requested
    if simulate_error:
        with _tracer.start_as_current_span("simulate.error") as child:
            child.set_attribute("tenant.id", tenant_id)
            try:
                raise ValueError(f"simulated error for tenant={tenant_id}")
            except ValueError as e:
                child.record_exception(e)
                child.set_status(StatusCode.ERROR, str(e))
                logger.error("simulated error recorded — tenant_id=%s error=%s", tenant_id, e)

    duration_ms = (time.time() - start) * 1000
    status = "error" if simulate_error else "success"

    _obs_test_counter.add(1, {"status": status, "tenant.id": tenant_id})
    _obs_test_duration.record(duration_ms, {"status": status, "tenant.id": tenant_id})

    logger.info("observability test complete — duration_ms=%.2f status=%s", duration_ms, status)

    return {
        "status": status,
        "trace_id": trace_id,
        "duration_ms": round(duration_ms, 2),
        "consumer_running": consumer.running,
        "hint": f"Search trace_id={trace_id} in Dynatrace Distributed Traces",
    }


if __name__ == "__main__":
    uvicorn.run(
        "reinvention_ai_control_tower.__main__:app",
        host="0.0.0.0",
        port=8005,
    )
