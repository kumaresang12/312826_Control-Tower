"""
Telemetry API endpoints
"""

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.data_models.telemetry import (
    ConnectorHealthResponse,
    MemoryHealthResponse,
    RunTimelineResponse,
    TelemetryQueryRequest,
    TelemetryQueryResponse,
    TelemetrySummaryResponse,
    ToolHealthResponse,
    TraceTimelineResponse,
)
from reinvention_ai_control_tower.db_operations.normalized_events_db import (
    NormalizedEventsDB,
)
from reinvention_ai_control_tower.ingestion.event_validator import EventValidator
from reinvention_ai_control_tower.ingestion.normalizers.event_normalizer import (
    EventNormalizer,
)
from reinvention_ai_control_tower.security.rbac.rbac_service import require_decision
from reinvention_ai_control_tower.services.auth_service import get_current_user, get_tenant_db
from reinvention_ai_control_tower.services.correlation.correlation_service import (
    CorrelationService,
)
from reinvention_ai_control_tower.services.telemetry.health_service import HealthService
from reinvention_ai_control_tower.services.telemetry.query_service import (
    TelemetryQueryService,
)

router = APIRouter()


@router.post("/events:ingest", status_code=status.HTTP_202_ACCEPTED)
async def ingest_events(
    request: dict,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/telemetry/events:ingest", "POST")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Ingest telemetry events (internal/testing endpoint).
    Production events flow via Kafka.
    """
    try:
        tenant_id = current_user.get("tenant_id")
        events = request.get("events", [])
        validator = EventValidator()
        normalizer = EventNormalizer()
        normalized_db_store = NormalizedEventsDB()

        accepted = 0
        rejected = 0
        errors = []

        for idx, raw_event in enumerate(events):
            try:
                validated_event = await validator.validate(raw_event)
                normalized_event = await normalizer.normalize(validated_event)
                await normalized_db_store.store_event(db, normalized_event)
                accepted += 1
            except Exception as e:
                rejected += 1
                errors.append({"index": idx, "error": str(e)})

        # flush so rows are visible within the transaction;
        # get_db() commits at end of request lifecycle
        await db.flush()

        return {
            "accepted": accepted,
            "rejected": rejected,
            "errors": errors,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        ) from e


@router.post(":query", response_model=TelemetryQueryResponse)
async def query_telemetry(
    request: TelemetryQueryRequest,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/telemetry:query", "POST")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Query normalized telemetry events with filters, aggregations,
    and pagination. Max time window: 30 days. Max results: 10,000 events.

    RPC-style endpoint: POST /v1/telemetry:query
    """
    query_service = TelemetryQueryService()
    try:
        result = await query_service.query_telemetry(
            request, current_user.get("tenant_id"), db
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        ) from e


@router.get("/runs/{run_id}/timeline", response_model=RunTimelineResponse)
async def get_run_timeline(
    run_id: str,
    include_raw_refs: bool = Query(False, description="Include references to raw events in S3"),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/telemetry/runs/*", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Get full timeline for a run with cross-product correlation.
    Returns all events across all products for a specific Hub run.
    """
    corr_service = CorrelationService()
    try:
        timeline = await corr_service.get_run_timeline(
            run_id=run_id,
            tenant_id=current_user.get("tenant_id"),
            include_raw_refs=include_raw_refs,
            session=db,
        )
        if not timeline:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Run {run_id} not found",
            )
        return timeline
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        ) from e


@router.get("/traces/{trace_id}/timeline", response_model=TraceTimelineResponse)
async def get_trace_timeline(
    trace_id: str,
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/telemetry/traces/*", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Get timeline for a trace (W3C TraceContext).
    Returns all events correlated by trace_id.
    """
    corr_service = CorrelationService()
    try:
        timeline = await corr_service.get_trace_timeline(
            trace_id=trace_id,
            tenant_id=current_user.get("tenant_id"),
            session=db,
        )
        if not timeline:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Trace {trace_id} not found",
            )
        return timeline
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        ) from e


@router.get("/connectors/{connector_id}/health", response_model=ConnectorHealthResponse)
async def get_connector_health(
    connector_id: str,
    window: str = Query("24h", enum=["1h", "6h", "24h", "7d"]),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/telemetry/connectors/*", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Get connector health metrics including success/failure rates,
    latency percentiles, and policy denial counts.
    """
    health_service = HealthService()
    try:
        health = await health_service.get_connector_health(
            connector_id=connector_id,
            tenant_id=current_user.get("tenant_id"),
            window=window,
            session=db,
        )
        if not health:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Connector {connector_id} not found",
            )
        return health
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        ) from e


@router.get("/tools/{tool_id}/health", response_model=ToolHealthResponse)
async def get_tool_health(
    tool_id: str,
    window: str = Query("24h", enum=["1h", "6h", "24h", "7d"]),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/telemetry/tools/*", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Get tool health metrics including invocation success/failure rates,
    latency percentiles, and artifact creation counts.
    """
    health_service = HealthService()
    try:
        health = await health_service.get_tool_health(
            tool_id=tool_id,
            tenant_id=current_user.get("tenant_id"),
            window=window,
            session=db,
        )
        if not health:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Tool {tool_id} not found",
            )
        return health
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        ) from e


@router.get("/memory/health", response_model=MemoryHealthResponse)
async def get_memory_health(
    window: str = Query("24h", enum=["1h", "6h", "24h", "7d"]),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/telemetry/memory/health", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Get Enterprise Memory service health metrics including search latency,
    cache hit rates, and model/index version distributions.
    """
    health_service = HealthService()
    try:
        health = await health_service.get_memory_health(
            tenant_id=current_user.get("tenant_id"),
            window=window,
            session=db,
        )
        return health
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        ) from e


@router.get("/summary", response_model=TelemetrySummaryResponse)
async def get_telemetry_summary(
    window: str = Query("24h", enum=["1h", "6h", "24h", "7d"]),
    current_user: dict = Depends(get_current_user),
    _: object = Depends(require_decision("/v1/telemetry/summary", "GET")),
    db: AsyncSession = Depends(get_tenant_db),
):
    """
    Get aggregated telemetry summary metrics across all products.
    Useful for dashboard overview widgets.
    """
    query_service = TelemetryQueryService()
    try:
        summary = await query_service.get_telemetry_summary(
            tenant_id=current_user.get("tenant_id"),
            window=window,
            session=db,
        )
        return summary
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e)
        ) from e