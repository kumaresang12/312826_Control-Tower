"""
Telemetry API endpoints
"""

from fastapi import APIRouter, HTTPException, Query, status

from reinvention_ai_control_tower.data_models.health import (
    ModulesHealthResponse,
)
from reinvention_ai_control_tower.services.telemetry.health_service import (
    HealthService,
)

router = APIRouter()


@router.get(
    "/modules/health",
    response_model=ModulesHealthResponse,
    status_code=status.HTTP_200_OK,
)
async def get_modules_health():
    """Get live health snapshot for all modules from Redis only."""
    health_service = HealthService()
    try:
        return await health_service.get_modules_health()
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e),
        ) from e