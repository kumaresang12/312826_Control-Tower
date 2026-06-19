"""
Telemetry API endpoints
"""

from fastapi import APIRouter, Depends, HTTPException, status

from reinvention_ai_control_tower.data_models.health import (
    ModuleHealthItem,
    ModulesHealthResponse,
)
from reinvention_ai_control_tower.services.telemetry.health_service import (
    HealthService,
    MODULE_HEALTH_ORDER,
)
from reinvention_ai_control_tower.security.rbac.rbac_service import require_decision

router = APIRouter()


@router.get(
    "/modules/health",
    response_model=ModulesHealthResponse,
    status_code=status.HTTP_200_OK,
)
async def get_modules_health(
    _: object = Depends(require_decision("/v1/telemetry/modules/health", "GET")),
):
    """Get live health snapshot for all modules from Redis only."""
    health_service = HealthService()
    try:
        return await health_service.get_modules_health()
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e),
        ) from e


@router.get(
    "/module/{module_name}/health",
    response_model=ModuleHealthItem,
    status_code=status.HTTP_200_OK,
)
async def get_module_health(
    module_name: str,
    _: object = Depends(require_decision("/v1/telemetry/module/*/health", "GET")),
):
    """
    Get live health snapshot for a single module from Redis.
    
    Supported modules: hub, connectors, tools, memory, marketplace, canvas
    """
    # Validate module name
    if module_name not in MODULE_HEALTH_ORDER:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Module '{module_name}' not found. Valid modules: {', '.join(MODULE_HEALTH_ORDER)}",
        )
    
    health_service = HealthService()
    try:
        return await health_service.get_module_health(module_name)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e),
        ) from e
