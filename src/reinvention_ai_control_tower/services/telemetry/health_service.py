"""
Health Service - Component health metrics
"""

import logging
from datetime import UTC, datetime, timedelta
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession

from reinvention_ai_control_tower.data_models.telemetry import (
    ConnectorHealthResponse,
    ToolHealthResponse,
    MemoryHealthResponse,
)

from reinvention_ai_control_tower.data_models.health import (
    ModulesHealthResponse,
    ModuleHealthItem,
    ModuleApiHealth,
)
# === LEGACY normalized_events (commented for module-routing migration) ===
# from reinvention_ai_control_tower.db_operations.normalized_events_db import (
#     NormalizedEventsDB,
# )
# === END LEGACY ===
from reinvention_ai_control_tower.db_operations.event_fact_db import (
    EventFactDB,
)
from reinvention_ai_control_tower.db_operations.module_detail_db import (
    ModuleDetailDB,
)
from reinvention_ai_control_tower.db_operations.redis_client import (
    RedisClient,
)

logger = logging.getLogger(__name__)


MODULE_HEALTH_ORDER = (
    "hub",
    "connectors",
    "tools",
    "memory",
    "marketplace",
    "canvas",
    "hub-consumer",
    "connectors-consumer",
    "tools-consumer",
    "memory-consumer",
    "marketplace-consumer",
    "canvas-consumer",
)

# All modules use readiness endpoint now.
MODULE_HEALTH_PATH_BY_MODULE = {
    "hub": "/health/ready",
    "connectors": "/health/ready",
    "tools": "/health/ready",
    "memory": "/health/ready",
    "marketplace": "/health/ready",
    "canvas": "/health/ready",
    "hub-consumer": "/health/consumer",
    "connectors-consumer": "/health/consumer",
    "tools-consumer": "/health/consumer",
    "memory-consumer": "/health/consumer",
    "marketplace-consumer": "/health/consumer",
    "canvas-consumer": "/health/consumer",
}

class HealthService:
    """Service for component health metrics"""

    _shared_redis_client: Optional[RedisClient] = None

    def __init__(self):
        # === LEGACY normalized_events (commented for module-routing migration) ===
        # self.events_db = NormalizedEventsDB()
        # === END LEGACY ===
        self.event_fact_db = EventFactDB()
        self.module_detail_db = ModuleDetailDB()
        if HealthService._shared_redis_client is None:
            HealthService._shared_redis_client = RedisClient()
        self.redis_client = HealthService._shared_redis_client

    def _get_time_window(self, window: str) -> datetime:
        """Convert window string to start datetime"""
        now = datetime.now(UTC)
        window_hours = {
            "1h": 1,
            "6h": 6,
            "24h": 24,
            "7d": 168,
        }
        hours = window_hours.get(window, 24)
        return now - timedelta(hours=hours)

    async def get_connector_health(
        self,
        connector_id: str,
        tenant_id: str,
        window: str,
        session: AsyncSession,
    ) -> ConnectorHealthResponse | None:
        """
        Get connector health metrics.

        Business logic:
        1. Calculate time window
        2. Fetch aggregated metrics from repository
        3. Calculate rates and percentages
        4. Build ConnectorHealthResponse
        """
        start_time = self._get_time_window(window)
        now = datetime.now(UTC)

        # === LEGACY normalized_events (commented for module-routing migration) ===
        # metrics_data = await self.events_db.get_connector_health_metrics(
        #     session=session,
        #     connector_id=connector_id,
        #     tenant_id=tenant_id,
        #     start_time=start_time,
        #     end_time=now,
        # )
        # === END LEGACY ===
        metrics_data = await self.event_fact_db.get_connector_health_metrics(
            session=session,
            connector_id=connector_id,
            tenant_id=tenant_id,
            start_time=start_time,
            end_time=now,
        )

        if not metrics_data:
            return None

        total_calls = metrics_data["total_calls"]
        success_count = metrics_data["success_count"]
        failure_count = metrics_data["failure_count"]

        metrics = {
            "total_calls": total_calls,
            "success_count": success_count,
            "failure_count": failure_count,
            "deny_count": metrics_data["deny_count"],
            "success_rate": (
                round(success_count / total_calls, 2)
                if total_calls > 0
                else 0.0
            ),
            "error_rate": (
                round(failure_count / total_calls, 2)
                if total_calls > 0
                else 0.0
            ),
            "latency": {
                "p50": metrics_data["p50"],
                "p95": metrics_data["p95"],
                "p99": metrics_data["p99"],
            },
        }

        # TODO: Build trending data with time buckets
        trending = []

        return ConnectorHealthResponse(
            connector_id=connector_id,
            window=window,
            metrics=metrics,
            trending=trending,
        )

    async def get_tool_health(
        self,
        tool_id: str,
        tenant_id: str,
        window: str,
        session: AsyncSession,
    ) -> ToolHealthResponse | None:
        """
        Get tool health metrics.

        Business logic:
        1. Calculate time window
        2. Fetch aggregated metrics from repository
        3. Calculate rates and percentages
        4. Build ToolHealthResponse
        """
        start_time = self._get_time_window(window)
        now = datetime.now(UTC)

        # === LEGACY normalized_events (commented for module-routing migration) ===
        # metrics_data = await self.events_db.get_tool_health_metrics(
        #     session=session,
        #     tool_id=tool_id,
        #     tenant_id=tenant_id,
        #     start_time=start_time,
        #     end_time=now,
        # )
        # === END LEGACY ===
        metrics_data = await self.event_fact_db.get_tool_health_metrics(
            session=session,
            tool_id=tool_id,
            tenant_id=tenant_id,
            start_time=start_time,
            end_time=now,
        )

        if not metrics_data:
            return None

        total_invocations = metrics_data["total_invocations"]
        success_count = metrics_data["success_count"]

        metrics = {
            "total_invocations": total_invocations,
            "success_count": success_count,
            "failure_count": metrics_data["failure_count"],
            "artifacts_created": metrics_data["artifacts_created"],
            "success_rate": (
                round(success_count / total_invocations, 2)
                if total_invocations > 0
                else 0.0
            ),
            "latency": {
                "p50": metrics_data["p50"],
                "p95": metrics_data["p95"],
                "p99": metrics_data["p99"],
            },
        }

        # TODO: Implement version breakdown
        by_version = []

        return ToolHealthResponse(
            tool_id=tool_id,
            window=window,
            metrics=metrics,
            by_version=by_version,
        )

    async def get_memory_health(
        self,
        tenant_id: str,
        window: str,
        session: AsyncSession,
    ) -> MemoryHealthResponse:
        """
        Get Enterprise Memory health metrics.

        Business logic:
        1. Calculate time window
        2. Fetch aggregated metrics from repository
        3. Build MemoryHealthResponse
        """
        start_time = self._get_time_window(window)
        now = datetime.now(UTC)

        # === LEGACY normalized_events (commented for module-routing migration) ===
        # metrics_data = await self.events_db.get_memory_health_metrics(
        #     session=session,
        #     tenant_id=tenant_id,
        #     start_time=start_time,
        #     end_time=now,
        # )
        # === END LEGACY ===
        metrics_data = await self.event_fact_db.get_memory_health_metrics(
            session=session,
            tenant_id=tenant_id,
            start_time=start_time,
            end_time=now,
        )

        metrics = {
            "total_searches": metrics_data["total_searches"],
            "cache_hit_rate": 0.0,  # TODO: Implement cache tracking
            "latency": {
                "p50": metrics_data["p50"],
                "p95": metrics_data["p95"],
                "p99": metrics_data["p99"],
            },
        }

        # TODO: Query model and index versions from payload_summary
        model_versions = []
        index_versions = []

        return MemoryHealthResponse(
            window=window,
            metrics=metrics,
            model_versions=model_versions,
            index_versions=index_versions,
        )

    async def get_modules_health(self) -> ModulesHealthResponse:
        """Return live module health snapshot from Redis only."""
        modules = []

        for module_name in MODULE_HEALTH_ORDER:
            cached = await self.redis_client.get(f"ct:health:{module_name}")

            if cached is None:
                modules.append(
                    ModuleHealthItem(
                        module=module_name,
                        status="unknown",
                        api_health=ModuleApiHealth(
                            endpoint=MODULE_HEALTH_PATH_BY_MODULE.get(
                                module_name, "/health/ready"
                            ),
                        ),
                    )
                )
                continue

            modules.append(ModuleHealthItem.model_validate(cached))

        return ModulesHealthResponse(modules=modules)

    async def get_module_health(self, module_name: str) -> ModuleHealthItem:
        """
        Return live health snapshot for a single module from Redis.

        Args:
            module_name: Name of the module (hub, tools, connectors, etc.)

        Returns:
            ModuleHealthItem with current health status
        """
        cached = await self.redis_client.get(f"ct:health:{module_name}")

        if cached is None:
            return ModuleHealthItem(
                module=module_name,
                status="unknown",
                api_health=ModuleApiHealth(
                    endpoint=MODULE_HEALTH_PATH_BY_MODULE.get(
                        module_name, "/health/ready"
                    ),
                ),
            )

        return ModuleHealthItem.model_validate(cached)
