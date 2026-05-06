"""
Health Check Scheduler Service

Polls /health endpoints of platform modules at regular intervals
and stores the results in Redis with TTL-based expiration.

Modules monitored:
- Hub, Tools, Connectors, Memory, Marketplace, Canvas

Health statuses:
- healthy: All critical sub-services pass
- degraded: Only non-critical sub-services fail
- unreachable: Any critical sub-service fails OR HTTP error/timeout
- unknown: No data in Redis (TTL expired)
"""

import asyncio
import json
import logging
from datetime import UTC, datetime
from enum import Enum
from typing import Optional

import httpx
import redis.asyncio as redis
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from pydantic import BaseModel

from reinvention_ai_control_tower.config import settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


# =============================================================================
# Constants
# =============================================================================

HEALTH_CACHE_KEY_PREFIX = "ct:health:"
HEALTH_CACHE_TTL_SECONDS = 120
POLL_INTERVAL_SECONDS = 60
HTTP_TIMEOUT_SECONDS = 10

# Thresholds for status determination
CONSECUTIVE_FAILURES_FOR_UNREACHABLE = 3


# =============================================================================
# Enums and Models
# =============================================================================


class HealthStatus(str, Enum):
    """Module health status values"""
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNREACHABLE = "unreachable"
    UNKNOWN = "unknown"


class SubServiceHealth(BaseModel):
    """Health status of a sub-service"""
    healthy: bool
    critical: bool


class ApiHealth(BaseModel):
    """Health check result from module's /health endpoint"""
    endpoint: str
    http_code: Optional[int] = None
    latency_ms: int
    error: Optional[str] = None
    sub_services: Optional[dict[str, SubServiceHealth]] = None
    critical_all_healthy: Optional[bool] = None
    non_critical_failures: Optional[list[str]] = None
    api_response: Optional[dict] = None


class ModuleHealthData(BaseModel):
    """Complete health data for a module stored in Redis"""
    module: str
    status: HealthStatus
    checked_at: str  # ISO format
    latency_ms: int
    consecutive_failures: int
    last_success_at: Optional[str] = None  # ISO format
    api_health: ApiHealth


class ModuleConfig(BaseModel):
    """Configuration for a module to monitor"""
    name: str
    base_url: str
    health_endpoint: str = "/health"
    ready_endpoint: str = "/health/ready"


# =============================================================================
# Module Configuration
# =============================================================================


def get_module_configs() -> list[ModuleConfig]:
    """
    Get list of modules to monitor with their configurations.
    URLs are read from settings.
    """
    return [
        ModuleConfig(
            name="hub",
            base_url=settings.HUB_API_URL,
            health_endpoint="/health",
            ready_endpoint="/health/ready",
        ),
        ModuleConfig(
            name="tools",
            base_url=settings.TOOLS_API_URL,
            health_endpoint="/health",
            ready_endpoint="/health/ready",
        ),
        ModuleConfig(
            name="connectors",
            base_url=settings.CONNECTORS_API_URL,
            health_endpoint="/health",
            ready_endpoint="/health/ready",
        ),
        ModuleConfig(
            name="memory",
            base_url=settings.MEMORY_API_URL,
            health_endpoint="/health",
            ready_endpoint="/health/ready",
        ),
        ModuleConfig(
            name="marketplace",
            base_url=settings.MARKETPLACE_API_URL,
            health_endpoint="/health",
            ready_endpoint="/health/ready",
        ),
        ModuleConfig(
            name="canvas",
            base_url=settings.CANVAS_API_URL,
            health_endpoint="/health",
            ready_endpoint="/health/ready",
        ),
        # Control-tower consumer services
        ModuleConfig(
            name="hub-consumer",
            base_url=settings.HUB_CONSUMER_URL,
            health_endpoint="/health/consumer",
            ready_endpoint="/health/consumer",
        ),
        ModuleConfig(
            name="tools-consumer",
            base_url=settings.TOOLS_CONSUMER_URL,
            health_endpoint="/health/consumer",
            ready_endpoint="/health/consumer",
        ),
        ModuleConfig(
            name="connectors-consumer",
            base_url=settings.CONNECTORS_CONSUMER_URL,
            health_endpoint="/health/consumer",
            ready_endpoint="/health/consumer",
        ),
        ModuleConfig(
            name="memory-consumer",
            base_url=settings.MEMORY_CONSUMER_URL,
            health_endpoint="/health/consumer",
            ready_endpoint="/health/consumer",
        ),
        ModuleConfig(
            name="marketplace-consumer",
            base_url=settings.MARKETPLACE_CONSUMER_URL,
            health_endpoint="/health/consumer",
            ready_endpoint="/health/consumer",
        ),
        ModuleConfig(
            name="canvas-consumer",
            base_url=settings.CANVAS_CONSUMER_URL,
            health_endpoint="/health/consumer",
            ready_endpoint="/health/consumer",
        ),
    ]


# =============================================================================
# Health Checker
# =============================================================================


class HealthChecker:
    """
    Performs HTTP health checks against module endpoints.
    Parses responses to extract sub-service health information.
    """

    def __init__(self, timeout_seconds: int = HTTP_TIMEOUT_SECONDS):
        self.timeout_seconds = timeout_seconds

    async def check_module_health(
        self,
        module_config: ModuleConfig,
    ) -> tuple[ApiHealth, bool]:
        """
        Perform health check on a module.

        Args:
            module_config: Module configuration

        Returns:
            Tuple of (ApiHealth, success_flag)
        """
        # Try ready endpoint first, fall back to health endpoint
        endpoints_to_try = [
            module_config.ready_endpoint,
            module_config.health_endpoint,
        ]

        last_error_result: tuple[ApiHealth, bool] | None = None

        for endpoint in endpoints_to_try:
            url = f"{module_config.base_url}{endpoint}"
            start_time = datetime.now(UTC)

            logger.info(f"[HEALTH POLL] Polling {module_config.name}: {url}")

            try:
                async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
                    response = await client.get(url)

                latency_ms = int((datetime.now(UTC) - start_time).total_seconds() * 1000)

                logger.info(
                    f"[HEALTH POLL] {module_config.name} responded: "
                    f"status_code={response.status_code}, latency={latency_ms}ms"
                )

                # Parse response
                api_health = self._parse_health_response(
                    endpoint=endpoint,
                    http_code=response.status_code,
                    latency_ms=latency_ms,
                    response=response,
                )

                # Success if we got a response (even if unhealthy)
                return api_health, response.status_code == 200

            except httpx.TimeoutException:
                latency_ms = self.timeout_seconds * 1000
                logger.warning(f"[HEALTH POLL] {module_config.name} TIMEOUT after {latency_ms}ms: {url}")
                last_error_result = (ApiHealth(
                    endpoint=endpoint,
                    http_code=None,
                    latency_ms=latency_ms,
                    error="timeout",
                ), False)

            except httpx.ConnectError as e:
                latency_ms = int((datetime.now(UTC) - start_time).total_seconds() * 1000)
                logger.warning(f"[HEALTH POLL] {module_config.name} CONNECTION ERROR: {url} - {str(e)}")
                last_error_result = (ApiHealth(
                    endpoint=endpoint,
                    http_code=None,
                    latency_ms=latency_ms,
                    error=f"connection_error: {str(e)}",
                ), False)

            except Exception as e:
                latency_ms = int((datetime.now(UTC) - start_time).total_seconds() * 1000)
                logger.exception(f"[HEALTH POLL] {module_config.name} UNEXPECTED ERROR: {url}")
                last_error_result = (ApiHealth(
                    endpoint=endpoint,
                    http_code=None,
                    latency_ms=latency_ms,
                    error=f"unexpected_error: {str(e)}",
                ), False)

        # All endpoints failed; return the last error result
        if last_error_result is not None:
            return last_error_result

        return ApiHealth(
            endpoint=module_config.health_endpoint,
            http_code=None,
            latency_ms=0,
            error="no_endpoints_available",
        ), False

    def _parse_health_response(
        self,
        endpoint: str,
        http_code: int,
        latency_ms: int,
        response: httpx.Response,
    ) -> ApiHealth:
        """
        Parse health check response to extract sub-service health.

        Expected response format (from module /health/ready endpoint):
        {
            "status": "healthy",
            "sub_services": {
                "database": { "healthy": true, "critical": true },
                "redis":    { "healthy": true, "critical": true },
                "vault":    { "healthy": true, "critical": false },
                "opa":      { "healthy": true, "critical": false }
            },
            "critical_all_healthy": true,
            "non_critical_failures": []
        }
        """
        sub_services: dict[str, SubServiceHealth] = {}
        critical_all_healthy = True
        non_critical_failures: list[str] = []
        api_response: Optional[dict] = None

        try:
            data = response.json()
            api_response = data

            # Parse sub_services with healthy and critical flags
            if "sub_services" in data:
                for service_name, service_data in data["sub_services"].items():
                    is_healthy = service_data.get("healthy", False)
                    is_critical = service_data.get("critical", False)

                    sub_services[service_name] = SubServiceHealth(
                        healthy=is_healthy,
                        critical=is_critical,
                    )

                    # Track failures
                    if not is_healthy:
                        if is_critical:
                            critical_all_healthy = False
                        else:
                            non_critical_failures.append(service_name)

            # Use provided values if available
            if "critical_all_healthy" in data:
                critical_all_healthy = data["critical_all_healthy"]
            if "non_critical_failures" in data:
                non_critical_failures = data["non_critical_failures"]

        except (json.JSONDecodeError, AttributeError):
            # Non-JSON response or parsing error
            # If HTTP 200, assume healthy; otherwise unhealthy
            if http_code != 200:
                critical_all_healthy = False

        return ApiHealth(
            endpoint=endpoint,
            http_code=http_code,
            latency_ms=latency_ms,
            sub_services=sub_services if sub_services else None,
            critical_all_healthy=critical_all_healthy,
            non_critical_failures=non_critical_failures if non_critical_failures else None,
            api_response=api_response,
        )


# =============================================================================
# Redis Health Cache
# =============================================================================


class HealthCache:
    """
    Redis cache for storing module health data.

    Key format: ct:health:{module_name}
    TTL: 120 seconds (configurable)
    """

    def __init__(
        self,
        redis_url: str = settings.REDIS_URL,
        ttl_seconds: int = HEALTH_CACHE_TTL_SECONDS,
    ):
        self.redis_url = redis_url
        self.ttl_seconds = ttl_seconds
        self._redis: Optional[redis.Redis] = None
        self._connected = False

    async def connect(self) -> None:
        """Connect to Redis"""
        if self._connected:
            return

        try:
            self._redis = redis.from_url(
                self.redis_url,
                encoding="utf-8",
                decode_responses=True,
            )
            await self._redis.ping()
            self._connected = True
            logger.info("HealthCache connected to Redis")
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            self._redis = None
            self._connected = False
            raise

    async def disconnect(self) -> None:
        """Disconnect from Redis"""
        if self._redis:
            await self._redis.close()
            self._redis = None
            self._connected = False
            logger.info("HealthCache disconnected from Redis")

    async def get_previous_state(self, module_name: str) -> Optional[ModuleHealthData]:
        """
        Get previous health state for a module.

        Used to track consecutive failures and last success time.
        """
        if not self._connected:
            return None

        try:
            key = f"{HEALTH_CACHE_KEY_PREFIX}{module_name}"
            data = await self._redis.get(key)

            if not data:
                return None

            parsed = json.loads(data)
            return ModuleHealthData(**parsed)

        except Exception as e:
            logger.error(f"Failed to get previous state for {module_name}: {e}")
            return None

    async def store_health(self, health_data: ModuleHealthData) -> bool:
        """
        Store module health data in Redis with TTL.

        Args:
            health_data: Health data to store

        Returns:
            True if successful, False otherwise
        """
        if not self._connected:
            logger.warning("Redis not connected, cannot store health data")
            return False

        try:
            key = f"{HEALTH_CACHE_KEY_PREFIX}{health_data.module}"

            # Serialize using Pydantic JSON mode so enums/datetimes use stable JSON values
            data = health_data.model_dump_json()

            await self._redis.set(
                key,
                data,
                ex=self.ttl_seconds,
            )

            logger.debug(f"Stored health for {health_data.module}: {health_data.status}")
            return True

        except Exception as e:
            logger.error(f"Failed to store health for {health_data.module}: {e}")
            return False

    async def get_all_health(self, module_names: list[str]) -> dict[str, Optional[ModuleHealthData]]:
        """
        Get health data for all specified modules.

        Args:
            module_names: List of module names to get health for

        Returns:
            Dict mapping module name to health data (None if not found/expired)
        """
        result: dict[str, Optional[ModuleHealthData]] = {}

        for module_name in module_names:
            result[module_name] = await self.get_previous_state(module_name)

        return result


# =============================================================================
# Health Status Calculator
# =============================================================================


class HealthStatusCalculator:
    """
    Calculates module health status based on check results.

    Status rules:
    - healthy: HTTP 200 + all critical sub-services healthy
    - degraded: HTTP 200 + only non-critical failures OR 1 consecutive failure
    - unreachable: Any critical sub-service fails OR 3+ consecutive failures
    """

    def calculate_status(
        self,
        api_health: ApiHealth,
        check_success: bool,
        previous_consecutive_failures: int,
    ) -> tuple[HealthStatus, int]:
        """
        Calculate module status and updated consecutive failure count.

        Args:
            api_health: Health check result
            check_success: Whether HTTP call succeeded with 200
            previous_consecutive_failures: Previous failure count

        Returns:
            Tuple of (status, new_consecutive_failures)
        """
        if check_success:
            # HTTP call succeeded
            if api_health.critical_all_healthy is False:
                # Critical sub-service failed
                return HealthStatus.UNREACHABLE, 0

            if api_health.non_critical_failures:
                # Only non-critical failures
                return HealthStatus.DEGRADED, 0

            # All healthy
            return HealthStatus.HEALTHY, 0

        else:
            # HTTP call failed or returned non-200
            new_failures = previous_consecutive_failures + 1

            if new_failures >= CONSECUTIVE_FAILURES_FOR_UNREACHABLE:
                return HealthStatus.UNREACHABLE, new_failures

            # First failure(s) -> degraded
            return HealthStatus.DEGRADED, new_failures


# =============================================================================
# Health Monitor Service
# =============================================================================


class HealthMonitorService:
    """
    Service that polls module health endpoints at regular intervals
    and stores results in Redis.

    Uses APScheduler for periodic execution.
    """

    def __init__(
        self,
        poll_interval_seconds: int = POLL_INTERVAL_SECONDS,
        module_configs: Optional[list[ModuleConfig]] = None,
    ):
        """
        Initialize health monitor service.

        Args:
            poll_interval_seconds: Interval between health checks
            module_configs: List of modules to monitor (defaults to all)
        """
        self.poll_interval_seconds = poll_interval_seconds
        self.module_configs = module_configs or get_module_configs()
        self.scheduler = AsyncIOScheduler()
        self.health_checker = HealthChecker()
        self.status_calculator = HealthStatusCalculator()
        self.health_cache: Optional[HealthCache] = None
        self._running = False

        logger.info(
            f"HealthMonitorService initialized with {len(self.module_configs)} modules, "
            f"poll interval: {poll_interval_seconds}s"
        )

    async def _start_scheduler(self) -> None:
        """
        Initialize and start the scheduler without blocking.
        
        Used by SchedulerServiceManager for coordinated startup.
        """
        if self._running:
            logger.warning("HealthMonitorService already running")
            return

        logger.info("Starting HealthMonitorService scheduler...")

        # Initialize Redis cache
        self.health_cache = HealthCache()
        await self.health_cache.connect()

        # Schedule health check job
        self.scheduler.add_job(
            func=self._poll_all_modules,
            trigger=IntervalTrigger(seconds=self.poll_interval_seconds),
            id="health_poll_job",
            name="Module Health Polling",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=30,
        )

        self.scheduler.start()
        self._running = True

        # Run initial health check immediately
        asyncio.create_task(self._poll_all_modules())

        logger.info(
            f"HealthMonitorService started. "
            f"Polling {len(self.module_configs)} modules every {self.poll_interval_seconds}s"
        )

    async def start(self) -> None:
        """Start the health monitor service (standalone mode with blocking loop)"""
        await self._start_scheduler()

        # Keep service running (standalone mode)
        try:
            while self._running:
                await asyncio.sleep(60)
        except (KeyboardInterrupt, SystemExit):
            logger.info("Received shutdown signal")
            await self.stop()

    async def stop(self) -> None:
        """Stop the health monitor service"""
        if not self._running:
            return

        logger.info("Stopping HealthMonitorService...")

        self._running = False
        self.scheduler.shutdown(wait=False)

        if self.health_cache:
            await self.health_cache.disconnect()

        logger.info("HealthMonitorService stopped")

    @property
    def running(self) -> bool:
        """Check if service is running"""
        return self._running

    async def _poll_all_modules(self) -> None:
        """Poll health endpoints for all modules"""
        logger.debug("Starting health poll cycle for all modules")

        # Poll all modules concurrently
        tasks = [
            self._poll_module(module_config)
            for module_config in self.module_configs
        ]

        results = await asyncio.gather(*tasks, return_exceptions=True)

        # Log summary
        success_count = sum(1 for r in results if r is True)
        logger.info(
            f"Health poll cycle completed: {success_count}/{len(self.module_configs)} modules checked"
        )

    async def _poll_module(self, module_config: ModuleConfig) -> bool:
        """
        Poll health for a single module and store in Redis.

        Args:
            module_config: Module configuration

        Returns:
            True if successful, False otherwise
        """
        module_name = module_config.name
        checked_at = datetime.now(UTC)

        try:
            # Get previous state for tracking consecutive failures
            previous_state = await self.health_cache.get_previous_state(module_name)
            previous_failures = previous_state.consecutive_failures if previous_state else 0
            previous_last_success = previous_state.last_success_at if previous_state else None

            # Perform health check
            api_health, check_success = await self.health_checker.check_module_health(
                module_config
            )

            # Calculate status
            status, new_failures = self.status_calculator.calculate_status(
                api_health=api_health,
                check_success=check_success,
                previous_consecutive_failures=previous_failures,
            )

            # Update last success time
            if check_success:
                last_success_at = checked_at.isoformat()
            else:
                last_success_at = previous_last_success

            # Build health data
            health_data = ModuleHealthData(
                module=module_name,
                status=status,
                checked_at=checked_at.isoformat(),
                latency_ms=api_health.latency_ms,
                consecutive_failures=new_failures,
                last_success_at=last_success_at,
                api_health=api_health,
            )

            # Store in Redis
            await self.health_cache.store_health(health_data)

            # Log status
            log_level = logging.DEBUG if status == HealthStatus.HEALTHY else logging.WARNING
            logger.log(
                log_level,
                f"Module {module_name}: status={status.value}, "
                f"latency={api_health.latency_ms}ms, failures={new_failures}"
            )

            return True

        except Exception as e:
            logger.exception(f"Error polling module {module_name}: {e}")
            return False

    def get_module_names(self) -> list[str]:
        """Get list of monitored module names"""
        return [m.name for m in self.module_configs]


# =============================================================================
# Main Entry Point
# =============================================================================


async def main():
    """Main entry point for health monitor service"""
    logger.info("Starting Health Monitor Service...")

    service = HealthMonitorService(
        poll_interval_seconds=POLL_INTERVAL_SECONDS,
    )

    try:
        await service.start()
    except Exception as e:
        logger.error(f"Fatal error in Health Monitor Service: {e}", exc_info=True)
        await service.stop()
        raise


if __name__ == "__main__":
    asyncio.run(main())
