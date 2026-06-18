"""
Scheduler Service Entry Point

Starts all scheduler services concurrently:
- Health Check Scheduler (polls module /health endpoints)
- Pattern Detector Service (runs anomaly detection rules)
- LiteLLM Spend Poller (polls LiteLLM SpendLogs for token usage)

Usage:
    python -m reinvention_ai_control_tower.scheduler_main
"""

import asyncio
import logging
import os
import signal
from typing import Optional

from reinvention_ai_control_tower.scheduler_service.health_check_scheduler import (
    HealthMonitorService,
)
from reinvention_ai_control_tower.scheduler_service.pattern_detector_service import (
    PatternDetectorService,
)
from reinvention_ai_control_tower.scheduler_service.litellm_spend_poller import (
    LiteLLMSpendPollerService,
)
from reinvention_ai_control_tower.config import settings

logging.basicConfig(
    level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


class SchedulerServiceManager:
    """
    Manages all scheduler services and coordinates their lifecycle.
    
    Starts all services concurrently and handles graceful shutdown.
    """

    def __init__(self):
        self.health_monitor: Optional[HealthMonitorService] = None
        self.pattern_detector: Optional[PatternDetectorService] = None
        self.litellm_poller: Optional[LiteLLMSpendPollerService] = None
        self._shutdown_event = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

    async def start(self):
        """Start all scheduler services concurrently."""
        logger.info("=" * 60)
        logger.info("Starting Scheduler Service Manager")
        logger.info("=" * 60)

        # Register signal handlers for graceful shutdown
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(
                sig,
                lambda s=sig: asyncio.create_task(self._handle_signal(s))
            )

        # Initialize services
        tenant_id = os.getenv("TENANT_ID", "all")

        self.health_monitor = HealthMonitorService()
        self.pattern_detector = PatternDetectorService(tenant_id=tenant_id)

        # Initialize pattern detector (loads rules)
        await self.pattern_detector.initialize()

        # Initialize LiteLLM spend poller (if enabled)
        if settings.LITELLM_SPEND_POLLER_ENABLED:
            self.litellm_poller = LiteLLMSpendPollerService()

        logger.info("Starting all scheduler services...")

        # Create tasks for each service
        self._tasks = [
            asyncio.create_task(
                self._run_health_monitor(),
                name="health_monitor"
            ),
            asyncio.create_task(
                self._run_pattern_detector(),
                name="pattern_detector"
            ),
        ]

        # Add LiteLLM poller task if enabled
        if self.litellm_poller:
            self._tasks.append(
                asyncio.create_task(
                    self._run_litellm_poller(),
                    name="litellm_spend_poller"
                )
            )

        logger.info(f"Started {len(self._tasks)} scheduler services")

        # Wait for shutdown signal or any task to fail
        try:
            done, pending = await asyncio.wait(
                self._tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )

            # Check if any task failed
            for task in done:
                if task.exception():
                    logger.error(
                        f"Service {task.get_name()} failed: {task.exception()}"
                    )

            # If we get here without shutdown signal, something went wrong
            if not self._shutdown_event.is_set():
                logger.warning("A service exited unexpectedly, initiating shutdown...")
                await self.stop()

        except asyncio.CancelledError:
            logger.info("Scheduler manager cancelled")
            await self.stop()

    async def _run_health_monitor(self):
        """Run health monitor service (without its internal loop)."""
        try:
            logger.info("Starting Health Monitor Service...")
            await self.health_monitor._start_scheduler()
            
            # Wait for shutdown
            await self._shutdown_event.wait()
            
        except Exception as e:
            logger.error(f"Health Monitor Service error: {e}", exc_info=True)
            raise

    async def _run_pattern_detector(self):
        """Run pattern detector service (without its internal loop)."""
        try:
            logger.info("Starting Pattern Detector Service...")
            self.pattern_detector.scheduler.start()

            logger.info(
                f"Pattern Detector Service started with "
                f"{len(self.pattern_detector.scheduler.get_jobs())} jobs"
            )

            # Wait for shutdown
            await self._shutdown_event.wait()

        except Exception as e:
            logger.error(f"Pattern Detector Service error: {e}", exc_info=True)
            raise

    async def _run_litellm_poller(self):
        """Run LiteLLM spend poller service."""
        try:
            logger.info("Starting LiteLLM Spend Poller Service...")
            await self.litellm_poller.start()

            # Wait for shutdown
            await self._shutdown_event.wait()

        except Exception as e:
            logger.error(f"LiteLLM Spend Poller Service error: {e}", exc_info=True)
            raise

    async def _handle_signal(self, sig: signal.Signals):
        """Handle shutdown signal."""
        logger.info(f"Received signal {sig.name}, initiating graceful shutdown...")
        await self.stop()

    async def stop(self):
        """Stop all scheduler services gracefully."""
        logger.info("Stopping all scheduler services...")

        # Signal all services to stop
        self._shutdown_event.set()

        # Stop health monitor
        if self.health_monitor:
            try:
                await self.health_monitor.stop()
                logger.info("Health Monitor Service stopped")
            except Exception as e:
                logger.error(f"Error stopping Health Monitor: {e}")

        # Stop pattern detector
        if self.pattern_detector:
            try:
                self.pattern_detector.running = False
                self.pattern_detector.scheduler.shutdown(wait=False)
                logger.info("Pattern Detector Service stopped")
            except Exception as e:
                logger.error(f"Error stopping Pattern Detector: {e}")

        # Stop LiteLLM poller
        if self.litellm_poller:
            try:
                await self.litellm_poller.stop()
                logger.info("LiteLLM Spend Poller Service stopped")
            except Exception as e:
                logger.error(f"Error stopping LiteLLM Spend Poller: {e}")

        # Cancel any remaining tasks
        for task in self._tasks:
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        logger.info("All scheduler services stopped")


async def main():
    """Main entry point for unified scheduler service."""
    logger.info("=" * 60)
    logger.info("REINVENTION AI CONTROL TOWER - SCHEDULER SERVICE")
    logger.info("=" * 60)

    manager = SchedulerServiceManager()

    try:
        await manager.start()
    except Exception as e:
        logger.error(f"Fatal error in Scheduler Service: {e}", exc_info=True)
        await manager.stop()
        raise


if __name__ == "__main__":
    asyncio.run(main())
