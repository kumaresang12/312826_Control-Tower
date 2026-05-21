"""
Pattern Detector Service

Standalone service for pattern-level anomaly detection.
Runs scheduled SQL queries against event_fact (+ module detail JOINs in rules).
"""

import asyncio
import logging
import os
from datetime import datetime

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger

from reinvention_ai_control_tower.anomaly.pattern_level_detector import (
    get_pattern_detector,
)
from reinvention_ai_control_tower.db_operations.anomalies_db import AnomaliesDB
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal
from sqlalchemy import text

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


class PatternDetectorService:
    """
    Standalone service for pattern-level anomaly detection.

    Schedules and executes pattern detection rules periodically.
    All rules run with 15-minute default interval.
    """

    def __init__(self, tenant_id: str = "all"):
        """
        Initialize pattern detector service.

        Args:
            tenant_id: Tenant ID to check rules for.
                      "all" means check for all tenants.
        """
        self.tenant_id = tenant_id
        self.scheduler = AsyncIOScheduler()
        self.detector = None
        self.anomalies_db = AnomaliesDB()
        self.running = False

    async def initialize(self):
        """Load pattern rules and schedule jobs."""
        logger.info("Initializing Pattern Detector Service...")

        # Initialize detector
        self.detector = await get_pattern_detector()

        rules = self.detector.get_rules()
        logger.info(f"Loaded {len(rules)} pattern-level rules")

        if not rules:
            logger.warning("No pattern rules loaded. Service will not schedule any jobs.")
            return

        # Schedule each rule based on check_interval
        for rule in rules:
            if not rule.get("enabled", True):
                logger.info(f"Skipping disabled rule: {rule['id']}")
                continue

            interval_seconds = self._parse_interval(
                rule.get("check_interval", "15m")
            )

            self.scheduler.add_job(
                func=self._check_rule_wrapper,
                trigger=IntervalTrigger(seconds=interval_seconds),
                args=[rule],
                id=rule["id"],
                name=rule["name"],
                replace_existing=True,
                max_instances=1,
                misfire_grace_time=60,
            )

            logger.info(
                f"Scheduled rule {rule['id']} ({rule['name']}) "
                f"to run every {interval_seconds}s ({rule.get('check_interval', '15m')})"
            )

        logger.info("Pattern Detector Service initialized successfully")

    async def start(self):
        """Start the scheduler and keep service running."""
        logger.info("Starting Pattern Detector Service...")
        self.scheduler.start()
        self.running = True
        logger.info(
            f"Pattern Detector Service started. "
            f"Scheduled {len(self.scheduler.get_jobs())} jobs."
        )

        # Keep service running
        try:
            while self.running:
                await asyncio.sleep(60)
                # Periodic health check logging
                if logger.isEnabledFor(logging.DEBUG):
                    jobs = self.scheduler.get_jobs()
                    logger.debug(
                        f"Service heartbeat: {len(jobs)} jobs scheduled, "
                        f"scheduler running: {self.scheduler.running}"
                    )
        except (KeyboardInterrupt, SystemExit):
            logger.info("Received shutdown signal")
            await self.stop()

    async def stop(self):
        """Stop the scheduler."""
        logger.info("Stopping Pattern Detector Service...")
        self.running = False
        self.scheduler.shutdown(wait=True)
        logger.info("Pattern Detector Service stopped")

    async def _check_rule_wrapper(self, rule: dict):
        """
        Wrapper to execute rule for all tenants and persist anomalies.

        Args:
            rule: Pattern rule dictionary
        """
        rule_id = rule["id"]
        rule_name = rule["name"]

        try:
            start_time = datetime.utcnow()
            logger.info(f"Executing rule {rule_id} ({rule_name})...")

            # Get tenant list
            tenant_ids = await self._get_tenant_ids()
            logger.debug(f"Checking rule {rule_id} for {len(tenant_ids)} tenants")

            total_anomalies = 0

            for tenant_id in tenant_ids:
                try:
                    # Check rule for this tenant
                    anomalies_to_create = await self.detector.check_rule(
                        rule, tenant_id
                    )

                    # Persist anomalies if any found
                    if anomalies_to_create:
                        async with AsyncSessionLocal() as session:
                            await self.anomalies_db.batch_create_anomalies(
                                session, anomalies_to_create
                            )
                            await session.commit()

                        total_anomalies += len(anomalies_to_create)
                        logger.warning(
                            f"Rule {rule_id}: Created {len(anomalies_to_create)} "
                            f"anomalies for tenant {tenant_id}"
                        )

                except Exception as e:
                    logger.error(
                        f"Error checking rule {rule_id} for tenant {tenant_id}: {e}",
                        exc_info=True,
                    )

            elapsed = (datetime.utcnow() - start_time).total_seconds()

            if total_anomalies > 0:
                logger.warning(
                    f"Rule {rule_id} completed: {total_anomalies} total anomalies "
                    f"detected across {len(tenant_ids)} tenants (took {elapsed:.2f}s)"
                )
            else:
                logger.info(
                    f"Rule {rule_id} completed: No anomalies detected "
                    f"(took {elapsed:.2f}s)"
                )

        except Exception as e:
            logger.error(
                f"Error executing rule {rule_id}: {e}",
                exc_info=True,
            )

    async def _get_tenant_ids(self) -> list[str]:
        """
        Get list of tenant IDs to check rules for.

        Returns:
            List of tenant IDs. If self.tenant_id is "all",
            queries distinct tenant_ids from recent events.
        """
        if self.tenant_id != "all":
            return [self.tenant_id]

        try:
            async with AsyncSessionLocal() as session:
                query = text(
                    """
                    SELECT DISTINCT tenant_id
                    FROM event_fact
                    WHERE event_time > NOW() - INTERVAL '24 hours'
                    LIMIT 1000
                    """
                )
                result = await session.execute(query)
                tenant_ids = [row.tenant_id for row in result.fetchall()]

                if not tenant_ids:
                    logger.warning(
                        "No tenant_ids found in last 24 hours. "
                        "Using default 'testTenant'."
                    )
                    return ["testTenant"]

                logger.debug(f"Found {len(tenant_ids)} active tenants")
                return tenant_ids

        except Exception as e:
            logger.error(f"Error fetching tenant IDs: {e}", exc_info=True)
            return ["testTenant"]

    def _parse_interval(self, interval_str: str) -> int:
        """
        Parse interval string to seconds.

        Examples:
            '5m' -> 300
            '15m' -> 900
            '1h' -> 3600
            '2d' -> 172800

        Args:
            interval_str: Interval string (e.g., "5m", "1h")

        Returns:
            Interval in seconds
        """
        interval_str = interval_str.strip()

        try:
            if interval_str.endswith("m"):
                return int(interval_str[:-1]) * 60
            elif interval_str.endswith("h"):
                return int(interval_str[:-1]) * 3600
            elif interval_str.endswith("d"):
                return int(interval_str[:-1]) * 86400
            elif interval_str.endswith("s"):
                return int(interval_str[:-1])
            else:
                # Assume minutes if no unit
                return int(interval_str) * 60
        except ValueError:
            logger.warning(
                f"Invalid interval format: {interval_str}, using 15m default"
            )
            return 900


async def main():
    """Main entry point for pattern detector service."""
    # Get tenant_id from environment or use "all"
    tenant_id = os.getenv("TENANT_ID", "all")

    logger.info(f"Starting Pattern Detector Service (tenant_id: {tenant_id})")

    service = PatternDetectorService(tenant_id=tenant_id)

    try:
        await service.initialize()
        await service.start()
    except Exception as e:
        logger.error(f"Fatal error in Pattern Detector Service: {e}", exc_info=True)
        await service.stop()
        raise


if __name__ == "__main__":
    asyncio.run(main())
