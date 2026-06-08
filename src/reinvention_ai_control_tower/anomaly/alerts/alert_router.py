"""
Alert Router - Routes anomalies to alert channels
"""

import logging
from typing import Dict, Any

from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.db_operations.database import (
    AsyncSessionLocal,
    set_rls_context,
)
from reinvention_ai_control_tower.services.incident_service import IncidentService

logger = logging.getLogger(__name__)


class AlertRouter:
    """Routes anomalies to alert channels"""
    
    def __init__(self):
        self.incident_service = IncidentService()
    
    async def route_alert(
        self,
        anomaly: Dict[str, Any],
    ) -> None:
        """
        Route anomaly alert to appropriate channels.
        
        TODO: Implement alert routing:
        1. Determine alert channels based on severity
        2. Route to PagerDuty (critical)
        3. Route to Slack (warning/info)
        4. Route to Email (all)
        5. Route to Webhook (if configured)
        """
        severity = str(anomaly.get("severity", "")).lower()
        if severity == "critical":
            await self.route_to_pagerduty(anomaly)
            return

        logger.info(
            "Skipping PagerDuty incident creation for non-critical anomaly %s",
            anomaly.get("rule_id"),
        )
    
    async def route_to_pagerduty(
        self,
        anomaly: Dict[str, Any],
    ) -> None:
        """
        Route to PagerDuty (critical anomalies only).
        
        TODO: Implement PagerDuty integration
        """
        async with AsyncSessionLocal() as session:
            tenant_id = anomaly.get("tenant_id")
            if tenant_id:
                await set_rls_context(session, tenant_id, anomaly.get("region"))

            await self.incident_service.create_incident_from_anomaly(
                session,
                anomaly,
            )
            await session.commit()
    
    async def route_to_slack(
        self,
        anomaly: Dict[str, Any],
    ) -> None:
        """
        Route to Slack.
        
        TODO: Implement Slack integration
        """
        logger.info("Slack routing not yet implemented for %s", anomaly.get("rule_id"))
    
    async def route_to_email(
        self,
        anomaly: Dict[str, Any],
    ) -> None:
        """
        Route to Email.
        
        TODO: Implement Email integration
        """
        logger.info("Email routing not yet implemented for %s", anomaly.get("rule_id"))

