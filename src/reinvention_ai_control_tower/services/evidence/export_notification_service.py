"""Notification publisher for evidence export status updates."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import uuid4

from confluent_kafka import Producer

from reinvention_ai_control_tower.config import settings

logger = logging.getLogger(__name__)


class ExportNotificationService:
    """Publish export status updates for UI-facing notification consumers."""

    
    def __init__(
        self,
        producer: Optional[Producer] = None,
        topic: Optional[str] = None,
    ) -> None:
        """Initialize the notification publisher with a Kafka producer."""
        self._producer = producer or Producer(
            {"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS}
        )
        self._topic = topic or settings.EVIDENCE_EXPORT_NOTIFICATION_TOPIC

    
    async def publish_export_status(
        self,
        *,
        tenant_id: str,
        export_id: str,
        export_type: str,
        status: str,
        progress_percent: Optional[int] = None,
        current_step: Optional[str] = None,
        message: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> bool:
        """Publish a best-effort status event for a single evidence export."""
        event = self._build_event(
            tenant_id=tenant_id,
            export_id=export_id,
            export_type=export_type,
            status=status,
            progress_percent=progress_percent,
            current_step=current_step,
            message=message,
            metadata=metadata,
        )
        raw = json.dumps(event).encode("utf-8")

        try:
            
            def _delivery_report(err: Any, _msg: Any) -> None:
                """Log Kafka delivery errors without blocking the caller."""
                if err is not None:
                    logger.error(
                        "Export notification delivery failed | export_id=%s status=%s error=%s",
                        export_id,
                        status,
                        err,
                    )

            await asyncio.to_thread(
                self._producer.produce,
                self._topic,
                value=raw,
                key=export_id,
                callback=_delivery_report,
            )
            await asyncio.to_thread(self._producer.poll, 0)
            return True
        except Exception:
            logger.exception(
                "Failed to publish export notification | export_id=%s status=%s",
                export_id,
                status,
            )
            return False

    
    def _build_event(
        self,
        *,
        tenant_id: str,
        export_id: str,
        export_type: str,
        status: str,
        progress_percent: Optional[int],
        current_step: Optional[str],
        message: Optional[str],
        metadata: Optional[dict[str, Any]],
    ) -> dict[str, Any]:
        """Build the event payload emitted to Kafka for UI tracking."""
        event: dict[str, Any] = {
            "event_id": str(uuid4()),
            "event_type": "controltower.evidence.export.status",
            "event_time": datetime.now(timezone.utc).isoformat(),
            "tenant_id": tenant_id,
            "export_id": export_id,
            "export_type": export_type,
            "status": status,
        }

        if progress_percent is not None:
            event["progress_percent"] = progress_percent
        if current_step:
            event["current_step"] = current_step
        if message:
            event["message"] = message
        if metadata:
            event["metadata"] = metadata

        return event