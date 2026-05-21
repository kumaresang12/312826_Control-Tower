"""Kafka-backed async worker for evidence export jobs."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, Producer
from reinvention_ai_control_tower.config import settings
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal, set_rls_context
from reinvention_ai_control_tower.db_operations.evidence_exports_db import (
    EvidenceExportsDB,
)
# === LEGACY normalized_events (commented for module-routing migration) ===
# from reinvention_ai_control_tower.db_operations.normalized_events_db import (
#     NormalizedEventsDB,
# )
# === END LEGACY ===
from reinvention_ai_control_tower.db_operations.event_fact_db import (
    EventFactDB,
)
from reinvention_ai_control_tower.services.evidence.export_notification_service import (
    ExportNotificationService,
)
from reinvention_ai_control_tower.services.evidence.export_format_converter import (
    json_to_csv,
    json_to_pdf,
)
from reinvention_ai_control_tower.services.llm_sql_service import (
    call_litellm_sql_generator,
    extract_sql_from_response,
)
from reinvention_ai_control_tower.storage.s3_client import S3Client

logger = logging.getLogger(__name__)


class EvidenceExportWorker:
    """Consumes queued export requests and generates export bundles."""

    MAX_WORKERS = 2

    def __init__(self) -> None:
        self._tasks: list[asyncio.Task[None]] = []
        self._running = False
        self._producer: Producer | None = None
        self._consumers: list[Consumer] = []
        self._exports_db = EvidenceExportsDB()
        # === LEGACY normalized_events (commented for module-routing migration) ===
        # self._events_db = NormalizedEventsDB()
        # === END LEGACY ===
        self._events_db = EventFactDB()
        self._s3_client = S3Client()
        self._notification_service = ExportNotificationService()
        configured = max(1, int(settings.EVIDENCE_EXPORT_WORKER_COUNT))
        self._worker_count = min(configured, self.MAX_WORKERS)

    async def start(self) -> None:
        if self._running:
            return

        self._producer = Producer(
            {"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS}
        )

        self._running = True

        for idx in range(self._worker_count):
            consumer = Consumer(
                {
                    "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                    "group.id": settings.EVIDENCE_EXPORT_CONSUMER_GROUP,
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                    # Short session timeout ensures stale consumers from previous
                    # API instances expire quickly and release partition assignments.
                    "session.timeout.ms": 10000,
                    "heartbeat.interval.ms": 3000,
                }
            )
            consumer.subscribe(
                [settings.EVIDENCE_EXPORT_TOPIC],
                on_assign=self._on_assign,
                on_revoke=self._on_revoke,
            )
            self._consumers.append(consumer)
            self._tasks.append(asyncio.create_task(self._run(idx, consumer)))

        logger.info(
            "Evidence export worker started with %s workers (max=%s) on topic %s",
            self._worker_count,
            self.MAX_WORKERS,
            settings.EVIDENCE_EXPORT_TOPIC,
        )

    async def stop(self) -> None:
        self._running = False

        for consumer in self._consumers:
            consumer.close()
        self._consumers = []

        if self._tasks:
            results = await asyncio.gather(*self._tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception) and not isinstance(
                    result, asyncio.CancelledError
                ):
                    logger.error("Worker shutdown error: %s", result)
            self._tasks = []

        if self._producer:
            await asyncio.to_thread(self._producer.flush, 5.0)
            self._producer = None

    @staticmethod
    def _on_assign(consumer: Any, partitions: list) -> None:
        """Log partition assignments for troubleshooting."""
        partition_list = [f"{p.topic}[{p.partition}]" for p in partitions]
        logger.info("Export worker partitions assigned: %s", partition_list)

    @staticmethod
    def _on_revoke(consumer: Any, partitions: list) -> None:
        """Log partition revocations for troubleshooting."""
        partition_list = [f"{p.topic}[{p.partition}]" for p in partitions]
        logger.info("Export worker partitions revoked: %s", partition_list)

    async def enqueue(self, payload: dict[str, Any]) -> None:
        if self._producer is None:
            raise RuntimeError("Evidence export worker is not started")

        def _delivery_report(err: Any, _msg: Any) -> None:
            """Log producer delivery failures without blocking enqueue."""
            if err is not None:
                logger.error("Failed to enqueue export request: %s", err)

        raw = json.dumps(payload, default=self._json_default).encode("utf-8")
        await asyncio.to_thread(
            self._producer.produce,
            settings.EVIDENCE_EXPORT_TOPIC,
            raw,
            callback=_delivery_report,
        )
        await asyncio.to_thread(self._producer.poll, 0)

    async def _run(self, worker_index: int, consumer: Consumer) -> None:
        while self._running:
            payload: dict[str, Any] | None = None
            msg = await asyncio.to_thread(consumer.poll, 1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(
                    "Evidence export queue error (worker %s): %s",
                    worker_index,
                    msg.error(),
                )
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
                await self._process_payload(payload)
                await asyncio.to_thread(consumer.commit, msg)
            except Exception:
                export_id = None
                tenant_id = None
                export_type = "unknown"
                try:
                    if payload is not None:
                        export_id = payload.get("export_id")
                        tenant_id = payload.get("tenant_id")
                        export_type = payload.get("request", {}).get(
                            "export_type",
                            "unknown",
                        )
                except Exception:
                    pass

                if export_id and tenant_id:
                    try:
                        async with AsyncSessionLocal() as session:
                            await self._update_export_status(
                                session=session,
                                export_id=export_id,
                                tenant_id=tenant_id,
                                export_type=export_type,
                                status="failed",
                                progress={
                                    "current_step": "failed",
                                },
                                result={
                                    "error_message": "Export generation failed",
                                },
                                message="Export generation failed",
                            )
                    except Exception:
                        logger.exception(
                            "Failed to persist export failure state (worker %s)",
                            worker_index,
                        )
                logger.exception(
                    "Failed to process evidence export message (worker %s)",
                    worker_index,
                )

    
    async def _update_export_status(
        self,
        session: Any,
        *,
        export_id: str,
        tenant_id: str,
        export_type: str,
        status: str,
        progress: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        message: str | None = None,
    ) -> None:
        """Persist export status and publish a non-blocking UI notification."""
        await self._exports_db.update_export_status(
            session,
            export_id,
            tenant_id=tenant_id,
            status=status,
            progress=progress,
            result=result,
        )
        await session.commit()

        metadata: dict[str, Any] = {}
        if result is not None:
            for field in (
                "record_count",
                "available_formats",
                "checksum_sha256",
                "size_bytes",
            ):
                value = result.get(field)
                if value is not None:
                    metadata[field] = value

        await self._notification_service.publish_export_status(
            tenant_id=tenant_id,
            export_id=export_id,
            export_type=export_type,
            status=status,
            progress_percent=(progress or {}).get("progress_percent"),
            current_step=(progress or {}).get("current_step"),
            message=message,
            metadata=metadata or None,
        )

    async def _process_payload(self, payload: dict[str, Any]) -> None:
        export_id = payload["export_id"]
        tenant_id = payload["tenant_id"]
        region = payload.get("region") or settings.REGION
        request = payload["request"]

        async with AsyncSessionLocal() as session:
            await set_rls_context(session, tenant_id, region)
            export_row = await self._exports_db.get_export_by_id(
                session=session,
                export_id=export_id,
            )
            if export_row is None:
                logger.warning(
                    "Skipping export payload for missing export_id=%s tenant_id=%s",
                    export_id,
                    tenant_id,
                )
                return

            if str(export_row.get("tenant_id") or "") != str(tenant_id):
                logger.warning(
                    "Skipping export payload due to tenant mismatch | export_id=%s payload_tenant=%s record_tenant=%s",
                    export_id,
                    tenant_id,
                    export_row.get("tenant_id"),
                )
                return

            if export_row.get("status") != "pending":
                logger.warning(
                    "Skipping export payload for export_id=%s in status=%s",
                    export_id,
                    export_row.get("status"),
                )
                return

            await self._update_export_status(
                session=session,
                export_id=export_id,
                tenant_id=tenant_id,
                export_type=request["export_type"],
                status="processing",
                progress={
                    "progress_percent": 10,
                    # progress step renamed from querying_normalized_events
                    # post module-routing migration.
                    "current_step": "querying_event_fact",
                },
                message="Querying event fact",
            )

            filters = request.get("filters") or {}

            # --- Generate SQL via LLM ---
            prompt = self._build_export_prompt(
                export_type=request["export_type"],
                time_window=request["time_window"],
                filters=filters,
                purpose=request.get("purpose"),
            )
            logger.info(
                "[export_worker] generating SQL via LLM | export_id=%s export_type=%s",
                export_id,
                request["export_type"],
            )
            llm_response = await call_litellm_sql_generator(prompt, caller_tenant_id=tenant_id)
            llm_lower = llm_response.strip().lower()

            if llm_lower.startswith("error:"):
                error_msg = llm_response.strip()[6:].strip()
                logger.error(
                    "[export_worker] LLM SQL generation failed | export_id=%s error=%s",
                    export_id,
                    error_msg,
                )
                await self._update_export_status(
                    session=session,
                    export_id=export_id,
                    tenant_id=tenant_id,
                    export_type=request["export_type"],
                    status="failed",
                    progress={"current_step": "sql_generation_failed"},
                    result={"error_message": f"SQL generation failed: {error_msg}"},
                    message=f"SQL generation failed: {error_msg}",
                )
                return

            rest = llm_response.strip()[4:].strip() if llm_lower.startswith("sql:") else llm_response.strip()
            sql, _ = extract_sql_from_response(f"sql: {rest}")
            if not sql or not sql.strip().upper().startswith("SELECT"):
                logger.error(
                    "[export_worker] invalid SQL from LLM | export_id=%s sql=%s",
                    export_id,
                    sql,
                )
                await self._update_export_status(
                    session=session,
                    export_id=export_id,
                    tenant_id=tenant_id,
                    export_type=request["export_type"],
                    status="failed",
                    progress={"current_step": "sql_generation_failed"},
                    result={"error_message": "LLM did not return a valid SELECT statement"},
                    message="LLM did not return a valid SELECT statement",
                )
                return

            logger.info("[export_worker] SQL generated | export_id=%s sql=%s", export_id, sql)

            # --- Paginate through results using LLM-generated SQL ---
            events: list[dict[str, Any]] = []
            offset = 0
            page_size = 1000
            total_count = 0

            while True:
                result_page = await self._events_db.execute_llm_sql_query(
                    session=session,
                    tenant_id=tenant_id,
                    sql_query=sql,
                    limit=page_size,
                    offset=offset,
                )
                page = result_page["results"]
                total_count = result_page["pagination"]["total"]
                if not page:
                    break
                events.extend(page)
                offset += len(page)

                progress_percent = min(90, int((len(events) / max(total_count, 1)) * 80) + 10)
                await self._update_export_status(
                    session=session,
                    export_id=export_id,
                    tenant_id=tenant_id,
                    export_type=request["export_type"],
                    status="processing",
                    progress={
                        "progress_percent": progress_percent,
                        "current_step": "building_export_bundle",
                    },
                    message="Building export bundle",
                )

                if not result_page["pagination"]["has_more"]:
                    break

            export_doc = {
                "export_id": export_id,
                "tenant_id": tenant_id,
                "region": region,
                "export_type": request["export_type"],
                "time_window": request["time_window"],
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "record_count": total_count,
                "events": events,
            }
            json_content = json.dumps(export_doc, default=self._json_default, indent=2)
            json_checksum = hashlib.sha256(json_content.encode("utf-8")).hexdigest()

            tenant_bucket = self._tenant_bucket_name(tenant_id)
            await self._s3_client.ensure_buckets_exist([tenant_bucket])

            # Extract requested formats from payload, default to JSON only
            requested_formats = request.get("formats", ["json"])
            if not requested_formats:
                requested_formats = ["json"]
            # Ensure all formats are lowercase strings
            requested_formats = [fmt.lower() if isinstance(fmt, str) else fmt for fmt in requested_formats]
            logger.info("Processing export with formats: %s | export_id=%s", requested_formats, export_id)

            await self._update_export_status(
                session=session,
                export_id=export_id,
                tenant_id=tenant_id,
                export_type=request["export_type"],
                status="processing",
                progress={
                    "progress_percent": 90,
                    "current_step": "uploading_to_storage",
                },
                message="Uploading export to storage",
            )

            # Generate and upload all requested formats
            storage_paths: dict[str, str] = {}
            total_upload_bytes = 0
            generated_formats: list[str] = []

            # Always generate JSON (it's the canonical format)
            json_key = f"exports/{export_id}.json"
            storage_paths["json"] = await self._s3_client.upload_object_multipart(
                bucket=tenant_bucket,
                key=json_key,
                data=json_content,
            )
            total_upload_bytes += len(json_content.encode("utf-8"))
            generated_formats.append("json")
            logger.info("Uploaded JSON format | export_id=%s", export_id)

            # Generate CSV if requested
            if "csv" in requested_formats:
                logger.info("Generating CSV format for export_id=%s", export_id)
                try:
                    csv_content = json_to_csv(json_content, request["export_type"])
                    csv_key = f"exports/{export_id}.csv"
                    storage_paths["csv"] = await self._s3_client.upload_object_multipart(
                        bucket=tenant_bucket,
                        key=csv_key,
                        data=csv_content,
                    )
                    total_upload_bytes += len(csv_content.encode("utf-8"))
                    generated_formats.append("csv")
                    logger.info("Uploaded CSV format | export_id=%s", export_id)
                except Exception as e:
                    logger.error("Failed to generate CSV for export_id=%s: %s", export_id, e)

            # Generate PDF if requested
            if "pdf" in requested_formats:
                logger.info("Generating PDF format for export_id=%s", export_id)
                try:
                    pdf_content = json_to_pdf(json_content, request["export_type"], export_id)
                    pdf_key = f"exports/{export_id}.pdf"
                    storage_paths["pdf"] = await self._s3_client.upload_object_multipart(
                        bucket=tenant_bucket,
                        key=pdf_key,
                        data=pdf_content,
                    )
                    total_upload_bytes += len(pdf_content)
                    generated_formats.append("pdf")
                    logger.info("Uploaded PDF format | export_id=%s", export_id)
                except Exception as e:
                    logger.error("Failed to generate PDF for export_id=%s: %s", export_id, e)

            await self._update_export_status(
                session=session,
                export_id=export_id,
                tenant_id=tenant_id,
                export_type=request["export_type"],
                status="completed",
                progress={
                    "progress_percent": 100,
                    "current_step": "completed",
                },
                result={
                    "record_count": total_count,
                    "checksum_sha256": json_checksum,
                    "available_formats": generated_formats,
                    "storage_path": storage_paths.get("json"),
                    "size_bytes": total_upload_bytes,
                    "error_message": None,
                },
                message="Export completed",
            )

    @staticmethod
    def _build_export_prompt(
        export_type: str,
        time_window: dict[str, Any],
        filters: dict[str, Any],
        purpose: str | None,
    ) -> str:
        """Build an LLM prompt from export request fields.

        The prompt is fed to call_litellm_sql_generator which already has
        the full schema in its system prompt, so we only describe WHAT we
        want, not HOW to query.
        """
        parts: list[str] = [f"Export type: {export_type}."]

        start = time_window.get("start", "")
        end = time_window.get("end", "")
        parts.append(f"Time window: from {start} to {end}.")

        if filters:
            event_types = filters.get("event_types") or []
            if event_types:
                parts.append(f"Filter event_type IN: {', '.join(event_types)}.")

            modules = filters.get("event_categories") or filters.get("modules") or []
            if modules:
                parts.append(f"Filter module_name IN: {', '.join(modules)}.")

            statuses = filters.get("status") or []
            if isinstance(statuses, str):
                statuses = [statuses]
            if statuses:
                parts.append(f"Filter status IN: {', '.join(statuses)}.")

            if filters.get("run_id"):
                parts.append(f"Filter run_id = {filters['run_id']}.")

            if filters.get("trace_id"):
                parts.append(f"Filter trace_id = {filters['trace_id']}.")

            if filters.get("connector_id"):
                parts.append(
                    f"Filter connector_id = {filters['connector_id']}."
                    " Join connectors_event_details to include connector_id and operation."
                )

            if filters.get("tool_id"):
                parts.append(
                    f"Filter tool_id = {filters['tool_id']}."
                    " Join tools_event_details to include tool_id and artifact_type."
                )

            if filters.get("region"):
                parts.append(f"Filter region = {filters['region']}.")

            if filters.get("severity"):
                parts.append(f"Filter severity = {filters['severity']}.")

        # Per-export-type column and ordering guidance
        _COLUMN_HINTS: dict[str, str] = {
            "AUDIT_TIMELINE": (
                "Select event_time, event_id, event_type, module_name, status,"
                " latency_ms, error_code, region, actor_type, user_id, tenant_id."
                " Order by event_time ASC."
            ),
            "RESIDENCY_REPORT": (
                "Select event_time, event_id, event_type, module_name, region,"
                " status, tenant_id."
                " If connector filter applied, also include connector_id and operation."
                " Order by event_time ASC."
            ),
            "ACCESS_CHANGES": (
                "Select event_time, event_id, event_type, module_name, status,"
                " actor_type, user_id, error_code, tenant_id."
                " Order by event_time ASC."
            ),
            "INSTALL_ACTIVE": (
                "Select event_time, event_id, event_type, module_name, status, tenant_id."
                " Order by event_time ASC."
            ),
            "INCIDENT_BUNDLE": (
                "Select event_time, event_id, event_type, module_name, status,"
                " latency_ms, error_code, trace_id, run_id, actor_type, user_id,"
                " region, tenant_id."
                " Order by event_time ASC."
            ),
            "COMPLIANCE_PACK": (
                "Select event_time, event_id, event_type, module_name, status,"
                " error_code, actor_type, user_id, region, tenant_id."
                " Order by event_time ASC."
            ),
        }
        parts.append(_COLUMN_HINTS.get(export_type, "Order by event_time ASC."))

        if purpose:
            parts.append(f"Purpose: {purpose}.")

        # Tell the LLM not to add a LIMIT — the worker handles pagination itself
        parts.append("Do not add a LIMIT clause; return all matching events.")

        return " ".join(parts)

    @staticmethod
    def _tenant_bucket_name(tenant_id: str) -> str:
        safe = tenant_id.lower().replace("_", "-")
        return f"{settings.EVIDENCE_STORAGE_BUCKET}-{safe}"[:63]

    @staticmethod
    def _json_default(value: Any) -> Any:
        if isinstance(value, datetime):
            return value.isoformat()
        return str(value)


export_worker = EvidenceExportWorker()
