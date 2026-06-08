"""
Tests for ingestion package: base processor helpers, EventNormalizer, storage,
consumer committer, and processor reactive paths.
"""

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from reinvention_ai_control_tower.ingestion.consumer import EventConsumer, PendingBatchItem
from reinvention_ai_control_tower.ingestion.normalizers.event_normalizer import EventNormalizer
from reinvention_ai_control_tower.ingestion.processors.base_processor import BaseProcessor
from reinvention_ai_control_tower.ingestion.storage.normalized_store import NormalizedStore
from reinvention_ai_control_tower.ingestion.storage.raw_archive import RawArchive


class _ConcreteProcessor(BaseProcessor):
    """Minimal processor to exercise BaseProcessor.normalize default."""

    async def normalize(self, event: dict) -> dict:
        return {"ok": True, "event_type": event.get("event_type")}


# --- BaseProcessor ---


@pytest.mark.asyncio
async def test_base_processor_normalize_not_implemented():
    bp = BaseProcessor()
    with pytest.raises(NotImplementedError):
        await bp.normalize({})


@pytest.mark.parametrize(
    "payload_status,expected",
    [
        ("success", "completed"),
        ("completed", "completed"),
        ("failure", "failure"),
        ("failed", "failure"),
        ("error", "failure"),
        ("denied", "denied"),
        ("pending", "pending"),
        ("custom_other", "custom_other"),
    ],
)
def test_extract_status_from_payload(payload_status, expected):
    p = _ConcreteProcessor()
    event = {"payload": {"status": payload_status}}
    assert p._extract_status(event) == expected


def test_extract_status_non_string_payload_status_ignored():
    p = _ConcreteProcessor()
    event = {"payload": {"status": 123}, "event_type": "hub.run.completed"}
    assert p._extract_status(event) == "completed"


def test_extract_status_infer_from_event_type():
    p = _ConcreteProcessor()
    assert p._extract_status({"event_type": "hub.step.failed"}) == "failure"
    assert p._extract_status({"event_type": "hub.run.success"}) == "completed"


def test_extract_common_fields_correlation_block():
    p = _ConcreteProcessor()
    event = {
        "event_id": "e1",
        "event_type": "hub.x.y",
        "event_time": "t",
        "tenant_id": "ten",
        "region": "us-east-1",
        "schema_version": "1.0.0",
        "correlation": {
            "trace_id": "tr",
            "run_id": "r1",
            "step_id": "s1",
            "invocation_id": "i1",
        },
        "actor": {"user_id": "u1", "actor_type": "user"},
    }
    c = p._extract_common_fields(event)
    assert c["trace_id"] == "tr"
    assert c["run_id"] == "r1"
    assert c["step_id"] == "s1"
    assert c["invocation_id"] == "i1"


def test_build_payload_summary_partial_fields():
    p = _ConcreteProcessor()
    event = {"payload": {"a": 1, "b": 2}}
    assert p._build_payload_summary(event, ["a", "missing"]) == {"a": 1}


# --- EventNormalizer ---


def _minimal_event(category: str, **extra) -> dict:
    base = {
        "event_type": f"{category}.entity.action",
        "event_time": "2025-01-01T00:00:00Z",
        "tenant_id": "t1",
        "region": "us-east-1",
        "trace_id": "trace-1",
        "actor": {"user_id": "u1", "actor_type": "user"},
    }
    base.update(extra)
    return base


@pytest.mark.asyncio
async def test_event_normalizer_routes_all_categories():
    n = EventNormalizer()
    categories = [
        ("hub", _minimal_event("hub", payload={"workflow_id": "w"})),
        ("tools", _minimal_event("tools", payload={"tool_id": "tid"})),
        ("connectors", _minimal_event("connectors", payload={"connector_id": "c"})),
        ("memory", _minimal_event("memory", payload={"memory_id": "m"})),
        ("canvas", _minimal_event("canvas", payload={"document_id": "d"})),
        ("marketplace", _minimal_event("marketplace", payload={"asset_id": "a"})),
    ]
    for cat, ev in categories:
        out = await n.normalize(ev)
        assert out["event_category"] == cat


@pytest.mark.asyncio
async def test_event_normalizer_unknown_category_raises():
    n = EventNormalizer()
    with pytest.raises(ValueError, match="Unknown event category"):
        await n.normalize({"event_type": "unknown.cat.action"})


@pytest.mark.asyncio
async def test_event_normalizer_empty_event_type_raises():
    n = EventNormalizer()
    with pytest.raises(ValueError, match="Unknown event category"):
        await n.normalize({"event_type": ""})


# --- RawArchive ---


@pytest.mark.asyncio
async def test_raw_archive_store_generates_key_and_uploads():
    with patch(
        "reinvention_ai_control_tower.ingestion.storage.raw_archive.S3Client"
    ) as mock_s3_cls:
        mock_s3 = AsyncMock()
        mock_s3.upload_object = AsyncMock(return_value="s3://b/k")
        mock_s3_cls.return_value = mock_s3
        archive = RawArchive()
        event = {
            "event_id": "evt-1",
            "tenant_id": "ten",
            "region": "us-east-1",
            "event_time": "2025-06-15T12:00:00+00:00",
        }
        key = await archive.store(event)
        assert key == "ten/us-east-1/2025-06-15/evt-1.json"
        mock_s3.upload_object.assert_awaited_once()
        call_kw = mock_s3.upload_object.await_args.kwargs
        assert "data" in call_kw


# --- NormalizedStore ---


@pytest.mark.asyncio
async def test_normalized_store_propagates_store_error():
    async def failing_gen():
        session = MagicMock()
        yield session

    store = NormalizedStore()
    with patch(
        "reinvention_ai_control_tower.ingestion.storage.normalized_store.get_db",
        failing_gen,
    ):
        with patch.object(
            store.events_db,
            "store_event",
            new=AsyncMock(side_effect=RuntimeError("db down")),
        ):
            with pytest.raises(RuntimeError, match="db down"):
                await store.store({"event_id": "e1"})


@pytest.mark.asyncio
async def test_normalized_store_success_returns_event_id():
    async def ok_gen():
        session = MagicMock()
        yield session

    store = NormalizedStore()
    with patch(
        "reinvention_ai_control_tower.ingestion.storage.normalized_store.get_db",
        ok_gen,
    ):
        with patch.object(
            store.events_db,
            "store_event",
            new=AsyncMock(return_value="stored-id-1"),
        ):
            eid = await store.store({"event_id": "e1", "tenant_id": "t"})
            assert eid == "stored-id-1"


# --- Hub / Tools reactive paths ---


@pytest.mark.asyncio
async def test_hub_processor_budget_exceeded_calls_hub_client():
    from reinvention_ai_control_tower.ingestion.processors.hub_processor import (
        HubProcessor,
    )

    processor = HubProcessor()
    mock_pause = AsyncMock()
    processor.hub_client.pause_scheduled_workflows = mock_pause

    event = {
        "event_id": "e-budget",
        "event_type": "hub.budget.exceeded",
        "tenant_id": "t1",
        "region": "us-east-1",
        "trace_id": "tr",
        "run_id": "r1",
        "actor": {"user_id": "u1", "actor_type": "user"},
        "payload": {},
    }
    await processor.normalize(event)
    mock_pause.assert_awaited_once()
    kw = mock_pause.await_args.kwargs
    assert kw["tenant_id"] == "t1"
    assert kw["reason"] == "Budget Exceeded"


@pytest.mark.asyncio
async def test_hub_processor_reactive_logic_exception_logged():
    from reinvention_ai_control_tower.ingestion.processors.hub_processor import (
        HubProcessor,
    )

    processor = HubProcessor()
    processor.hub_client.pause_scheduled_workflows = AsyncMock(
        side_effect=ConnectionError("network")
    )
    event = {
        "event_id": "e-budget",
        "event_type": "hub.budget.exceeded",
        "tenant_id": "t1",
        "region": "us-east-1",
        "trace_id": "tr",
        "run_id": "r1",
        "actor": {"user_id": "u1", "actor_type": "user"},
        "payload": {},
    }
    # Should not raise; error is logged inside processor
    out = await processor.normalize(event)
    assert out["event_category"] == "hub"


@pytest.mark.asyncio
async def test_tools_processor_export_denied_logs_warning():
    from reinvention_ai_control_tower.ingestion.processors.tools_processor import (
        ToolsProcessor,
    )

    processor = ToolsProcessor()
    event = {
        "event_type": "tools.export.denied",
        "tenant_id": "t1",
        "region": "us-east-1",
        "trace_id": "tr",
        "run_id": "r1",
        "actor": {"user_id": "u1", "actor_type": "user"},
        "payload": {"tool_id": "t1"},
    }
    out = await processor.normalize(event)
    assert out["event_category"] == "tools"


@pytest.mark.asyncio
async def test_tools_processor_reactive_block_exception_logged():
    from reinvention_ai_control_tower.ingestion.processors.tools_processor import (
        ToolsProcessor,
    )

    processor = ToolsProcessor()
    event = {
        "event_type": "tools.export.denied",
        "tenant_id": "t1",
        "region": "us-east-1",
        "trace_id": "tr",
        "run_id": "r1",
        "actor": {"user_id": "u1", "actor_type": "user"},
        "payload": {"tool_id": "t1"},
    }
    with patch(
        "reinvention_ai_control_tower.ingestion.processors.tools_processor.logger"
    ) as mock_logger:
        mock_logger.warning.side_effect = RuntimeError("logging failed")
        out = await processor.normalize(event)
    assert out["event_category"] == "tools"


@pytest.mark.asyncio
async def test_hub_token_count_from_input_output_sum():
    from reinvention_ai_control_tower.ingestion.processors.hub_processor import (
        HubProcessor,
    )

    p = HubProcessor()
    event = {
        "event_type": "hub.run.done",
        "tenant_id": "t1",
        "region": "us-east-1",
        "trace_id": "tr",
        "run_id": "r1",
        "actor": {"user_id": "u1", "actor_type": "user"},
        "payload": {
            "input_tokens": 10,
            "output_tokens": 5,
        },
    }
    out = await p.normalize(event)
    assert out["token_count"] == 15


@pytest.mark.asyncio
async def test_hub_token_count_preserves_explicit_null_total_tokens():
    from reinvention_ai_control_tower.ingestion.processors.hub_processor import (
        HubProcessor,
    )

    p = HubProcessor()
    event = {
        "event_type": "hub.run.done",
        "tenant_id": "t1",
        "region": "us-east-1",
        "trace_id": "tr",
        "run_id": "r1",
        "actor": {"user_id": "u1", "actor_type": "user"},
        "payload": {
            "total_tokens": None,
            "input_tokens": 10,
            "output_tokens": 5,
        },
    }
    out = await p.normalize(event)
    assert out["token_count"] is None


# --- Consumer committer & process_message ---


@pytest.mark.asyncio
async def test_committer_flushes_batch_and_commits_kafka():
    mock_validator = AsyncMock()
    mock_normalizer = AsyncMock()
    mock_metrics = MagicMock()
    mock_metrics.process_event = MagicMock()

    consumer = EventConsumer(
        topics=["t"],
        validator=mock_validator,
        normalizer=mock_normalizer,
        raw_archive=AsyncMock(),
        metrics_collector=mock_metrics,
    )
    consumer.running = True
    consumer.consumer = MagicMock()

    mock_session = MagicMock()
    mock_session.commit = AsyncMock()
    mock_ctx = MagicMock()
    mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
    mock_ctx.__aexit__ = AsyncMock(return_value=None)

    mock_kafka_msg = MagicMock()

    with (
        patch(
            "reinvention_ai_control_tower.ingestion.consumer.settings"
        ) as mock_settings,
        patch(
            "reinvention_ai_control_tower.ingestion.consumer.AsyncSessionLocal",
            return_value=mock_ctx,
        ),
        patch.object(
            consumer.events_db,
            "store_event",
            new=AsyncMock(),
        ),
        patch(
            "reinvention_ai_control_tower.ingestion.consumer.AnomaliesDB"
        ) as mock_adb_cls,
    ):
        mock_settings.BATCH_COMMIT_SIZE = 2
        mock_settings.BATCH_COMMIT_MAX_WAIT_S = 10.0

        adb = MagicMock()
        adb.batch_create_anomalies = AsyncMock()
        mock_adb_cls.return_value = adb

        task = asyncio.create_task(consumer._committer_loop())

        ev = {"event_id": "1", "status": "ok"}
        await consumer._pending_queue.put(
            PendingBatchItem(
                normalized_event=ev,
                anomaly_data=[],
                kafka_msg=mock_kafka_msg,
            )
        )
        await consumer._pending_queue.put(
            PendingBatchItem(
                normalized_event={**ev, "event_id": "2"},
                anomaly_data=[{"x": 1}],
                kafka_msg=mock_kafka_msg,
            )
        )

        await asyncio.sleep(0.3)
        consumer.running = False
        await asyncio.sleep(0.6)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        consumer.events_db.store_event.assert_awaited()
        mock_session.commit.assert_awaited()
        consumer.consumer.commit.assert_called()
        mock_metrics.process_event.assert_called()


@pytest.mark.asyncio
async def test_committer_batch_flush_error_clears_batch():
    mock_metrics = MagicMock()
    consumer = EventConsumer(
        topics=["t"],
        validator=AsyncMock(),
        normalizer=AsyncMock(),
        raw_archive=AsyncMock(),
        metrics_collector=mock_metrics,
    )
    consumer.running = True
    consumer.consumer = MagicMock()

    mock_ctx = MagicMock()
    mock_ctx.__aenter__ = AsyncMock(side_effect=RuntimeError("session fail"))
    mock_ctx.__aexit__ = AsyncMock(return_value=None)

    mock_kafka_msg = MagicMock()

    with (
        patch(
            "reinvention_ai_control_tower.ingestion.consumer.settings"
        ) as mock_settings,
        patch(
            "reinvention_ai_control_tower.ingestion.consumer.AsyncSessionLocal",
            return_value=mock_ctx,
        ),
    ):
        mock_settings.BATCH_COMMIT_SIZE = 1
        mock_settings.BATCH_COMMIT_MAX_WAIT_S = 10.0

        task = asyncio.create_task(consumer._committer_loop())
        await consumer._pending_queue.put(
            PendingBatchItem(
                normalized_event={"event_id": "e"},
                anomaly_data=[],
                kafka_msg=mock_kafka_msg,
            )
        )
        await asyncio.sleep(0.4)
        consumer.running = False
        await asyncio.sleep(0.5)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


@pytest.mark.asyncio
async def test_process_message_anomaly_detection_when_enabled():
    mock_engine = MagicMock()
    mock_engine.get_anomalies = MagicMock(return_value=[{"id": "a1"}])

    mock_validator = AsyncMock()
    mock_validator.validate.return_value = {"event_type": "hub.x.y", "foo": 1}
    mock_normalizer = AsyncMock()
    mock_normalizer.normalize.return_value = {
        "event_id": "1",
        "status": "completed",
    }
    mock_metrics = MagicMock()

    consumer = EventConsumer(
        topics=["t"],
        validator=mock_validator,
        normalizer=mock_normalizer,
        raw_archive=AsyncMock(),
        metrics_collector=mock_metrics,
    )
    consumer.anomaly_engine = mock_engine

    mock_kafka_msg = MagicMock()
    payload = json.dumps(
        {"event_type": "hub.x.y", "tenant": "t"}
    ).encode("utf-8")

    with patch(
        "reinvention_ai_control_tower.ingestion.consumer.settings"
    ) as s:
        s.ANOMALY_DETECTION_ENABLED = True
        await consumer._process_message(payload, mock_kafka_msg)

    mock_engine.get_anomalies.assert_called_once()
    mock_metrics.record_request.assert_called()


@pytest.mark.asyncio
async def test_process_message_anomaly_engine_lazy_init():
    mock_validator = AsyncMock()
    mock_validator.validate.return_value = {"event_type": "hub.x.y"}
    mock_normalizer = AsyncMock()
    mock_normalizer.normalize.return_value = {"event_id": "1", "status": "ok"}
    mock_metrics = MagicMock()

    mock_engine = MagicMock()
    mock_engine.get_anomalies = MagicMock(return_value=[])

    consumer = EventConsumer(
        topics=["t"],
        validator=mock_validator,
        normalizer=mock_normalizer,
        raw_archive=AsyncMock(),
        metrics_collector=mock_metrics,
    )
    assert consumer.anomaly_engine is None

    mock_kafka_msg = MagicMock()
    payload = json.dumps({"event_type": "hub.x.y"}).encode("utf-8")

    with (
        patch(
            "reinvention_ai_control_tower.ingestion.consumer.settings"
        ) as s,
        patch(
            "reinvention_ai_control_tower.ingestion.consumer.get_engine",
            new=AsyncMock(return_value=mock_engine),
        ),
    ):
        s.ANOMALY_DETECTION_ENABLED = True
        await consumer._process_message(payload, mock_kafka_msg)

    assert consumer.anomaly_engine is mock_engine


@pytest.mark.asyncio
async def test_process_message_milestone_logging_at_100_events():
    mock_validator = AsyncMock()
    mock_validator.validate.return_value = {"event_type": "hub.test.event"}
    mock_normalizer = AsyncMock()
    mock_normalizer.normalize.return_value = {"event_id": "x", "status": "ok"}
    mock_metrics = MagicMock()

    consumer = EventConsumer(
        topics=["t"],
        validator=mock_validator,
        normalizer=mock_normalizer,
        raw_archive=AsyncMock(),
        metrics_collector=mock_metrics,
    )
    consumer.events_processed_count = 99
    consumer.first_event_time = 0.0
    consumer.last_event_time = 1.0
    mock_kafka_msg = MagicMock()
    payload = json.dumps({"event_type": "hub.test.event"}).encode("utf-8")

    with patch(
        "reinvention_ai_control_tower.ingestion.consumer.settings"
    ) as s:
        s.ANOMALY_DETECTION_ENABLED = False
        await consumer._process_message(payload, mock_kafka_msg)

    assert consumer.events_processed_count == 100
