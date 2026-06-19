import json

import pytest
from unittest.mock import AsyncMock, MagicMock, patch
import asyncio
from opentelemetry.trace import StatusCode

from reinvention_ai_control_tower.ingestion.consumer import (
    EventConsumer,
    PendingBatchItem,
)


# ============ Fixtures ============


@pytest.fixture
def mock_metrics():
    """Mock metrics collector."""
    mock = MagicMock()
    mock.record_request = MagicMock()
    mock.record_error = MagicMock()
    mock.increment = MagicMock()
    mock.process_event = MagicMock()
    return mock


@pytest.fixture
def consumer(mock_metrics):
    """Create EventConsumer with mocked dependencies."""
    return EventConsumer(
        topics=["test-topic"],
        validator=AsyncMock(),
        normalizer=AsyncMock(),
        raw_archive=AsyncMock(),
        metrics_collector=mock_metrics,
    )


# ============ Test Classes ============


class TestEventConsumerInit:
    """Tests for EventConsumer initialization."""

    def test_init_sets_topics(self, mock_metrics):
        """Test __init__ sets topics correctly."""
        consumer = EventConsumer(
            topics=["topic1", "topic2"],
            validator=AsyncMock(),
            normalizer=AsyncMock(),
            raw_archive=AsyncMock(),
            metrics_collector=mock_metrics,
        )
        assert consumer.topics == ["topic1", "topic2"]
        assert consumer.consumer is None
        assert consumer.running is False

    def test_init_all_six_topics(self, mock_metrics):
        """Verify consumer can be configured with all 6 required topics."""
        required_topics = [
            "hub",
            "tools",
            "connectors",
            "memory",
            "canvas",
            "marketplace",
        ]
        consumer = EventConsumer(
            topics=required_topics,
            validator=AsyncMock(),
            normalizer=AsyncMock(),
            raw_archive=AsyncMock(),
            metrics_collector=mock_metrics,
        )
        assert consumer.topics == required_topics
        assert len(consumer.topics) == 6


class TestStart:
    """Tests for start method."""

    @pytest.mark.asyncio
    async def test_start_creates_consumer_and_subscribes(self, consumer):
        """Test start creates Kafka consumer and subscribes to topics."""
        mock_kafka_consumer = MagicMock()
        mock_kafka_consumer.poll.return_value = None

        # Stop after first poll
        call_count = 0

        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                consumer.running = False
            return None

        mock_kafka_consumer.poll.side_effect = poll_side_effect

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.Consumer",
            return_value=mock_kafka_consumer,
        ):
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
                mock_settings.KAFKA_CONSUMER_GROUP = "test-group"
                mock_settings.BATCH_COMMIT_SIZE = 20
                mock_settings.BATCH_COMMIT_MAX_WAIT_S = 2

                await consumer.start()

        mock_kafka_consumer.subscribe.assert_called_once_with(["test-topic"])
        mock_kafka_consumer.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_start_handles_partition_eof(self, consumer):
        """Test start handles PARTITION_EOF error gracefully."""
        mock_kafka_consumer = MagicMock()
        mock_msg = MagicMock()
        mock_error = MagicMock()
        mock_error.code.return_value = -191  # KafkaError._PARTITION_EOF

        mock_msg.error.return_value = mock_error

        call_count = 0

        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                consumer.running = False
                return None
            return mock_msg

        mock_kafka_consumer.poll.side_effect = poll_side_effect

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.Consumer",
            return_value=mock_kafka_consumer,
        ):
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.KafkaError"
            ) as mock_kafka_error:
                mock_kafka_error._PARTITION_EOF = -191
                with patch(
                    "reinvention_ai_control_tower.ingestion.consumer.settings"
                ) as mock_settings:
                    mock_settings.KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
                    mock_settings.KAFKA_CONSUMER_GROUP = "test-group"
                    mock_settings.BATCH_COMMIT_SIZE = 20
                    mock_settings.BATCH_COMMIT_MAX_WAIT_S = 2

                    await consumer.start()

        # Should not crash on PARTITION_EOF
        mock_kafka_consumer.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_start_handles_unknown_topic_error(self, consumer):
        """Test start handles UNKNOWN_TOPIC_OR_PART error gracefully."""
        mock_kafka_consumer = MagicMock()
        mock_msg = MagicMock()
        mock_error = MagicMock()
        mock_error.code.return_value = 3  # UNKNOWN_TOPIC_OR_PART

        mock_msg.error.return_value = mock_error

        call_count = 0

        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                consumer.running = False
                return None
            return mock_msg

        mock_kafka_consumer.poll.side_effect = poll_side_effect

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.Consumer",
            return_value=mock_kafka_consumer,
        ):
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.KafkaError"
            ) as mock_kafka_error:
                mock_kafka_error._PARTITION_EOF = -191
                mock_kafka_error.UNKNOWN_TOPIC_OR_PART = 3
                with patch(
                    "reinvention_ai_control_tower.ingestion.consumer.settings"
                ) as mock_settings:
                    mock_settings.KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
                    mock_settings.KAFKA_CONSUMER_GROUP = "test-group"
                    mock_settings.BATCH_COMMIT_SIZE = 20
                    mock_settings.BATCH_COMMIT_MAX_WAIT_S = 2

                    await consumer.start()

        mock_kafka_consumer.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_start_handles_other_kafka_errors(self, consumer):
        """Test start handles other Kafka errors gracefully."""
        mock_kafka_consumer = MagicMock()
        mock_msg = MagicMock()
        mock_error = MagicMock()
        mock_error.code.return_value = 999  # Some other error

        mock_msg.error.return_value = mock_error

        call_count = 0

        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                consumer.running = False
                return None
            return mock_msg

        mock_kafka_consumer.poll.side_effect = poll_side_effect

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.Consumer",
            return_value=mock_kafka_consumer,
        ):
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.KafkaError"
            ) as mock_kafka_error:
                mock_kafka_error._PARTITION_EOF = -191
                mock_kafka_error.UNKNOWN_TOPIC_OR_PART = 3
                with patch(
                    "reinvention_ai_control_tower.ingestion.consumer.settings"
                ) as mock_settings:
                    mock_settings.KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
                    mock_settings.KAFKA_CONSUMER_GROUP = "test-group"
                    mock_settings.BATCH_COMMIT_SIZE = 20
                    mock_settings.BATCH_COMMIT_MAX_WAIT_S = 2

                    await consumer.start()

        mock_kafka_consumer.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_start_processes_valid_message(self, consumer):
        """Test start processes valid message."""
        mock_kafka_consumer = MagicMock()
        mock_msg = MagicMock()
        mock_msg.error.return_value = None
        mock_msg.value.return_value = b'{"event_type": "test"}'

        consumer.validator.validate.return_value = {"event_type": "test"}
        consumer.normalizer.normalize.return_value = {
            "event_id": "e1",
            "status": "success",
        }

        call_count = 0

        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                consumer.running = False
                return None
            return mock_msg

        mock_kafka_consumer.poll.side_effect = poll_side_effect

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.Consumer",
            return_value=mock_kafka_consumer,
        ):
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
                mock_settings.KAFKA_CONSUMER_GROUP = "test-group"
                mock_settings.BATCH_COMMIT_SIZE = 20
                mock_settings.BATCH_COMMIT_MAX_WAIT_S = 2
                mock_settings.ANOMALY_DETECTION_ENABLED = False

                await consumer.start()

        consumer.validator.validate.assert_called_once()
        consumer.normalizer.normalize.assert_called_once()

    @pytest.mark.asyncio
    async def test_start_handles_exception_in_loop(self, consumer):
        """Test start handles exception in main loop."""
        mock_kafka_consumer = MagicMock()
        mock_kafka_consumer.poll.side_effect = Exception("Kafka error")

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.Consumer",
            return_value=mock_kafka_consumer,
        ):
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
                mock_settings.KAFKA_CONSUMER_GROUP = "test-group"
                mock_settings.BATCH_COMMIT_SIZE = 20
                mock_settings.BATCH_COMMIT_MAX_WAIT_S = 2

                await consumer.start()

        # Should close consumer after exception
        mock_kafka_consumer.close.assert_called_once()


class TestProcessMessage:
    """Tests for _process_message method."""

    # Generated by GitHub Copilot
    def test_publish_to_dlq_marks_span_error_status(self, consumer):
        """_publish_to_dlq should stamp the active span with a real OTel error status."""
        mock_span = MagicMock()
        mock_span.is_recording.return_value = True
        mock_kafka_msg = MagicMock()
        mock_dlq = MagicMock()

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.trace.get_current_span",
            return_value=mock_span,
        ):
            with patch.object(consumer, "_get_dlq", return_value=mock_dlq):
                consumer._publish_to_dlq(
                    module_name="canvas",
                    original_event={"event_id": "evt-1"},
                    stage="schema_validation",
                    error_type="PayloadError",
                    error_detail="invalid payload",
                    kafka_msg=mock_kafka_msg,
                )

        status = mock_span.set_status.call_args.args[0]
        assert status.status_code is StatusCode.ERROR
        assert status.description == "schema_validation:PayloadError"

    @pytest.mark.asyncio
    async def test_process_message_success(self, consumer):
        """Test successful message processing."""
        consumer.validator.validate.return_value = {"event_type": "test"}
        consumer.normalizer.normalize.return_value = {
            "event_id": "e1",
            "status": "success",
        }

        mock_kafka_msg = MagicMock()

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.settings"
        ) as mock_settings:
            mock_settings.ANOMALY_DETECTION_ENABLED = False

            await consumer._process_message(
                b'{"event_type": "test"}', mock_kafka_msg
            )

        consumer.validator.validate.assert_called_once()
        consumer.normalizer.normalize.assert_called_once()
        assert consumer.events_processed_count == 1

    @pytest.mark.asyncio
    async def test_process_message_with_anomaly_detection(self, consumer):
        """Test message processing with anomaly detection enabled."""
        consumer.validator.validate.return_value = {"event_type": "test"}
        consumer.normalizer.normalize.return_value = {
            "event_id": "e1",
            "status": "success",
        }

        mock_kafka_msg = MagicMock()
        mock_engine = MagicMock()
        mock_engine.get_anomalies.return_value = []

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.settings"
        ) as mock_settings:
            mock_settings.ANOMALY_DETECTION_ENABLED = True
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.get_engine",
                new_callable=AsyncMock,
                return_value=mock_engine,
            ):
                await consumer._process_message(
                    b'{"event_type": "test"}', mock_kafka_msg
                )

        mock_engine.get_anomalies.assert_called_once()

    @pytest.mark.asyncio
    async def test_process_message_invalid_json(self, consumer):
        """Test processing invalid JSON message."""
        mock_kafka_msg = MagicMock()

        # Should not raise exception
        await consumer._process_message(b"invalid json", mock_kafka_msg)

        consumer.metrics.record_error.assert_called()

    @pytest.mark.asyncio
    async def test_process_message_validation_error(self, consumer):
        """Test processing message with validation error."""
        consumer.validator.validate.side_effect = ValueError("Invalid")
        mock_kafka_msg = MagicMock()

        await consumer._process_message(b'{"event_type": "test"}', mock_kafka_msg)

        consumer.metrics.record_error.assert_called()

    # Generated by GitHub Copilot
    @pytest.mark.asyncio
    async def test_process_message_tools_artifact_uri_passes_all_validation_stages(self, consumer):
        """Artifact URI events should clear envelope and schema validation and avoid DLQ."""
        event = {
            "event_id": "c695f15d-326e-453c-ad6f-f6c8beff0991",
            "event_type": "tools.artifact.versioned",
            "event_category": "tools",
            "event_time": "2026-06-09T05:01:03.712021Z",
            "schema_version": "1.0.0",
            "tenant_id": "riai-sec",
            "region": "us-east-1",
            "trace_id": "47aa0a3f66a78ee301cca2bf41c36005",
            "run_id": "91092530-b3a4-48f9-9150-d5c2e7ad172f",
            "user_id": "0ba7c23f-8646-41dc-afd6-9349fceb926f",
            "actor_type": "system",
            "tool_id": "tools.rfp.parseProposal",
            "artifact_id": "artifact://acme/document/cumulative-summary-27052026-103011-3e96bc174a99",
            "payload": {
                "artifact_id": "artifact://acme/document/cumulative-summary-27052026-103011-3e96bc174a99",
                "artifact_type": "document",
                "version": "1.5.8",
                "parent_version": "1.0.0",
                "change_summary": "",
                "size_bytes": 621,
            },
        }
        consumer.validator.validate.return_value = event
        consumer.normalizer.normalize.return_value = {
            "fact_fields": {
                "event_id": event["event_id"],
                "event_time": event["event_time"],
                "tenant_id": event["tenant_id"],
                "region": event["region"],
                "event_type": event["event_type"],
                "module_name": "tools",
            },
            "detail_fields": {
                "event_id": event["event_id"],
                "event_time": event["event_time"],
                "tenant_id": event["tenant_id"],
                "region": event["region"],
                "event_type": event["event_type"],
                "payload": event["payload"],
            },
        }
        consumer._pending_queue.put = AsyncMock()
        mock_kafka_msg = MagicMock()
        mock_kafka_msg.topic.return_value = "tools"
        mock_kafka_msg.partition.return_value = 0
        mock_kafka_msg.offset.return_value = 1

        with patch.object(consumer, "_publish_to_dlq") as publish_to_dlq:
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.ANOMALY_DETECTION_ENABLED = False

                await consumer._process_message_body(
                    json.dumps(event).encode("utf-8"), mock_kafka_msg
                )

        publish_to_dlq.assert_not_called()
        consumer.normalizer.normalize.assert_called_once_with(event)
        consumer._pending_queue.put.assert_called_once()

    @pytest.mark.asyncio
    async def test_process_message_milestone_logging(self, consumer):
        """Test milestone logging at 100 events."""
        consumer.validator.validate.return_value = {"event_type": "test"}
        consumer.normalizer.normalize.return_value = {
            "event_id": "e1",
            "status": "success",
        }

        mock_kafka_msg = MagicMock()

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.settings"
        ) as mock_settings:
            mock_settings.ANOMALY_DETECTION_ENABLED = False

            # Process 100 events to trigger milestone
            consumer.events_processed_count = 99
            consumer.first_event_time = 1.0

            await consumer._process_message(
                b'{"event_type": "test"}', mock_kafka_msg
            )

        assert consumer.events_processed_count == 100


class TestCommitterLoop:
    """Tests for _committer_loop method."""

    @pytest.mark.asyncio
    async def test_committer_loop_flushes_on_batch_size(self, consumer):
        """Test committer flushes when batch size reached."""
        consumer.running = True

        # Add items to queue
        for i in range(20):
            await consumer._pending_queue.put(
                PendingBatchItem(
                    normalized_event={"event_id": f"e{i}"},
                    anomaly_data=[],
                    kafka_msg=MagicMock(),
                )
            )

        # Stop after first flush
        async def stop_after_flush():
            await asyncio.sleep(0.1)
            consumer.running = False

        mock_session = AsyncMock()
        mock_session.commit = AsyncMock()

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.AsyncSessionLocal"
        ) as mock_session_local:
            mock_session_local.return_value.__aenter__ = AsyncMock(
                return_value=mock_session
            )
            mock_session_local.return_value.__aexit__ = AsyncMock()
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.BATCH_COMMIT_SIZE = 20
                mock_settings.BATCH_COMMIT_MAX_WAIT_S = 10
                with patch(
                    "reinvention_ai_control_tower.ingestion.consumer.AnomaliesDB"
                ):
                    asyncio.create_task(stop_after_flush())
                    await consumer._committer_loop()

        mock_session.commit.assert_called()

    @pytest.mark.asyncio
    async def test_committer_loop_flushes_on_timeout(self, consumer):
        """Test committer flushes on time-based trigger."""
        consumer.running = True

        # Add one item
        await consumer._pending_queue.put(
            PendingBatchItem(
                normalized_event={"event_id": "e1"},
                anomaly_data=[],
                kafka_msg=MagicMock(),
            )
        )

        async def stop_after_delay():
            await asyncio.sleep(0.2)
            consumer.running = False

        mock_session = AsyncMock()
        mock_session.commit = AsyncMock()

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.AsyncSessionLocal"
        ) as mock_session_local:
            mock_session_local.return_value.__aenter__ = AsyncMock(
                return_value=mock_session
            )
            mock_session_local.return_value.__aexit__ = AsyncMock()
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.BATCH_COMMIT_SIZE = 100
                mock_settings.BATCH_COMMIT_MAX_WAIT_S = 0.1  # Short timeout
                with patch(
                    "reinvention_ai_control_tower.ingestion.consumer.AnomaliesDB"
                ):
                    asyncio.create_task(stop_after_delay())
                    await consumer._committer_loop()

        mock_session.commit.assert_called()

    @pytest.mark.asyncio
    async def test_committer_loop_handles_db_error(self, consumer):
        """Test committer handles database error gracefully."""
        consumer.running = True

        await consumer._pending_queue.put(
            PendingBatchItem(
                normalized_event={"event_id": "e1"},
                anomaly_data=[],
                kafka_msg=MagicMock(),
            )
        )

        async def stop_after_delay():
            await asyncio.sleep(0.2)
            consumer.running = False

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.AsyncSessionLocal"
        ) as mock_session_local:
            mock_session_local.return_value.__aenter__.side_effect = Exception(
                "DB error"
            )
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.BATCH_COMMIT_SIZE = 1
                mock_settings.BATCH_COMMIT_MAX_WAIT_S = 0.1
                with patch(
                    "reinvention_ai_control_tower.ingestion.consumer.AnomaliesDB"
                ):
                    asyncio.create_task(stop_after_delay())
                    # Should not raise exception
                    await consumer._committer_loop()

    @pytest.mark.asyncio
    async def test_committer_loop_with_anomalies(self, consumer):
        """Test committer handles anomaly data correctly."""
        consumer.running = True

        await consumer._pending_queue.put(
            PendingBatchItem(
                normalized_event={"event_id": "e1"},
                anomaly_data=[{"rule_id": "r1", "severity": "high"}],
                kafka_msg=MagicMock(),
            )
        )

        async def stop_after_delay():
            await asyncio.sleep(0.2)
            consumer.running = False

        mock_session = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_anomalies_db = MagicMock()
        mock_anomalies_db.batch_create_anomalies = AsyncMock()

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.AsyncSessionLocal"
        ) as mock_session_local:
            mock_session_local.return_value.__aenter__ = AsyncMock(
                return_value=mock_session
            )
            mock_session_local.return_value.__aexit__ = AsyncMock()
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.BATCH_COMMIT_SIZE = 1
                mock_settings.BATCH_COMMIT_MAX_WAIT_S = 0.1
                with patch(
                    "reinvention_ai_control_tower.ingestion.consumer.AnomaliesDB",
                    return_value=mock_anomalies_db,
                ):
                    asyncio.create_task(stop_after_delay())
                    await consumer._committer_loop()

        mock_anomalies_db.batch_create_anomalies.assert_called()

    @pytest.mark.asyncio
    async def test_committer_loop_commits_kafka_offset(self, consumer):
        """Test committer commits Kafka offset after batch."""
        consumer.running = True
        consumer.consumer = MagicMock()

        mock_kafka_msg = MagicMock()
        await consumer._pending_queue.put(
            PendingBatchItem(
                normalized_event={"event_id": "e1"},
                anomaly_data=[],
                kafka_msg=mock_kafka_msg,
            )
        )

        async def stop_after_delay():
            await asyncio.sleep(0.2)
            consumer.running = False

        mock_session = AsyncMock()
        mock_session.commit = AsyncMock()

        with patch(
            "reinvention_ai_control_tower.ingestion.consumer.AsyncSessionLocal"
        ) as mock_session_local:
            mock_session_local.return_value.__aenter__ = AsyncMock(
                return_value=mock_session
            )
            mock_session_local.return_value.__aexit__ = AsyncMock()
            with patch(
                "reinvention_ai_control_tower.ingestion.consumer.settings"
            ) as mock_settings:
                mock_settings.BATCH_COMMIT_SIZE = 1
                mock_settings.BATCH_COMMIT_MAX_WAIT_S = 0.1
                with patch(
                    "reinvention_ai_control_tower.ingestion.consumer.AnomaliesDB"
                ):
                    asyncio.create_task(stop_after_delay())
                    await consumer._committer_loop()

        consumer.consumer.commit.assert_called_with(mock_kafka_msg)


class TestStop:
    """Tests for stop method."""

    @pytest.mark.asyncio
    async def test_stop_closes_consumer(self, consumer):
        """Test stop closes Kafka consumer."""
        consumer.consumer = MagicMock()
        consumer.running = True

        await consumer.stop()

        assert consumer.running is False
        consumer.consumer.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_stop_without_consumer(self, consumer):
        """Test stop works without consumer."""
        consumer.consumer = None
        consumer.running = True

        await consumer.stop()

        assert consumer.running is False


class TestPendingBatchItem:
    """Tests for PendingBatchItem dataclass."""

    def test_pending_batch_item_creation(self):
        """Test PendingBatchItem can be created."""
        mock_kafka_msg = MagicMock()
        item = PendingBatchItem(
            normalized_event={"event_id": "e1"},
            anomaly_data=[{"rule_id": "r1"}],
            kafka_msg=mock_kafka_msg,
        )

        assert item.normalized_event == {"event_id": "e1"}
        assert item.anomaly_data == [{"rule_id": "r1"}]
        assert item.kafka_msg == mock_kafka_msg
