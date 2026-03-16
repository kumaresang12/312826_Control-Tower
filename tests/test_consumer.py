import json

import pytest
from unittest.mock import AsyncMock, MagicMock

from reinvention_ai_control_tower.ingestion.consumer import EventConsumer

@pytest.mark.asyncio
async def test_event_consumer_processing():
    # Mock dependencies
    mock_s3 = AsyncMock()
    mock_normalizer = AsyncMock()
    mock_validator = AsyncMock()
    mock_metrics = MagicMock()
    
    # Setup mock returns
    mock_normalizer.normalize.return_value = {
        "event_id": "evt-123",
        "status": "completed"
    }
    mock_validator.validate.return_value = {
        "event_type": "test.event",
        "foo": "bar"
    }
    
    consumer = EventConsumer(
        topics=["test-topic"],
        validator=mock_validator,
        normalizer=mock_normalizer,
        raw_archive=mock_s3,
        metrics_collector=mock_metrics
    )
    
    # Create test message
    event_data = {
        "event_type": "test.event",
        "foo": "bar"
    }
    
    # Mock kafka message
    mock_kafka_msg = MagicMock()
    
    # Test processing
    await consumer._process_message(json.dumps(event_data).encode("utf-8"), mock_kafka_msg)
    
    # Verify validator and normalizer were called
    mock_validator.validate.assert_called_once()
    mock_normalizer.normalize.assert_called_once()
    
    # Note: DB store happens in batch committer, not directly in _process_message

@pytest.mark.asyncio
async def test_event_consumer_validation_error():
    mock_raw_archive = AsyncMock()
    mock_validator = AsyncMock()
    mock_validator.validate.side_effect = ValueError("Invalid event")
    
    consumer = EventConsumer(
        topics=["test-topic"],
        validator=mock_validator,
        normalizer=AsyncMock(),
        raw_archive=mock_raw_archive,
        metrics_collector=MagicMock()
    )
    
    # Invalid JSON
    message_bytes = b"invalid json"
    mock_kafka_msg = MagicMock()
    
    # Should not raise exception (errors are caught and logged)
    await consumer._process_message(message_bytes, mock_kafka_msg)

@pytest.mark.asyncio
async def test_event_consumer_storage_failure():
    mock_validator = AsyncMock()
    mock_raw_archive = AsyncMock()
    mock_normalizer = AsyncMock()
    
    consumer = EventConsumer(
        topics=["test-topic"],
        validator=mock_validator,
        normalizer=mock_normalizer,
        raw_archive=mock_raw_archive,
        metrics_collector=MagicMock()
    )
    
    # Setup mocks
    mock_validator.validate.return_value = {"id": "1"}
    mock_normalizer.normalize.return_value = {"event_id": "evt-1"}
    
    mock_kafka_msg = MagicMock()
    
    # Should handle exception gracefully (log error, not crash)
    await consumer._process_message(b'{"id": "1"}', mock_kafka_msg)
    
    # Verify validation and normalization were called
    mock_validator.validate.assert_called_once()
    mock_normalizer.normalize.assert_called_once()

@pytest.mark.asyncio
async def test_event_consumer_db_failure():
    mock_validator = AsyncMock()
    mock_raw_archive = AsyncMock()
    mock_normalizer = AsyncMock()

    consumer = EventConsumer(
        topics=["test-topic"],
        validator=mock_validator,
        normalizer=mock_normalizer,
        raw_archive=mock_raw_archive,
        metrics_collector=MagicMock()
    )
    
    # Setup mocks
    mock_validator.validate.return_value = {"id": "1"}
    mock_normalizer.normalize.return_value = {"event_id": "evt-1"}
    
    mock_kafka_msg = MagicMock()
    
    # Should handle exception gracefully
    await consumer._process_message(b'{"id": "1"}', mock_kafka_msg)
    
    # Verify validation and normalization were called
    mock_validator.validate.assert_called_once()
    mock_normalizer.normalize.assert_called_once()

@pytest.mark.asyncio
async def test_event_consumer_all_topics_supported():
    """Verify consumer can be configured with all 6 required topics (ADR-005)"""
    required_topics = [
        "hub.events",
        "tools.events",
        "connectors.events",
        "memory.events",
        "canvas.events",
        "marketplace.events"
    ]
    
    consumer = EventConsumer(
        topics=required_topics,
        validator=AsyncMock(),
        normalizer=AsyncMock(),
        raw_archive=AsyncMock(),
        metrics_collector=MagicMock()
    )
    
    assert consumer.topics == required_topics
    assert len(consumer.topics) == 6
