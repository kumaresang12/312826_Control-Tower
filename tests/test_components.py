import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from reinvention_ai_control_tower.ingestion.storage.raw_archive import RawArchive
from reinvention_ai_control_tower.ingestion.storage.normalized_store import NormalizedStore
from reinvention_ai_control_tower.core.metrics import MetricsCollector
from reinvention_ai_control_tower.config import settings

@pytest.mark.asyncio
async def test_raw_archive_key_generation():
    """Test S3 key generation logic"""
    # Mock S3Client
    mock_s3_client = AsyncMock()
    
    with patch('reinvention_ai_control_tower.ingestion.storage.raw_archive.S3Client', return_value=mock_s3_client):
        archive = RawArchive()
        
        event = {
            "event_id": "evt-123",
            "tenant_id": "tenant-abc",
            "region": "us-west",
            "event_time": "2023-10-27T10:00:00Z",
            "data": "some-data"
        }
        
        # Store
        key = await archive.store(event)
        
        # Verify Key Format: {tenant_id}/{region}/{date}/{event_id}.json
        expected_key = "tenant-abc/us-west/2023-10-27/evt-123.json"
        assert key == expected_key
        
        # Verify Upload called
        mock_s3_client.upload_object.assert_called_once()
        call_args = mock_s3_client.upload_object.call_args[1]
        assert call_args['key'] == expected_key
        assert call_args['bucket'] == settings.S3_BUCKET

def test_metrics_collector_creation():
    """Test metrics are initialized correctly"""
    # Patch prometheus classes since they register globally and might conflict
    with patch('reinvention_ai_control_tower.core.metrics.Counter'), \
         patch('reinvention_ai_control_tower.core.metrics.Histogram'), \
         patch('reinvention_ai_control_tower.core.metrics.Gauge'):
         
        collector = MetricsCollector(namespace="test_ns")
        
        # Verify default metrics are created
        assert "requests_total" in collector._counters
        assert "request_duration_seconds" in collector._histograms
        assert "active_connections" in collector._gauges

def test_metrics_increment():
    """Test incrementing a counter"""
    with patch('reinvention_ai_control_tower.core.metrics.Counter') as MockCounter, \
         patch('reinvention_ai_control_tower.core.metrics.Histogram'), \
         patch('reinvention_ai_control_tower.core.metrics.Gauge'):
        
        # Setup mock counter instance
        mock_counter_instance = MagicMock()
        MockCounter.return_value = mock_counter_instance
        
        collector = MetricsCollector()
        
        # Increment known metric
        collector.increment("requests_total", labels={"status": "200"})
        
        # Verify prometheus interaction
        mock_counter_instance.labels.assert_called_once_with(status="200")
        mock_counter_instance.labels.return_value.inc.assert_called_once()

def test_metrics_unknown_metric():
    """Test handling of unknown metrics doesn't crash"""
    with patch('reinvention_ai_control_tower.core.metrics.Counter'), \
         patch('reinvention_ai_control_tower.core.metrics.Histogram'), \
         patch('reinvention_ai_control_tower.core.metrics.Gauge'):
         
        collector = MetricsCollector()
        
        # Should log warning but not raise exception
        collector.increment("non_existent_metric")

@pytest.mark.asyncio
async def test_normalized_store_success():
    """Test successful storage in DB"""
    mock_events_db = AsyncMock()
    mock_session = AsyncMock()
    
    # Mock get_db async generator
    async def mock_get_db():
        yield mock_session

    with patch('reinvention_ai_control_tower.ingestion.storage.normalized_store.NormalizedEventsDB', return_value=mock_events_db), \
         patch('reinvention_ai_control_tower.ingestion.storage.normalized_store.get_db', side_effect=mock_get_db):
         
        store = NormalizedStore()
        event = {"event_id": "evt-1", "data": "test"}
        
        mock_events_db.store_event.return_value = "evt-1"
        
        result = await store.store(event)
        
        assert result == "evt-1"
        mock_events_db.store_event.assert_called_once_with(
            session=mock_session,
            event_data=event
        )

def test_connectors_client_instantiation():
    """Test integration clients can be instantiated"""
    from reinvention_ai_control_tower.integration.connectors.connectors_client import ConnectorsClient
    
    with patch('reinvention_ai_control_tower.integration.connectors.connectors_client.SecretsService'):
        client = ConnectorsClient()
        assert client.base_url is not None
