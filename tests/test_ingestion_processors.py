
import pytest
from datetime import datetime, timezone
from reinvention_ai_control_tower.ingestion.processors.hub_processor import HubProcessor
from reinvention_ai_control_tower.ingestion.processors.connectors_processor import ConnectorsProcessor
from reinvention_ai_control_tower.ingestion.processors.tools_processor import ToolsProcessor
from reinvention_ai_control_tower.ingestion.processors.marketplace_processor import MarketplaceProcessor

@pytest.mark.asyncio
async def test_hub_processor_normalization():
    processor = HubProcessor()
    event = {
        "event_type": "hub.run.completed",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "trace-123",
        "run_id": "run-abc",
        "step_id": "step-bfs",
        "payload": {
            "workflow_id": "wf-xyz",
            "status": "completed",
            "latency_ms": 150,
            "token_usage": {"total_tokens": 500},
            "byte_count": 2048
        }
    }
    
    normalized = await processor.normalize(event)
    
    assert normalized["event_category"] == "hub"
    assert normalized["run_id"] == "run-abc"
    assert normalized["workflow_id"] == "wf-xyz"
    assert normalized["status"] == "completed"
    assert normalized["latency_ms"] == 150
    assert normalized["token_count"] == 500
    assert normalized["byte_count"] == 2048
    assert "payload_summary" in normalized

@pytest.mark.asyncio
async def test_connectors_processor_normalization():
    processor = ConnectorsProcessor()
    event = {
        "event_type": "connectors.invocation.success",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "trace-123",
        "invocation_id": "inv-789",
        "payload": {
            "connector_id": "conn-slack",
            "latency_ms": 200,
            "status": "completed"
        }
    }
    
    normalized = await processor.normalize(event)
    
    assert normalized["event_category"] == "connectors"
    assert normalized["connector_id"] == "conn-slack"
    assert normalized["status"] == "completed"
    assert normalized["latency_ms"] == 200

@pytest.mark.asyncio
async def test_tools_processor_normalization():
    processor = ToolsProcessor()
    event = {
        "event_type": "tools.execution.failed",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "trace-123",
        "payload": {
            "tool_id": "tool-search",
            "error_code": "TIMEOUT",
            "error_message": "Search timed out",
            "latency_ms": 5000
        }
    }
    
    normalized = await processor.normalize(event)
    
    assert normalized["event_category"] == "tools"
    assert normalized["tool_id"] == "tool-search"
    assert normalized["status"] == "failure"
    assert normalized["error_code"] == "TIMEOUT"
    assert normalized["error_message"] == "Search timed out"

@pytest.mark.asyncio
async def test_memory_processor_normalization():
    from reinvention_ai_control_tower.ingestion.processors.memory_processor import MemoryProcessor
    processor = MemoryProcessor()
    event = {
        "event_type": "memory.store.completed",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "trace-123",
        "run_id": "run-123",
        "payload": {
            "memory_id": "mem-123",
            "operation": "store",
            "latency_ms": 50,
            "status": "completed",
            "byte_count": 1024
        }
    }
    
    normalized = await processor.normalize(event)
    
    assert normalized["event_category"] == "memory"
    assert normalized["memory_id"] == "mem-123"
    assert normalized["status"] == "completed"
    assert normalized["latency_ms"] == 50
    assert normalized["byte_count"] == 1024
    assert normalized["payload_summary"]["operation"] == "store"

@pytest.mark.asyncio
async def test_canvas_processor_normalization():
    from reinvention_ai_control_tower.ingestion.processors.canvas_processor import CanvasProcessor
    processor = CanvasProcessor()
    event = {
        "event_type": "canvas.document.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "trace-123",
        "payload": {
            "document_id": "doc-abc",
            "title": "New Doc",
            "status": "completed",
            "byte_count": 512,
            "latency_ms": 75
        }
    }
    
    normalized = await processor.normalize(event)
    
    assert normalized["event_category"] == "canvas"
    assert normalized["document_id"] == "doc-abc"
    assert normalized["status"] == "completed"
    assert normalized["payload_summary"]["title"] == "New Doc"
    assert normalized["byte_count"] == 512
    assert normalized["latency_ms"] == 75

@pytest.mark.asyncio
async def test_marketplace_processor_normalization():
    processor = MarketplaceProcessor()
    event = {
        "event_type": "marketplace.asset.installed",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "trace-123",
        "payload": {
            "asset_id": "asset-999",
            "operation": "install",
            "version": "v1.2.0",
            "latency_ms": 1200,
            "status": "success",
            "byte_count": 5242880  # 5MB
        }
    }
    
    normalized = await processor.normalize(event)
    
    assert normalized["event_category"] == "marketplace"
    assert normalized["asset_id"] == "asset-999"
    assert normalized["status"] == "completed"
    assert normalized["latency_ms"] == 1200
    assert normalized["byte_count"] == 5242880
    assert normalized["payload_summary"]["operation"] == "install"
    assert normalized["payload_summary"]["version"] == "v1.2.0"

@pytest.mark.asyncio
async def test_processor_edge_cases():
    processor = HubProcessor()
    
    # CASE 1: Empty payload
    event_empty = {
        "event_type": "hub.run.unknown",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "payload": {}
    }
    norm_empty = await processor.normalize(event_empty)
    assert norm_empty["status"] == "pending"  # Default status
    assert norm_empty["payload_summary"] == {}
    
    # CASE 2: Status inference from event_type
    event_fail = {
        "event_type": "hub.run.failed",
        "payload": {"error_code": "500"}
    }
    norm_fail = await processor.normalize(event_fail)
    assert norm_fail["status"] == "failure"
    
    # CASE 3: Missing optional fields
    event_partial = {
        "event_type": "hub.run.completed",
        "run_id": "run-1",
        "payload": {}
    }
    norm_partial = await processor.normalize(event_partial)
    assert norm_partial["run_id"] == "run-1"
    assert norm_partial["status"] == "completed"  # Inferred from event_type
    assert norm_partial.get("latency_ms") is None  # Should be missing/None

@pytest.mark.asyncio
async def test_tools_processor_artifact_extraction():
    processor = ToolsProcessor()
    event = {
        "event_type": "tools.artifact.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "trace-123",
        "payload": {
            "tool_id": "generator",
            "artifact_id": "s3://bucket/file.md",
            "artifact_size_bytes": 1024
        }
    }
    
    normalized = await processor.normalize(event)
    
    assert normalized["event_category"] == "tools"
    assert normalized["payload_summary"]["artifact_id"] == "s3://bucket/file.md"
    assert normalized["payload_summary"]["artifact_size_bytes"] == 1024

@pytest.mark.asyncio
async def test_hub_processor_correlation_keys():
    """Test that HubProcessor correctly extracts correlation keys (ADR-002)"""
    processor = HubProcessor()
    event = {
        "event_type": "hub.run.completed",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
        "run_id": "run-uuid-123",
        "step_id": "step-uuid-456",
        "invocation_id": "inv-uuid-789",
        "actor": {"user_id": "user-alice", "actor_type": "user"},
        "payload": {
            "workflow_id": "wf-xyz",
            "status": "completed",
            "byte_count": 5120
        }
    }
    
    normalized = await processor.normalize(event)
    
    # Correlation keys
    assert normalized["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert normalized["run_id"] == "run-uuid-123"
    assert normalized["step_id"] == "step-uuid-456"
    assert normalized["invocation_id"] == "inv-uuid-789"
    assert normalized["byte_count"] == 5120
    
    # Actor extraction
    assert normalized["user_id"] == "user-alice"
    assert normalized["actor_type"] == "user"

@pytest.mark.asyncio
async def test_connectors_processor_correlation_keys():
    """Test that ConnectorsProcessor correctly extracts correlation keys (ADR-002)"""
    processor = ConnectorsProcessor()
    event = {
        "event_type": "connectors.call.completed",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": "trace-abc",
        "run_id": "run-123",
        "step_id": "step-456",
        "invocation_id": "inv-789",
        "actor": {"user_id": "system", "actor_type": "system"},
        "payload": {
            "connector_id": "salesforce_v1",
            "latency_ms": 245,
            "status": "completed",
            "byte_count": 24500
        }
    }
    
    normalized = await processor.normalize(event)
    
    # Correlation keys (from event and payload)
    assert normalized["trace_id"] == "trace-abc"
    assert normalized["run_id"] == "run-123"
    assert normalized["step_id"] == "step-456"
    assert normalized["invocation_id"] == "inv-789"
    
    # Actor extraction
    assert normalized["user_id"] == "system"
    assert normalized["actor_type"] == "system"
    assert normalized["byte_count"] == normalized["payload_summary"]["byte_count"] == 24500

@pytest.mark.asyncio
async def test_actor_extraction_defaults():
    """Test that actor defaults to system when not provided"""
    processor = HubProcessor()
    event = {
        "event_type": "hub.run.created",
        "tenant_id": "tenant-1",
        "payload": {"run_id": "run-1"}
        # No actor field
    }
    
    normalized = await processor.normalize(event)
    
    # Default actor
    assert normalized["user_id"] is None
    assert normalized["actor_type"] == "system"
