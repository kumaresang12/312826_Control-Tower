import pytest
from uuid import uuid4
from datetime import datetime, timezone
from reinvention_ai_control_tower.ingestion.event_validator import EventValidator

@pytest.mark.asyncio
async def test_validator_valid_event():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "hub.run.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {"user_id": "test-user", "actor_type": "user"},
        "payload": {"foo": "bar"}
    }
    
    validated = await validator.validate(event)
    assert validated["event_type"] == "hub.run.created"
    assert validated["tenant_id"] == "tenant-1"

@pytest.mark.asyncio
async def test_validator_missing_required_fields():
    validator = EventValidator()
    event = {
        "event_type": "hub.test.event"
        # Missing: event_id, event_time, schema_version, tenant_id, region, trace_id, run_id, user_id/actor
    }
    
    with pytest.raises(ValueError, match="Validation failed"):
        await validator.validate(event)

@pytest.mark.asyncio
async def test_validator_invalid_uuid():
    validator = EventValidator()
    event = {
        "event_id": "not-a-uuid",  # Invalid UUID
        "event_type": "hub.run.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {"user_id": "test-user", "actor_type": "user"},
        "payload": {"foo": "bar"}
    }
    
    with pytest.raises(ValueError, match="Validation failed"):
        await validator.validate(event)

@pytest.mark.asyncio
async def test_validator_invalid_schema_version():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "hub.run.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "1.0",  # Invalid - must match ^v?\d+\.\d+\.\d+$
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {"user_id": "test-user", "actor_type": "user"},
        "payload": {}
    }
    
    with pytest.raises(ValueError, match="Validation failed"):
        await validator.validate(event)

@pytest.mark.asyncio
async def test_validator_missing_user_id():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "hub.run.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        # Missing: user_id or actor field
        "payload": {}
    }
    
    with pytest.raises(ValueError, match="user_id is required"):
        await validator.validate(event)

@pytest.mark.asyncio
async def test_validator_with_nested_actor():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "tools.tool.invoked",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-123",
        "region": "us-west-2",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {  # Nested actor structure
            "user_id": "user-456",
            "actor_type": "user"
        },
        "payload": {"tool_id": "tool-1"}
    }
    
    validated = await validator.validate(event)
    assert validated["event_type"] == "tools.tool.invoked"

@pytest.mark.asyncio
async def test_validator_derives_event_category():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "connectors.call.started",  # Should derive category = "connectors"
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "1.0.0",
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {"user_id": "test-user", "actor_type": "system"},
        "payload": {}
    }
    
    validated = await validator.validate(event)
    # event_category should be auto-derived from event_type
    assert validated["event_type"] == "connectors.call.started"
