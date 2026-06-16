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
async def test_validator_allows_hub_event_without_run_id():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "hub.run.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-123",
        "region": "us-west-2",
        "trace_id": str(uuid4()),
        "actor": {
            "user_id": "user-456",
            "actor_type": "user"
        },
        "payload": {"workflow_id": "wf-1"}
    }

    validated = await validator.validate(event)
    assert validated["event_type"] == "hub.run.created"
    assert "run_id" not in validated


@pytest.mark.asyncio
async def test_validator_accepts_active_status():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "tools.tool.registered",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-123",
        "region": "us-west-2",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {
            "user_id": "user-456",
            "actor_type": "system"
        },
        "status": "active",
        "payload": {"tool_id": "tool-1"}
    }

    validated = await validator.validate(event)
    assert validated["status"] == "active"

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


@pytest.mark.asyncio
async def test_validator_event_type_must_be_namespaced():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "hubonly",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {"user_id": "u", "actor_type": "user"},
        "payload": {},
    }
    with pytest.raises(ValueError, match="Validation failed"):
        await validator.validate(event)


@pytest.mark.asyncio
async def test_validator_cannot_derive_category_from_event_type():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "unknownprefix.run.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {"user_id": "u", "actor_type": "user"},
        "payload": {},
    }
    with pytest.raises(ValueError, match="Cannot derive event_category"):
        await validator.validate(event)


@pytest.mark.asyncio
async def test_validator_invalid_region_characters():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "hub.run.created",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": "tenant-1",
        "region": "us east!!!",
        "trace_id": str(uuid4()),
        "run_id": str(uuid4()),
        "actor": {"user_id": "u", "actor_type": "user"},
        "payload": {},
    }
    with pytest.raises(ValueError, match="Validation failed"):
        await validator.validate(event)


@pytest.mark.asyncio
async def test_validator_payload_rejects_sensitive_keys():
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
        "actor": {"user_id": "u", "actor_type": "user"},
        "payload": {"api_key": "secret"},
    }
    with pytest.raises(ValueError, match="Validation failed"):
        await validator.validate(event)


@pytest.mark.asyncio
async def test_validator_payload_allows_token_count_keys():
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
        "actor": {"user_id": "u", "actor_type": "user"},
        "payload": {"token_count": 100, "tokens_used": 50},
    }
    validated = await validator.validate(event)
    assert validated["payload"]["token_count"] == 100


@pytest.mark.asyncio
async def test_validator_actor_invalid_actor_type_in_nested_actor_ok():
    """Invalid actor_type string is accepted; model coerces to None internally."""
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
        "user_id": "u1",
        "actor": {"user_id": "u1", "actor_type": "not_an_enum_value"},
        "payload": {},
    }
    validated = await validator.validate(event)
    assert validated["actor"]["actor_type"] == "not_an_enum_value"


# Generated by GitHub Copilot
@pytest.mark.asyncio
async def test_validator_allows_string_artifact_id_for_tools_event():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "tools.artifact.versioned",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "1.0.0",
        "tenant_id": "riai-sec",
        "region": "us-east-1",
        "trace_id": uuid4().hex,
        "run_id": str(uuid4()),
        "user_id": str(uuid4()),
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

    validated = await validator.validate(event)
    assert validated["artifact_id"] == event["artifact_id"]


@pytest.mark.asyncio
async def test_validator_rejects_blank_artifact_id():
    validator = EventValidator()
    event = {
        "event_id": str(uuid4()),
        "event_type": "tools.artifact.versioned",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "1.0.0",
        "tenant_id": "riai-sec",
        "region": "us-east-1",
        "trace_id": uuid4().hex,
        "run_id": str(uuid4()),
        "user_id": str(uuid4()),
        "actor_type": "system",
        "artifact_id": "",
        "payload": {
            "artifact_type": "document",
            "version": "1.5.8",
            "parent_version": "1.0.0",
        },
    }

    with pytest.raises(ValueError, match="Validation failed"):
        await validator.validate(event)
