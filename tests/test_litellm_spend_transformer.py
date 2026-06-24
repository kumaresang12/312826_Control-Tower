"""
Unit tests for LiteLLMSpendTransformer.

Covers timestamp parsing, token casting, tag parsing, correlation ID priority,
tenant resolution, user identification, and the overall output shape.
"""

import uuid
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from reinvention_ai_control_tower.ingestion.processors.litellm_spend_transformer import (
    LiteLLMSpendTransformer,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _base_log(**overrides) -> dict:
    """Minimal valid SpendLog row."""
    log = {
        "request_id": "req-111",
        "model": "azure/gpt-4o",
        "custom_llm_provider": None,
        "prompt_tokens": 100,
        "completion_tokens": 50,
        "total_tokens": 150,
        "spend": 0.003,
        "startTime": datetime(2024, 6, 1, 12, 0, 0, tzinfo=timezone.utc),
        "endTime": datetime(2024, 6, 1, 12, 0, 1, tzinfo=timezone.utc),
        "user": "user-a",
        "end_user": None,
        "organization_id": "org-1",
        "team_id": "team-acme",
        "session_id": "sess-xyz",
        "status": "success",
        "request_duration_ms": 1000,
        "request_tags": None,
        "metadata": {},
        "api_key": None,
        "cache_hit": False,
        "call_type": "acompletion",
    }
    log.update(overrides)
    return log


# ---------------------------------------------------------------------------
# Output shape
# ---------------------------------------------------------------------------

def test_output_contains_required_top_level_keys():
    result = LiteLLMSpendTransformer.transform(_base_log(), tenant_id="acme")
    for key in ("event_id", "event_type", "event_category", "event_time",
                "schema_version", "tenant_id", "region", "trace_id",
                "user_id", "actor_type", "status", "payload"):
        assert key in result, f"missing key: {key}"


def test_output_contains_required_payload_keys():
    result = LiteLLMSpendTransformer.transform(_base_log(), tenant_id="acme")
    payload = result["payload"]
    for key in ("litellm_request_id", "model_name", "provider", "input_tokens",
                "output_tokens", "total_tokens", "spend_usd", "team_id"):
        assert key in payload, f"missing payload key: {key}"


def test_event_type_is_fixed():
    result = LiteLLMSpendTransformer.transform(_base_log(), tenant_id="acme")
    assert result["event_type"] == "litellm.spend.recorded"
    assert result["event_category"] == "litellm"


def test_event_id_uses_request_id():
    result = LiteLLMSpendTransformer.transform(_base_log(), tenant_id="acme")
    assert result["event_id"] == "req-111"


def test_event_id_falls_back_to_uuid_when_missing():
    result = LiteLLMSpendTransformer.transform(_base_log(request_id=None), tenant_id="acme")
    # Should be a valid UUID string
    assert uuid.UUID(result["event_id"])


# ---------------------------------------------------------------------------
# Timestamp parsing
# ---------------------------------------------------------------------------

def test_starttime_datetime_object_preserved():
    ts = datetime(2024, 3, 15, 8, 30, 0, tzinfo=timezone.utc)
    result = LiteLLMSpendTransformer.transform(_base_log(startTime=ts), tenant_id="acme")
    assert "2024-03-15T08:30:00" in result["event_time"]


def test_starttime_iso_string_parsed():
    result = LiteLLMSpendTransformer.transform(
        _base_log(startTime="2024-03-15T08:30:00Z"), tenant_id="acme"
    )
    assert "2024-03-15T08:30:00" in result["event_time"]


def test_starttime_iso_string_with_offset_parsed():
    result = LiteLLMSpendTransformer.transform(
        _base_log(startTime="2024-03-15T08:30:00+00:00"), tenant_id="acme"
    )
    assert "2024-03-15T08:30:00" in result["event_time"]


def test_starttime_none_falls_back_to_now():
    before = datetime.now(timezone.utc)
    result = LiteLLMSpendTransformer.transform(_base_log(startTime=None), tenant_id="acme")
    after = datetime.now(timezone.utc)
    parsed = datetime.fromisoformat(result["event_time"])
    assert before <= parsed <= after


def test_naive_starttime_gets_utc():
    naive = datetime(2024, 6, 1, 12, 0, 0)  # no tzinfo
    result = LiteLLMSpendTransformer.transform(_base_log(startTime=naive), tenant_id="acme")
    parsed = datetime.fromisoformat(result["event_time"])
    assert parsed.tzinfo is not None


# ---------------------------------------------------------------------------
# Token casting
# ---------------------------------------------------------------------------

def test_integer_tokens_passthrough():
    result = LiteLLMSpendTransformer.transform(
        _base_log(prompt_tokens=10, completion_tokens=20, total_tokens=30),
        tenant_id="acme",
    )
    assert result["payload"]["input_tokens"] == 10
    assert result["payload"]["output_tokens"] == 20
    assert result["payload"]["total_tokens"] == 30


def test_string_tokens_are_cast():
    result = LiteLLMSpendTransformer.transform(
        _base_log(prompt_tokens="128", completion_tokens="64", total_tokens="192"),
        tenant_id="acme",
    )
    assert result["payload"]["input_tokens"] == 128
    assert result["payload"]["output_tokens"] == 64
    assert result["payload"]["total_tokens"] == 192


def test_decimal_tokens_are_cast():
    result = LiteLLMSpendTransformer.transform(
        _base_log(prompt_tokens=Decimal("100"), completion_tokens=Decimal("50"), total_tokens=Decimal("150")),
        tenant_id="acme",
    )
    assert result["payload"]["input_tokens"] == 100
    assert result["payload"]["output_tokens"] == 50
    assert result["payload"]["total_tokens"] == 150


def test_null_tokens_default_to_zero():
    result = LiteLLMSpendTransformer.transform(
        _base_log(prompt_tokens=None, completion_tokens=None, total_tokens=None),
        tenant_id="acme",
    )
    assert result["payload"]["input_tokens"] == 0
    assert result["payload"]["output_tokens"] == 0
    assert result["payload"]["total_tokens"] == 0


def test_total_tokens_falls_back_to_sum_when_zero():
    result = LiteLLMSpendTransformer.transform(
        _base_log(prompt_tokens=40, completion_tokens=60, total_tokens=0),
        tenant_id="acme",
    )
    assert result["payload"]["total_tokens"] == 100


def test_invalid_token_string_defaults_to_zero():
    result = LiteLLMSpendTransformer.transform(
        _base_log(prompt_tokens="not-a-number", completion_tokens=None, total_tokens=None),
        tenant_id="acme",
    )
    assert result["payload"]["input_tokens"] == 0


# ---------------------------------------------------------------------------
# request_tags parsing
# ---------------------------------------------------------------------------

def test_request_tags_as_dict():
    result = LiteLLMSpendTransformer.transform(
        _base_log(request_tags={"feature": "chat", "env": "prod"}),
        tenant_id="acme",
    )
    assert result["payload"]["feature"] == "chat"
    assert result["payload"]["environment"] == "prod"


def test_request_tags_as_list_of_colon_pairs():
    result = LiteLLMSpendTransformer.transform(
        _base_log(request_tags=["feature:search", "env:dev"]),
        tenant_id="acme",
    )
    assert result["payload"]["feature"] == "search"
    assert result["payload"]["environment"] == "dev"


def test_request_tags_list_ignores_entries_without_colon():
    result = LiteLLMSpendTransformer.transform(
        _base_log(request_tags=["no-colon-here", "feature:rag"]),
        tenant_id="acme",
    )
    assert result["payload"]["feature"] == "rag"


def test_request_tags_list_merges_with_metadata_request_tags():
    result = LiteLLMSpendTransformer.transform(
        _base_log(
            request_tags=["feature:new"],
            metadata={"request_tags": {"env": "staging"}},
        ),
        tenant_id="acme",
    )
    assert result["payload"]["feature"] == "new"
    assert result["payload"]["environment"] == "staging"


def test_request_tags_none_gives_empty_feature():
    result = LiteLLMSpendTransformer.transform(
        _base_log(request_tags=None, metadata={}),
        tenant_id="acme",
    )
    assert result["payload"]["feature"] is None
    assert result["payload"]["environment"] is None


# ---------------------------------------------------------------------------
# Correlation ID priority
# ---------------------------------------------------------------------------

def test_correlation_id_prefers_metadata_correlation_key():
    result = LiteLLMSpendTransformer.transform(
        _base_log(metadata={"ih_correlation_id": "corr-from-metadata"}),
        tenant_id="acme",
    )
    assert result["trace_id"] == "corr-from-metadata"


def test_correlation_id_accepts_any_module_correlation_key():
    result = LiteLLMSpendTransformer.transform(
        _base_log(metadata={"memory_correlation_id": "corr-memory"}),
        tenant_id="acme",
    )
    assert result["trace_id"] == "corr-memory"


def test_correlation_id_falls_back_to_request_tags_trace_id():
    result = LiteLLMSpendTransformer.transform(
        _base_log(
            metadata={},
            request_tags={"trace_id": "trace-from-tags"},
            session_id=None,
        ),
        tenant_id="acme",
    )
    assert result["trace_id"] == "trace-from-tags"


def test_correlation_id_falls_back_to_session_id():
    result = LiteLLMSpendTransformer.transform(
        _base_log(metadata={}, request_tags=None, session_id="sess-fallback"),
        tenant_id="acme",
    )
    assert result["trace_id"] == "sess-fallback"


def test_correlation_id_generates_uuid_when_all_missing():
    result = LiteLLMSpendTransformer.transform(
        _base_log(metadata={}, request_tags=None, session_id=None),
        tenant_id="acme",
    )
    assert uuid.UUID(result["trace_id"])  # valid UUID, not raises


# ---------------------------------------------------------------------------
# Tenant resolution
# ---------------------------------------------------------------------------

def test_team_id_overrides_passed_in_tenant_id():
    result = LiteLLMSpendTransformer.transform(
        _base_log(team_id="team-acme"), tenant_id="fallback-tenant"
    )
    assert result["tenant_id"] == "team-acme"
    assert result["payload"]["team_id"] == "team-acme"


def test_passed_in_tenant_id_used_when_team_id_absent():
    result = LiteLLMSpendTransformer.transform(
        _base_log(team_id=None), tenant_id="acme"
    )
    assert result["tenant_id"] == "acme"


# ---------------------------------------------------------------------------
# User identification
# ---------------------------------------------------------------------------

def test_end_user_preferred_over_user():
    result = LiteLLMSpendTransformer.transform(
        _base_log(user="internal", end_user="real-user"), tenant_id="acme"
    )
    assert result["user_id"] == "real-user"


def test_user_field_used_when_end_user_absent():
    result = LiteLLMSpendTransformer.transform(
        _base_log(user="internal", end_user=None), tenant_id="acme"
    )
    assert result["user_id"] == "internal"


def test_user_defaults_to_litellm_system_when_both_absent():
    result = LiteLLMSpendTransformer.transform(
        _base_log(user=None, end_user=None), tenant_id="acme"
    )
    assert result["user_id"] == "litellm-system"


# ---------------------------------------------------------------------------
# Provider and model
# ---------------------------------------------------------------------------

def test_custom_llm_provider_overrides_model_parsed_provider():
    result = LiteLLMSpendTransformer.transform(
        _base_log(model="gpt-4o", custom_llm_provider="azure"),
        tenant_id="acme",
    )
    assert result["payload"]["provider"] == "azure"


def test_provider_falls_back_to_model_parsed_value_when_custom_absent():
    result = LiteLLMSpendTransformer.transform(
        _base_log(model="azure/gpt-4o", custom_llm_provider=None),
        tenant_id="acme",
    )
    # ModelMapper should extract "azure" from the model string
    assert result["payload"]["provider"] is not None


# ---------------------------------------------------------------------------
# Spend / cost
# ---------------------------------------------------------------------------

def test_spend_is_float():
    result = LiteLLMSpendTransformer.transform(
        _base_log(spend=Decimal("0.00125")), tenant_id="acme"
    )
    assert isinstance(result["payload"]["spend_usd"], float)
    assert abs(result["payload"]["spend_usd"] - 0.00125) < 1e-9


def test_spend_none_defaults_to_zero():
    result = LiteLLMSpendTransformer.transform(
        _base_log(spend=None), tenant_id="acme"
    )
    assert result["payload"]["spend_usd"] == 0.0


# ---------------------------------------------------------------------------
# Region passthrough
# ---------------------------------------------------------------------------

def test_default_region_is_us_east_1():
    result = LiteLLMSpendTransformer.transform(_base_log(), tenant_id="acme")
    assert result["region"] == "us-east-1"


def test_custom_region_is_forwarded():
    result = LiteLLMSpendTransformer.transform(
        _base_log(), tenant_id="acme", region="eu-west-1"
    )
    assert result["region"] == "eu-west-1"


# ---------------------------------------------------------------------------
# Error propagation
# ---------------------------------------------------------------------------

def test_transform_raises_on_unrecoverable_error():
    with pytest.raises(Exception):
        # Pass a non-dict to force an AttributeError inside transform
        LiteLLMSpendTransformer.transform(None, tenant_id="acme")
