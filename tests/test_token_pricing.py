"""Tests for token pricing, processor cost enrichment, and metric emission."""

import pytest
from datetime import datetime, timezone

from reinvention_ai_control_tower.ingestion.processors.token_pricing import (
    DEFAULT_RATE_USD_PER_TOKEN,
    calculate_token_cost_usd,
    get_rate_usd_per_token,
    is_token_usage_event,
)
from reinvention_ai_control_tower.ingestion.processors.memory_processor import MemoryProcessor
from reinvention_ai_control_tower.ingestion.processors.hub_processor import HubProcessor
from reinvention_ai_control_tower.ingestion.processors.tools_processor import ToolsProcessor
from reinvention_ai_control_tower.core.metrics import MetricsCollector


def test_get_rate_known_model():
    rate = get_rate_usd_per_token("amazon.titan-text-express-v1")
    assert rate == 0.0000013


def test_get_rate_case_insensitive():
    assert get_rate_usd_per_token("AMAZON.TITAN-TEXT-EXPRESS-V1") == 0.0000013


def test_get_rate_unknown_model_uses_default():
    assert get_rate_usd_per_token("some-unknown-model") == DEFAULT_RATE_USD_PER_TOKEN


def test_get_rate_none_uses_default():
    assert get_rate_usd_per_token(None) == DEFAULT_RATE_USD_PER_TOKEN


def test_calculate_cost_basic():
    # 1000 tokens * 0.0000013 = 0.0013 USD
    assert calculate_token_cost_usd(1000, "amazon.titan-text-express-v1") == 0.0013


def test_calculate_cost_unknown_model_uses_default():
    assert calculate_token_cost_usd(1000, "mystery") == round(1000 * DEFAULT_RATE_USD_PER_TOKEN, 8)


def test_calculate_cost_none_tokens_returns_none():
    assert calculate_token_cost_usd(None, "gpt-4") is None


def test_calculate_cost_invalid_tokens_returns_none():
    assert calculate_token_cost_usd("not-a-number", "gpt-4") is None
    assert calculate_token_cost_usd(-5, "gpt-4") is None


def test_is_token_usage_event_matches():
    assert is_token_usage_event("memory.llm.answer.token_usage")
    assert is_token_usage_event("llm.usage.recorded")
    assert is_token_usage_event("memory.arc.entity_selector.token_usage")
    assert not is_token_usage_event("hub.run.completed")
    assert not is_token_usage_event("")
    assert not is_token_usage_event(None)


@pytest.mark.asyncio
async def test_memory_processor_enriches_token_cost():
    processor = MemoryProcessor()
    event = {
        "event_type": "memory.llm.answer.token_usage",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "payload": {
            "purpose": "answer_generation",
            "llm_model": "amazon.titan-text-express-v1",
            "prompt_tokens": 1240,
            "completion_tokens": 183,
            "total_tokens": 1423,
            "latency_ms": 2200,
        },
    }
    normalized = await processor.normalize(event)

    summary = normalized["payload_summary"]
    assert summary["total_tokens"] == 1423
    assert summary["llm_model"] == "amazon.titan-text-express-v1"
    # 1423 * 0.0000013 = 0.00184990 (rounded to 8 dp)
    assert summary["cost_usd"] == round(1423 * 0.0000013, 8)


@pytest.mark.asyncio
async def test_memory_processor_no_cost_for_non_usage_event():
    processor = MemoryProcessor()
    event = {
        "event_type": "memory.ingestion.completed",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "payload": {
            "ingestion_id": "ing-001",
            "chunk_count": 47,
        },
    }
    normalized = await processor.normalize(event)
    assert "cost_usd" not in (normalized.get("payload_summary") or {})


@pytest.mark.asyncio
async def test_hub_processor_enriches_token_cost_on_usage_event():
    processor = HubProcessor()
    event = {
        "event_type": "llm.usage.recorded",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "payload": {
            "model_name": "gpt-4o-mini",
            "total_tokens": 5000,
            "input_tokens": 4000,
            "output_tokens": 1000,
        },
    }
    normalized = await processor.normalize(event)
    summary = normalized["payload_summary"]
    # gpt-4o-mini -> 0.0000004
    assert summary["cost_usd"] == round(5000 * 0.0000004, 8)


@pytest.mark.asyncio
async def test_tools_processor_enriches_token_cost():
    processor = ToolsProcessor()
    event = {
        "event_type": "llm.usage.recorded",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "payload": {
            "model_name": "anthropic.claude-3-haiku",
            "input_tokens": 800,
            "output_tokens": 200,
        },
    }
    normalized = await processor.normalize(event)
    summary = normalized["payload_summary"]
    assert summary["cost_usd"] == round(1000 * 0.00000125, 8)


@pytest.mark.asyncio
async def test_tools_processor_skips_cost_when_total_tokens_explicit_null():
    processor = ToolsProcessor()
    event = {
        "event_type": "llm.usage.recorded",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "payload": {
            "model_name": "anthropic.claude-3-haiku",
            "total_tokens": None,
            "input_tokens": 800,
            "output_tokens": 200,
        },
    }
    normalized = await processor.normalize(event)
    summary = normalized["payload_summary"]
    assert "cost_usd" not in summary


def test_metrics_collector_registers_cost_counters():
    collector = MetricsCollector(namespace="test_pricing")
    assert "platform_token_amount_total" in collector._counters
    assert "platform_token_cost_usd_total" in collector._counters


def test_record_event_kpis_emits_token_cost_metric():
    collector = MetricsCollector(namespace="test_pricing_emit")
    event = {
        "event_type": "memory.llm.answer.token_usage",
        "event_category": "memory",
        "tenant_id": "tenant-7",
        "region": "eu-west-1",
        "status": "completed",
        "payload_summary": {
            "llm_model": "amazon.titan-text-express-v1",
            "total_tokens": 1000,
            "cost_usd": 0.0013,
        },
    }
    collector.record_event_kpis(event)

    cost_counter = collector._counters["platform_token_cost_usd_total"]
    sample_value = cost_counter.labels(
        model="amazon.titan-text-express-v1",
        tenant_id="tenant-7",
        region="eu-west-1",
    )._value.get()
    assert sample_value == pytest.approx(0.0013)

    amount_counter = collector._counters["platform_token_amount_total"]
    sample_amount = amount_counter.labels(
        model="amazon.titan-text-express-v1",
        tenant_id="tenant-7",
        region="eu-west-1",
    )._value.get()
    assert sample_amount == pytest.approx(1000.0)
