"""
Payload schemas for LLM usage events.

Cross-cutting — emitted by any module that calls an LLM.
Registered under both "llm.usage.recorded" and "tools.llm.usage.recorded".
"""
from __future__ import annotations

from typing import Any, Optional

from .base import BasePayload


class LlmUsageRecorded(BasePayload):
    """
    llm.usage.recorded  /  tools.llm.usage.recorded

    Field names follow the actual emitter format from the Tools module.
    Extra fields are allowed (extra='allow' on BasePayload) for forward-compat.
    """
    idempotency_key: str
    tenant_id: str

    # Model / provider
    model_name: Optional[str] = None        # e.g. "claude-opus-4-6"
    provider: Optional[str] = None          # e.g. "ms_foundry", "anthropic"

    # Token counts
    input_tokens: Optional[int] = None      # prompt tokens
    output_tokens: Optional[int] = None     # completion tokens
    total_tokens: Optional[int] = None

    # Latency / cost
    end_to_end_latency_ms: Optional[int] = None
    cost_usd: Optional[Any] = None          # float, "NA", or null
    cost_status: Optional[str] = None       # e.g. "not_available", "estimated"

    # Linkage
    module_name: Optional[str] = None       # emitting module
    operation_name: Optional[str] = None    # function/node that called the LLM
    tool_id: Optional[str] = None
    source_event_id: Optional[str] = None
    request_id: Optional[str] = None        # LLM API request ID

    # Outcome
    outcome: Optional[str] = None           # "success" | "error"
    error_type: Optional[str] = None

    # Additional metadata dict (stop_reason, client, phase, etc.)
    metadata: Optional[dict[str, Any]] = None
