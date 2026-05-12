"""
Payload schemas for llm.usage.recorded events.

This event is cross-cutting — emitted by any module that calls an LLM.
The envelope uses a special form: no module_name, idempotency_key lives
inside the payload rather than the envelope.
"""
from __future__ import annotations

from typing import Optional

from .base import BasePayload


class LlmUsageRecorded(BasePayload):
    """
    llm.usage.recorded  (also tools.llm.usage.recorded from the Tools module)

    Envelope shape differs from regular events:
      - module_name is absent (or set to the emitting module for tools variant)
      - idempotency_key is a field in the payload itself
    """
    idempotency_key: str
    purpose: str
    llm_model: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    cost_usd: Optional[float] = None
    input_cost_usd: Optional[float] = None
    output_cost_usd: Optional[float] = None
    node_name: Optional[str] = None
    latency_ms: int
    tenant_id: str
