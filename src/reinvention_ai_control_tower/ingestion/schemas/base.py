"""
Shared base types and constraints for all module payload schemas.
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, field_validator


class BasePayload(BaseModel):
    """
    Root for every event payload model.

    extra='allow': unknown fields pass through to the JSONB payload column
    without failing validation — new fields added by emitters never break
    the ingestion pipeline (forward-compatible).
    """

    model_config = ConfigDict(extra="allow", str_strip_whitespace=True)


class TokenUsagePayload(BasePayload):
    """Reusable base for all LLM token-usage events."""

    purpose: str
    llm_model: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    latency_ms: int

    @field_validator("prompt_tokens", "completion_tokens", "total_tokens", "latency_ms", mode="before")
    @classmethod
    def non_negative(cls, v: int) -> int:
        if v < 0:
            raise ValueError("must be >= 0")
        return v
