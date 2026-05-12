"""
Module-wise event payload schemas and Stage 3 validator.

Public surface:
    PayloadSchemaValidator  — validate a raw payload dict against its registered schema
    ValidationResult        — result object (is_valid, validated model, errors)
    PAYLOAD_REGISTRY        — dict[event_type_str, Type[BasePayload]]
    BasePayload             — root Pydantic model (extra='allow', str_strip_whitespace)
    TokenUsagePayload       — shared base for LLM token-usage events
"""
from .base import BasePayload, TokenUsagePayload
from .registry import PAYLOAD_REGISTRY
from .validator import PayloadSchemaValidator, ValidationResult

__all__ = [
    "BasePayload",
    "TokenUsagePayload",
    "PAYLOAD_REGISTRY",
    "PayloadSchemaValidator",
    "ValidationResult",
]
