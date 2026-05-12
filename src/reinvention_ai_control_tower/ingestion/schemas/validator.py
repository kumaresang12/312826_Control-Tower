"""
Stage 3 payload schema validator.

Pipeline stages:
  Stage 1 — EventEnvelope (Pydantic):  envelope structure, required top-level fields
  Stage 2 — ModuleSchemaValidator:     module + source combination allowlist
  Stage 3 — PayloadSchemaValidator:    per-event-type payload field validation  ← THIS FILE

Usage:
    validator = PayloadSchemaValidator()

    result = validator.validate(event_type="memory.ingestion.completed", payload={...})
    if result.is_valid:
        typed_payload = result.validated        # fully-typed Pydantic model instance
    else:
        logger.warning("payload validation failed", extra={"errors": result.errors})
        # still store the raw payload; extra='allow' means known-good fields pass through
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Optional, Type

from pydantic import ValidationError

from .base import BasePayload
from .registry import PAYLOAD_REGISTRY

logger = logging.getLogger(__name__)


@dataclass
class ValidationResult:
    is_valid: bool
    validated: Optional[BasePayload] = None
    errors: list[dict[str, Any]] = field(default_factory=list)
    event_type: str = ""
    known_type: bool = True


class PayloadSchemaValidator:
    """
    Validates event payloads against their registered Pydantic schema.

    Behaviour:
    - Known event_type + valid payload  → is_valid=True, validated model returned
    - Known event_type + invalid payload → is_valid=False, errors list populated
    - Unknown event_type                → is_valid=True, known_type=False
      (unknown types are not rejected — forward compatibility for new emitters)
    """

    def __init__(self, strict: bool = False) -> None:
        self._strict = strict  # True: raise on unknown types instead of passing through

    def validate(self, event_type: str, payload: dict[str, Any]) -> ValidationResult:
        model_cls: Optional[Type[BasePayload]] = PAYLOAD_REGISTRY.get(event_type)

        if model_cls is None:
            if self._strict:
                return ValidationResult(
                    is_valid=False,
                    event_type=event_type,
                    known_type=False,
                    errors=[{"msg": f"No schema registered for event_type '{event_type}'"}],
                )
            logger.debug("payload_schema_validator: unknown event_type=%s, passing through", event_type)
            return ValidationResult(is_valid=True, event_type=event_type, known_type=False)

        try:
            validated = model_cls.model_validate(payload)
            return ValidationResult(is_valid=True, validated=validated, event_type=event_type)
        except ValidationError as exc:
            errors = exc.errors(include_url=False)
            logger.warning(
                "payload_schema_validator: validation failed event_type=%s errors=%s",
                event_type,
                errors,
            )
            return ValidationResult(is_valid=False, event_type=event_type, errors=errors)

    def validate_many(
        self, event_type: str, payloads: list[dict[str, Any]]
    ) -> list[ValidationResult]:
        return [self.validate(event_type, p) for p in payloads]

    @staticmethod
    def registered_types() -> list[str]:
        return sorted(PAYLOAD_REGISTRY.keys())
