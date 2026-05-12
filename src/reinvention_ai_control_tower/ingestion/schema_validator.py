"""
Combined schema validator (former Stage 2 + Stage 3).

Runs both checks behind a single call so the consumer pipeline has one
`schema_validation` gate instead of two:

  1. Module JSON Schema  — envelope shape, required envelope keys, payload
                            allOf rules per module (delegates to
                            ModuleSchemaValidator).
  2. Per-event-type Pydantic payload model from the PAYLOAD_REGISTRY
     (delegates to PayloadSchemaValidator in *strict* mode by default so
     unknown event_types are rejected, not passed through).

On failure the SchemaValidationError carries which sub-check failed
("module_schema" or "payload_schema") so the DLQ envelope still reports
the precise sub-cause inside the single `schema_validation` rejection stage.
"""

from __future__ import annotations

import logging
from typing import Any

from reinvention_ai_control_tower.ingestion.module_schema_validator import (
    ModuleSchemaValidator,
)
from reinvention_ai_control_tower.ingestion.schemas import (
    PayloadSchemaValidator,
)

logger = logging.getLogger(__name__)


class SchemaValidationError(ValueError):
    """Raised when either sub-validator rejects an event."""

    def __init__(self, sub_stage: str, error_type: str, detail: str):
        self.sub_stage = sub_stage          # "module_schema" | "payload_schema"
        self.error_type = error_type        # e.g. "ValueError" | "PayloadValidationError"
        self.detail = detail
        super().__init__(f"[{sub_stage}] {error_type}: {detail}")


class SchemaValidator:
    """Single validator that runs module-schema + payload-schema checks."""

    def __init__(self, strict_payload: bool = True) -> None:
        self._module_validator = ModuleSchemaValidator()
        # strict=True → reject unknown event_types instead of passing through.
        self._payload_validator = PayloadSchemaValidator(strict=strict_payload)

    def validate(self, event: dict[str, Any], module_name: str) -> None:
        """
        Run both sub-validators against `event`. Raises SchemaValidationError
        on the first failure encountered.
        """
        # 1. Module JSON Schema
        try:
            self._module_validator.validate(event, module_name)
        except Exception as exc:
            raise SchemaValidationError(
                sub_stage="module_schema",
                error_type=type(exc).__name__,
                detail=str(exc),
            ) from exc

        # 2. Per-event-type Pydantic payload model
        event_type = event.get("event_type", "")
        payload = event.get("payload") or {}
        result = self._payload_validator.validate(event_type, payload)
        if not result.is_valid:
            # Strict-mode unknown type → known_type=False, error already populated.
            raise SchemaValidationError(
                sub_stage="payload_schema",
                error_type=(
                    "UnknownEventType" if not result.known_type
                    else "PayloadValidationError"
                ),
                detail=str(result.errors),
            )
