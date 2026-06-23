"""
Event Validator - Schema validation using Pydantic
"""

from datetime import datetime
from enum import Enum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, ValidationError, field_validator, model_validator


class EventCategory(str, Enum):
    """Event source categories"""

    HUB = "hub"
    TOOLS = "tools"
    CONNECTORS = "connectors"
    MEMORY = "memory"
    CANVAS = "canvas"
    MARKETPLACE = "marketplace"
    LITELLM = "litellm"


class ActorType(str, Enum):
    """Type of actor initiating the event"""

    USER = "user"
    SYSTEM = "system"
    AGENT = "agent"


class EventStatus(str, Enum):
    """Outcome status of the event"""

    ACTIVE = "active"
    SUCCESS = "success"
    FAILURE = "failure"
    STARTED = "started"
    COMPLETED = "completed"
    FAILED = "failed"
    DENIED = "denied"
    PENDING = "pending"


class EventEnvelope(BaseModel):
    """Event envelope schema validation based on ADR-001 and normalized_telemetry_schema.py"""

    # Event Identity (REQUIRED)
    event_id: UUID
    event_type: str = Field(..., min_length=3, max_length=128)
    event_category: EventCategory | None = None
    event_time: datetime
    schema_version: str = Field(
        ..., pattern=r"^v?\d+\.\d+\.\d+$", max_length=16
    )

    # Multi-tenant Isolation (REQUIRED)
    tenant_id: str = Field(..., min_length=1, max_length=64)
    region: str = Field(..., min_length=2, max_length=16)

    # Correlation Keys (REQUIRED)
    trace_id: str = Field(..., min_length=1, max_length=64)
    run_id: UUID | None = None
    step_id: UUID | None = None

    # Entity References (OPTIONAL)
    workflow_id: UUID | None = None
    tool_id: str | None = Field(None, max_length=128)
    connector_id: str | None = Field(None, max_length=128)
    artifact_id: str | None = Field(None, min_length=1, max_length=256)
    memory_id: UUID | None = None
    asset_id: UUID | None = None
    document_id: UUID | None = None

    # Actor Information (can be provided at top-level or in nested 'actor' field)
    user_id: str | None = Field(None, min_length=1, max_length=128)
    actor_type: ActorType | None = None
    actor: dict[str, Any] | None = None

    # Outcome (OPTIONAL)
    status: EventStatus | None = None
    error_code: str | None = Field(None, max_length=64)

    # Metrics (OPTIONAL)
    latency_ms: int | None = Field(None, ge=0)
    token_count: int | None = Field(None, ge=0)

    # Payload (OPTIONAL)
    payload: dict[str, Any] | None = None

    # Audit (OPTIONAL)
    ingested_at: datetime | None = None
    raw_event_ref: str | None = Field(None, max_length=256)

    @model_validator(mode="after")
    def populate_derived_fields(self) -> "EventEnvelope":
        """Derive event_category from event_type and extract actor information"""
        if self.event_category is None and self.event_type:
            category_part = self.event_type.split(".")[0].lower()
            category_map = {
                "hub": EventCategory.HUB,
                "tools": EventCategory.TOOLS,
                "connectors": EventCategory.CONNECTORS,
                "memory": EventCategory.MEMORY,
                "canvas": EventCategory.CANVAS,
                "marketplace": EventCategory.MARKETPLACE,
                "litellm": EventCategory.LITELLM,
            }
            self.event_category = category_map.get(category_part)
            if self.event_category is None:
                raise ValueError(f"Cannot derive event_category from event_type: {self.event_type}")

        if self.actor:
            if self.user_id is None:
                self.user_id = self.actor.get("user_id")
            if self.actor_type is None:
                actor_type_str = self.actor.get("actor_type")
                if actor_type_str:
                    try:
                        self.actor_type = ActorType(actor_type_str)
                    except ValueError:
                        self.actor_type = None

        if not self.user_id:
            raise ValueError("user_id is required (either at top-level or in 'actor' field)")

        return self

    @field_validator("event_type")
    @classmethod
    def validate_event_type(cls, v: str) -> str:
        """Validate namespaced event type (category.entity.action)"""
        if "." not in v:
            raise ValueError(
                "event_type must be namespaced (e.g., 'hub.run.created')"
            )

        parts = v.split(".")
        if len(parts) < 2:
            raise ValueError(
                "event_type must have at least category.action format"
            )

        return v

    @field_validator("region")
    @classmethod
    def validate_region(cls, v: str) -> str:
        """Validate region format"""
        v = v.lower().strip()
        if not v.replace("-", "").replace("_", "").isalnum():
            raise ValueError(
                "region must be alphanumeric with hyphens/underscores"
            )
        return v

    @field_validator("payload")
    @classmethod
    def validate_no_sensitive_data(
        cls, v: dict[str, Any] | None
    ) -> dict[str, Any] | None:
        """Ensure payload doesn't contain sensitive data"""
        if v is None:
            return v

        # Check for potentially sensitive keys
        sensitive_keys = [
            "password",
            "secret",
            "api_key",
            "private_key",
            "content",
            "raw_data",
        ]
        excluded_patterns = [
            "token_count",
            "tokens_used",
            "tokens_",
            "_tokens",
        ]

        for key in v:
            key_lower = key.lower()
            # Skip if it matches excluded patterns (legitimate token counts)
            if any(pattern in key_lower for pattern in excluded_patterns):
                continue
            if any(sensitive in key_lower for sensitive in sensitive_keys):
                raise ValueError(
                    f"payload should not contain sensitive field: {key}"
                )

        return v


class EventValidator:
    """Validates events using Pydantic EventEnvelope model"""

    async def validate(self, event: dict[str, Any]) -> dict[str, Any]:
        """Validate event against EventEnvelope schema"""
        try:
            EventEnvelope(**event)
        except ValidationError as e:
            errors = [
                f"{'.'.join(str(loc) for loc in err['loc'])}: {err['msg']}"
                for err in e.errors()
            ]
            raise ValueError(
                f"Validation failed: {'; '.join(errors)}"
            ) from e

        return event
