"""
Kafka event service — schema + emission.

Core classes (EventContext, KafkaEvent, KafkaEventService) are
schema-agnostic and can be used by any module.
"""

import base64
import json
import uuid
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from opentelemetry import trace as _otel_trace
from pydantic import UUID4, BaseModel, Field
from event_library.publish_service import KafkaPublishService

logger = logging.getLogger(__name__)


# ── Models ────────────────────────────────────────────────────────────────────

class EventContext(BaseModel):
    """
    Pass whatever your module has.

    Values are forwarded to the Kafka event as provided. ``jwt_token`` is only
    used by explicit helper APIs such as ``event_context_from_jwt`` and is not
    applied implicitly during publish.
    """

    model_config = {"str_strip_whitespace": True}

    schema_version: Optional[str] = None
    tenant_id:      Optional[str] = None
    region:         Optional[str] = None
    trace_id:       Optional[str] = None
    user_id:        Optional[str] = None
    run_id:         Optional[str] = None
    step_id:        Optional[str] = None
    actor_type:     Optional[str] = None
    workflow_id:    Optional[str] = None
    connector_id:   Optional[str] = Field(None, max_length=128)
    tool_id:        Optional[str] = Field(None, max_length=128)
    artifact_id:    Optional[str] = None
    memory_id:      Optional[str] = None
    asset_id:       Optional[str] = None
    document_id:    Optional[str] = None
    status:         Optional[str] = None
    latency_ms:     Optional[int] = Field(None, ge=0)
    token_count:    Optional[int] = Field(None, ge=0)
    source:         Optional[str] = None  # informational, not forwarded to wire
    jwt_token:      Optional[str] = None  # decoded at emit time, never forwarded to wire


class KafkaEvent(BaseModel):
    """Exact message that lands on the Kafka topic."""

    event_id:       UUID4    = Field(default_factory=uuid.uuid4)
    event_type:     str
    event_category: str
    sub_topic:      str      = ""   # everything after the first dot, e.g. "tool.invoked"
    event_time:     datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    schema_version: Optional[str] = None
    tenant_id:      Optional[str] = None
    region:         Optional[str] = None
    trace_id:       Optional[str] = None
    run_id:         Optional[str] = None
    user_id:        Optional[str] = None
    actor_type:     Optional[str] = None
    step_id:        Optional[str] = None
    workflow_id:    Optional[str] = None
    connector_id:   Optional[str] = None
    tool_id:        Optional[str] = None
    artifact_id:    Optional[str] = None
    memory_id:      Optional[str] = None
    asset_id:       Optional[str] = None
    document_id:    Optional[str] = None
    status:         Optional[str] = None
    error_code:     Optional[str] = None
    latency_ms:     Optional[int] = None
    token_count:    Optional[int] = None
    payload:        Optional[Dict[str, Any]] = None


# ── Internal helpers ──────────────────────────────────────────────────────────

def _decode_jwt_claims(token: str) -> dict:
    """Decode a JWT payload without signature verification. Returns {} on any error."""
    try:
        parts = token.strip().split(".")
        if len(parts) != 3:
            logger.warning("JWT decode skipped: token does not have 3 parts")
            return {}
        payload_b64 = parts[1]
        payload_b64 += "=" * (-len(payload_b64) % 4)
        claims = json.loads(base64.urlsafe_b64decode(payload_b64).decode("utf-8"))
        return claims if isinstance(claims, dict) else {}
    except Exception as exc:  # noqa: BLE001
        logger.warning("JWT decode failed: %s", exc)
        return {}


def _pick_claim(claims: dict, *keys: str) -> Optional[str]:
    """Return the first non-empty string value found under any of the given claim keys."""
    for k in keys:
        v = claims.get(k)
        if v and isinstance(v, str) and v.strip():
            return v.strip()
    return None


def _enrich_from_jwt(ctx: EventContext) -> EventContext:
    """Back-fill tenant, region, and user from jwt_token only when they are missing."""
    if not ctx.jwt_token:
        logger.debug("JWT not found in context — skipping JWT enrichment")
        return ctx

    logger.debug("JWT found — enriching context fields from token claims")
    claims = _decode_jwt_claims(ctx.jwt_token)
    if not claims:
        logger.warning("JWT found but claims are empty — context will not be enriched from JWT")
        return ctx

    patch = {
        k: v
        for k, v in {
            "tenant_id": ctx.tenant_id is None and _pick_claim(claims, "tenant_id"),
            "region": ctx.region is None and _pick_claim(claims, "region", "rgn"),
            "user_id": ctx.user_id is None and _pick_claim(
                claims,
                "user_id",
                "sub",
                "uid",
                "upn",
                "preferred_username",
            ),
        }.items()
        if v is not None
    }
    return ctx.model_copy(update=patch) if patch else ctx


def _sanitise_context(ctx: EventContext) -> EventContext:
    """Apply only trace-id precedence before publishing the event."""
    data = ctx.model_dump()
    data["trace_id"] = _current_otel_trace_id() or data.get("trace_id")
    return EventContext.model_construct(**data)


def _current_otel_trace_id() -> Optional[str]:
    """Return the active OpenTelemetry trace ID as lowercase hex, if present."""
    try:
        span_context = _otel_trace.get_current_span().get_span_context()
        if span_context and span_context.is_valid:
            return format(span_context.trace_id, "032x")
    except Exception:
        return None
    return None


# ── Service ───────────────────────────────────────────────────────────────────

class KafkaEventService:

    _kafka_service: Optional[KafkaPublishService] = None

    def __init__(self, bootstrap_servers: Optional[str] = None, topic_prefix: Optional[str] = None):
        if not KafkaEventService._kafka_service:
            KafkaEventService._kafka_service = KafkaPublishService(
                bootstrap_servers=bootstrap_servers,
                topic_prefix=topic_prefix,
            )
        self.kafka_service = KafkaEventService._kafka_service

    @staticmethod
    def _build_headers(context: EventContext, event_id: str, event_type: str) -> Dict[str, str]:
        """Build Kafka message headers for routing/correlation without deserialising the payload."""
        parts     = event_type.split(".", 1)
        event_cat = parts[0] if parts else event_type
        sub_topic = parts[1] if len(parts) == 2 else ""
        return {
            "event_id":       event_id,
            "event_type":     event_type,
            "sub_topic":      sub_topic,
            "run_id":         context.run_id if context.run_id is not None else "",
            "tenant_id":      context.tenant_id if context.tenant_id is not None else "",
            "user_id":        context.user_id if context.user_id is not None else "",
            "region":         context.region if context.region is not None else "",
            "schema_version": context.schema_version if context.schema_version is not None else "",
            "ce_specversion": "1.0",
            "ce_type":        event_type,
            "ce_source":      context.source if context.source is not None else "",
            "ce_subject":     event_cat,
        }

    async def emit(
        self,
        *,
        event_type: str,
        context: EventContext,
        payload: Optional[Dict[str, Any]] = None,
        key: Optional[str] = None,
        error_code: Optional[str] = None,
    ) -> None:
        """Build the Kafka envelope from the provided context and publish it as-is."""
        logger.debug("emit: jwt_token %s for event_type=%s", "present" if context.jwt_token else "not present", event_type)
        safe_ctx = _sanitise_context(_enrich_from_jwt(context))
        parts     = event_type.split(".", 1)
        event_cat = parts[0]
        sub_topic = parts[1] if len(parts) == 2 else ""

        # Spread all context fields directly; add event-specific extras separately
        event = KafkaEvent(
            event_type=event_type,
            event_category=event_cat,
            sub_topic=sub_topic,
            error_code=error_code,
            payload=payload,
            **safe_ctx.model_dump(exclude={"source", "jwt_token"}),
        )

        event_dict = event.model_dump(mode="json")
        logger.info(
            "KafkaEvent dispatching | event_id=%s | type=%s | event=%s",
            event.event_id,
            event_type,
            json.dumps(event_dict, default=str),
        )

        await self.kafka_service.publish(
            event_type=event_type,
            event=event_dict,
            key=key,
            headers=self._build_headers(safe_ctx, str(event.event_id), event_type),
        )
        logger.info("KafkaEvent published | event_id=%s | type=%s", event.event_id, event_type)


# ── Public helpers ────────────────────────────────────────────────────────────

def event_context_from_jwt(token: str, **overrides: Any) -> EventContext:
    """
    Build an EventContext from a raw JWT Bearer token.
    Claims are extracted first; keyword overrides take precedence.

    Usage::

        ctx = event_context_from_jwt(
            request.headers["Authorization"].removeprefix("Bearer "),
            tool_id="my_tool",
            actor_type="user",
        )
        await send_event(event_type="tools.tool.invoked", context=ctx, payload={...})
    """
    claims = _decode_jwt_claims(token)
    fields: Dict[str, Any] = {
        "tenant_id": _pick_claim(claims, "tenant_id"),
        "region":    _pick_claim(claims, "region", "rgn"),
        "user_id":   _pick_claim(claims, "user_id", "sub", "uid", "upn", "preferred_username"),
    }
    # Drop None JWT values, then apply overrides (skip None overrides)
    fields = {k: v for k, v in fields.items() if v is not None}
    fields.update({k: v for k, v in overrides.items() if v is not None})
    return EventContext(**fields)
