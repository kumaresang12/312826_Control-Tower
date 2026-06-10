"""
Kafka package — reusable Kafka producer service.

Any module (connectors, canvas, control-tower, etc.) can produce events
by importing directly from this package:

    from event_library import (
        EventContext,
        send_event,
        event_context_from_jwt,   # JWT-based context builder
    )

Minimal usage — pass only what your module has.
Control Tower-required envelope fields must be present before publish.
`send_event()` validates the final envelope and raises if required fields are
missing or incompatible with the consumer contract:

    await send_event(
        event_type="canvas.session.started",   # "category.entity.action" format
        context=EventContext(
            schema_version="v1.0.0",
            tenant_id="tenant-abc",
            region="us-east-1",
            trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
            user_id="u-456",
        ),
        payload={"session_id": "s-789"},
    )

JWT-based context enrichment — build EventContext directly from a Bearer token:

    ctx = event_context_from_jwt(
        request.headers["Authorization"].removeprefix("Bearer "),
        tool_id="my_tool",
        actor_type="user",
    )
    await send_event(event_type="tools.tool.invoked", context=ctx, payload={...})

Inline JWT enrichment — pass jwt_token into EventContext directly:

    await send_event(
        event_type="tools.tool.invoked",
        context=EventContext(
            jwt_token=request.headers.get("Authorization", "").removeprefix("Bearer "),
            tool_id="my_tool",
            actor_type="system",
        ),
        payload={...},
    )

Advanced usage — inject your own broker/prefix:

    svc = KafkaEventService(
        bootstrap_servers="my-broker:9092",
        topic_prefix="my-module",
    )
    await svc.emit(event_type="canvas.session.started", context=ctx, payload={...})

Low-level usage — raw producer only:

    from event_library import KafkaPublishService

    svc = KafkaPublishService(bootstrap_servers="host:9092", topic_prefix="canvas")
    await svc.publish(event_type="canvas.session.started", event={...})
"""

from event_library.publish_service import KafkaPublishService
from event_library.event_service import (
    KafkaEventService,
    EventContext,
    KafkaEvent,
    event_context_from_jwt,
)

from typing import Any, Dict, Optional


async def send_event(
    *,
    event_type: str,
    context: EventContext,
    payload: Optional[Dict[str, Any]] = None,
    key: Optional[str] = None,
    error_code: Optional[str] = None,
    bootstrap_servers: Optional[str] = None,
    topic_prefix: Optional[str] = None,
) -> None:
    """
    One-call helper to emit a Kafka event from any module.

    Parameters
    ----------
    event_type:
        Namespaced event name following ``category.entity.action`` format,
        e.g. ``"canvas.session.started"`` or ``"hub.run.created"``.
        The leading segment must be a recognised ``EventCategory`` on the
        consumer side: hub | tools | connectors | memory | canvas | marketplace.
    context:
        Shared metadata. The producer validates Control Tower's required
        envelope fields before publish. Missing required values or an invalid
        provided `run_id` raise a validation error instead of emitting a
        DLQ-bound event.
    payload:
        Arbitrary dict with event-specific data.  Do NOT include sensitive keys
        (password, secret, api_key, private_key, content, raw_data).
    key:
        Optional Kafka partition key (defaults to ``context.run_id``).
    error_code:
        Short error code string, e.g. ``"CONNECTOR_TIMEOUT"`` (max 64 chars).
    bootstrap_servers:
        Override the broker address.  Omit to use the connectors settings.
    topic_prefix:
        Override the topic prefix.  Omit to use the connectors settings.
    """
    service = KafkaEventService(
        bootstrap_servers=bootstrap_servers,
        topic_prefix=topic_prefix,
    )

    # Accept plain strings — no enum resolution needed anymore.
    await service.emit(
        event_type=event_type,
        context=context,
        payload=payload,
        key=key,
        error_code=error_code,
    )


__all__ = [
    "KafkaPublishService",
    "KafkaEventService",
    "EventContext",
    "KafkaEvent",
    "send_event",
    "event_context_from_jwt",
]
