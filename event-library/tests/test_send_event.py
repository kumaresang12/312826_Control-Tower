"""Basic smoke tests for reinvention-ai-kafka."""
import base64
import json
import uuid
import pytest
from unittest.mock import AsyncMock, patch
from event_library import send_event, EventContext
from event_library import event_service


@pytest.mark.asyncio
async def test_send_event_calls_publish():
    with patch(
        "event_library.event_service.KafkaEventService.emit",
        new_callable=AsyncMock,
    ) as mock_emit:
        await send_event(
            event_type="tools.tool.invoked",
            context=EventContext(tenant_id="t-1", user_id="u-1"),
            payload={"tool": "test_tool"},
        )
        mock_emit.assert_called_once()


def test_event_context_defaults():
    ctx = EventContext(tenant_id="t-1", user_id="u-1")
    assert ctx.tenant_id == "t-1"
    assert ctx.user_id == "u-1"


def test_sanitise_context_preserves_hex_trace_id_and_generates_run_id():
    ctx = EventContext(
        tenant_id="t-1",
        user_id="u-1",
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        run_id="hub-run-123",
    )

    safe_ctx = event_service._sanitise_context(ctx)

    assert safe_ctx.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert str(uuid.UUID(safe_ctx.run_id)) == safe_ctx.run_id


def test_sanitise_context_prefers_otel_trace_id_over_body_trace_id():
    otel_trace_id = int("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 16)

    class _SpanContext:
        is_valid = True
        trace_id = otel_trace_id

    class _Span:
        @staticmethod
        def get_span_context():
            return _SpanContext()

    with patch(
        "event_library.event_service._otel_trace.get_current_span",
        return_value=_Span(),
    ):
        safe_ctx = event_service._sanitise_context(
            EventContext(
                tenant_id="t-1",
                user_id="u-1",
                trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
            )
        )

    assert safe_ctx.trace_id == "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"


def test_sanitise_context_uses_otel_trace_id_when_body_trace_missing():
    otel_trace_id = int("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 16)

    class _SpanContext:
        is_valid = True
        trace_id = otel_trace_id

    class _Span:
        @staticmethod
        def get_span_context():
            return _SpanContext()

    with patch(
        "event_library.event_service._otel_trace.get_current_span",
        return_value=_Span(),
    ):
        safe_ctx = event_service._sanitise_context(EventContext(tenant_id="t-1", user_id="u-1"))

    assert safe_ctx.trace_id == "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"


def test_event_context_from_jwt_does_not_fill_trace_or_run_id():
    claims = {
        "tenant_id": "tenant-1",
        "region": "us-east-1",
        "user_id": "user-1",
        "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
        "run_id": "hub-run-123",
    }
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode("utf-8")).decode("ascii").rstrip("=")
    token = f"header.{payload}.signature"

    ctx = event_service.event_context_from_jwt(token)

    assert ctx.tenant_id == "tenant-1"
    assert ctx.region == "us-east-1"
    assert ctx.user_id == "user-1"
    assert ctx.trace_id is None
    assert ctx.run_id is None


@pytest.mark.asyncio
async def test_send_event_uses_otel_trace_id_before_body_trace_id_without_header_injection():
    body_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    otel_trace_id = int("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 16)

    class _SpanContext:
        is_valid = True
        trace_id = otel_trace_id

    class _Span:
        @staticmethod
        def get_span_context():
            return _SpanContext()

    with patch(
        "event_library.event_service.KafkaPublishService.publish",
        new_callable=AsyncMock,
    ) as mock_publish, patch(
        "event_library.event_service._otel_trace.get_current_span",
        return_value=_Span(),
    ):
        await send_event(
            event_type="tools.tool.invoked",
            context=EventContext(
                tenant_id="t-1",
                user_id="u-1",
                trace_id=body_trace_id,
                run_id="hub-run-123",
            ),
            payload={"tool": "test_tool"},
        )

    _, kwargs = mock_publish.call_args
    assert kwargs["event"]["trace_id"] == "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    assert "traceparent" not in kwargs["headers"]
    assert "trace_id" not in kwargs["headers"]
    assert str(uuid.UUID(kwargs["event"]["run_id"])) == kwargs["event"]["run_id"]
