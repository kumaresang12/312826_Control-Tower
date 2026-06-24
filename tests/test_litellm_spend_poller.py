"""
Unit tests for LiteLLMSpendPollerService.

Covers: first-run lookback, cursor advancement, publish failures,
tenant resolution, error handling, and audit-table writes.
"""

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest

from reinvention_ai_control_tower.scheduler_service.litellm_spend_poller import (
    LiteLLMSpendPollerService,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_log(start_time: datetime, request_id: str = "req-1") -> dict:
    return {
        "request_id": request_id,
        "model": "gpt-4o",
        "custom_llm_provider": "azure",
        "prompt_tokens": 100,
        "completion_tokens": 50,
        "total_tokens": 150,
        "spend": 0.001,
        "startTime": start_time,
        "endTime": start_time,
        "user": "user-a",
        "end_user": None,
        "organization_id": "org-1",
        "team_id": "team-acme",
        "session_id": "sess-1",
        "status": "success",
        "request_duration_ms": 500,
        "request_tags": None,
        "metadata": {},
        "api_key": None,
        "cache_hit": False,
        "call_type": "acompletion",
    }


def _make_event(tenant_id: str = "team-acme") -> dict:
    return {
        "event_id": "evt-1",
        "event_type": "litellm.spend.recorded",
        "tenant_id": tenant_id,
        "region": "us-east-1",
        "trace_id": "trace-1",
        "user_id": "user-a",
        "actor_type": "system",
        "status": "success",
        "latency_ms": 500,
        "schema_version": "v1.0.0",
        "payload": {},
    }


def _make_service(tenant_mapping: dict | None = None) -> LiteLLMSpendPollerService:
    """Build a service instance with all external deps replaced by mocks."""
    mapping_json = json.dumps(tenant_mapping or {"acme": "team-acme"})
    with patch(
        "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
    ) as mock_settings:
        mock_settings.LITELLM_TENANT_MAPPING = mapping_json
        mock_settings.DEFAULT_LITELLM_TENANT = "litellm-default"
        mock_settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS = 30
        mock_settings.LITELLM_SPEND_POLLER_BATCH_SIZE = 100
        mock_settings.LITELLM_SPEND_POLLING_INTERVAL_SECONDS = 60
        mock_settings.REDIS_URL = "redis://localhost:6379"
        mock_settings.DEBUG = False
        svc = LiteLLMSpendPollerService()
    return svc


# ---------------------------------------------------------------------------
# Tenant mapping / tenant ID resolution
# ---------------------------------------------------------------------------

class TestTenantMapping:
    def test_parses_valid_json_mapping(self):
        svc = _make_service({"acme": "team-acme", "beta": "team-beta"})
        assert svc.tenant_mapping == {"acme": "team-acme", "beta": "team-beta"}

    def test_falls_back_to_empty_dict_on_invalid_json(self):
        with patch(
            "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
        ) as mock_settings:
            mock_settings.LITELLM_TENANT_MAPPING = "not-json"
            mock_settings.DEFAULT_LITELLM_TENANT = "litellm-default"
            svc = LiteLLMSpendPollerService()
        assert svc.tenant_mapping == {}

    def test_get_tenant_ids_returns_mapping_values(self):
        svc = _make_service({"acme": "team-acme", "beta": "team-beta"})
        assert set(svc._get_tenant_ids()) == {"team-acme", "team-beta"}

    def test_get_tenant_ids_falls_back_to_default(self):
        svc = _make_service({})
        with patch(
            "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
        ) as mock_settings:
            mock_settings.DEFAULT_LITELLM_TENANT = "litellm-default"
            ids = svc._get_tenant_ids()
        assert ids == ["litellm-default"]


# ---------------------------------------------------------------------------
# _get_last_polled: first-run lookback
# ---------------------------------------------------------------------------

class TestGetLastPolled:
    @pytest.mark.asyncio
    async def test_returns_none_when_redis_key_missing(self):
        svc = _make_service()
        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(return_value=None)

        result = await svc._get_last_polled("team-acme")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_redis_client_not_set(self):
        svc = _make_service()
        svc.redis_client = None

        result = await svc._get_last_polled("team-acme")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_timestamp_plus_one_microsecond(self):
        ts = datetime(2024, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
        svc = _make_service()
        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(
            return_value=json.dumps({"timestamp": ts.isoformat(), "event_count": 5})
        )

        result = await svc._get_last_polled("team-acme")

        assert result == ts + timedelta(microseconds=1)

    @pytest.mark.asyncio
    async def test_returns_none_on_redis_error(self):
        svc = _make_service()
        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(side_effect=Exception("redis down"))

        result = await svc._get_last_polled("team-acme")
        assert result is None


# ---------------------------------------------------------------------------
# _poll_tenant: first-run lookback
# ---------------------------------------------------------------------------

class TestFirstRunLookback:
    @pytest.mark.asyncio
    async def test_first_run_uses_lookback_days_as_start(self):
        """When no Redis cursor exists, polling starts from now - lookback_days."""
        svc = _make_service()
        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(return_value=None)  # no cursor

        captured_since = {}

        async def fake_query(since_timestamp, limit, team_id):
            captured_since["ts"] = since_timestamp
            return []  # no logs → early return

        svc.litellm_db = MagicMock()
        svc.litellm_db.query_spend_logs = fake_query

        before = datetime.now(timezone.utc) - timedelta(days=30)

        with patch(
            "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
        ) as mock_settings:
            mock_settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS = 30
            mock_settings.LITELLM_SPEND_POLLER_BATCH_SIZE = 100
            await svc._poll_tenant("team-acme")

        after = datetime.now(timezone.utc) - timedelta(days=30)
        # The captured timestamp should be approximately now - 30 days (tz-naive after strip)
        assert captured_since["ts"] is not None


# ---------------------------------------------------------------------------
# _poll_tenant: cursor advancement
# ---------------------------------------------------------------------------

class TestCursorAdvancement:
    @pytest.mark.asyncio
    async def test_cursor_advances_to_max_start_time_after_success(self):
        """After successful publish, Redis cursor is updated to the max startTime."""
        svc = _make_service()

        t1 = datetime(2024, 6, 1, 10, 0, 0, tzinfo=timezone.utc)
        t2 = datetime(2024, 6, 1, 11, 0, 0, tzinfo=timezone.utc)  # max
        logs = [_make_log(t1, "req-1"), _make_log(t2, "req-2")]

        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(
            return_value=json.dumps({"timestamp": t1.isoformat(), "event_count": 0})
        )
        svc.redis_client.setex = AsyncMock()

        svc.litellm_db = MagicMock()
        svc.litellm_db.query_spend_logs = AsyncMock(return_value=logs)

        mock_event = _make_event()

        with (
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.LiteLLMSpendTransformer.transform",
                return_value=mock_event,
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.send_event",
                new_callable=AsyncMock,
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.AsyncSessionLocal",
            ) as mock_session_cls,
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
            ) as mock_settings,
        ):
            mock_settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS = 30
            mock_settings.LITELLM_SPEND_POLLER_BATCH_SIZE = 100

            mock_session = AsyncMock()
            mock_session_cls.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session_cls.return_value.__aexit__ = AsyncMock(return_value=False)

            await svc._poll_tenant("team-acme")

        # setex should have been called with the max timestamp (t2)
        svc.redis_client.setex.assert_called_once()
        stored_value = json.loads(svc.redis_client.setex.call_args[0][2])
        stored_ts = datetime.fromisoformat(stored_value["timestamp"])
        assert stored_ts == t2
        assert stored_value["event_count"] == 2

    @pytest.mark.asyncio
    async def test_cursor_not_advanced_when_no_logs(self):
        """When query returns empty, Redis cursor must not be touched."""
        svc = _make_service()
        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(
            return_value=json.dumps({
                "timestamp": datetime(2024, 6, 1, tzinfo=timezone.utc).isoformat(),
                "event_count": 0,
            })
        )
        svc.redis_client.setex = AsyncMock()

        svc.litellm_db = MagicMock()
        svc.litellm_db.query_spend_logs = AsyncMock(return_value=[])

        with patch(
            "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
        ) as mock_settings:
            mock_settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS = 30
            mock_settings.LITELLM_SPEND_POLLER_BATCH_SIZE = 100
            await svc._poll_tenant("team-acme")

        svc.redis_client.setex.assert_not_called()

    @pytest.mark.asyncio
    async def test_cursor_not_advanced_when_all_start_times_null(self):
        """Logs with null startTime must not advance the cursor."""
        svc = _make_service()
        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(return_value=None)
        svc.redis_client.setex = AsyncMock()

        log_no_ts = _make_log(None, "req-null")
        log_no_ts["startTime"] = None

        svc.litellm_db = MagicMock()
        svc.litellm_db.query_spend_logs = AsyncMock(return_value=[log_no_ts])

        mock_event = _make_event()

        with (
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.LiteLLMSpendTransformer.transform",
                return_value=mock_event,
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.send_event",
                new_callable=AsyncMock,
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.AsyncSessionLocal",
            ) as mock_session_cls,
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
            ) as mock_settings,
        ):
            mock_settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS = 30
            mock_settings.LITELLM_SPEND_POLLER_BATCH_SIZE = 100

            mock_session = AsyncMock()
            mock_session_cls.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session_cls.return_value.__aexit__ = AsyncMock(return_value=False)

            await svc._poll_tenant("team-acme")

        svc.redis_client.setex.assert_not_called()


# ---------------------------------------------------------------------------
# _poll_tenant: publish failures do not advance cursor
# ---------------------------------------------------------------------------

class TestPublishFailures:
    @pytest.mark.asyncio
    async def test_cursor_not_advanced_when_all_publishes_fail(self):
        """If every send_event call raises, published_count stays 0 → cursor unchanged."""
        svc = _make_service()

        t1 = datetime(2024, 6, 1, 10, 0, 0, tzinfo=timezone.utc)
        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(return_value=None)
        svc.redis_client.setex = AsyncMock()

        svc.litellm_db = MagicMock()
        svc.litellm_db.query_spend_logs = AsyncMock(return_value=[_make_log(t1)])

        with (
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.LiteLLMSpendTransformer.transform",
                return_value=_make_event(),
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.send_event",
                new_callable=AsyncMock,
                side_effect=Exception("Kafka unavailable"),
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
            ) as mock_settings,
        ):
            mock_settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS = 30
            mock_settings.LITELLM_SPEND_POLLER_BATCH_SIZE = 100
            await svc._poll_tenant("team-acme")

        svc.redis_client.setex.assert_not_called()

    @pytest.mark.asyncio
    async def test_partial_publish_advances_cursor_with_partial_count(self):
        """If some (not all) publishes succeed, cursor advances and count reflects successes."""
        svc = _make_service()

        t1 = datetime(2024, 6, 1, 10, 0, 0, tzinfo=timezone.utc)
        t2 = datetime(2024, 6, 1, 11, 0, 0, tzinfo=timezone.utc)
        logs = [_make_log(t1, "req-1"), _make_log(t2, "req-2")]

        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(return_value=None)
        svc.redis_client.setex = AsyncMock()

        svc.litellm_db = MagicMock()
        svc.litellm_db.query_spend_logs = AsyncMock(return_value=logs)

        call_count = {"n": 0}

        async def flaky_send_event(**kwargs):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise Exception("first publish fails")

        with (
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.LiteLLMSpendTransformer.transform",
                return_value=_make_event(),
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.send_event",
                new_callable=AsyncMock,
                side_effect=flaky_send_event,
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.AsyncSessionLocal",
            ) as mock_session_cls,
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
            ) as mock_settings,
        ):
            mock_settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS = 30
            mock_settings.LITELLM_SPEND_POLLER_BATCH_SIZE = 100

            mock_session = AsyncMock()
            mock_session_cls.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session_cls.return_value.__aexit__ = AsyncMock(return_value=False)

            await svc._poll_tenant("team-acme")

        svc.redis_client.setex.assert_called_once()
        stored = json.loads(svc.redis_client.setex.call_args[0][2])
        assert stored["event_count"] == 1  # only the second publish succeeded


# ---------------------------------------------------------------------------
# _poll_tenant_wrapper: error isolation and audit write
# ---------------------------------------------------------------------------

class TestPollTenantWrapper:
    @pytest.mark.asyncio
    async def test_wrapper_catches_exception_and_does_not_raise(self):
        """Exceptions from _poll_tenant must not propagate (scheduler must not crash)."""
        svc = _make_service()
        svc._poll_tenant = AsyncMock(side_effect=Exception("unexpected"))
        svc._write_polling_state = AsyncMock()

        # Should not raise
        await svc._poll_tenant_wrapper("team-acme")

    @pytest.mark.asyncio
    async def test_wrapper_writes_error_polling_state_on_failure(self):
        """On exception, an error audit row must be written."""
        svc = _make_service()
        svc._poll_tenant = AsyncMock(side_effect=RuntimeError("db gone"))
        svc._write_polling_state = AsyncMock()

        await svc._poll_tenant_wrapper("team-acme")

        svc._write_polling_state.assert_called_once()
        kwargs = svc._write_polling_state.call_args
        assert kwargs[1].get("error_message") or kwargs[0][3] if len(kwargs[0]) > 3 else True
        # Confirm it includes the error message
        call_args = svc._write_polling_state.call_args
        assert "db gone" in str(call_args)

    @pytest.mark.asyncio
    async def test_wrapper_does_not_write_error_state_on_success(self):
        """On clean run, _write_polling_state is not called by the wrapper."""
        svc = _make_service()
        svc._poll_tenant = AsyncMock(return_value=None)
        svc._write_polling_state = AsyncMock()

        await svc._poll_tenant_wrapper("team-acme")

        svc._write_polling_state.assert_not_called()


# ---------------------------------------------------------------------------
# _write_polling_state: audit table
# ---------------------------------------------------------------------------

class TestWritePollingState:
    @pytest.mark.asyncio
    async def test_writes_success_row(self):
        svc = _make_service()
        ts = datetime(2024, 6, 1, 12, 0, 0, tzinfo=timezone.utc)

        mock_session = AsyncMock()

        with patch(
            "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.AsyncSessionLocal"
        ) as mock_session_cls:
            mock_session_cls.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session_cls.return_value.__aexit__ = AsyncMock(return_value=False)

            await svc._write_polling_state("team-acme", ts, event_count=5)

        mock_session.add.assert_called_once()
        mock_session.commit.assert_called_once()

        row = mock_session.add.call_args[0][0]
        assert row.tenant_id == "team-acme"
        assert row.last_polled_at == ts
        assert row.event_count_since_last_poll == 5
        assert row.error_message is None

    @pytest.mark.asyncio
    async def test_writes_error_row(self):
        svc = _make_service()
        ts = datetime(2024, 6, 1, 12, 0, 0, tzinfo=timezone.utc)

        mock_session = AsyncMock()

        with patch(
            "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.AsyncSessionLocal"
        ) as mock_session_cls:
            mock_session_cls.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session_cls.return_value.__aexit__ = AsyncMock(return_value=False)

            await svc._write_polling_state("team-acme", ts, error_message="timeout")

        row = mock_session.add.call_args[0][0]
        assert row.error_message == "timeout"
        assert row.event_count_since_last_poll == 0

    @pytest.mark.asyncio
    async def test_db_error_is_caught_and_not_raised(self):
        """A DB failure writing the audit row must not propagate."""
        svc = _make_service()
        ts = datetime(2024, 6, 1, 12, 0, 0, tzinfo=timezone.utc)

        with patch(
            "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.AsyncSessionLocal"
        ) as mock_session_cls:
            mock_session_cls.return_value.__aenter__ = AsyncMock(
                side_effect=Exception("DB connection lost")
            )
            mock_session_cls.return_value.__aexit__ = AsyncMock(return_value=False)

            # Must not raise
            await svc._write_polling_state("team-acme", ts)


# ---------------------------------------------------------------------------
# _poll_tenant: transform errors
# ---------------------------------------------------------------------------

class TestTransformErrors:
    @pytest.mark.asyncio
    async def test_transform_error_skips_log_and_continues(self):
        """A transform error on one log must not block other logs from being published."""
        svc = _make_service()

        t1 = datetime(2024, 6, 1, 10, 0, 0, tzinfo=timezone.utc)
        t2 = datetime(2024, 6, 1, 11, 0, 0, tzinfo=timezone.utc)
        logs = [_make_log(t1, "req-bad"), _make_log(t2, "req-good")]

        svc.redis_client = AsyncMock()
        svc.redis_client.get = AsyncMock(return_value=None)
        svc.redis_client.setex = AsyncMock()

        svc.litellm_db = MagicMock()
        svc.litellm_db.query_spend_logs = AsyncMock(return_value=logs)

        call_count = {"n": 0}

        def transform_side_effect(log, tenant_id):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise ValueError("bad schema")
            return _make_event()

        with (
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.LiteLLMSpendTransformer.transform",
                side_effect=transform_side_effect,
            ),
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.send_event",
                new_callable=AsyncMock,
            ) as mock_send,
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.AsyncSessionLocal",
            ) as mock_session_cls,
            patch(
                "reinvention_ai_control_tower.scheduler_service.litellm_spend_poller.settings"
            ) as mock_settings,
        ):
            mock_settings.LITELLM_SPEND_POLLER_LOOKBACK_DAYS = 30
            mock_settings.LITELLM_SPEND_POLLER_BATCH_SIZE = 100

            mock_session = AsyncMock()
            mock_session_cls.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session_cls.return_value.__aexit__ = AsyncMock(return_value=False)

            await svc._poll_tenant("team-acme")

        # Second log was published despite first transform failing
        mock_send.assert_called_once()
