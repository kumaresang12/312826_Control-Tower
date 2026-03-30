"""Unit tests for MetricsCollector.process_event() – tools-domain routing.

Strategy
--------
* All Prometheus class constructors (Counter, Histogram, Gauge) are patched
  so no real metrics are registered in the global prometheus_client registry,
  avoiding "already registered" collisions between tests.
* After constructing the collector, every tools-domain metric *attribute* is
  replaced with an independent MagicMock so each test can assert on the exact
  labels and calls for that specific metric without cross-contamination.
* In-process state dicts (_t_invoked, _t_success, _t_failure, …) are real
  defaultdict objects and are verified directly.
"""

from __future__ import annotations

from unittest.mock import MagicMock, call, patch

import pytest

# ---------------------------------------------------------------------------
# Constants reused across all tests
# ---------------------------------------------------------------------------

_T = "tenant-1"
_R = "eu-west-1"
_TOOL = "my-tool"

# Tuple keys used by the in-process tracking dicts
_KEY = (_T, _R, _TOOL)       # tool-level key
_TR_KEY = (_T, _R)            # tenant+region key (export rates)

# All tools-domain metric attributes set by _init_tools_metrics()
_TOOLS_ATTRS = [
    "tool_invoked_total",
    "tool_completed_total",
    "tool_failures_total",
    "tool_timeout_total",
    "tool_rate_limited_total",
    "tool_retried_total",
    "tool_latency_ms",
    "artifact_created_total",
    "artifact_versioned_total",
    "artifact_deleted_total",
    "artifact_accessed_total",
    "artifact_corrupted_total",
    "lineage_recorded_total",
    "lineage_failed_total",
    "export_requested_total",
    "export_completed_total",
    "export_denied_total",
    "export_failed_total",
    "policy_denied_total",
    "tool_success_rate",
    "tool_failure_rate",
    "tool_avg_latency_ms",
    "tool_p99_latency_ms",
    "export_success_rate",
    "export_denial_rate",
    "artifact_version_count",
    "top_failing_tool_count",
]


# ---------------------------------------------------------------------------
# Fixture
# ---------------------------------------------------------------------------

@pytest.fixture()
def mc():
    """MetricsCollector with Prometheus registration bypassed.

    Every tools-domain metric attribute is replaced by a fresh, named
    MagicMock so assertions on one metric cannot bleed into another.
    """
    with (
        patch("reinvention_ai_control_tower.core.metrics.Counter"),
        patch("reinvention_ai_control_tower.core.metrics.Histogram"),
        patch("reinvention_ai_control_tower.core.metrics.Gauge"),
    ):
        from reinvention_ai_control_tower.core.metrics import MetricsCollector

        collector = MetricsCollector(namespace="test_pe")

    for attr in _TOOLS_ATTRS:
        setattr(collector, attr, MagicMock(name=attr))

    return collector


# ---------------------------------------------------------------------------
# Helper: build a minimal event dict with default tenant/region/tool
# ---------------------------------------------------------------------------

def _ev(**extra) -> dict:
    return {"tenant_id": _T, "region": _R, "tool_id": _TOOL, **extra}


# ===========================================================================
# 1. Guard – non-tools events are silently ignored
# ===========================================================================

def test_non_tools_event_ignored(mc):
    mc.process_event(_ev(event_type="hub.run.completed"))
    mc.tool_invoked_total.labels.assert_not_called()
    mc.tool_completed_total.labels.assert_not_called()


def test_missing_event_type_ignored(mc):
    mc.process_event(_ev())
    mc.tool_invoked_total.labels.assert_not_called()


def test_none_event_type_ignored(mc):
    mc.process_event(_ev(event_type=None))
    mc.tool_invoked_total.labels.assert_not_called()


# ===========================================================================
# 2. tools.tool.invoked
# ===========================================================================

def test_tool_invoked_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.tool.invoked"))

    mc.tool_invoked_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL
    )
    mc.tool_invoked_total.labels.return_value.inc.assert_called_once()


def test_tool_invoked_updates_in_process_counter(mc):
    mc.process_event(_ev(event_type="tools.tool.invoked"))
    assert mc._t_invoked[_KEY] == 1

    mc.process_event(_ev(event_type="tools.tool.invoked"))
    assert mc._t_invoked[_KEY] == 2


def test_tool_invoked_does_not_record_latency(mc):
    mc.process_event(_ev(event_type="tools.tool.invoked"))
    mc.tool_latency_ms.labels.assert_not_called()


# ===========================================================================
# 3. tools.tool.completed
# ===========================================================================

def test_tool_completed_increments_success_counter(mc):
    mc.process_event(_ev(event_type="tools.tool.completed"))

    mc.tool_completed_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL, status="success"
    )
    mc.tool_completed_total.labels.return_value.inc.assert_called_once()


def test_tool_completed_records_latency_when_present(mc):
    mc.process_event(_ev(event_type="tools.tool.completed", latency_ms=250))

    mc.tool_latency_ms.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL
    )
    mc.tool_latency_ms.labels.return_value.observe.assert_called_once_with(250)
    assert mc._t_latency_sum[_KEY] == 250
    assert mc._t_latency_count[_KEY] == 1


def test_tool_completed_skips_latency_when_absent(mc):
    mc.process_event(_ev(event_type="tools.tool.completed"))
    mc.tool_latency_ms.labels.assert_not_called()
    assert mc._t_latency_count[_KEY] == 0


def test_tool_completed_accumulates_latency_over_multiple_calls(mc):
    mc.process_event(_ev(event_type="tools.tool.completed", latency_ms=100))
    mc.process_event(_ev(event_type="tools.tool.completed", latency_ms=300))

    assert mc._t_latency_sum[_KEY] == 400
    assert mc._t_latency_count[_KEY] == 2


def test_tool_completed_increments_success_state(mc):
    mc.process_event(_ev(event_type="tools.tool.invoked"))
    mc.process_event(_ev(event_type="tools.tool.completed"))
    assert mc._t_success[_KEY] == 1


# ===========================================================================
# 4. tools.tool.failed
# ===========================================================================

def test_tool_failed_increments_failure_and_completed_counters(mc):
    mc.process_event(_ev(event_type="tools.tool.failed", error_code="ERR_500"))

    mc.tool_completed_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL, status="failure"
    )
    mc.tool_failures_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL, error_code="ERR_500"
    )
    mc.tool_failures_total.labels.return_value.inc.assert_called_once()


def test_tool_failed_uses_payload_error_code_as_fallback(mc):
    event = _ev(
        event_type="tools.tool.failed",
        payload_summary={"error_code": "PAYLOAD_ERR"},
    )
    mc.process_event(event)

    mc.tool_failures_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL, error_code="PAYLOAD_ERR"
    )


def test_tool_failed_records_latency(mc):
    mc.process_event(_ev(event_type="tools.tool.failed", latency_ms=150, error_code="e"))

    mc.tool_latency_ms.labels.return_value.observe.assert_called_once_with(150)
    assert mc._t_latency_sum[_KEY] == 150
    assert mc._t_failure[_KEY] == 1


def test_tool_failed_increments_failure_state(mc):
    mc.process_event(_ev(event_type="tools.tool.invoked"))
    mc.process_event(_ev(event_type="tools.tool.failed", error_code="e"))
    assert mc._t_failure[_KEY] == 1


# ===========================================================================
# 5. tools.tool.timed_out
# ===========================================================================

def test_tool_timed_out_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.tool.timed_out"))

    mc.tool_timeout_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL
    )
    mc.tool_timeout_total.labels.return_value.inc.assert_called_once()


def test_tool_timed_out_uses_timeout_ms_for_latency_histogram(mc):
    mc.process_event(_ev(event_type="tools.tool.timed_out", timeout_ms=5000))

    mc.tool_latency_ms.labels.return_value.observe.assert_called_once_with(5000)
    assert mc._t_latency_sum[_KEY] == 5000
    assert mc._t_latency_count[_KEY] == 1


def test_tool_timed_out_counts_as_failure(mc):
    mc.process_event(_ev(event_type="tools.tool.timed_out"))
    assert mc._t_failure[_KEY] == 1


def test_tool_timed_out_skips_latency_when_timeout_ms_absent(mc):
    mc.process_event(_ev(event_type="tools.tool.timed_out"))
    mc.tool_latency_ms.labels.assert_not_called()


# ===========================================================================
# 6. tools.tool.rate_limited / retried
# ===========================================================================

def test_tool_rate_limited_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.tool.rate_limited"))

    mc.tool_rate_limited_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL
    )
    mc.tool_rate_limited_total.labels.return_value.inc.assert_called_once()


def test_tool_retried_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.tool.retried"))

    mc.tool_retried_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL
    )
    mc.tool_retried_total.labels.return_value.inc.assert_called_once()


# ===========================================================================
# 7. Computed gauges: success_rate, failure_rate, avg_latency, p99_latency
# ===========================================================================

def test_success_and_failure_rates_after_sequence(mc):
    """2 invocations → 1 success + 1 failure → both rates should be 0.5."""
    mc.process_event(_ev(event_type="tools.tool.invoked"))
    mc.process_event(_ev(event_type="tools.tool.invoked"))
    mc.process_event(_ev(event_type="tools.tool.completed"))
    mc.process_event(_ev(event_type="tools.tool.failed", error_code="e"))

    last_success = mc.tool_success_rate.labels.return_value.set.call_args
    last_failure = mc.tool_failure_rate.labels.return_value.set.call_args

    assert last_success == call(0.5)
    assert last_failure == call(0.5)


def test_full_success_rate_when_no_failures(mc):
    mc.process_event(_ev(event_type="tools.tool.invoked"))
    mc.process_event(_ev(event_type="tools.tool.completed"))

    last_success = mc.tool_success_rate.labels.return_value.set.call_args
    assert last_success == call(1.0)


def test_avg_latency_gauge_is_updated(mc):
    mc.process_event(_ev(event_type="tools.tool.completed", latency_ms=100))
    mc.process_event(_ev(event_type="tools.tool.completed", latency_ms=300))

    # avg = (100 + 300) / 2 = 200
    last_avg = mc.tool_avg_latency_ms.labels.return_value.set.call_args
    assert last_avg == call(200.0)


def test_p99_latency_gauge_approximation(mc):
    """p99 of sorted [100, 200, 300]: index = int(0.99 * 2) = 1 → value 200."""
    for lat in [100, 200, 300]:
        mc.process_event(_ev(event_type="tools.tool.completed", latency_ms=lat))

    set_calls = [
        c.args[0]
        for c in mc.tool_p99_latency_ms.labels.return_value.set.call_args_list
    ]
    assert set_calls[-1] == 200


def test_top_failing_tool_count_gauge_tracks_failures(mc):
    mc.process_event(_ev(event_type="tools.tool.invoked"))
    mc.process_event(_ev(event_type="tools.tool.failed", error_code="e"))
    mc.process_event(_ev(event_type="tools.tool.failed", error_code="e"))

    last_set = mc.top_failing_tool_count.labels.return_value.set.call_args
    assert last_set == call(2)


# ===========================================================================
# 8. tools.export.*
# ===========================================================================

def test_export_requested_increments_counter_and_state(mc):
    mc.process_event(_ev(event_type="tools.export.requested", export_format="csv"))

    mc.export_requested_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, export_format="csv"
    )
    mc.export_requested_total.labels.return_value.inc.assert_called_once()
    assert mc._t_export_requested[_TR_KEY] == 1


def test_export_completed_increments_counter_and_state(mc):
    mc.process_event(_ev(event_type="tools.export.requested", export_format="json"))
    mc.process_event(_ev(event_type="tools.export.completed", export_format="json"))

    mc.export_completed_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, export_format="json"
    )
    assert mc._t_export_completed[_TR_KEY] == 1


def test_export_denied_increments_counter_and_state(mc):
    mc.process_event(_ev(event_type="tools.export.requested"))
    mc.process_event(_ev(event_type="tools.export.denied", denial_reason="policy"))

    mc.export_denied_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, denial_reason="policy"
    )
    assert mc._t_export_denied[_TR_KEY] == 1


def test_export_failed_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.export.failed", error_code="IO_ERR"))

    mc.export_failed_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, error_code="IO_ERR"
    )


def test_export_success_rate_is_1_after_one_complete(mc):
    mc.process_event(_ev(event_type="tools.export.requested"))
    mc.process_event(_ev(event_type="tools.export.completed"))

    last_set = mc.export_success_rate.labels.return_value.set.call_args
    assert last_set == call(1.0)


def test_export_denial_rate_is_1_after_denial(mc):
    mc.process_event(_ev(event_type="tools.export.requested"))
    mc.process_event(_ev(event_type="tools.export.denied"))

    last_set = mc.export_denial_rate.labels.return_value.set.call_args
    assert last_set == call(1.0)


def test_export_success_rate_is_0_before_any_request(mc):
    """No requests yet → rate should be 0.0 (no division by zero)."""
    mc.process_event(_ev(event_type="tools.export.completed"))
    last_set = mc.export_success_rate.labels.return_value.set.call_args
    assert last_set == call(0.0)


# ===========================================================================
# 9. tools.policy.denied
# ===========================================================================

def test_policy_denied_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.policy.denied", policy_id="pol-42"))

    mc.policy_denied_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL, policy_id="pol-42"
    )
    mc.policy_denied_total.labels.return_value.inc.assert_called_once()


# ===========================================================================
# 10. tools.artifact.*
# ===========================================================================

def test_artifact_created_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.artifact.created", artifact_type="image"))

    mc.artifact_created_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL, artifact_type="image"
    )


def test_artifact_versioned_increments_counter_and_sets_version_gauge(mc):
    mc.process_event(
        _ev(event_type="tools.artifact.versioned", artifact_id="art-1", version=3)
    )

    mc.artifact_versioned_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, artifact_id="art-1"
    )
    mc.artifact_version_count.labels.return_value.set.assert_called_once_with(3)


def test_artifact_deleted_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.artifact.deleted", deletion_type="soft"))

    mc.artifact_deleted_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, deletion_type="soft"
    )


def test_artifact_accessed_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.artifact.accessed", access_type="read"))

    mc.artifact_accessed_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, access_type="read"
    )


def test_artifact_corrupted_increments_counter(mc):
    mc.process_event(
        _ev(event_type="tools.artifact.corrupted", artifact_id="art-2", error_code="CRC")
    )

    mc.artifact_corrupted_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, artifact_id="art-2", error_code="CRC"
    )


# ===========================================================================
# 11. tools.lineage.*
# ===========================================================================

def test_lineage_recorded_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.lineage.recorded"))

    mc.lineage_recorded_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL
    )


def test_lineage_failed_increments_counter(mc):
    mc.process_event(_ev(event_type="tools.lineage.failed", error_code="STORE_ERR"))

    mc.lineage_failed_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id=_TOOL, error_code="STORE_ERR"
    )


# ===========================================================================
# 12. Field resolution – tool_id from event or raw payload (_tool_key)
# ===========================================================================

def test_tool_id_resolved_from_event_or_payload(mc):
    """Metrics key uses event['tool_id'] or payload['tool_id'], not payload_summary."""
    event = {
        "event_type": "tools.tool.invoked",
        "tenant_id": _T,
        "region": _R,
        "payload": {"tool_id": "payload-tool"},
    }
    mc.process_event(event)

    mc.tool_invoked_total.labels.assert_called_once_with(
        tenant_id=_T, region=_R, tool_id="payload-tool"
    )


def test_unknown_fields_default_to_unknown(mc):
    mc.process_event({"event_type": "tools.tool.failed"})

    mc.tool_failures_total.labels.assert_called_once_with(
        tenant_id="unknown", region="unknown", tool_id="unknown", error_code="unknown"
    )


# ===========================================================================
# 13. Robustness – unknown events and malformed input must never raise
# ===========================================================================

def test_unknown_tools_event_is_silently_ignored(mc):
    mc.process_event(_ev(event_type="tools.something.new.unhandled"))
    mc.tool_invoked_total.labels.assert_not_called()
    mc.artifact_created_total.labels.assert_not_called()


def test_empty_event_does_not_raise(mc):
    mc.process_event({})


def test_nonnumeric_latency_is_handled_gracefully(mc):
    mc.process_event(_ev(event_type="tools.tool.completed", latency_ms="not-a-number"))
    mc.tool_latency_ms.labels.assert_not_called()


def test_nonnumeric_timeout_is_handled_gracefully(mc):
    mc.process_event(_ev(event_type="tools.tool.timed_out", timeout_ms="bad"))
    mc.tool_latency_ms.labels.assert_not_called()
