"""Unit tests for MetricsCollector.record_event_kpis().

Strategy
--------
* All Prometheus class constructors (Counter, Histogram, Gauge) are patched
  so no real metrics are registered in the global prometheus_client registry,
  avoiding "already registered" collisions between tests.
* After constructing the collector, increment(), observe(), and set_gauge()
  are replaced with MagicMocks so tests can assert on method calls without
  needing the underlying _counters/_histograms/_gauges dicts to be populated.
* The in-memory activity dicts (_active_runs, _active_collab_sessions,
  _pending_hitl) store id→timestamp and are verified directly.
"""

from __future__ import annotations

import time
from unittest.mock import MagicMock, call, patch

import pytest


# ---------------------------------------------------------------------------
# Fixture
# ---------------------------------------------------------------------------

@pytest.fixture()
def mc():
    """MetricsCollector with Prometheus registration bypassed.

    increment/observe/set_gauge are replaced with MagicMocks so that every
    test can assert on the exact name/labels passed without wiring up the
    real Prometheus registry.
    """
    with (
        patch("reinvention_ai_control_tower.core.metrics.Counter"),
        patch("reinvention_ai_control_tower.core.metrics.Histogram"),
        patch("reinvention_ai_control_tower.core.metrics.Gauge"),
    ):
        from reinvention_ai_control_tower.core.metrics import MetricsCollector

        collector = MetricsCollector(namespace="test_kpi")

    collector.increment = MagicMock(name="increment")
    collector.observe = MagicMock(name="observe")
    collector.set_gauge = MagicMock(name="set_gauge")
    return collector


def _ev(**kwargs) -> dict:
    """Build a minimal normalized event with sensible defaults."""
    base = {"event_type": "hub.run.completed", "region": "us-east-1"}
    base.update(kwargs)
    return base


# ===========================================================================
# 1. Label derivation
# ===========================================================================

class TestLabelDerivation:
    def test_module_from_event_category(self, mc):
        mc.record_event_kpis(_ev(event_type="hub.run.completed", event_category="hub"))
        mc.increment.assert_any_call(
            "module_events_total",
            labels={
                "module": "hub",
                "event_type": "hub.run.completed",
                "status": "success",
                "severity": "info",
                "region": "us-east-1",
            },
        )

    def test_module_from_event_type_prefix_when_no_category(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.call.completed"))
        mc.increment.assert_any_call(
            "module_events_total",
            labels={
                "module": "connectors",
                "event_type": "connectors.call.completed",
                "status": "success",
                "severity": "info",
                "region": "us-east-1",
            },
        )

    def test_module_unknown_when_event_type_has_no_dot(self, mc):
        mc.record_event_kpis(_ev(event_type="somethingflat"))
        mc.increment.assert_any_call(
            "module_events_total",
            labels={
                "module": "unknown",
                "event_type": "somethingflat",
                "status": "unknown",
                "severity": "info",
                "region": "us-east-1",
            },
        )

    def test_status_from_raw_status_field(self, mc):
        mc.record_event_kpis(_ev(event_type="hub.run.completed", status="custom_status"))
        mc.increment.assert_any_call(
            "module_events_total",
            labels={
                "module": "hub",
                "event_type": "hub.run.completed",
                "status": "custom_status",
                "severity": "info",
                "region": "us-east-1",
            },
        )

    def test_status_derived_from_event_type_failed_suffix(self, mc):
        mc.record_event_kpis(_ev(event_type="hub.run.failed"))
        mc.increment.assert_any_call(
            "module_events_total",
            labels={
                "module": "hub",
                "event_type": "hub.run.failed",
                "status": "failure",
                "severity": "error",
                "region": "us-east-1",
            },
        )

    def test_severity_error_for_failed_suffix(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.call.failed"))
        call_kwargs = {
            c.kwargs["labels"]["severity"]
            for c in mc.increment.call_args_list
            if c.kwargs.get("labels", {}).get("event_type") == "connectors.call.failed"
               and "severity" in c.kwargs.get("labels", {})
        }
        assert "error" in call_kwargs

    def test_severity_warning_for_denied_suffix(self, mc):
        mc.record_event_kpis(_ev(event_type="hub.policy.denied"))
        first_call_labels = mc.increment.call_args_list[0].kwargs["labels"]
        assert first_call_labels["severity"] == "warning"

    def test_region_unknown_when_missing(self, mc):
        mc.record_event_kpis({"event_type": "hub.run.completed"})
        first_call_labels = mc.increment.call_args_list[0].kwargs["labels"]
        assert first_call_labels["region"] == "unknown"


# ===========================================================================
# 2. _normalize_status — suffix mapping
# ===========================================================================

class TestNormalizeStatus:
    """Direct unit tests for MetricsCollector._normalize_status.

    Calls the static method directly so coverage is independent of the
    record_event_kpis integration path.
    """

    @pytest.fixture(autouse=True)
    def _import(self):
        with (
            patch("reinvention_ai_control_tower.core.metrics.Counter"),
            patch("reinvention_ai_control_tower.core.metrics.Histogram"),
            patch("reinvention_ai_control_tower.core.metrics.Gauge"),
        ):
            from reinvention_ai_control_tower.core.metrics import MetricsCollector
            self.fn = MetricsCollector._normalize_status

    # raw_status always wins
    def test_raw_status_takes_precedence(self):
        assert self.fn("hub.run.failed", "custom") == "custom"

    def test_raw_status_lowercased(self):
        assert self.fn("hub.run.failed", "FAILURE") == "failure"

    # success group
    def test_completed_is_success(self):
        assert self.fn("hub.run.completed", None) == "success"

    def test_created_is_success(self):
        assert self.fn("hub.run.created", None) == "success"

    def test_published_is_success(self):
        assert self.fn("marketplace.asset.published", None) == "success"

    def test_approved_is_success(self):
        assert self.fn("marketplace.asset.approved", None) == "success"

    def test_executed_is_success(self):
        assert self.fn("memory.search.executed", None) == "success"

    # failure group
    def test_failed_is_failure(self):
        assert self.fn("hub.run.failed", None) == "failure"

    def test_timed_out_is_failure(self):
        assert self.fn("hub.run.timed_out", None) == "failure"

    def test_corrupted_is_failure(self):
        assert self.fn("tools.artifact.corrupted", None) == "failure"

    # denied group
    def test_denied_is_denied(self):
        assert self.fn("hub.policy.denied", None) == "denied"

    def test_rate_limited_is_denied(self):
        assert self.fn("connectors.rate_limited", None) == "denied"

    # new suffixes
    def test_cancelled_is_cancelled(self):
        assert self.fn("hub.run.cancelled", None) == "cancelled"

    def test_skipped_is_skipped(self):
        assert self.fn("hub.step.skipped", None) == "skipped"

    def test_retried_is_retried(self):
        assert self.fn("hub.step.retried", None) == "retried"

    def test_truncated_is_truncated(self):
        assert self.fn("memory.search.truncated", None) == "truncated"

    # pending
    def test_pending_is_pending(self):
        assert self.fn("hub.run.pending", None) == "pending"

    # fallthrough
    def test_unrecognised_suffix_is_unknown(self):
        assert self.fn("hub.run.started", None) == "unknown"

    def test_empty_event_type_is_unknown(self):
        assert self.fn("", None) == "unknown"

    def test_matching_is_case_insensitive(self):
        assert self.fn("hub.run.CANCELLED", None) == "cancelled"


# ===========================================================================
# 3. Platform counters
# ===========================================================================

class TestPlatformCounters:
    def test_platform_event_region_total(self, mc):
        mc.record_event_kpis(_ev(region="ap-southeast-1"))
        mc.increment.assert_any_call(
            "platform_event_region_total", labels={"region": "ap-southeast-1"}
        )

    def test_correlation_coverage_both(self, mc):
        mc.record_event_kpis(_ev(trace_id="t1", run_id="r1"))
        mc.increment.assert_any_call(
            "platform_correlation_keys_total", labels={"coverage": "both"}
        )

    def test_correlation_coverage_trace_only(self, mc):
        mc.record_event_kpis(_ev(trace_id="t1"))
        mc.increment.assert_any_call(
            "platform_correlation_keys_total", labels={"coverage": "trace_only"}
        )

    def test_correlation_coverage_run_only(self, mc):
        mc.record_event_kpis(_ev(run_id="r1"))
        mc.increment.assert_any_call(
            "platform_correlation_keys_total", labels={"coverage": "run_only"}
        )

    def test_correlation_coverage_none(self, mc):
        mc.record_event_kpis(_ev())
        mc.increment.assert_any_call(
            "platform_correlation_keys_total", labels={"coverage": "none"}
        )

    def test_token_count_incremented(self, mc):
        mc.record_event_kpis(_ev(token_count=42))
        mc.increment.assert_any_call(
            "platform_token_count_total", value=42.0, labels={"module": "hub"}
        )

    def test_token_count_skipped_when_none(self, mc):
        mc.record_event_kpis(_ev())
        names = [c.args[0] for c in mc.increment.call_args_list]
        assert "platform_token_count_total" not in names

    def test_token_count_skipped_when_negative(self, mc):
        mc.record_event_kpis(_ev(token_count=-1))
        names = [c.args[0] for c in mc.increment.call_args_list]
        assert "platform_token_count_total" not in names

    def test_byte_count_incremented(self, mc):
        mc.record_event_kpis(_ev(byte_count=1024))
        mc.increment.assert_any_call(
            "platform_byte_count_total", value=1024.0, labels={"module": "hub"}
        )

    def test_byte_count_skipped_when_none(self, mc):
        mc.record_event_kpis(_ev())
        names = [c.args[0] for c in mc.increment.call_args_list]
        assert "platform_byte_count_total" not in names


# ===========================================================================
# 3. Histogram observation — module_latency_ms
# ===========================================================================

class TestLatencyHistogram:
    def test_module_latency_observed(self, mc):
        mc.record_event_kpis(_ev(latency_ms=120))
        mc.observe.assert_any_call(
            "module_latency_ms", 120.0,
            labels={"module": "hub", "event_type": "hub.run.completed"},
        )

    def test_module_latency_skipped_when_none(self, mc):
        mc.record_event_kpis(_ev())
        observed_names = [c.args[0] for c in mc.observe.call_args_list]
        assert "module_latency_ms" not in observed_names

    def test_module_latency_skipped_when_negative(self, mc):
        mc.record_event_kpis(_ev(latency_ms=-5))
        observed_names = [c.args[0] for c in mc.observe.call_args_list]
        assert "module_latency_ms" not in observed_names

    def test_module_errors_total_on_error_severity(self, mc):
        mc.record_event_kpis(_ev(event_type="hub.run.failed", error_code="ERR_TIMEOUT"))
        mc.increment.assert_any_call(
            "module_errors_total",
            labels={
                "module": "hub",
                "event_type": "hub.run.failed",
                "error_code": "ERR_TIMEOUT",
            },
        )

    def test_module_errors_total_error_code_defaults_to_none_string(self, mc):
        mc.record_event_kpis(_ev(event_type="hub.run.failed"))
        mc.increment.assert_any_call(
            "module_errors_total",
            labels={
                "module": "hub",
                "event_type": "hub.run.failed",
                "error_code": "none",
            },
        )

    def test_module_errors_total_not_emitted_for_info(self, mc):
        mc.record_event_kpis(_ev(event_type="hub.run.completed"))
        names = [c.args[0] for c in mc.increment.call_args_list]
        assert "module_errors_total" not in names


# ===========================================================================
# 4. Hub KPIs — streams, journeys, and steps
# ===========================================================================

class TestHubKpis:
    def test_hub_stream_started_increments_and_updates_active_gauge(self, mc):
        mc.record_event_kpis(
            _ev(
                event_type="hub.stream.started",
                run_id="stream-1",
                payload_summary={"model": "bedrock-claude-sonnet-4-5"},
            )
        )
        mc.increment.assert_any_call(
            "hub_stream_started_total",
            labels={"tenant_id": "unknown", "region": "us-east-1", "model": "bedrock-claude-sonnet-4-5"},
        )
        mc.set_gauge.assert_any_call("hub_active_streams", 1.0)

    def test_hub_stream_completed_records_completion_and_latency(self, mc):
        mc._active_runs["stream-1"] = time.time()
        mc.record_event_kpis(
            _ev(
                event_type="hub.stream.completed",
                run_id="stream-1",
                payload_summary={
                    "task_name": "execution",
                    "is_task_complete": True,
                    "latency_ms": 1309971,
                    "total_characters": 0,
                    "total_chunks": 0,
                },
            )
        )
        mc.increment.assert_any_call(
            "hub_stream_completed_total",
            labels={
                "tenant_id": "unknown",
                "region": "us-east-1",
                "task_name": "execution",
                "completion_state": "complete",
            },
        )
        mc.observe.assert_any_call(
            "hub_stream_latency_ms",
            1309971.0,
            labels={"tenant_id": "unknown", "region": "us-east-1", "task_name": "execution"},
        )
        mc.set_gauge.assert_any_call("hub_active_streams", 0.0)

    def test_hub_journey_started_increments_and_observes_total_steps(self, mc):
        mc.record_event_kpis(
            _ev(
                event_type="hub.journey.execution.started",
                payload_summary={"total_steps": 18},
            )
        )
        mc.increment.assert_any_call(
            "hub_journey_execution_total",
            labels={"tenant_id": "unknown", "region": "us-east-1", "status": "started"},
        )
        mc.observe.assert_any_call(
            "hub_journey_total_steps",
            18.0,
            labels={"tenant_id": "unknown", "region": "us-east-1"},
        )

    def test_hub_journey_completed_records_step_outcomes(self, mc):
        mc.record_event_kpis(
            _ev(
                event_type="hub.journey.execution.completed",
                payload_summary={
                    "total_steps": 18,
                    "steps_completed": 18,
                    "steps_failed": 0,
                    "steps_skipped": 0,
                },
            )
        )
        mc.increment.assert_any_call(
            "hub_journey_execution_total",
            labels={"tenant_id": "unknown", "region": "us-east-1", "status": "completed"},
        )
        mc.increment.assert_any_call(
            "hub_journey_steps_total",
            value=18.0,
            labels={"tenant_id": "unknown", "region": "us-east-1", "outcome": "completed"},
        )

    def test_hub_step_completed_records_total_latency_and_output(self, mc):
        mc.record_event_kpis(
            _ev(
                event_type="hub.step.execution.completed",
                payload_summary={"duration_ms": 81901, "output_length": 28759},
            )
        )
        mc.increment.assert_any_call(
            "hub_step_execution_total",
            labels={"tenant_id": "unknown", "region": "us-east-1", "status": "completed"},
        )
        mc.observe.assert_any_call(
            "hub_step_execution_latency_ms",
            81901.0,
            labels={"tenant_id": "unknown", "region": "us-east-1"},
        )
        mc.observe.assert_any_call(
            "hub_step_output_length",
            28759.0,
            labels={"tenant_id": "unknown", "region": "us-east-1"},
        )

    def test_hub_step_retry_records_retry_type(self, mc):
        mc.record_event_kpis(
            _ev(
                event_type="hub.step.execution.retry",
                payload_summary={"retry_type": "automatic"},
            )
        )
        mc.increment.assert_any_call(
            "hub_step_execution_total",
            labels={"tenant_id": "unknown", "region": "us-east-1", "status": "retry"},
        )
        mc.increment.assert_any_call(
            "hub_step_retry_total",
            labels={"tenant_id": "unknown", "region": "us-east-1", "retry_type": "automatic"},
        )


# ===========================================================================
# 6. Connectors KPIs
# ===========================================================================

class TestConnectorsKpis:
    def test_connectors_calls_total_on_completed(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.call.completed"))
        mc.increment.assert_any_call("connectors_calls_total", labels={"status": "success"})

    def test_connectors_calls_total_on_failed(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.call.failed"))
        mc.increment.assert_any_call("connectors_calls_total", labels={"status": "failure"})

    def test_connectors_latency_observed_on_completed(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.call.completed", latency_ms=33))
        mc.observe.assert_any_call("connectors_latency_ms", 33.0)

    def test_connectors_latency_not_observed_on_failed(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.call.failed", latency_ms=10))
        observed_names = [c.args[0] for c in mc.observe.call_args_list]
        assert "connectors_latency_ms" not in observed_names

    def test_connectors_residency_denied(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.residency.denied"))
        mc.increment.assert_any_call("connectors_residency_denied_total")

    def test_connectors_response_filtered(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.response.filtered"))
        mc.increment.assert_any_call("connectors_response_filtered_total")

    def test_connectors_rate_limited(self, mc):
        mc.record_event_kpis(_ev(event_type="connectors.rate_limited"))
        mc.increment.assert_any_call("connectors_rate_limited_total")


# ===========================================================================
# 7. Memory KPIs
# ===========================================================================

class TestMemoryKpis:
    def test_memory_search_total_on_executed(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.search.executed"))
        mc.increment.assert_any_call("memory_search_total", labels={"status": "success"})

    def test_memory_search_total_on_failed(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.search.failed"))
        mc.increment.assert_any_call("memory_search_total", labels={"status": "failure"})

    def test_memory_search_total_on_truncated(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.search.truncated"))
        mc.increment.assert_any_call("memory_search_total", labels={"status": "unknown"})

    def test_memory_search_latency_observed_on_executed(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.search.executed", latency_ms=15))
        mc.observe.assert_any_call("memory_search_latency_ms", 15.0)

    def test_memory_search_latency_not_observed_on_failed(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.search.failed", latency_ms=5))
        observed_names = [c.args[0] for c in mc.observe.call_args_list]
        assert "memory_search_latency_ms" not in observed_names

    def test_memory_cache_hit(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.cache.hit"))
        mc.increment.assert_any_call("memory_cache_total", labels={"result": "hit"})

    def test_memory_cache_miss(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.cache.miss"))
        mc.increment.assert_any_call("memory_cache_total", labels={"result": "miss"})

    def test_memory_model_switch(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.model_version.changed"))
        mc.increment.assert_any_call("memory_model_switch_total")

    def test_memory_index_switch(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.index_version.changed"))
        mc.increment.assert_any_call("memory_index_switch_total")

    def test_memory_access_denied(self, mc):
        mc.record_event_kpis(_ev(event_type="memory.access.denied"))
        mc.increment.assert_any_call("memory_access_denied_total")


# ===========================================================================
# 8. Canvas KPIs — basic counters
# ===========================================================================

class TestCanvasCounterKpis:
    def test_canvas_document_created(self, mc):
        mc.record_event_kpis(_ev(event_type="canvas.document.created"))
        mc.increment.assert_any_call("canvas_document_created_total")

    def test_canvas_document_updated(self, mc):
        mc.record_event_kpis(_ev(event_type="canvas.document.updated"))
        mc.increment.assert_any_call("canvas_document_updated_total")

    def test_canvas_export_requested(self, mc):
        mc.record_event_kpis(_ev(event_type="canvas.export.requested"))
        mc.increment.assert_any_call("canvas_export_requested_total")

    def test_canvas_hitl_requested(self, mc):
        mc.record_event_kpis(_ev(event_type="canvas.hitl.approval.requested"))
        mc.increment.assert_any_call("canvas_hitl_requested_total")

    def test_canvas_hitl_completed(self, mc):
        mc.record_event_kpis(_ev(event_type="canvas.hitl.approval.completed"))
        mc.increment.assert_any_call("canvas_hitl_completed_total")


# ===========================================================================
# 9. Canvas active-session gauge
# ===========================================================================

class TestCanvasCollaborationGauge:
    def test_session_added_on_started_via_payload(self, mc):
        event = _ev(
            event_type="canvas.collaboration.started",
            payload_summary={"session_id": "sess-1"},
        )
        mc.record_event_kpis(event)
        assert "sess-1" in mc._active_collab_sessions
        mc.set_gauge.assert_any_call("canvas_collaboration_sessions_active", 1.0)

    def test_session_added_on_started_via_invocation_id(self, mc):
        event = _ev(
            event_type="canvas.collaboration.started",
            invocation_id="inv-99",
        )
        mc.record_event_kpis(event)
        assert "inv-99" in mc._active_collab_sessions
        mc.set_gauge.assert_any_call("canvas_collaboration_sessions_active", 1.0)

    def test_session_removed_on_ended(self, mc):
        mc._active_collab_sessions.add("sess-1")
        event = _ev(
            event_type="canvas.collaboration.ended",
            payload_summary={"session_id": "sess-1"},
        )
        mc.record_event_kpis(event)
        assert "sess-1" not in mc._active_collab_sessions
        mc.set_gauge.assert_any_call("canvas_collaboration_sessions_active", 0.0)

    def test_ended_ignores_unknown_session(self, mc):
        event = _ev(
            event_type="canvas.collaboration.ended",
            payload_summary={"session_id": "ghost"},
        )
        mc.record_event_kpis(event)
        mc.set_gauge.assert_not_called()

    def test_started_without_session_id_does_not_update_gauge(self, mc):
        mc.record_event_kpis(_ev(event_type="canvas.collaboration.started"))
        mc.set_gauge.assert_not_called()

    def test_multiple_concurrent_sessions_tracked(self, mc):
        mc.record_event_kpis(
            _ev(event_type="canvas.collaboration.started", payload_summary={"session_id": "s1"})
        )
        mc.record_event_kpis(
            _ev(event_type="canvas.collaboration.started", payload_summary={"session_id": "s2"})
        )
        assert set(mc._active_collab_sessions) == {"s1", "s2"}
        mc.set_gauge.assert_any_call("canvas_collaboration_sessions_active", 2.0)


# ===========================================================================
# 10. Canvas HITL pending gauge
# ===========================================================================

class TestCanvasHitlGauge:
    def test_hitl_requested_adds_to_pending_set(self, mc):
        mc.record_event_kpis(
            _ev(event_type="canvas.hitl.approval.requested", step_id="step-42")
        )
        assert "step-42" in mc._pending_hitl
        mc.set_gauge.assert_any_call("canvas_hitl_pending_active", 1.0)

    def test_hitl_completed_removes_from_pending_set(self, mc):
        mc._pending_hitl.add("step-42")
        mc.record_event_kpis(
            _ev(event_type="canvas.hitl.approval.completed", step_id="step-42")
        )
        assert "step-42" not in mc._pending_hitl
        mc.set_gauge.assert_any_call("canvas_hitl_pending_active", 0.0)

    def test_hitl_completed_ignores_unknown_step(self, mc):
        initial_gauge_calls = mc.set_gauge.call_count
        mc.record_event_kpis(
            _ev(event_type="canvas.hitl.approval.completed", step_id="ghost-step")
        )
        assert mc.set_gauge.call_count == initial_gauge_calls

    def test_hitl_requested_without_step_id_does_not_update_gauge(self, mc):
        mc.record_event_kpis(_ev(event_type="canvas.hitl.approval.requested"))
        mc.set_gauge.assert_not_called()


# ===========================================================================
# 11. Marketplace KPIs
# ===========================================================================

class TestMarketplaceKpis:
    def test_marketplace_agent_installed(self, mc):
        mc.record_event_kpis(_ev(event_type="marketplace.agent.installed"))
        mc.increment.assert_any_call("marketplace_asset_installed_total")

    def test_marketplace_asset_installed(self, mc):
        mc.record_event_kpis(_ev(event_type="marketplace.asset.installed"))
        mc.increment.assert_any_call("marketplace_asset_installed_total")

    def test_marketplace_agent_rollback(self, mc):
        mc.record_event_kpis(_ev(event_type="marketplace.agent.rollback"))
        mc.increment.assert_any_call("marketplace_asset_rollback_total")

    def test_marketplace_asset_rollback(self, mc):
        mc.record_event_kpis(_ev(event_type="marketplace.asset.rollback"))
        mc.increment.assert_any_call("marketplace_asset_rollback_total")

    def test_marketplace_agent_approved(self, mc):
        mc.record_event_kpis(_ev(event_type="marketplace.agent.approved"))
        mc.increment.assert_any_call("marketplace_asset_approved_total")

    def test_marketplace_asset_approved(self, mc):
        mc.record_event_kpis(_ev(event_type="marketplace.asset.approved"))
        mc.increment.assert_any_call("marketplace_asset_approved_total")

    def test_marketplace_asset_deprecated(self, mc):
        mc.record_event_kpis(_ev(event_type="marketplace.asset.deprecated"))
        mc.increment.assert_any_call("marketplace_asset_deprecated_total")


# ===========================================================================
# 12. Control Tower KPIs
# ===========================================================================

class TestControlTowerKpis:
    def test_controltower_admin_action(self, mc):
        mc.record_event_kpis(_ev(event_type="controltower.admin.action.performed"))
        mc.increment.assert_any_call(
            "controltower_admin_actions_total", labels={"status": "unknown"}
        )

    def test_controltower_admin_action_with_explicit_status(self, mc):
        mc.record_event_kpis(
            _ev(event_type="controltower.admin.action.performed", status="success")
        )
        mc.increment.assert_any_call(
            "controltower_admin_actions_total", labels={"status": "success"}
        )

    def test_controltower_evidence_exported(self, mc):
        mc.record_event_kpis(_ev(event_type="controltower.evidence.exported"))
        mc.increment.assert_any_call(
            "controltower_evidence_exports_total", labels={"status": "completed"}
        )

    def test_controltower_evidence_export_failed(self, mc):
        mc.record_event_kpis(_ev(event_type="controltower.evidence.export.failed"))
        mc.increment.assert_any_call(
            "controltower_evidence_exports_total", labels={"status": "failed"}
        )

    def test_controltower_anomaly_detected(self, mc):
        mc.record_event_kpis(
            _ev(
                event_type="controltower.anomaly.detected",
                payload_summary={"severity": "critical"},
            )
        )
        mc.increment.assert_any_call(
            "controltower_anomalies_total", labels={"severity": "critical"}
        )

    def test_controltower_anomaly_detected_severity_from_status_when_no_payload(self, mc):
        mc.record_event_kpis(
            _ev(event_type="controltower.anomaly.detected", status="high")
        )
        mc.increment.assert_any_call(
            "controltower_anomalies_total", labels={"severity": "high"}
        )

    def test_controltower_anomaly_severity_defaults_to_warning(self, mc):
        mc.record_event_kpis(_ev(event_type="controltower.anomaly.detected"))
        mc.increment.assert_any_call(
            "controltower_anomalies_total", labels={"severity": "warning"}
        )

    def test_controltower_anomaly_detection_latency_observed(self, mc):
        mc.record_event_kpis(
            _ev(
                event_type="controltower.anomaly.detected",
                payload_summary={"detection_latency_s": 0.42},
            )
        )
        mc.observe.assert_any_call(
            "controltower_anomaly_detection_latency_seconds", 0.42
        )

    def test_controltower_anomaly_latency_skipped_when_negative(self, mc):
        mc.record_event_kpis(
            _ev(
                event_type="controltower.anomaly.detected",
                payload_summary={"detection_latency_s": -1},
            )
        )
        observed_names = [c.args[0] for c in mc.observe.call_args_list]
        assert "controltower_anomaly_detection_latency_seconds" not in observed_names


# ===========================================================================
# 13. Exception safety
# ===========================================================================

class TestExceptionSafety:
    def test_exception_in_increment_does_not_propagate(self, mc):
        mc.increment.side_effect = RuntimeError("boom")
        # Should not raise — the outer try/except catches it
        mc.record_event_kpis(_ev(event_type="hub.run.completed"))

    def test_badly_formed_event_does_not_propagate(self, mc):
        mc.record_event_kpis(None)  # type: ignore[arg-type]

    def test_empty_event_does_not_propagate(self, mc):
        mc.record_event_kpis({})


# ===========================================================================
# 14. Activity tracker TTL expiry
# ===========================================================================

class TestExpireActivityTrackers:
    """Tests for _expire_activity_trackers and the periodic sweep wired into
    record_event_kpis.  Uses time manipulation rather than sleeping."""

    def test_stale_run_is_evicted_and_gauge_updated(self, mc):
        past = time.time() - mc._ACTIVITY_TTL_S - 1
        mc._active_runs["old-run"] = past
        mc._expire_activity_trackers()
        assert "old-run" not in mc._active_runs
        mc.set_gauge.assert_any_call("hub_active_runs", 0.0)

    def test_fresh_run_is_not_evicted(self, mc):
        mc._active_runs["new-run"] = time.time()
        mc._expire_activity_trackers()
        assert "new-run" in mc._active_runs
        mc.set_gauge.assert_not_called()

    def test_mixed_runs_only_stale_evicted(self, mc):
        past = time.time() - mc._ACTIVITY_TTL_S - 1
        mc._active_runs["old"] = past
        mc._active_runs["fresh"] = time.time()
        mc._expire_activity_trackers()
        assert "old" not in mc._active_runs
        assert "fresh" in mc._active_runs
        mc.set_gauge.assert_any_call("hub_active_runs", 1.0)

    def test_stale_collab_session_is_evicted(self, mc):
        past = time.time() - mc._ACTIVITY_TTL_S - 1
        mc._active_collab_sessions["sess-x"] = past
        mc._expire_activity_trackers()
        assert "sess-x" not in mc._active_collab_sessions
        mc.set_gauge.assert_any_call("canvas_collaboration_sessions_active", 0.0)

    def test_stale_hitl_entry_is_evicted(self, mc):
        past = time.time() - mc._ACTIVITY_TTL_S - 1
        mc._pending_hitl["step-x"] = past
        mc._expire_activity_trackers()
        assert "step-x" not in mc._pending_hitl
        mc.set_gauge.assert_any_call("canvas_hitl_pending_active", 0.0)

    def test_no_gauge_call_when_nothing_is_stale(self, mc):
        mc._active_runs["r"] = time.time()
        mc._active_collab_sessions["s"] = time.time()
        mc._pending_hitl["h"] = time.time()
        mc._expire_activity_trackers()
        mc.set_gauge.assert_not_called()

    def test_periodic_sweep_triggered_after_n_calls(self, mc):
        mc._expire_activity_trackers = MagicMock(name="_expire_activity_trackers")
        n = mc._ACTIVITY_EXPIRE_EVERY_N
        for _ in range(n - 1):
            mc.record_event_kpis(_ev())
        mc._expire_activity_trackers.assert_not_called()
        mc.record_event_kpis(_ev())
        mc._expire_activity_trackers.assert_called_once()

    def test_periodic_sweep_fires_again_after_second_interval(self, mc):
        mc._expire_activity_trackers = MagicMock(name="_expire_activity_trackers")
        n = mc._ACTIVITY_EXPIRE_EVERY_N
        for _ in range(2 * n):
            mc.record_event_kpis(_ev())
        assert mc._expire_activity_trackers.call_count == 2
