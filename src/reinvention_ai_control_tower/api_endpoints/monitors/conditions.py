"""
Conditions tab + Monitor-as-code (YAML) assemblers.

Both are read-only serializers over the `monitor_metadata` row:
  - GET /v1/monitors/{id}/conditions  → ConditionsResponse
  - GET /v1/monitors/{id}/yaml         → text/yaml

Warn/critical/recovery fall back to the existing single `threshold_*` when
the dedicated columns are unset, so the tab renders sensibly for monitors
seeded from catalog.py (which only carry one threshold).
"""
from __future__ import annotations

import os
import re
import urllib.parse

from reinvention_ai_control_tower.api_endpoints.monitors.models import (
    ConditionsResponse, ConditionView, DeepLinks, FlappingView, PermissionsView,
)
from reinvention_ai_control_tower.api_endpoints.monitors.prometheus_client import (
    PROMETHEUS_URL,
)
from reinvention_ai_control_tower.db_operations.database import AsyncSessionLocal
from reinvention_ai_control_tower.db_operations.models import MonitorMetadata
from reinvention_ai_control_tower.db_operations.monitors_db import monitor_metadata_db

# Deep-links target the native data-source UIs (Grafana is retired). The
# in-cluster addresses (prometheus:9090 / loki:3100) aren't browser-reachable,
# so prod sets *_PUBLIC_URL to the externally-routable URLs; default to the
# in-cluster ones for local/dev.
PROMETHEUS_PUBLIC_URL = os.getenv("PROMETHEUS_PUBLIC_URL", PROMETHEUS_URL)
LOKI_PUBLIC_URL = os.getenv("LOKI_PUBLIC_URL", os.getenv("LOKI_URL", "http://loki:3100"))

_PROMQL_FUNCS = {
    "sum", "rate", "irate", "avg", "max", "min", "count", "increase", "by",
    "le", "on", "topk", "bottomk", "sort_desc", "sort", "time", "vector",
    "histogram_quantile", "quantile_over_time", "avg_over_time", "max_over_time",
    "min_over_time", "stddev_over_time", "group", "without", "ignoring",
}


def _extract_metric(expr: str) -> str:
    """Best-effort base metric name out of a PromQL expression."""
    for tok in re.findall(r"[a-zA-Z_:][a-zA-Z0-9_:]*", expr):
        if tok not in _PROMQL_FUNCS and "_" in tok:
            return tok
    return expr.strip()


def _derive_aggregation(expr: str, stored: str | None) -> str:
    if "quantile_over_time(0.95" in expr or "histogram_quantile(0.95" in expr:
        return "p95"
    if "histogram_quantile(0.99" in expr:
        return "p99"
    if "rate(" in expr or "irate(" in expr or "increase(" in expr:
        return "rate"
    return stored or "rate"


def _ms_to_human(ms: int | None) -> str:
    if not ms:
        return "—"
    s = ms // 1000
    if s % 3600 == 0:
        return f"{s // 3600}h"
    if s % 60 == 0:
        return f"{s // 60}m"
    return f"{s}s"


def _prom_graph(expr: str, range_input: str = "1h") -> str:
    """Prometheus expression-browser deep-link (native UI, no Grafana)."""
    params = {"g0.expr": expr, "g0.tab": "0", "g0.range_input": range_input}
    return f"{PROMETHEUS_PUBLIC_URL}/graph?" + urllib.parse.urlencode(params)


def _loki_logs(service: str) -> str:
    """Loki query_range URL filtered to the monitor's service (native API)."""
    logql = f'{{service="{service}"}}'
    params = {"query": logql, "since": "1h", "limit": "100", "direction": "backward"}
    return f"{LOKI_PUBLIC_URL}/loki/api/v1/query_range?" + urllib.parse.urlencode(params)


def _tags(r: MonitorMetadata) -> list[str]:
    out = []
    for k, v in (("service", r.service), ("env", r.env), ("region", r.region),
                 ("cluster", r.cluster), ("team", r.team)):
        if v:
            out.append(f"{k}:{v}")
    return out


async def assemble_conditions(monitor_id: str) -> ConditionsResponse | None:
    async with AsyncSessionLocal() as session:
        r = await monitor_metadata_db.get(session, monitor_id)
    if r is None:
        return None

    critical = r.threshold_critical if r.threshold_critical is not None else r.threshold_value
    warning = r.threshold_warn
    if warning is None and critical is not None:
        warning = round(0.8 * critical, 4)
    recovery = r.recovery_threshold if r.recovery_threshold is not None else r.threshold_value

    edit_team = r.edit_team or r.team
    mute_scope = r.mute_scope or "on-call only"
    display = f"Edit · {edit_team or '—'} · Mute · {mute_scope}"

    return ConditionsResponse(
        id=r.rule_id,
        title=r.title or r.rule_id,
        monitor_type=r.monitor_type or "metric",
        aggregation=_derive_aggregation(r.expr or "", r.aggregation),
        evaluation_window_ms=r.evaluation_window_ms or 300_000,
        condition=ConditionView(
            op=r.threshold_comparator,
            warning=warning,
            critical=critical,
            unit=r.unit or "short",
            recovery=recovery,
            no_data=r.no_data_policy or "ignore",
        ),
        recovery_threshold=recovery,
        no_data_policy=r.no_data_policy or "ignore",
        flapping=FlappingView(
            required_evals=r.flapping_required_evals or 3,
            window_ms=r.flapping_window_ms or 300_000,
        ),
        permissions=PermissionsView(
            edit_team=edit_team, edit_scope=r.edit_scope or "team",
            mute_team=r.mute_team or edit_team, mute_scope=mute_scope,
            display=display,
        ),
        tags=_tags(r),
        runbook_url=r.runbook_url,
        links=DeepLinks(
            investigate_metric=_prom_graph(r.expr or ""),
            search_logs=_loki_logs(r.service or ""),
        ),
    )


def _yaml_list(items: list[str]) -> str:
    return "[" + ", ".join(f'"{i}"' for i in items) + "]"


async def assemble_yaml(monitor_id: str) -> str | None:
    """Render the monitor as a YAML 'monitor-as-code' document (string)."""
    async with AsyncSessionLocal() as session:
        r = await monitor_metadata_db.get(session, monitor_id)
    if r is None:
        return None

    critical = r.threshold_critical if r.threshold_critical is not None else r.threshold_value
    warning = r.threshold_warn if r.threshold_warn is not None else critical
    recovery = r.recovery_threshold if r.recovery_threshold is not None else r.threshold_value
    agg = _derive_aggregation(r.expr or "", r.aggregation)

    lines = [
        f"# monitor: {r.title or r.rule_id}",
        f"type: {r.monitor_type or 'metric'}",
        f"service: {r.service or ''}",
        f"team: {r.team or ''}",
        f"priority: {r.priority or ''}",
        "query:",
        f"  metric: {_extract_metric(r.expr or '')}",
        f"  aggregation: {agg}",
        f"  window: {_ms_to_human(r.evaluation_window_ms or 300_000)}",
        "  filters:",
        f"    env: {r.env or ''}",
        f"    region: {r.region or ''}",
        f"    cluster: {r.cluster or ''}",
        "condition:",
        f'  op: "{r.threshold_comparator or ""}"',
        f"  warning: {warning if warning is not None else 'null'}",
        f"  critical: {critical if critical is not None else 'null'}",
        f"  unit: {r.unit or 'short'}",
        f"  recovery: {recovery if recovery is not None else 'null'}",
        f"  no_data: {r.no_data_policy or 'ignore'}",
        "notify:",
        # channels/escalation come from the notifications tables (not yet built)
        "  channels: []",
        "  escalation: null",
        f"  runbook: {r.runbook_url or 'null'}",
        f"tags: {_yaml_list(_tags(r))}",
        f"# raw_promql: {r.expr or ''}",
    ]
    return "\n".join(lines) + "\n"
