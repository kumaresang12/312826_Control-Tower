"""
Thin async Prometheus HTTP client.

Wraps the three Prometheus endpoints we need:
  - GET /api/v1/query        (instant value, e.g. current monitor reading)
  - GET /api/v1/query_range  (time series, for sparkline + main chart + eval history)
  - GET /api/v1/label/<name>/values  (facet population)

Intentionally not a full Prometheus client — just what the monitors module
uses. No retries, no fancy auth (the cluster Service is reachable in-namespace
without TLS). Adapt when we hit either need.
"""
from __future__ import annotations

import logging
import os
from typing import Any

import httpx

logger = logging.getLogger(__name__)

PROMETHEUS_URL = os.environ.get(
    "PROMETHEUS_URL",
    "http://prometheus.control-tower.svc.cluster.local:9090",
)
DEFAULT_TIMEOUT = 10.0


class PrometheusError(Exception):
    pass


async def query(expr: str, *, at_ms: int | None = None) -> list[dict[str, Any]]:
    """
    Instant query. Returns the raw `result` array from Prometheus, e.g.
        [{"metric": {...}, "value": [<ts>, "<str_value>"]}, ...]
    """
    params: dict[str, Any] = {"query": expr}
    if at_ms is not None:
        params["time"] = at_ms / 1000.0
    async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as client:
        r = await client.get(f"{PROMETHEUS_URL}/api/v1/query", params=params)
    return _unwrap(r, expr)


async def query_range(
    expr: str,
    start_ms: int,
    end_ms: int,
    step_ms: int,
) -> list[dict[str, Any]]:
    """
    Range query. Returns the raw `result` array (matrix), e.g.
        [{"metric": {...}, "values": [[<ts>, "<str_value>"], ...]}, ...]
    """
    params = {
        "query": expr,
        "start": start_ms / 1000.0,
        "end":   end_ms / 1000.0,
        "step":  step_ms / 1000.0,
    }
    async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as client:
        r = await client.get(f"{PROMETHEUS_URL}/api/v1/query_range", params=params)
    return _unwrap(r, expr)


async def label_values(label: str) -> list[str]:
    async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as client:
        r = await client.get(f"{PROMETHEUS_URL}/api/v1/label/{label}/values")
    if r.status_code != 200:
        raise PrometheusError(f"label_values({label}) returned {r.status_code}")
    return r.json().get("data", [])


def _unwrap(r: httpx.Response, expr: str) -> list[dict[str, Any]]:
    if r.status_code != 200:
        logger.warning("prometheus %d for expr=%s body=%s", r.status_code, expr, r.text[:200])
        raise PrometheusError(f"prometheus returned {r.status_code}")
    body = r.json()
    if body.get("status") != "success":
        raise PrometheusError(f"prometheus error: {body.get('error') or body}")
    return body.get("data", {}).get("result", [])


# ─── Convenience helpers used by the assembler ──────────────────────────

async def scalar(expr: str) -> float | None:
    """Convenience: pick the first sample of an instant query, return float or None."""
    result = await query(expr)
    if not result:
        return None
    value = result[0].get("value")
    if not value:
        return None
    try:
        return float(value[1])
    except (TypeError, ValueError):
        return None


async def first_series_points(
    expr: str,
    start_ms: int,
    end_ms: int,
    step_ms: int,
) -> list[tuple[int, float]]:
    """
    Convenience: when an `expr` is expected to return a single series
    (sum/max/avg over everything), grab its `[ms, value]` tuples.

    Multiple matching series are collapsed (sum) to be safe.
    """
    matrix = await query_range(expr, start_ms, end_ms, step_ms)
    if not matrix:
        return []
    by_ts: dict[int, float] = {}
    for s in matrix:
        for ts_s, val_s in s.get("values", []):
            ts_ms = int(float(ts_s) * 1000)
            try:
                val = float(val_s)
            except (TypeError, ValueError):
                continue
            by_ts[ts_ms] = by_ts.get(ts_ms, 0.0) + val
    return sorted(by_ts.items())
