"""
Thin async Prometheus HTTP client.

Wraps the three Prometheus endpoints we need:
  - GET /api/v1/query        (instant value, e.g. current monitor reading)
  - GET /api/v1/query_range  (time series, for sparkline + main chart + eval history)
  - GET /api/v1/label/<name>/values  (facet population)

Two-tier cache in front of every Prom call:

  1. In-process asyncio lock per cache key — prevents the thundering-herd
     where N concurrent requests all miss the cache and hammer Prometheus
     simultaneously. Only one in-flight call per key; the rest await its
     result.

  2. Redis with a short TTL (default 5s) — shared across api workers and
     replicas, so the same monitor's PromQL doesn't re-query Prom every
     time a different client refreshes the dashboard.

Both can be disabled per-call (`use_cache=False`) and the Redis layer
auto-disables on connection errors so it never blocks the user path.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
from typing import Any

import httpx

from reinvention_ai_control_tower.db_operations.redis_client import RedisClient

logger = logging.getLogger(__name__)

PROMETHEUS_URL = os.environ.get(
    "PROMETHEUS_URL",
    "http://prometheus.observability.svc.cluster.local:9090",
)
DEFAULT_TIMEOUT = 10.0

# 5s gives a ~10× cache hit ratio at typical refresh cadences (15s panels,
# 30s eval intervals) while still feeling near-real-time on the UI.
PROM_CACHE_TTL_SECONDS = int(os.environ.get("MONITORS_PROM_CACHE_TTL", "5"))
PROM_CACHE_ENABLED = os.environ.get("MONITORS_PROM_CACHE", "1") != "0"

# Module-level singletons. The Redis client is lazy — created on first use.
_redis_client: RedisClient | None = None
_redis_disabled = False  # flips to True after a connection error
_inflight: dict[str, asyncio.Future[list[dict[str, Any]]]] = {}


class PrometheusError(Exception):
    pass


def _cache_key(kind: str, expr: str, **params: Any) -> str:
    """Stable hash → short key. Same expr+params always maps to the same key."""
    blob = json.dumps([kind, expr, sorted(params.items())], default=str)
    h = hashlib.sha1(blob.encode()).hexdigest()[:16]
    return f"ct:prom:{kind}:{h}"


async def _get_redis() -> RedisClient | None:
    global _redis_client
    if not PROM_CACHE_ENABLED or _redis_disabled:
        return None
    if _redis_client is None:
        _redis_client = RedisClient()
    return _redis_client


async def _cached_call(key: str, fetcher) -> list[dict[str, Any]]:
    """
    Run `fetcher` (an awaitable) under both cache layers.

    Order:
      1. Redis lookup. Hit → return immediately.
      2. asyncio.Future dedup — if another coroutine is already fetching
         this same key, await its result instead of duplicating the call.
      3. Otherwise, perform the fetch, populate Redis, and signal the future.
    """
    # Step 1: Redis read.
    global _redis_disabled
    client = await _get_redis()
    if client is not None:
        try:
            cached = await client.get(key)
            if cached is not None:
                return cached
        except Exception as exc:
            logger.warning("Prom Redis read failed (disabling): %s", exc)
            _redis_disabled = True

    # Step 2: dedup — is someone else already fetching this key?
    existing = _inflight.get(key)
    if existing is not None:
        return await existing

    # Step 3: we're the first. Register, fetch, populate cache, hand off result.
    loop = asyncio.get_event_loop()
    fut: asyncio.Future[list[dict[str, Any]]] = loop.create_future()
    _inflight[key] = fut
    try:
        result = await fetcher()
        if client is not None and not _redis_disabled:
            try:
                await client.set(key, result, ttl=PROM_CACHE_TTL_SECONDS)
            except Exception as exc:
                logger.warning("Prom Redis write failed (disabling): %s", exc)
                _redis_disabled = True
        fut.set_result(result)
        return result
    except Exception as exc:
        fut.set_exception(exc)
        raise
    finally:
        _inflight.pop(key, None)


async def query(
    expr: str,
    *,
    at_ms: int | None = None,
    use_cache: bool = True,
) -> list[dict[str, Any]]:
    """
    Instant query. Returns the raw `result` array from Prometheus, e.g.
        [{"metric": {...}, "value": [<ts>, "<str_value>"]}, ...]
    """
    async def fetch() -> list[dict[str, Any]]:
        params: dict[str, Any] = {"query": expr}
        if at_ms is not None:
            params["time"] = at_ms / 1000.0
        async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as client:
            r = await client.get(f"{PROMETHEUS_URL}/api/v1/query", params=params)
        return _unwrap(r, expr)

    if not use_cache or not PROM_CACHE_ENABLED:
        return await fetch()
    return await _cached_call(_cache_key("query", expr, at_ms=at_ms), fetch)


async def query_range(
    expr: str,
    start_ms: int,
    end_ms: int,
    step_ms: int,
    *,
    use_cache: bool = True,
) -> list[dict[str, Any]]:
    """
    Range query. Returns the raw `result` array (matrix), e.g.
        [{"metric": {...}, "values": [[<ts>, "<str_value>"], ...]}, ...]

    Cache key is bucketed by step_ms — the (start, end) pair drifts every
    request as time advances, so we floor it to the step grid so successive
    refreshes share the same key.
    """
    async def fetch() -> list[dict[str, Any]]:
        params = {
            "query": expr,
            "start": start_ms / 1000.0,
            "end":   end_ms / 1000.0,
            "step":  step_ms / 1000.0,
        }
        async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as client:
            r = await client.get(f"{PROMETHEUS_URL}/api/v1/query_range", params=params)
        return _unwrap(r, expr)

    if not use_cache or not PROM_CACHE_ENABLED:
        return await fetch()
    # Bucket end_ms to PROM_CACHE_TTL_SECONDS so a request "now-1h..now" at
    # 14:05:03 hits the same cache slot as the same query at 14:05:06.
    bucket_ms = PROM_CACHE_TTL_SECONDS * 1000
    bucketed_end = (end_ms // bucket_ms) * bucket_ms
    bucketed_start = bucketed_end - (end_ms - start_ms)
    key = _cache_key(
        "query_range", expr,
        start=bucketed_start, end=bucketed_end, step=step_ms,
    )
    return await _cached_call(key, fetch)


async def validate_promql(expr: str) -> tuple[bool, str | None]:
    """
    Check that `expr` is valid PromQL that Prometheus accepts, by issuing an
    instant query and inspecting the response. Returns (ok, error_message).

    Used by the write endpoints before persisting a user-supplied monitor —
    a syntactically broken or unparseable expr is rejected with the
    Prometheus error rather than being stored and failing later on every
    dashboard load. Note: a valid expr that simply matches no series returns
    (True, None) — "no data" is not an error.

    The Prometheus query API is read-only (PromQL cannot mutate data), so
    this validates correctness/cost-surface, not write-injection.
    """
    expr = (expr or "").strip()
    if not expr:
        return False, "expr is empty"
    try:
        async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as client:
            r = await client.get(
                f"{PROMETHEUS_URL}/api/v1/query", params={"query": expr},
            )
        body = r.json()
    except Exception as exc:
        return False, f"could not reach Prometheus to validate expr: {exc}"
    if r.status_code == 200 and body.get("status") == "success":
        return True, None
    # 400 bad_data → parse/type error; body carries the human-readable reason.
    return False, body.get("error") or f"prometheus returned {r.status_code}"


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
