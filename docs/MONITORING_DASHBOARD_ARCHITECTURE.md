# Monitoring Dashboard Architecture

How the Datadog-style monitor dashboard (monitor grid + monitor detail) is
rendered, fed by our existing Prometheus / Postgres / LiteLLM stack.

This document is the design reference for the data + API layer that powers
the dashboard frontend at `reinvention.ai`. It does **not** cover the
frontend React components themselves — those consume the JSON contracts
defined here.

---

## 1. What is being rendered

Two screens, both monitor-centric (not metric-centric):

| Screen | Purpose |
|---|---|
| **Monitor grid** | List view: card per monitor, with status badge, current value, threshold, sparkline, 24h eval history, owner, alert count. Faceted filters (Status / Priority / Service / Team / Env / Region / Category / Severity). |
| **Monitor detail** | Click-through: main chart with forecast, 24h evaluation history strip, correlated monitors, recent deploys, AI root-cause summary. |

The fundamental data shape is a **Monitor object**, not a metric series. A
Monitor wraps a Prometheus alerting rule plus the operational metadata
(owner, team, priority, runbook) needed to make it usable to humans.

---

## 2. Architecture overview

The diagram is read top-down. Data starts at the bottom (cluster telemetry
sources) and bubbles up through Prometheus → FastAPI → the frontend.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                Dashboard Frontend UI  (reinvention.ai)                    │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────┐                │
│  │ Monitor list │  │ Monitor      │  │ Facet dropdowns  │                │
│  │   + grid     │  │   detail     │  │   (Service, Team)│                │
│  └──────┬───────┘  └──────┬───────┘  └────────┬─────────┘                │
│         │                  │                   │                          │
│         │  poll 30s        │  poll 15s         │  on open                 │
│         │  pause if hidden │  + SSE for AI     │  cached client-side      │
└─────────┼──────────────────┼───────────────────┼──────────────────────────┘
          │                  │                   │
          ▼                  ▼                   ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                NGINX Ingress     (TLS, gzip, rate-limit)                  │
└─────────────────────────────────┬────────────────────────────────────────┘
                                  ▼
┌──────────────────────────────────────────────────────────────────────────┐
│              FastAPI  control-tower-api  (existing service)               │
│                                                                           │
│   GET /v1/monitors           → assembler → [Redis] → [Prom + PG]         │
│   GET /v1/monitors/{id}      → assembler → [Redis] → [Prom + PG]         │
│   GET /v1/monitors/{id}/insights → from precomputed cache + LLM          │
│   GET /v1/monitors/facets    → [Redis] → [Prom label_values]             │
│                                                                           │
│   POST /v1/webhooks/deploy   → Postgres deploys table                     │
└──┬───────────────┬──────────────┬──────────────┬───────────────┬─────────┘
   │               │              │              │               │
   ▼  read-thru    ▼ live state   ▼ metadata     ▼ silences      ▼ AI
┌────────┐  ┌───────────────┐  ┌──────────────┐  ┌─────────┐  ┌─────────┐
│ Redis  │  │ Prometheus    │  │ Postgres     │  │ Alert-  │  │ LiteLLM │
│        │  │ :9090         │  │ (Timescale)  │  │ manager │  │ :4000   │
│ resp   │  │               │  │              │  │ :9093   │  │         │
│ cache  │  │ /rules        │  │ monitor_     │  │         │  │ cached  │
│ 15-30s │  │ /query        │  │   metadata   │  │ /api/v2 │  │ 5 min   │
│ facets │  │ /query_range  │  │ deploys      │  │ silences│  │ per     │
│ AI     │  │ /alerts       │  │ users        │  │         │  │ monitor │
└────────┘  └───────┬───────┘  └──────────────┘  └─────────┘  └─────────┘
                    ▲                                  ▲
                    │ scrape every 5–15s               │
                    │                          ┌─────────────────────┐
   ┌────────────────┼──────────────────┐       │ Background worker   │
   │                │                  │       │ (every 60–120s)     │
   │  Four data-source families        │       │ - correlations      │
   │  feeding Prometheus today:        │       │ - AI summaries for  │
   │                │                  │       │   firing monitors   │
   ▼                ▼                  ▼       │ - facet refresh     │
┌─────────────┐ ┌─────────────┐ ┌─────────────────┐    └────────┬────────┘
│ node-       │ │ cAdvisor    │ │ kube-state-     │             │
│ exporter    │ │ (built into │ │ metrics         │             ▼ writes
│ DaemonSet   │ │  kubelet)   │ │ Deployment      │       to Redis
│ :9100/      │ │ /api/v1/    │ │ :8080/metrics   │
│ metrics     │ │ nodes/{n}/  │ │                 │
│             │ │ proxy/      │ │  K8s object     │
│  host CPU/  │ │ metrics/    │ │  state: pods,   │
│  mem/disk/  │ │ cadvisor    │ │  deployments,   │
│  net/fs     │ │             │ │  PVCs, jobs     │
│             │ │  per-       │ │                 │
│  ~700 metrs │ │  container  │ │  ~30k series    │
│  per node   │ │  CPU/mem/   │ │  cluster-wide   │
│             │ │  net/fs     │ │                 │
└─────────────┘ └─────────────┘ └─────────────────┘
                    │
                    ▼
            ┌─────────────────────────────────────────────────────────────┐
            │  reinvention_ai_*  app metrics                              │
            │  (prometheus_client + OTel auto-instrumentation)            │
            │                                                              │
            │  Direct scrape (job=control-tower) on :8005/metrics:        │
            │    • control-tower-api, hub-consumer, tools-consumer,       │
            │      canvas-consumer, connectors-consumer, memory-consumer, │
            │      marketplace-consumer                                    │
            │                                                              │
            │  Via otel-collector → :8889/metrics                          │
            │  (job=otel-collector-app-metrics):                          │
            │    • FastAPI / SQLAlchemy / httpx / Redis auto-instr        │
            │                                                              │
            │  Examples: reinvention_ai_tool_invoked_total,               │
            │            reinvention_ai_hub_run_latency_ms_bucket,        │
            │            reinvention_ai_module_events_total,              │
            │            reinvention_ai_platform_token_cost_usd_total     │
            └─────────────────────────────────────────────────────────────┘

            ┌─────────────────────────────────────────────────────────────┐
            │  Other native /metrics endpoints scraped by Prometheus      │
            │  (not the focus of this dashboard but listed for context):  │
            │                                                              │
            │  postgres-exporter (timescaledb + litellm-postgresql),      │
            │  redis-exporter, kafka-exporter, elasticsearch-exporter,    │
            │  milvus, milvus-etcd, temporal (4), litellm, minio, opa,    │
            │  cert-manager, keycloak, knative (3 + queue-proxies),       │
            │  ingress-nginx, dcgm, neuron, kubelet                       │
            └─────────────────────────────────────────────────────────────┘
```

Three layers, each with one job:

| Layer | Responsibility | Components |
|---|---|---|
| **Frontend** | Render + poll | React app served from the dashboard frontend. Polls `/api/monitors` every 30 s, pauses with Page Visibility API. |
| **API** | Assembly + caching | FastAPI assembles Monitor objects from four sources, caches in Redis. |
| **Data plane** | Source of truth | Prometheus (live state) · Postgres (metadata + deploys) · Alertmanager (silences) · LiteLLM (AI). |

---

## 3. Why this architecture vs. alternatives

| Option | Description | Latency to load grid | Cost | When to use |
|---|---|---|---|---|
| **A. Thin proxy** | API forwards each query to Prometheus | 600–1500 ms cold *and* warm (Prometheus is the bottleneck every refresh) | Cheap | Toy / single-user demo |
| **B. Materialized snapshots** | Background worker writes monitor snapshots to Postgres every N s; API reads from Postgres | 80–150 ms | More moving parts; data up to N s stale | 100+ concurrent users, offline access, historical replay |
| **C. Hybrid (chosen)** | API queries Prometheus in parallel, caches assembled response in Redis; only AI + correlations precomputed | 200–400 ms cold, **20–50 ms warm** | Modest (Redis + small worker) | **Our situation:** live data, ~10 concurrent users, expensive AI + correlations precomputed |

Option C beats A on warm latency (10–20× faster on repeat polls thanks to
Redis) and beats B on freshness (live state, not 60 s stale) and complexity
(no snapshot schema to maintain). The only thing B does better is multi-user
fan-out — we don't need that at 24 monitors.

---

## 4. JSON contracts

The frontend never sees PromQL. The API exposes three response shapes:

### 4.1 Monitor list

`GET /api/monitors?status=firing&service=payment-svc&page=1&page_size=50`

```json
{
  "page": 1, "page_size": 50, "total": 24,
  "summary": {
    "firing": 9, "degraded": 7, "ok": 7, "no_data": 1, "muted": 1,
    "slos": { "fast_burn": 2, "slow_burn": 0 },
    "downtimes_active": 1
  },
  "facets": {
    "status":   ["firing", "degraded", "ok", "no_data", "muted"],
    "priority": ["P1", "P2", "P3", "P4"],
    "service":  ["api-gateway", "auth-service", "payment-svc", "..."],
    "team":     ["Platform", "Payments", "Core", "Infra", "Security", "Data"],
    "env":      ["prod", "stage", "dev"],
    "region":   ["us-east-1", "us-west-2", "eu-west-1", "..."],
    "category": ["Latency", "Errors", "Infra", "Database", "Queues", "..."]
  },
  "monitors": [
    {
      "id": "payment-error-rate",
      "title": "Payment Error Rate",
      "tags": {
        "service": "payment-svc", "env": "prod", "region": "eu-west-1",
        "team": "Payments", "priority": "P1", "category": "Errors"
      },
      "status": "firing",
      "value": { "raw": 0.042, "display": "4.2%" },
      "threshold": { "raw": 0.01, "display": "1%", "comparator": ">" },
      "firing": { "since_ms": 1739102880000, "duration_ms": 720000, "alert_count": 10 },
      "owner": { "name": "Tomás Castro", "short": "Tomás", "avatar_url": null },
      "sparkline": {
        "range": { "from_ms": 1739099400000, "to_ms": 1739103000000, "step_ms": 60000 },
        "points": [[1739099400000, 0.011], [1739099460000, 0.012]]
      },
      "eval_history_24h": {
        "bucket_seconds": 300,
        "cells": "OOOOOOOOOOOWOOWOWFFFFFOOOOOOOOOOO..."
      }
    }
  ]
}
```

**Design choices worth noting**:

- `cells` is a compact string (one char per bucket: `O` ok / `W` warn /
  `F` fire / `N` no-data / `M` muted). 288 cells × ~1 byte vs 288 objects.
- `sparkline.points` uses `[ms, value]` tuples, not `{t,v}` — half the bytes,
  most chart libraries take tuples natively.
- `facets` is included on the same response so dropdowns populate without a
  second request.
- `summary` is precomputed server-side — the frontend doesn't recount.

### 4.2 Monitor detail

`GET /api/monitors/{id}?range=now-1h`

```json
{
  "id": "payment-error-rate",
  "title": "Payment Error Rate",
  "description": "Webhook 5xx rate exceeded threshold on payment-svc",
  "tags": {
    "service": "payment-svc", "env": "prod",
    "region": "eu-west-1", "cluster": "k8s-stage-a",
    "team": "Payments", "priority": "P1", "category": "Errors"
  },
  "status": "firing",
  "owner": { "name": "Tomás Castro", "avatar_url": null },
  "firing": { "since_ms": 1739102880000, "duration_ms": 720000 },

  "definition": {
    "expr": "sum(rate(http_requests_total{service=\"payment-svc\",code=~\"5..\"}[5m])) / sum(rate(http_requests_total{service=\"payment-svc\"}[5m]))",
    "threshold": { "raw": 0.01, "display": "1%", "comparator": ">" },
    "evaluated_every_ms": 300000,
    "last_evaluated_at_ms": 1739103593000
  },

  "current": { "raw": 0.042, "display": "4.2%" },

  "main_chart": {
    "range": { "from_ms": 1739099400000, "to_ms": 1739103000000, "step_ms": 15000 },
    "series": [{ "name": "actual", "points": [[1739099400000, 0.011]] }],
    "forecast": {
      "model": "predict_linear",
      "next_evaluations": 8,
      "points": [[1739103000000, 0.041]]
    },
    "threshold_band": { "value": 0.01, "color": "rose" }
  },

  "eval_history_24h": {
    "bucket_seconds": 300,
    "cells": "OOOOOOOOOOOWOOWOWFFFFFOOOOOOOOOOO..."
  },

  "correlated_monitors": null,
  "recent_changes":      null,
  "ai_summary":          null
}
```

The three nullable fields are filled in by a **separate streaming request**
(`GET /api/monitors/{id}/insights`) so the page becomes interactive
immediately and AI summary streams in afterward.

### 4.3 Insights (streamed)

`GET /api/monitors/{id}/insights`  — Server-Sent Events

```
event: correlations
data: [{"id":"payment-worker-memory","title":"...","status":"ok","correlation":0.62},
       {"id":"payment-webhook-5xx","title":"...","status":"firing","correlation":0.84}]

event: recent_changes
data: [{"id":"a15a","type":"deploy","by":"tomás","service":"payment-svc","at_ms":1739103060000}]

event: ai_summary
data: {"model":"gpt-4o-mini","likely_cause":"payment-svc deploy a15a 2m ago preceded the breach by ~12m...",
       "suggested_actions":[{"label":"Roll back deploy a15a","command":"gh workflow run rollback --ref a15a^"}]}
```

### 4.4 Facets standalone

`GET /api/monitors/facets`

```json
{
  "status":   [{"key": "firing", "label": "Firing", "count": 9}],
  "priority": [{"key": "P1", "label": "P1", "count": 5}],
  "service":  [{"key": "payment-svc", "label": "payment-svc", "count": 6}],
  "team":     [{"key": "Payments", "label": "Payments", "count": 6}],
  "env":      [{"key": "prod", "label": "prod", "count": 14}],
  "region":   [{"key": "eu-west-1", "label": "eu-west-1", "count": 5}],
  "category": [{"key": "Latency", "label": "Latency", "count": 3}]
}
```

The `count` per option is what makes the filter UX feel snappy — users see
how many monitors will be left before clicking.

---

## 5. Data flow walkthroughs

### 5.1 Loading the grid view

```
1. Frontend       →  GET /api/monitors?status=firing&team=Payments
2. FastAPI        →  Redis GET "monitors:firing:Payments:v3"
3. Redis          →  HIT (15s TTL) → return cached JSON       ← warm path: ~25ms
   ...on miss:
4. FastAPI        →  parallel asyncio.gather():
                       a. Prom  GET /api/v1/rules                   (rule catalog)
                       b. Prom  GET /api/v1/query?query=ALERTS{}    (current state)
                       c. Prom  GET /api/v1/query_range  × N        (sparklines)
                       d. Prom  GET /api/v1/query_range             (eval-history 24h)
                       e. PG    SELECT * FROM monitor_metadata
                       f. AM    GET /api/v2/silences                (mute state)
5. FastAPI        →  assemble Monitor objects, compute summary + facets
6. FastAPI        →  Redis SETEX "monitors:firing:Payments:v3" 15 <json>
7. FastAPI        →  return JSON, gzipped
```

| Phase | Latency budget |
|---|---|
| Cold (cache miss) | ~250 ms — dominated by step 4 (parallel calls finish in max-latency, not sum) |
| Warm (cache hit)  | ~25 ms — Redis hit |

The warm path is what users experience 95 % of the time once the cache fills.

### 5.2 Loading the detail view

```
1. Frontend       →  GET /api/monitors/payment-error-rate?range=now-1h
2. FastAPI        →  Redis GET "monitor:payment-error-rate:1h"
3. Redis          →  HIT or MISS
   ...on miss:
4. FastAPI        →  parallel:
                       a. Prom  /api/v1/query_range  for main chart
                       b. Prom  /api/v1/query        for current value
                       c. Prom  predict_linear()     for forecast
                       d. Prom  /api/v1/query_range  for eval history
                       e. PG    SELECT deploys WHERE service=…
                       f. PG    SELECT * FROM monitor_metadata WHERE rule_id=…
                       g. AM    GET /api/v2/silences?filter=alertname=…
5. FastAPI        →  return JSON with correlated_monitors / ai_summary as null
6. Frontend       →  GET /api/monitors/payment-error-rate/insights (SSE)
7. FastAPI        →  Redis GET "insights:payment-error-rate"
8. Redis          →  HIT (precomputed by background worker) → stream events
   ...on miss (rare):
9. FastAPI        →  compute correlations (~200 ms) + LiteLLM call (~1500 ms)
10. FastAPI       →  Redis SETEX for next time, stream as it arrives
```

The split keeps the chart instant (~150 ms cold, ~20 ms warm); correlations
and AI come in over SSE after the page is already useful.

### 5.3 Complete page-load timeline (detail + insights, parallel)

The detail view fires **two requests in parallel** when the user clicks a
monitor: one synchronous JSON request for the main chart + history, and
one Server-Sent-Events stream for the slow insights (correlations, deploys,
AI summary). The page becomes interactive as soon as the chart arrives;
each insight panel fills in independently as its event arrives over the
SSE stream.

```
0ms     ─┬─ User clicks a monitor
         │
         │  Two requests fire in parallel:
         ▼
        ┌─────────────────────────────┐         ┌──────────────────────────────┐
        │ GET /v1/monitors/{id}       │         │ GET /v1/monitors/{id}/insights│
        │ (regular JSON)              │         │ (SSE stream)                  │
        └──────────────┬──────────────┘         └──────────────┬───────────────┘
                       │                                       │
                       │ ~150ms (cold) / ~25ms (warm)          │
                       ▼                                       │
~150ms  ─┬─ MAIN CHART + status + threshold render             │
         │                                                     │ ~50ms: correlations
         │                                                     ▼
~200ms  ─┼────────────────────── CORRELATED-MONITORS panel renders
         │                                                     │
         │                                                     │ ~60ms: recent_changes
         │                                                     ▼
~260ms  ─┼────────────────────── DEPLOYS panel renders
         │                                                     │
         │                                                     │ ~1.5s: LiteLLM call
         │                                                     ▼
~1.8s   ─┴────────────────────── AI SUMMARY panel renders
```

Without streaming, **everything** would be blocked behind the AI call —
the user stares at a blank page for ~1.8 s. With streaming, the page is
interactive at ~200 ms and the AI summary just fills in when it's ready.

**Implementation status today**: `/v1/monitors/{id}/insights` is shipped as
a regular JSON endpoint (one request → one response). All three sections
return in ~20 ms while correlations are static catalog lookups, deploys
are stubbed, and the AI summary is a templated string. The streaming
upgrade is needed once any one of those becomes slow — most likely when
LiteLLM is wired in for the real AI summary call.

**Two infrastructure settings to verify before going live with SSE** —
some proxies kill long-lived connections by default:

- NGINX (ingress): `proxy_buffering off;` and `proxy_read_timeout 300s;`
  on the `/v1/monitors/*/insights` location block.
- AWS ALB / NLB: bump idle timeout from the default 60 s to 300 s for the
  insights path.

Without those, the AI-summary event can arrive after the proxy has
terminated the connection, and `EventSource` will just see a closed
stream with no events delivered.

---

## 6. Component responsibilities

### 6.1 Frontend

- Polls `/api/monitors` every 30 s. Pauses when tab hidden (`document.hidden`).
- Loads facets once on mount, caches client-side until result set changes
  substantially.
- Detail view uses **SSE for the `/insights` endpoint** so AI summary streams.
- Stores chosen filters in URL query string so refreshes preserve view.

### 6.2 FastAPI (`control-tower-api`)

Three new modules under `api_endpoints/monitors/`:

```
api_endpoints/monitors/
├── routes.py        # 4 endpoints
├── assembler.py     # builds Monitor objects from Prom + PG + AM
├── prometheus.py    # thin client for /rules /query /query_range /alerts
└── facets.py        # label_values + caching
```

### 6.3 Redis

Four keyspaces with different TTLs:

| Key prefix | TTL | Purpose |
|---|---|---|
| `monitors:<filter-hash>` | 15 s | Full grid responses |
| `monitor:<id>:<range>` | 15 s | Single monitor detail responses |
| `insights:<id>` | 5 min | Correlations + AI summary (refreshed by background worker) |
| `facets:all` | 30 s | Faceted filter options |

### 6.4 Postgres (Timescale)

**Current state (interim):** the monitor catalog is a hand-edited Python
dict in
[`api_endpoints/monitors/catalog.py`](../src/reinvention_ai_control_tower/api_endpoints/monitors/catalog.py).
Adding a new monitor today means editing that file, rebuilding the api
Docker image, and redeploying. That's deliberately fine at the current
~33-monitor scale — it keeps the source of truth in version control and
removes a moving part. But it has two real limitations:

- **Engineers-only workflow.** Adding/editing a monitor requires a code
  PR, a CI build, and a deploy. Product / SRE / on-call without commit
  access can't tweak a threshold or change an owner without bothering an
  engineer.
- **Doesn't scale past ~50 monitors.** The catalog file already crosses
  800 lines. PR diffs get noisy, merge conflicts increase, and the
  cognitive load of finding a specific monitor in a single file grows.

**Migration trigger:** when *either* of the following is true, move the
catalog into the `monitor_metadata` Postgres table described below.

1. A non-engineer (product, SRE, on-call) needs to edit monitors directly,
2. **OR** the catalog grows past ~50 entries.

**Migration shape (when the time comes):**

1. Backfill `monitor_metadata` from the existing Python dict via a
   one-off script (`SELECT * FROM monitor_metadata` becomes a near-1:1
   replacement for `MONITORS.values()`).
2. Replace the in-process catalog import with a SQLAlchemy query in
   `assembler.assemble_list()` / `assemble_detail()`.
3. Add a small admin UI (or a `/v1/admin/monitors` CRUD endpoint) so the
   non-engineering audience can edit without a PR.
4. The PromQL `expr` field is what makes this tricky — bad PromQL must be
   rejected at write time, not when the next Prometheus scrape fails.
   Validate the expression via Prometheus's `/api/v1/query?query=...` as
   a dry-run before accepting an insert/update.

Three new tables:

```sql
CREATE TABLE monitor_metadata (
  rule_id        TEXT PRIMARY KEY,
  description    TEXT,
  team           TEXT,
  priority       TEXT,
  category       TEXT,
  owner_user_id  TEXT REFERENCES users(id),
  runbook_url    TEXT,
  created_at     TIMESTAMPTZ DEFAULT now(),
  updated_at     TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE deploys (
  id            TEXT PRIMARY KEY,
  service       TEXT NOT NULL,
  version       TEXT,
  deployed_by   TEXT,
  deployed_at   TIMESTAMPTZ NOT NULL
);
CREATE INDEX idx_deploys_service_time ON deploys (service, deployed_at DESC);

CREATE TABLE users (
  id           TEXT PRIMARY KEY,
  name         TEXT,
  short_name   TEXT,
  avatar_url   TEXT,
  slack_handle TEXT
);
```

### 6.5 Alertmanager

Currently **referenced but not deployed** (loki-config.yaml points to
`localhost:9093`). Need to deploy one replica — 10-line manifest, no PVC
needed because Alertmanager state regenerates from Prometheus on restart.

Without Alertmanager we cannot:
- Set silences / mutes for downtime windows
- Show the "Muted" count in the summary bar

### 6.6 LiteLLM

Used only for AI summaries. Background worker calls it for firing monitors
only and caches the result. **Never make the AI call from the request path**
— it adds ~1.5 s of blocking latency. Either precompute (worker) or stream
(SSE).

### 6.7 Background worker

A single Python process loop:

```
every 60s:
    fetch firing monitors from Prometheus
    for each firing monitor:
        if insights:<id> in Redis is fresher than 5min: skip
        compute correlations  (Pearson on last 30m series)
        compute AI summary    (LiteLLM call with monitor + correlations + recent deploys)
        SETEX insights:<id>
```

Deployed as a CronJob alongside the existing `scheduler.yaml`.

---

## 7. Where Prometheus alone isn't enough

| Feature | What's missing | Cheapest way to add |
|---|---|---|
| **Owner / Team** | Not a Prometheus concept | Either rule labels (`labels: {team: …, owner_id: …}`) **or** the `monitor_metadata` table joined at API layer. Recommend table — non-SREs can edit without Prometheus reload. |
| **Recent deploys / changes** | Prometheus doesn't know about deploys | `deploys` table populated by GitHub webhook; or push a `deploy_event_total{service=…,version=…}` counter from CI |
| **Correlated monitors** | Prometheus doesn't correlate alerts | Compute Pearson between this rule's `expr` series and every other firing rule's `expr` over last 30 m. ~50 lines of NumPy. Cache for 60 s. |
| **AI summary** | Needs an LLM | LiteLLM call with: monitor name, current value, threshold, time-since-firing, top-3 correlated monitors, last 3 deploys on the service. Cap input at ~2 KB. |
| **Forecast** | `predict_linear` is naive | Start with `predict_linear(expr[1h], 3600)` — covers ~80 % of cases. Move to Prophet/statsforecast if accuracy issues. |
| **Eval history with mute periods** | Prometheus doesn't expose silence overlap | At assembly time, fetch silences from Alertmanager and overlay onto the `cells` string (use `M` for muted). |
| **"Degraded" state (3-state alerts)** | Prometheus has only Pending / Firing / Inactive | Define two rules per monitor (warn + crit). API joins them as one monitor with two thresholds. |

---

## 8. Scaling thresholds — when to revisit

| Trigger | Move to |
|---|---|
| > 100 monitors | Push compute to a background snapshot worker (Option B), API reads materialized state |
| > 50 concurrent users | Same as above — Prometheus query fan-out becomes the bottleneck before app CPU does |
| Need historical replay (`?as_of=…`) | Add a `monitor_snapshots` Timescale hypertable; API reads from it for time-travel queries |
| Multi-cluster / multi-tenant | Federate Prometheus or move to Mimir/Thanos; API layer stays the same |

At current scale (24 monitors, ~10 users) none of these triggers will fire
for a long time.

---

## 9. Implementation order

| # | Step | Reason |
|---|---|---|
| 1 | **Define ~10 Prometheus alerting rules** with the right `labels:` keys (`service`, `env`, `region`, `team`, `priority`, `category`) | The whole list view depends on these labels existing — without them the tag chips and facets can't render. |
| 2 | **Build `GET /api/monitors`** | Fetch rules + ALERTS + sparkline range queries in parallel, assemble JSON. Cache facets in Redis for 30 s. |
| 3 | **Build `GET /api/monitors/{id}`** | Same data sources + `predict_linear` for forecast. Skip correlations / AI for now. |
| 4 | **Add `monitor_metadata` Postgres table** | + simple admin UI to edit owner / runbook / description. Join at API time. |
| 5 | **Deploy Alertmanager** | Enables silences / mutes / SLO-burn tracking. |
| 6 | **Add deploy ingestion** | GitHub Actions webhook → Postgres `deploys` table → exposed at `recent_changes` in detail. |
| 7 | **Add correlation compute** | Separate `/insights` endpoint, computed on demand, cached 60 s. |
| 8 | **Add AI summary** | LiteLLM call from background worker, cached 5 min per monitor unless state changes. |

Steps 1–3 reuse Prometheus + Redis + Postgres entirely. Steps 4–8 are net-new
but small (~600 lines total).

---

## 10. What's new vs. already-running

| Component | Status | Effort |
|---|---|---|
| FastAPI handlers (`api_endpoints/monitors/`) | New, in existing service | ~400 lines |
| Redis cache | Already running | 0 |
| Prometheus | Already running, rules to define | Add `prometheus.rules` block with ~10 rules |
| Postgres tables (`monitor_metadata`, `deploys`, `users`) | DB already running | One migration |
| Alertmanager | **Not yet deployed** | ~30-line manifest, 5 min |
| LiteLLM | Already running | 0 |
| Background worker | New | ~150 lines, add to `scheduler.yaml` |
| Frontend | External — separate frontend app | Consumes the API |

**Net new: ~600 lines + one migration + one manifest** for end-to-end stand-up.

---

## 11. Open questions / known gaps

- **Multi-region Prometheus.** Today we have one Prometheus per cluster. If
  we add a second cluster, the API needs to know which Prometheus to ask.
  Likely solution: add a `cluster` query param and route in the assembler.
- **Frontend WebSocket vs SSE.** SSE is simpler and works through standard
  HTTP load balancers; WebSocket would let users push commands (silence,
  acknowledge) over the same connection. Start with SSE; add WebSocket only
  if the command path needs it.
- **Alert history retention.** Prometheus only keeps `ALERTS` series for the
  TSDB retention window (30 d). If we need a year of alert history, we need
  to write a separate Timescale hypertable from the background worker.

---

## 12. Detail-view tabs (Conditions, SLO, History, Notifications, YAML)

The monitor detail page exposes **five tabs** above the main chart. §4 of
this document covered the **Overview** tab (already implemented). This
section specs the other four (Conditions, SLO, History, Notifications) plus
a read-only **YAML** export tab.

Each tab is its own lightweight endpoint, lazy-loaded by the frontend when
the user clicks the tab — so the Overview page-load path stays fast and the
heavier tabs (SLO with its 3 PromQL queries, Notifications with its
delivery-log scan) only pay their cost when actually viewed.

```
GET /v1/monitors/{id}                 → Overview          (§4 — implemented)
GET /v1/monitors/{id}/conditions      → Conditions        ← §12.1
GET /v1/monitors/{id}/slo             → SLO               ← §12.2
GET /v1/monitors/{id}/history         → History           ← §12.3
GET /v1/monitors/{id}/notifications   → Notifications     ← §12.4
GET /v1/monitors/{id}/yaml            → YAML export       ← §12.5

POST /v1/monitors/{id}/ack            → user acknowledges → writes history row
POST /v1/monitors/{id}/mute           → silence N minutes → writes history row + AM silence
PUT  /v1/monitors/{id}                → field edits      → writes history row (with diff)
POST /v1/monitors                     → create monitor   → writes CREATE history row
```

### 12.1 Conditions tab

Renders the monitor's **rule definition + governance**. Most fields are
static metadata that today lives partially in `catalog.py` (description,
owner, tags) and partially nowhere (dual warn+crit thresholds, no-data
policy, flapping, permissions).

#### 12.1.1 JSON contract

`GET /v1/monitors/{id}/conditions`

```json
{
  "monitor_type":      "composite",
  "aggregation":       "rate",
  "evaluation_window": { "value_ms": 3600000, "display": "1h" },

  "condition": {
    "comparator": ">",
    "warning":    { "value": 4, "unit": "s", "display": "4s" },
    "critical":   { "value": 5, "unit": "s", "display": "5s" }
  },
  "recovery_threshold": { "value": 3, "unit": "s", "display": "3s" },

  "no_data_policy": "ignore",
  "flapping_protection": {
    "enabled": true,
    "required_evals": 3,
    "window_ms": 300000,
    "display": "Require 3 evaluations in 5m"
  },

  "permissions": {
    "edit": { "scope": "team",    "value": "Security" },
    "mute": { "scope": "on-call", "value": null }
  },

  "tags": [
    { "key": "service", "value": "inventory" },
    { "key": "env",     "value": "prod" },
    { "key": "region",  "value": "ap-southeast-2" },
    { "key": "team",    "value": "security" }
  ],

  "runbook_url": "https://runbooks.reinvention.ai/inventory/db-replica-lag",

  "actions": [
    { "label": "Open in notebook",   "url": "/notebooks/explore?metric=db_replica_lag" },
    { "label": "Investigate metric", "url": "http://grafana/explore?query=db_replica_lag" },
    { "label": "Search related logs","url": "http://grafana/explore?datasource=loki&q=db_replica_lag" }
  ]
}
```

#### 12.1.2 Schema additions

```sql
ALTER TABLE monitor_metadata
  ADD COLUMN monitor_type             TEXT DEFAULT 'single',
  ADD COLUMN aggregation              TEXT DEFAULT 'rate',
  ADD COLUMN evaluation_window_ms     INTEGER DEFAULT 300000,
  ADD COLUMN comparator               TEXT,
  ADD COLUMN threshold_warn           REAL,
  ADD COLUMN threshold_critical       REAL,
  ADD COLUMN threshold_unit           TEXT,
  ADD COLUMN recovery_threshold       REAL,
  ADD COLUMN no_data_policy           TEXT DEFAULT 'ignore',
  ADD COLUMN flapping_required_evals  INTEGER DEFAULT 3,
  ADD COLUMN flapping_window_ms       INTEGER DEFAULT 300000;

CREATE TABLE monitor_permissions (
  rule_id    TEXT PRIMARY KEY REFERENCES monitor_metadata(rule_id) ON DELETE CASCADE,
  edit_team  TEXT,
  mute_team  TEXT,
  edit_scope TEXT,    -- 'team' | 'on-call' | 'individual'
  mute_scope TEXT
);
```

#### 12.1.3 PromQL relationship

The frontend doesn't see PromQL on this tab. Structured fields
(aggregation, comparator, threshold) are the source of truth; a builder
reconstructs the PromQL `expr` at scrape-rule-generation time. This is
what makes the future admin UI workable — non-engineers fill in fields,
PromQL is rendered for them.

---

### 12.2 SLO tab

Google-SRE-style SLO tracker with **error-budget burn-rate alerting**. The
most complex tab — three PromQL queries per request, multi-window burn-rate
math, projected exhaustion calc.

#### 12.2.1 JSON contract

`GET /v1/monitors/{id}/slo`

```json
{
  "target_pct":            99.9,
  "current_pct":           98.4,
  "burn_rate_1h":          14.2,
  "budget_remaining_pct":  12.0,
  "projected_exhaustion_ms": 15120000,

  "evaluation_window_days": 30,
  "sli": {
    "good_events_expr":  "sum(rate(http_requests_total{service=\"inventory\",code!~\"5..\"}[5m]))",
    "total_events_expr": "sum(rate(http_requests_total{service=\"inventory\"}[5m]))"
  },

  "multi_window_alerts": [
    {
      "label":          "Fast burn (1h, 5m)",
      "long_window":    "1h",
      "short_window":   "5m",
      "burn_threshold": 14.4,
      "current_burn":   14.2,
      "status":         "firing",
      "action":         "Page now",
      "display":        "2% budget burned in 1h"
    },
    {
      "label":          "Slow burn (6h, 30m)",
      "long_window":    "6h",
      "short_window":   "30m",
      "burn_threshold": 6.0,
      "current_burn":   3.4,
      "status":         "ok",
      "action":         "Ticket",
      "display":        "5% budget in 6h"
    }
  ],

  "history": {
    "range":  { "from_ms": ..., "to_ms": ..., "step_ms": 3600000 },
    "points": [[ts_ms, sli_pct], ...]
  }
}
```

#### 12.2.2 Server-side computation

```python
# Three Prometheus queries fired in parallel:
good_30d = await prom.scalar(f"sum(increase({slo.good_events_expr}[30d]))")
total_30d = await prom.scalar(f"sum(increase({slo.total_events_expr}[30d]))")
sli_1h   = await prom.scalar(
    f"sum(rate({slo.good_events_expr}[1h])) / sum(rate({slo.total_events_expr}[1h]))"
)

# Then Python:
current_sli = good_30d / total_30d
budget_used = (1 - current_sli) / (1 - target_pct / 100)
budget_left = 1 - budget_used
burn_rate_1h = (1 - sli_1h) / (1 - target_pct / 100)
projected_exhaustion_ms = (budget_left / burn_rate_1h) * 3_600_000 if burn_rate_1h > 0 else None
```

The 14.4 (fast) and 6.0 (slow) burn-rate thresholds are fixed across all
SLOs — they come straight from the Google SRE workbook.

#### 12.2.3 New table

```sql
CREATE TABLE slos (
  rule_id              TEXT PRIMARY KEY REFERENCES monitor_metadata(rule_id) ON DELETE CASCADE,
  target_pct           REAL NOT NULL,         -- e.g. 99.9
  window_days          INTEGER NOT NULL DEFAULT 30,
  good_events_expr     TEXT NOT NULL,
  total_events_expr    TEXT NOT NULL,
  fast_burn_threshold  REAL DEFAULT 14.4,
  slow_burn_threshold  REAL DEFAULT 6.0,
  fast_burn_action     TEXT DEFAULT 'page',
  slow_burn_action     TEXT DEFAULT 'ticket',
  created_at           TIMESTAMPTZ DEFAULT now(),
  updated_at           TIMESTAMPTZ DEFAULT now()
);
```

Separate table (not columns on `monitor_metadata`) because **not every
monitor has an SLO**. The endpoint returns 404 if no row exists for the
given `rule_id`.

---

### 12.3 History tab

Chronological audit log of everything that has happened to a monitor —
state transitions, deploys, acks, config changes, mute/unmute, create.

#### 12.3.1 JSON contract

`GET /v1/monitors/{id}/history?limit=50`

```json
{
  "events": [
    { "at_ms": ..., "at_label": "14:32", "type": "STATE",
      "summary": "State → Firing (crit threshold breached)",
      "actor": { "id": "system", "name": "system", "kind": "system" },
      "details": { "from": "degraded", "to": "firing", "value": 5.2, "threshold": 5 }
    },
    { "at_ms": ..., "at_label": "14:28", "type": "DEPLOY",
      "summary": "Deploy a2b4 on inventory",
      "actor": { "id": "ci-bot", "name": "ci-bot", "kind": "system" },
      "details": { "service": "inventory", "version": "a2b4", "deploy_id": "a2b4" }
    },
    { "at_ms": ..., "at_label": "13:42", "type": "ACK",
      "summary": "Acknowledged by Priya Lal",
      "actor": { "id": "priya.lal", "name": "Priya Lal", "kind": "user" },
      "details": { "ack_duration_ms": 900000 }
    },
    { "at_ms": ..., "at_label": "09:14", "type": "CONFIG",
      "summary": "Notification routing changed",
      "actor": { "id": "mira.kapoor", "name": "Mira K.", "kind": "user" },
      "details": {
        "diff": {
          "channels":   { "from": ["PagerDuty"], "to": ["PagerDuty", "Slack #sre-alerts"] },
          "escalation": { "from": "oncall (15m)", "to": "oncall → secondary → manager (5m steps)" }
        }
      }
    },
    { "at_ms": ..., "at_label": "Yesterday", "type": "CREATE",
      "summary": "Monitor created from template apm/composite",
      "actor": { "id": "priya.lal", "name": "Priya Lal", "kind": "user" },
      "details": { "template": "apm/composite" }
    }
  ],
  "next_cursor": null
}
```

#### 12.3.2 Who writes which events

| Event type | Written by |
|---|---|
| `STATE` | Background worker, when a monitor's status changes (firing/degraded/ok/no_data transitions, detected by periodic poll) |
| `DEPLOY` | Cross-referenced at **read time** from the existing `deploys` table — join `deploys.service` to the monitor's `service` tag. Not stored as a row. |
| `ACK` | `POST /v1/monitors/{id}/ack` |
| `MUTE` / `UNMUTE` | `POST /v1/monitors/{id}/mute` / `unmute` (when Alertmanager is wired in) |
| `CONFIG` | `PUT /v1/monitors/{id}` — every field change. Diff captured in `details`. |
| `CREATE` | `POST /v1/monitors` |

#### 12.3.3 New table

```sql
CREATE TABLE monitor_history (
  id          BIGSERIAL PRIMARY KEY,
  rule_id     TEXT NOT NULL REFERENCES monitor_metadata(rule_id) ON DELETE CASCADE,
  at_time     TIMESTAMPTZ NOT NULL DEFAULT now(),
  event_type  TEXT NOT NULL,    -- STATE | ACK | CONFIG | CREATE | MUTE | UNMUTE
  actor_id    TEXT,             -- 'system' | 'ci-bot' | users.id
  actor_kind  TEXT NOT NULL,    -- 'user' | 'system' | 'ci'
  summary     TEXT NOT NULL,
  details     JSONB
);

CREATE INDEX idx_monitor_history_rule_time ON monitor_history (rule_id, at_time DESC);
CREATE INDEX idx_monitor_history_time      ON monitor_history (at_time DESC);
```

Retention: 90 days hot, daily `DELETE WHERE at_time < now() - INTERVAL '90 days'`.
At 33 monitors × ~20 events/day → ~60k rows/year, trivial size.

---

### 12.4 Notifications tab

Shows where alerts route, what they look like, and what's actually been
sent in the last 24h. Four major sections in the UI:

1. **Routed channels & recipients** — each channel with its enumerated recipients
2. **Escalation policy** — ordered steps and the inter-step delay
3. **Message preview** — the rendered alert body as it appears to the on-call
4. **Delivery log** — last N delivery attempts with status (delivered / deduplicated / suppressed / failed)

#### 12.4.1 JSON contract

`GET /v1/monitors/{id}/notifications`

```json
{
  "channels": [
    {
      "type":   "pagerduty",
      "label":  "PagerDuty",
      "target": "pd_service_xyz123",
      "recipients": [
        { "id": "sara.ross",   "name": "Sara R.",  "role": "SRE primary"   },
        { "id": "mira.kapoor", "name": "Mira K.",  "role": "SRE secondary" },
        { "id": "priya.lal",   "name": "Priya L.", "role": "Manager"       }
      ],
      "recipient_count": 3,
      "enabled_for": ["firing", "degraded"]
    },
    {
      "type":   "email",
      "label":  "Email · oncall@",
      "target": "oncall@acme.io",
      "recipients": [
        { "id": "oncall@acme.io",    "name": "oncall@acme.io",    "role": null },
        { "id": "sre-leads@acme.io", "name": "sre-leads@acme.io", "role": null }
      ],
      "recipient_count": 2,
      "enabled_for": ["firing"]
    }
  ],

  "escalation_policy": {
    "step_interval_ms": 300000,
    "display": "oncall → secondary → manager (5m steps)",
    "steps": [
      { "after_ms": 0,      "notify": "oncall",    "label": "oncall"    },
      { "after_ms": 300000, "notify": "secondary", "label": "secondary" },
      { "after_ms": 600000, "notify": "manager",   "label": "manager"   }
    ]
  },

  "message_preview": {
    "subject": "[P1] DB Replica Lag on inventory",
    "body":    "status: Firing\nvalue: 34.2s (threshold 5s)\nenv: prod · region: ap-southeast-2\nrunbook: runbooks/inventory/db-replica-lag\nfiring for: 14m ago"
  },

  "delivery_log": {
    "window_label": "12 in 24h",
    "total_24h":    12,
    "events": [
      { "at_ms": ..., "at_label": "13:00", "channel": "PagerDuty",       "status": "delivered",    "detail": null },
      { "at_ms": ..., "at_label": "12:11", "channel": "Email · oncall@", "status": "deduplicated", "detail": null },
      { "at_ms": ..., "at_label": "11:22", "channel": "PagerDuty",       "status": "suppressed",   "detail": "downtime" },
      { "at_ms": ..., "at_label": "10:33", "channel": "Email · oncall@", "status": "delivered",    "detail": null },
      { "at_ms": ..., "at_label":  "9:44", "channel": "PagerDuty",       "status": "failed",       "detail": "retry in 30s" }
    ]
  },

  "mute_state": {
    "currently_muted": false,
    "muted_by":        null,
    "muted_until_ms":  null,
    "reason":          null
  }
}
```

#### 12.4.2 Status enum on delivery_log.events

| `status`        | Meaning |
|---|---|
| `delivered`     | Upstream provider accepted the notification (PagerDuty 2xx, SMTP DSN ok) |
| `deduplicated`  | Same alert was already in-flight; provider suppressed via dedup key |
| `suppressed`    | Local rule blocked send (downtime / quiet hours / mute). `detail` says which. |
| `failed`        | Provider rejected or timed out. `detail` gives next-retry timing or terminal-failure reason. |
| `retrying`      | Currently mid-retry — `detail` says attempt number / next attempt time. |

#### 12.4.3 New tables

```sql
CREATE TABLE notification_channels (
  id      TEXT PRIMARY KEY,           -- e.g. 'pd-sre-primary'
  type    TEXT NOT NULL,              -- pagerduty | slack | email | webhook
  label   TEXT NOT NULL,
  target  TEXT NOT NULL,              -- channel id / service key / email address
  config  JSONB                       -- type-specific (pd_service_key, slack channel id, etc.)
);

CREATE TABLE channel_recipients (
  channel_id   TEXT NOT NULL REFERENCES notification_channels(id) ON DELETE CASCADE,
  recipient_id TEXT NOT NULL,         -- users.id, or raw email string
  role         TEXT,                  -- 'SRE primary' | 'SRE secondary' | 'Manager' | null
  PRIMARY KEY (channel_id, recipient_id)
);

CREATE TABLE escalation_policies (
  id              TEXT PRIMARY KEY,   -- e.g. 'inventory-p1'
  name            TEXT NOT NULL,
  step_interval_ms INTEGER NOT NULL DEFAULT 300000,
  steps           JSONB NOT NULL      -- [{after_ms, notify, label}, ...]
);

CREATE TABLE monitor_notifications (
  rule_id      TEXT NOT NULL REFERENCES monitor_metadata(rule_id) ON DELETE CASCADE,
  channel_id   TEXT NOT NULL REFERENCES notification_channels(id),
  enabled_for  TEXT[] NOT NULL DEFAULT '{firing}',
  PRIMARY KEY (rule_id, channel_id)
);

CREATE TABLE monitor_escalation (
  rule_id               TEXT PRIMARY KEY REFERENCES monitor_metadata(rule_id) ON DELETE CASCADE,
  escalation_policy_id  TEXT NOT NULL REFERENCES escalation_policies(id)
);

CREATE TABLE notification_deliveries (
  id           BIGSERIAL PRIMARY KEY,
  rule_id      TEXT NOT NULL,
  channel_id   TEXT NOT NULL,
  attempted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  status       TEXT NOT NULL,        -- see status enum above
  detail       TEXT,                  -- 'downtime', 'retry in 30s', null
  request_id   TEXT                   -- correlate to upstream provider's message id
);
CREATE INDEX idx_notif_delivery_rule_time ON notification_deliveries (rule_id, attempted_at DESC);
```

#### 12.4.4 Message preview rendering

The `message_preview` is rendered server-side using a small Jinja template
keyed on `monitor_type`. Same templates power both the UI preview and
actual outbound sends, so what the user sees on this tab is byte-identical
to what the on-call receives. Template source lives alongside the channel
sender code (no separate `templates` table needed at this scale).

#### 12.4.5 Mute state

Sourced from Alertmanager's `/api/v2/silences?filter=alertname=...`. Today
the field is always `{ "currently_muted": false }` because Alertmanager
isn't deployed yet — wire this up after §10's Alertmanager step lands.

---

### 12.5 YAML tab — Monitor-as-Code export

Read-only export. Generates a YAML serialization of the monitor's complete
config across all tables (`monitor_metadata`, `monitor_permissions`, `slos`,
`monitor_notifications`, `escalation_policies`), suitable for copy/paste
into a PR or for `monitors-as-code` review workflows.

#### 12.5.1 JSON contract

`GET /v1/monitors/{id}/yaml`

```json
{
  "yaml":     "# monitor: DB Replica Lag\ntype: composite\nservice: inventory\nteam: Security\n...",
  "filename_suggestion": "inventory-db-replica-lag.yaml",
  "schema_version":      "1.0"
}
```

No new tables — purely a serializer.

```python
# api_endpoints/monitors/yaml_export.py
import yaml

async def export_yaml(session, monitor_id: str) -> str:
    m     = await monitor_metadata_db.get(session, monitor_id)
    slo   = await slos_db.get(session, monitor_id)
    notif = await monitor_notifications_db.get(session, monitor_id)
    if m is None:
        raise HTTPException(404)

    doc = {
      "monitor": m.title, "type": m.monitor_type,
      "service": m.service, "team": m.team, "priority": m.priority,
      "query": {
          "metric": m.metric_name, "aggregation": m.aggregation,
          "window": _ms_to_human(m.evaluation_window_ms),
          "filters": {"env": m.env, "region": m.region, "cluster": m.cluster},
      },
      "condition": {
          "op": m.comparator, "warning": m.threshold_warn, "critical": m.threshold_critical,
          "unit": m.threshold_unit, "recovery": m.recovery_threshold,
          "no_data": m.no_data_policy,
      },
      "notify": {
          "channels": [c.label for c in notif.channels],
          "escalation": notif.escalation_display,
      },
      "runbook": m.runbook_url,
      "tags": [f"{k}:{v}" for k, v in m.tags.items()],
    }
    if slo:
        doc["slo"] = {"target": slo.target_pct, "window": f"{slo.window_days}d", ...}
    return yaml.dump(doc, sort_keys=False, default_flow_style=False)
```

---

### 12.6 Schema additions summary

Adding tabs 12.1–12.4 introduces **8 new tables** and one `ALTER TABLE` on
`monitor_metadata`. Net statement:

```sql
-- §12.1 Conditions
ALTER TABLE monitor_metadata
  ADD COLUMN monitor_type             TEXT DEFAULT 'single',
  ADD COLUMN aggregation              TEXT DEFAULT 'rate',
  ADD COLUMN evaluation_window_ms     INTEGER DEFAULT 300000,
  ADD COLUMN comparator               TEXT,
  ADD COLUMN threshold_warn           REAL,
  ADD COLUMN threshold_critical       REAL,
  ADD COLUMN threshold_unit           TEXT,
  ADD COLUMN recovery_threshold       REAL,
  ADD COLUMN no_data_policy           TEXT DEFAULT 'ignore',
  ADD COLUMN flapping_required_evals  INTEGER DEFAULT 3,
  ADD COLUMN flapping_window_ms       INTEGER DEFAULT 300000;

CREATE TABLE monitor_permissions    (...);    -- §12.1
CREATE TABLE slos                   (...);    -- §12.2
CREATE TABLE monitor_history        (...);    -- §12.3
CREATE TABLE notification_channels  (...);    -- §12.4
CREATE TABLE channel_recipients     (...);    -- §12.4
CREATE TABLE escalation_policies    (...);    -- §12.4
CREATE TABLE monitor_notifications  (...);    -- §12.4
CREATE TABLE monitor_escalation     (...);    -- §12.4
CREATE TABLE notification_deliveries (...);   -- §12.4
```

YAML tab (§12.5) adds zero tables — just a serializer over the above.

### 12.7 Implementation order

Smallest blast-radius first; each step is independently shippable:

| # | Tab | Reason this order |
|---|---|---|
| 1 | **YAML** | Zero new schema. Just a serializer over what `monitor_metadata` already exposes. ~50 lines. |
| 2 | **History** | One new table. Background worker (already polling Prometheus for status) writes STATE rows essentially for free. Deploys join at read time from the existing `deploys` table. Big audit-trail win. |
| 3 | **Conditions** | One `ALTER TABLE` + one new table. Surfaces fields the catalog already has + governance metadata. Unlocks the admin-edit UI from §6.4. |
| 4 | **Notifications** | 6 new tables. Depends on Alertmanager being deployed for `mute_state`. Notification senders + delivery-log writer is the biggest piece of new code (~300 lines). |
| 5 | **SLO** | Most complex — burn-rate math, multi-window alerts, 3 PromQL queries per request. Defer until a user explicitly asks for it (no current monitor has an SLO defined). |

### 12.8 Module layout under `api_endpoints/monitors/`

```
api_endpoints/monitors/
├── routes.py             # mounts all 5 tab endpoint groups + Overview
├── assembler.py          # Overview (already built)
├── conditions.py         # §12.1 — reads monitor_metadata + monitor_permissions
├── slo.py                # §12.2 — reads slos + runs 3 PromQL queries
├── history.py            # §12.3 — reads monitor_history + joins deploys at read time
├── notifications.py      # §12.4 — reads channels/recipients/escalation + Alertmanager
├── yaml_export.py        # §12.5 — serializer only
└── catalog.py            # legacy Python catalog (still used until §6.4 migration)
```

Each new module is ~80–300 lines. The largest is `notifications.py` (~300)
because it covers four sub-sections in the UI and the delivery-log scan
needs pagination support. `slo.py` is the most algorithmic (~150 lines)
even though it's structurally simpler.

---

## Related docs

- [Component Design](COMPONENT_DESIGN.md)
- [HLD](HLD.md)
- [LLD](LLD.md)
- [Module Event Routing Architecture](MODULE_EVENT_ROUTING_ARCHITECTURE.md)
- [Future Development](FUTURE_DEVELOPMENT.md)
