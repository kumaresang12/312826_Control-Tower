# High Level Design — AI Control Tower

**Project:** 312826 Control Tower  
**Version:** 1.0  
**Date:** April 2, 2026

---

## 1. Purpose

The AI Control Tower is a centralised observability, governance, and evidence platform for the Reinvention AI product portfolio. It receives operational events from every product module (Hub, Canvas, Tools, Connectors, Memory, Marketplace), processes them in real-time, persists them for long-term analysis, detects anomalies, supplies metrics to Prometheus/Grafana, and enables compliance teams to export signed evidence bundles.

---

## 2. System Context

```
┌──────────────────────────────────────────────────────────────────────┐
│                         AI Platform Products                         │
│                                                                      │
│  Hub  │  Canvas  │  Tools  │  Connectors  │  Memory  │  Marketplace  │
└───────┬──────────┬─────────┬──────────────┬──────────┬───────────────┘
        │          │         │              │          │
        └──────────┴────┬────┴──────────────┘          │
                        │  Kafka Topics                │
                        │  (hub, canvas, tools,        │
                        │   connectors, memory,        │
                        │   marketplace)               │
                        ▼                              │
            ┌───────────────────────┐                  │
            │   AI Control Tower    │◄─────────────────┘
            │                       │
            │  ┌─────────────────┐  │
            │  │ Ingestion Layer │  │
            │  ├─────────────────┤  │
            │  │ Anomaly Engine  │  │
            │  ├─────────────────┤  │
            │  │ Evidence Export │  │
            │  ├─────────────────┤  │
            │  │   API Layer     │  │
            │  └─────────────────┘  │
            └───────────────────────┘
                        │
          ┌─────────────┼─────────────────┐
          ▼             ▼                 ▼
   TimescaleDB      MinIO/S3          Prometheus
   (normalized      (raw archive,     (real-time
    events,          evidence          metrics)
    anomalies,       bundles)
    exports)
          │                               │
          ▼                               ▼
     BI / Audit                       Grafana
     Tools                           Dashboards
```

---

## 3. Architectural Principles

| Principle | Application |
|-----------|-------------|
| **Multi-tenancy** | Every record is scoped by `tenant_id` and `region`. PostgreSQL Row-Level Security (RLS) enforces tenant and region isolation at the database layer — queries run under the `app_user` non-superuser role and are filtered by `app.current_tenant_id` and `app.current_region` session variables set in `get_db()`. An empty `region` (COALESCE fallback) grants cross-region visibility for unscoped tokens. |
| **Event-driven** | Platform modules emit domain events to Kafka. Control Tower consumes and acts; no polling of source systems. |
| **Dual-path processing** | Same event → Prometheus (real-time) AND TimescaleDB (historical). |
| **Asynchronous processing** | Export generation, anomaly detection, and DB writes are async; API responses are non-blocking. |
| **Graceful degradation** | If TimescaleDB or MinIO is unavailable, Prometheus metrics still work. If anomaly detection fails, ingestion continues. |
| **Defence-in-depth** | Auth (JWT/Keycloak), RBAC, HTTPS headers, input validation at API boundary, tenant isolation at storage. |

---

## 4. High Level Components

### 4.1 Event Producers (External)
Six platform modules produce lifecycle events to Kafka topics:

| Module | Kafka Topic | Sample Events |
|--------|-------------|---------------|
| Hub | `hub` | `hub.run.started`, `hub.run.completed`, `hub.run.failed` |
| Canvas | `canvas` | `canvas.workflow.created`, `canvas.workflow.executed` |
| Tools | `tools` | `tools.tool.invoked`, `tools.tool.completed`, `tools.tool.failed` |
| Connectors | `connectors` | `connectors.connector.enabled`, `connectors.data.fetched` |
| Memory | `memory` | `memory.read`, `memory.write`, `memory.deleted` |
| Marketplace | `marketplace` | `marketplace.asset.installed`, `marketplace.asset.removed` |

Events are produced via the **Event Library** (`event-library/`) which provides a shared `KafkaEventService` with a standard `KafkaEvent` schema (event_id, event_type, tenant_id, trace_id, run_id, status, latency_ms, token_count, …).

---

### 4.2 Control Tower Service

The Control Tower runtime uses a role-based deployment model where the same image runs different responsibilities by environment configuration.

**Runtime roles in local docker compose:**

1. `api` - FastAPI HTTP API and `/metrics` endpoint, with ingestion disabled (`DISABLE_CONSUMER=true`)
2. `hub-consumer`, `tools-consumer`, `canvas-consumer`, `connectors-consumer`, `memory-consumer`, `marketplace-consumer` - domain-scoped ingestion workers
3. `pattern-detector` - scheduled pattern anomaly detection **and** health polling scheduler (both services run in the same container; no separate `scheduler-service` container)

```
Compose Runtime
    │
    ├── api (HTTP endpoints + metrics)
    ├── 6 domain consumers (one topic per service)
    ├── evidence worker and status bridge (app services)
    └── pattern-detector (scheduled trend detection + health polling scheduler)
```

---

### 4.3 Ingestion Layer
Consumes events from 6 product Kafka topics using domain-specific consumer services, validates, normalises, and persists them.

```
Kafka (topic per consumer service)
    │
    ├── EventValidator   — schema and field validation
    ├── EventNormalizer  — routes to per-module processor, produces unified event model
    ├── RawArchive       — archives raw JSON to MinIO/S3
    ├── MetricsCollector — updates Prometheus counters/histograms
    ├── AnomalyEngine    — event-level anomaly detection (synchronous, per event)
    └── BatchCommitter   — bulk INSERT to TimescaleDB (N=20 events or 2s)
```

---

### 4.4 Anomaly Detection Engine
Two-tier detection running in parallel:

- **Event-level detector** — rule-based (YAML) matching on each incoming event; detects single-event violations (e.g. budget exceeded, auth denied).
- **Pattern-level detector** — scheduled SQL queries on `normalized_events`; detects trends (rate spike, latency regression, error rate, absence, sequential failures).

Detected anomalies are persisted to the `anomalies` table and surfaces via API.

---

### 4.5 Health Polling System

A background scheduler service that continuously monitors the health of all platform modules (Hub, Tools, Connectors, Memory, Marketplace, Canvas) and exposes the results via API.

```
APScheduler (every 60s)
    │
    └── HealthMonitorService
            │
            ├── HealthChecker — HTTP GET /health/ready per module (timeout 10s)
            │                   Falls back to /health ONLY on connection error/timeout;
            │                   any HTTP response (even non-200) returns immediately
            ├── HealthStatusCalculator — derives healthy/degraded/unreachable
            └── HealthCache — stores result in Redis (TTL 120s, key ct:health:{module})
```

**Scheduler-assigned statuses (written to Redis):**

| Status | Condition |
|--------|-----------|
| `healthy` | HTTP 200 + all critical sub-services pass + no non-critical failures |
| `degraded` | HTTP 200 + non-critical failures only OR 1–2 consecutive HTTP failures |
| `unreachable` | Any critical sub-service fails OR 3+ consecutive HTTP failures |

> **Important:** The scheduler **never** sets `unknown` status. The `unknown` value is returned by the **API layer** (`health_service.py`) when there is no data in Redis for a module. This occurs when: the module is not configured, the Redis TTL (120s) has expired, the service is starting up before the first poll, or Redis was flushed.

Exposed via `GET /v1/telemetry/modules/health` and `GET /v1/telemetry/modules/{module}/health`.  
Full design detail is in `polling_api/HEALTH_POLLING_SYSTEM_NEW.md`.

---

### 4.6 Evidence Export Subsystem
Full async pipeline for compliance evidence bundles:

```
POST /v1/evidence:export
    │
    ├── Validate request (time window, tenant, format)
    ├── Write pending record to DB
    ├── Produce to Kafka (evidence.export.requests)
    └── Return export_id (202 Accepted)

Kafka (evidence.export.requests)
    │
EvidenceExportWorker (2 parallel workers)
    │
    ├── Query normalized_events (paged)
    ├── Build canonical JSON
    ├── Convert to CSV (json_to_csv) and/or PDF (json_to_pdf) if requested
    ├── Multipart upload all formats to MinIO/S3
    └── Publish completion to Kafka (evidence.export.status)

Kafka (evidence.export.status)
    │
ExportEventBridge
    │
    └── Redis Pub/Sub (per export_id channel)
            │
            └── SSE stream → UI client (GET /v1/evidence/exports/{id}/stream)
```

---

### 4.6 API Layer
FastAPI application exposing four endpoint groups:

| Router | Base Path | Responsibility |
|--------|-----------|----------------|
| Telemetry | `/v1/telemetry` | Query normalised events, run timelines, health summaries, **natural-language SQL query** |
| Evidence | `/v1/evidence` | Export lifecycle, SSE stream, format download |
| Admin | `/v1/admin` | Tenant posture, control actions, budgets, approvals |
| Events | `/v1/events` | Internal event ingestion (testing) |

Authentication is JWT (Keycloak in production, dev-mode bypass for local env). **Admin** endpoints are protected by RBAC via `require_permission()`. **Telemetry and Evidence** endpoints (15 total) are protected by OPA policy decisions via `require_decision()`, which calls the Security Spine Decision API (`POST /v1/policies/decide`) and fails closed on deny or timeout.

---

### 4.7 Storage Layer

| Store | Technology | Data |
|-------|-----------|------|
| Operational DB | TimescaleDB (PostgreSQL + hypertables) | normalized_events, anomalies, evidence_exports, admin_actions, posture |
| Object Storage | MinIO (S3-compatible) | Raw JSON event archive, evidence bundles (JSON/CSV/PDF) |
| Real-time metrics | Prometheus | Counters, gauges, histograms scraped from `/metrics` endpoint |
| SSE Fan-out | Redis Pub/Sub | Export status events fanned out across all API instances |
| SSE Replay buffer | Redis Lists | Per-export ring buffer (last 50 events, 2h TTL) |
| Health Status Cache | Redis Keys (`ct:health:{module}`) | Module health snapshots, TTL 120s, polled every 60s |
| LLM SQL Cache | Redis Keys (`ct:llm_sql:{sha256}`) + in-memory dict | LLM-generated SQL keyed by SHA-256 of `prompt:tenant_id`; TTL 300s |

Note: `normalized_events` and `anomalies` are tables in the same TimescaleDB operational database, not separate databases.

---

### 4.9 LLM-to-SQL Natural Language Query Subsystem

An API subsystem that converts a free-text natural-language prompt into a safe SQL `SELECT` statement using a hosted LLM (Anthropic Claude via LiteLLM proxy) and executes it against the `normalized_events` TimescaleDB table, returning paginated results to the caller.

```
POST /v1/telemetry/fetch_event_info
    │
    ├── SQLPromptRequest (prompt, stream, limit, offset)
    │
    ├── Input validation
    │       ├── Empty prompt guard
    │       └── UUID format pre-validation for step/run/trace references
    │
    ├── LLMSQLService.call_litellm_sql_generator(prompt, tenant_id)
    │       ├── Fast path  — deterministic SQL for common intents (token cost = 0)
    │       ├── In-memory cache — SHA-256(prompt:tenant_id) lookup
    │       ├── Redis cache    — ct:llm_sql:{sha256} (TTL 300s)
    │       └── LiteLLM proxy → Anthropic Claude → SQL string
    │
    ├── SQL safety: must start with SELECT; LIMIT/OFFSET stripped and re-appended by DB layer
    │
    ├── NormalizedEventsDB.execute_llm_sql_query (TimescaleDB, RLS-enforced)
    │
    └── Response: NDJSON stream (meta + row + done chunks) or JSON (results + pagination)
```

**Key design decisions:**
- LLM output is **never** executed verbatim; the DB layer strips all LLM-supplied `LIMIT`/`OFFSET`/semicolons and appends API-controlled pagination.
- RLS ensures the LLM-generated query is tenant-scoped even if the LLM omits a `WHERE tenant_id =` clause.
- SQL and result caching are at different layers: the SQL string is cached in Redis/memory (LLM cost reduction); DB results are always queried fresh.
- Non-SELECT responses and LLM error outputs are surfaced as `{"error": "..."}` without DB execution.

---

### 4.8 Security Layer

| Control | Implementation |
|---------|---------------|
| Authentication | JWT (HS256 / Keycloak RS256), dev-mode bypass via `AUTH_DEV_MODE` |
| Authorisation | Role-based (`control_tower_viewer`, `operator`, `admin`, `security_admin`) |
| Secrets | HashiCorp Vault integration (VaultService) |
| Policy | OPA via Security Spine (`POST /v1/policies/decide`); `require_decision()` enforced on all 8 telemetry and 7 evidence endpoints; fails closed on deny or timeout; bypassed in dev mode (`AUTH_DEV_MODE=true`) |
| Row-Level Security | PostgreSQL RLS on `normalized_events` (`tenant_region_isolation_policy`) and `evidence_exports` (`evidence_exports_tenant_region_isolation`); enforced via `app_user` non-superuser role; `COALESCE` pattern allows empty region = all-regions access for backward compatibility |
| Audit | Every admin action logged to `audit_trail` |
| Input validation | Pydantic models at API boundary, UUID type params, Enum typed query params |

---

## 5. Key Data Flows

### 5.1 Normal Event Flow
```
Module → Kafka topic (hub/tools/canvas/connectors/memory/marketplace)
              └── Matching domain consumer service
                  ├── Validate → reject & log if invalid
                  ├── Archive raw JSON to MinIO
                  ├── Normalise to unified OpsEvent model
                  ├── Detect event-level anomalies
                  ├── Update Prometheus metrics
                  └── Batch INSERT to TimescaleDB
```

### 5.2 Evidence Export Flow
```
API Request → DB (pending) → Kafka → Worker → MinIO
                                          └── Kafka (status) → Redis → SSE
```

### 5.3 Admin Control Flow
```
API Request → RBAC check → Approval check → External Product API
                                        └── Audit log → DB
```

### 5.4 Health Polling Flow
```
APScheduler (60s interval)
    └── HealthMonitorService
            └── HealthChecker → Module /health/ready endpoints
                    └── HealthStatusCalculator → status (healthy/degraded/unreachable)
                            └── HealthCache → Redis (ct:health:{module}, TTL=120s)
                                    └── GET /v1/telemetry/modules/health → API response
```

### 5.5 LLM-to-SQL Natural Language Query Flow
```
Client → POST /v1/telemetry/fetch_event_info
    │
    ├── Validate prompt (non-empty, UUID format for step/run/trace references)
    │
    ├── LLMSQLService (4-tier lookup)
    │       ├── Fast path (common intents)     ← 0 LLM tokens
    │       ├── In-memory cache (per-process)  ← 0 LLM tokens
    │       ├── Redis cache (ct:llm_sql:*)      ← 0 LLM tokens, TTL 300s
    │       └── LiteLLM proxy → Claude         ← prompt+completion tokens, store result
    │
    ├── LLM returns sql: <SELECT …> or error: <message>
    │
    ├── NormalizedEventsDB.execute_llm_sql_query
    │       ├── Strip semicolons + LLM LIMIT/OFFSET
    │       ├── COUNT(*) subquery → total_count
    │       └── Append API LIMIT/OFFSET → execute under RLS
    │
    └── StreamingResponse (NDJSON) or JSONResponse
```

---

### 5.6 OPA Decision Flow (Telemetry and Evidence APIs)

```
Client Request (Telemetry or Evidence endpoint)
    │
    ├── Extract JWT from Authorization: Bearer <token>
    │
    ├── [POST/PUT/PATCH only] Read + parse request body as context
    │
    ├── SecuritySpineClient.evaluate_policy(token, api_uri, verb, context)
    │       └── POST /v1/policies/decide  →  Security Spine
    │               └── Decode JWT (sub, tenant_id, realm_roles, client_roles)
    │               └── Build OPA input envelope
    │               └── POST /v1/data/authz/v1/decision  →  OPA
    │                       └── Evaluate: tenant_isolation, api_access,
    │                                      control_tower_access, rbac, residency, …
    │
    ├── decision == "allow"  →  continue to endpoint handler
    └── decision == "deny"   →  HTTP 403 (fails closed on timeout or error)
```

**Dev-mode:** `AUTH_DEV_MODE=true` bypasses Security Spine and returns `allow` immediately.

**Admin endpoints** use `require_permission()` (local RBAC role check) instead of OPA.

---

### 5.7 Executive End-to-end Sequence

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
    participant Product as Platform Product
    participant Kafka as Kafka
    participant CT as Control Tower Services
    participant DB as TimescaleDB
    participant S3 as MinIO/S3
    participant Obs as Prometheus/Grafana
    participant User as Admin/Ops User

    Product->>Kafka: Emit domain event
    CT->>Kafka: Consume event
    CT->>S3: Archive raw payload
    CT->>DB: Persist normalized telemetry
    CT->>Obs: Publish operational metrics

    User->>CT: Query telemetry or request evidence export
    CT->>DB: Read events and posture data
    CT->>S3: Generate/store evidence bundle
    CT-->>User: Dashboard insights + export status/download
```

---

## 6. Deployment Architecture

```
┌────────────────────────────────────────────────────────────┐
│ Docker Compose / Kubernetes                                 │
│                                                             │
│  ┌─────────────────────────────────────────────────────────┐  │
│  │ Control Tower Application Image                        │  │
│  │  - api (HTTP + metrics)                                │  │
│  │  - hub/tools/canvas/connectors/memory/marketplace      │  │
│  │    consumers (topic-scoped)                            │  │
│  │  - pattern-detector                                    │  │
│  └─────────────────────────────────────────────────────────┘  │
│                              │                                │
│  ┌─────────────┐  ┌───────────────┐  ┌────────────────────┐  │
│  │ Prometheus  │  │ TimescaleDB   │  │ MinIO              │  │
│  │ + Grafana   │  │ (PostgreSQL + │  │ (S3-compatible)    │  │
│  │             │  │ TimescaleDB)  │  │                    │  │
│  └─────────────┘  └───────────────┘  └────────────────────┘  │
│        │                                      │               │
│        └──────────────┬───────────────────────┘               │
│                       ▼                                       │
│                ┌───────────────┐   ┌──────────────────────┐   │
│                │ Redis         │   │ Kafka (KRaft mode)   │   │
│                │ Pub/Sub + SSE │   │ broker + controller  │   │
│                └───────────────┘   └──────────────────────┘   │
│                                                             │
│  Future Observability (planned):                           │
│  ┌───────────────────┐    ┌──────────────────────────────┐ │
│  │ OTel Collector    │───►│ Tempo / Jaeger / Loki /     │ │
│  │                   │    │ OTLP sink                   │ │
│  └───────────────────┘    └──────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
```

In local docker compose deployment, Kafka runs in KRaft mode (single broker+controller), and each domain consumer uses its own topic and consumer group for better isolation and scale control.

In production deployment, anomaly detection can run as a dedicated `pattern-detector` workload for independent scaling and failure isolation.

Local development defaults include `APP_ENV=dev` and `AUTH_DEV_MODE=true`. Default local credentials (for MinIO and Grafana) are development-only and must be replaced in non-dev environments.

OpenTelemetry is planned as a future implementation under the repository path `otel/`, where collector configuration and telemetry pipeline assets will be maintained.

Configuration is driven by environment variables / `.env` file via `pydantic-settings`.

---

## 7. Non-Functional Requirements Addressed

| NFR | Design Decision |
|-----|----------------|
| **Scalability** | Kafka consumer group allows horizontal scaling; TimescaleDB hypertables with time+tenant partitioning |
| **Availability** | Graceful degradation if any downstream store is unavailable |
| **Performance** | Batch DB inserts (N=20, T=2s); Prometheus in-process; Kafka non-blocking produce with callbacks |
| **Retention** | TimescaleDB compression after 7 days; configurable retention policy (default 90 days for evidence) |
| **Security** | JWT auth, RBAC, OPA, Vault, audit trail |
| **Observability** | Prometheus metrics + Grafana dashboards for all platform modules |

---

## 8. Future Implementation — OpenTelemetry

Detailed future development roadmap and delivery plan are documented in `docs/FUTURE_DEVELOPMENT.md`.

Planned future enhancement:

1. Instrument API, Kafka consumer/producer, DB, and S3 operations with OpenTelemetry SDK.
2. Deploy an OTel Collector container to receive OTLP traces/metrics/logs.
3. Export traces to Tempo/Jaeger, logs to Loki, and optionally forward metrics to Prometheus via OpenMetrics pipeline.
4. Store OTel collector configuration under `otel/` for environment-specific deployment.
5. Add LLM token-usage accounting and cost governance using either a scheduled LiteLLM spend-log collector (`/spend/logs/v2`) or producer-emitted usage events persisted by Control Tower.
