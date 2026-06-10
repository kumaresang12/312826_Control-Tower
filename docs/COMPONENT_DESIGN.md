# Component Design — AI Control Tower

**Project:** 312826 Control Tower  
**Version:** 1.0  
**Date:** April 2, 2026

---

## 1. Component Map

```
src/reinvention_ai_control_tower/
│
├── __main__.py                        ← Application entry point & lifespan
├── config.py                          ← Pydantic settings (env vars)
├── pattern_detector_service.py        ← Scheduled pattern anomaly detection
├── scheduler_main.py                  ← Entry point for health polling scheduler
├── scheduler_service/
│   └── health_check_scheduler.py      ← [COMPONENT] Health Polling System
│
├── ingestion/                         ← [COMPONENT] Event Ingestion Pipeline
│   ├── consumer.py
│   ├── event_validator.py
│   ├── normalizers/event_normalizer.py
│   ├── processors/
│   │   ├── base_processor.py
│   │   ├── hub_processor.py
│   │   ├── canvas_processor.py
│   │   ├── tools_processor.py
│   │   ├── connectors_processor.py
│   │   ├── memory_processor.py
│   │   └── marketplace_processor.py
│   └── storage/raw_archive.py
│
├── anomaly/                           ← [COMPONENT] Anomaly Detection Engine
│   ├── event_level_detector.py
│   ├── pattern_level_detector.py
│   ├── config_loader.py
│   ├── config/*.yaml
│   ├── rules/*.yaml
│   └── alerts/
│
├── core/                              ← [COMPONENT] Core Operational Services
│   ├── metrics.py                     ← MetricsCollector (Prometheus)
│   ├── alerts.py                      ← AlertManager
│   ├── dashboard.py                   ← Dashboard (component health)
│   └── audit.py                       ← AuditService
│
├── evidence/                          ← [COMPONENT] Evidence Generation
│   ├── generators/
│   │   ├── audit_timeline_generator.py
│   │   ├── residency_report_generator.py
│   │   ├── access_changes_generator.py
│   │   └── install_active_generator.py
│   └── templates/
│
├── services/                          ← [COMPONENT] Business Services
│   ├── auth_service.py
│   ├── audit_service.py
│   ├── kafka_service.py
│   ├── llm_sql_service.py             ← [COMPONENT] LLM-to-SQL Natural Language Query Service
│   ├── admin/
│   │   ├── posture_service.py
│   │   ├── control_service.py
│   │   ├── budget_service.py
│   │   └── approval_service.py
│   ├── anomaly/
│   ├── correlation/
│   │   └── correlation_service.py
│   ├── telemetry/
│   │   ├── health_service.py
│   │   └── query_service.py
│   └── evidence/
│       ├── export_service.py
│       ├── export_worker.py
│       ├── export_event_bridge.py
│       ├── export_notification_service.py
│       └── export_format_converter.py
│
├── api_endpoints/                     ← [COMPONENT] HTTP API
│   ├── admin/admin.py
│   ├── events/events.py
│   ├── evidence/evidence.py
│   └── telemetry/telemetry.py
│
├── db_operations/                     ← [COMPONENT] Database Access Layer
│   ├── database.py                    ← AsyncSessionLocal factory
│   ├── models.py                      ← SQLAlchemy ORM models
│   ├── normalized_events_db.py
│   ├── anomalies_db.py
│   ├── evidence_exports_db.py
│   ├── admin_actions_db.py
│   ├── posture_db.py
│   └── redis_client.py
│
├── security/                          ← [COMPONENT] Security
│   ├── auth/jwt_validator.py
│   ├── rbac/rbac_service.py
│   ├── audit/
│   └── secrets/
│
├── integration/                       ← [COMPONENT] External Service Integrations
│   └── security_spine/
│       └── security_spine_client.py   ← OPA Decision API client (SecuritySpineClient)
│
├── storage/                           ← [COMPONENT] Object Storage
│   └── s3_client.py
│
├── correlation/                       ← [COMPONENT] Event Correlation
│   ├── correlation_engine.py
│   └── timeline_builder.py
│
└── data_models/                       ← [COMPONENT] Shared Data Models (Pydantic)
    ├── admin.py
    ├── anomaly.py
    ├── evidence.py
    ├── posture.py
    └── telemetry.py

otel/                                  ← [FUTURE COMPONENT] OpenTelemetry assets
  └── FUTURE_IMPLEMENTATION.txt

event-library/                         ← [COMPONENT] Shared Event Library (external package)
    └── src/event_library/
        ├── event_service.py           ← KafkaEventService, KafkaEvent, EventContext
        ├── publish_service.py         ← KafkaPublishService
        └── config.py
```

---

## 2. Component Descriptions

---

## 2.0 Deployment Topology Mapping (Docker Compose Dev)

| Compose Service | Mapped Component(s) | Runtime Responsibility |
|----------------|---------------------|------------------------|
| `api` | API Layer, Evidence APIs, Metrics endpoint | FastAPI endpoints and `/metrics`; ingestion disabled (`DISABLE_CONSUMER=true`) |
| `hub-consumer` | Event Ingestion Pipeline | Domain-scoped ingestion for `hub` topic (`ct-hub-group`) |
| `tools-consumer` | Event Ingestion Pipeline | Domain-scoped ingestion for `tools` topic (`ct-tools-group`) |
| `canvas-consumer` | Event Ingestion Pipeline | Domain-scoped ingestion for `canvas` topic (`ct-canvas-group`) |
| `connectors-consumer` | Event Ingestion Pipeline | Domain-scoped ingestion for `connectors` topic (`ct-connectors-group`) |
| `memory-consumer` | Event Ingestion Pipeline | Domain-scoped ingestion for `memory` topic (`ct-memory-group`) |
| `marketplace-consumer` | Event Ingestion Pipeline | Domain-scoped ingestion for `marketplace` topic (`ct-marketplace-group`) |
| `pattern-detector` | Anomaly Detection Engine (Pattern-level) + Health Polling System | Scheduled trend and sequence anomaly detection **and** health polling scheduler (`scheduler_main.py` launched within the same container) |
| `prometheus` | Metrics Collector (scrape backend) | Metrics scraping and query backend |
| `grafana` | Observability UI | Dashboarding over Prometheus metrics |
| `kafka` | Event backbone | KRaft broker/controller runtime |
| `timescaledb` | Database Access Layer storage backend | Operational and analytical persistence |
| `minio` | Object Storage | Raw archive and evidence artifact storage |
| `redis` | SSE/Event bridge backend | Pub/Sub fan-out and export replay buffer |

> **Note:** There is no separate `scheduler-service` container. The Health Polling scheduler (`scheduler_main.py`) runs inside the `pattern-detector` container alongside `pattern_detector_service.py`.

**Persistent volumes:** `kafka_data`, `timescaledb_data`, `minio_data`, `redis_data`, `grafana_data`

**Health polling Redis keys:** `ct:health:{module}` (TTL 120s) — one key per monitored module.

---

### COMPONENT 1 — Event Ingestion Pipeline

**Location:** `ingestion/`  
**Purpose:** Consume raw events from Kafka, validate, normalise into the unified OpsEvent model, archive to MinIO, feed to anomaly engine and metrics, and batch-persist to TimescaleDB.

In docker compose dev, ingestion is split across six domain-specific consumer services, each bound to one topic and one consumer group.

**Interfaces:**

| Interface | Direction | Protocol |
|-----------|-----------|----------|
| Kafka (single domain topic per consumer service) | IN | confluent_kafka Consumer |
| NormalizedEventsDB | OUT | SQLAlchemy async |
| AnomaliesDB | OUT | SQLAlchemy async |
| MinIO raw archive | OUT | boto3/S3 |
| Prometheus MetricsCollector | OUT | In-process |
| AnomalyEngine | OUT | In-process sync call |

**Internal flow:**
```
DomainConsumerService (hub/tools/canvas/connectors/memory/marketplace)
    │
    ├── EventValidator          — validates required fields and schema
    ├── RawArchive              — archives raw JSON to S3/MinIO
    ├── EventNormalizer
    │       └── {Module}Processor — per-module field mapping to OpsEvent
    ├── EventLevelDetector      — rule-based per-event anomaly check
    ├── MetricsCollector        — Prometheus counter/histogram updates
    └── BatchCommitter          — asyncio.Queue → bulk INSERT (N=20, T=2s)
```

**Key design decisions:**
- Batch commit reduces DB round-trips by ~20x vs per-message commit.
- Raw archive is fire-and-forget; failure logged but does not block commit.
- Anomaly check is synchronous and in-process; result appended to batch item.
- Kafka offset committed only AFTER successful DB insert (at-least-once guarantee).

---

### COMPONENT 2 — Anomaly Detection Engine

**Location:** `anomaly/`  
**Purpose:** Detect anomalies at two levels: single-event rule violations and multi-event pattern violations.

**Sub-components:**

#### 2a. EventLevelDetector
**Trigger:** Called per event inside the ingestion pipeline.  
**Rules:** Loaded from `anomaly/rules/*.yaml` at startup, indexed by `event_type`.  
**Output:** `list[AnomalyData]` returned to consumer for batch DB insert.  
**Severity levels:** `critical`, `high`, `medium`, `low`, `info`

**Rule example:**
```yaml
id: TOOLS_001
name: Tool Invocation Denied
event_types: ["tools.tool.invoked"]
condition:
  field: status
  operator: eq
  value: denied
severity: high
message: "Tool {tool_id} invocation denied for user {user_id}"
```

#### 2b. PatternLevelDetector
**Trigger:** Scheduled invocation via `PatternDetectorService`.  
**Rules:** Loaded from `anomaly/config/*.yaml`.  
**Execution:** Per-tenant SQL queries on `normalized_events` for each rule.  
**Output:** Anomaly records written directly to `anomalies` table.

**Pattern types:**
- `rate_spike` — COUNT in sliding window exceeds threshold
- `latency_regression` — P99 latency exceeds threshold
- `error_rate` — failure/total ratio exceeds threshold
- `absence` — no events in expected window
- `sequential_failures` — N consecutive failures without success

**Interfaces:**

| Interface | Direction | Protocol |
|-----------|-----------|----------|
| EventConsumer | IN | In-process (event-level) |
| PatternDetectorService | IN | Scheduled async task (pattern-level) |
| NormalizedEventsDB | IN (read) | SQLAlchemy async |
| AnomaliesDB | OUT | SQLAlchemy async |
| YAML config files | IN | File read at startup |

---

### COMPONENT 3 — Evidence Export Subsystem

**Location:** `services/evidence/`, `api_endpoints/evidence/`  
**Purpose:** End-to-end async pipeline to generate, convert, store, and deliver compliance evidence bundles in JSON/CSV/PDF formats.

**Sub-components:**

#### 3a. EvidenceExportService (`export_service.py`)
Creates export request, validates inputs, enqueues to Kafka, returns export_id.
Also handles status queries and download URL generation.

**Key validations:**
- Time window: timezone consistency, end > start, max retention days
- Format: against `SUPPORTED_FORMATS = {"json","csv","pdf"}`
- Download: object existence check before presigned URL

#### 3b. EvidenceExportWorker (`export_worker.py`)
Kafka consumer that processes export requests asynchronously.

```
Input:  controltower.evidence.export.requests (Kafka)
Output: S3/MinIO export files + controltower.evidence.export.status (Kafka)
```

**Worker safety features:**
- Payload reset per loop iteration (prevents stale state on error)
- Tenant mismatch check before processing
- Status == pending check (idempotency on re-delivery)
- Per-format try-except (partial success tolerated)
- Failure update wrapped in try-except (worker loop survives DB failures)

#### 3c. ExportEventBridge (`export_event_bridge.py`)
Bridges Kafka status notifications to Redis Pub/Sub for multi-instance SSE fan-out.

```
Input:  controltower.evidence.export.status (Kafka)
Output: Redis PUBLISH + LPUSH ring buffer
```

**Multi-instance safety:** all app instances consume the same Kafka topic into Redis; every SSE subscriber on any instance receives events.

#### 3d. ExportNotificationService (`export_notification_service.py`)
Kafka producer for export status events.  
Uses delivery callback + `poll(0)` (non-blocking batch) instead of per-message `flush(5s)`.

#### 3e. ExportFormatConverter (`export_format_converter.py`)
- `json_to_csv()`: flattens nested JSON with dot-notation, writes RFC 4180 CSV
- `json_to_pdf()`: ReportLab-based tabular PDF with metadata header + events table (max 100 rows)

**Interfaces:**

| Interface | Direction | Protocol |
|-----------|-----------|----------|
| HTTP client | IN | FastAPI REST |
| Kafka (export.requests) | OUT (service) / IN (worker) | confluent_kafka |
| Kafka (export.status) | OUT (notification) / IN (bridge) | confluent_kafka |
| Redis Pub/Sub | OUT (bridge) / IN (SSE generator) | aioredis |
| MinIO/S3 | OUT | boto3 multipart |
| TimescaleDB | IN/OUT | SQLAlchemy async |

---

### COMPONENT 4 — API Layer

**Location:** `api_endpoints/`  
**Purpose:** FastAPI HTTP endpoints with auth, RBAC, validation, and error mapping.

**Routers:**

#### Admin Router (`admin/admin.py`)
- Tenant posture and history
- Control actions: disable/enable connectors, tools, assets; pause workflows; emergency kill switch
- Budget management: view and update tenant budgets
- Approval workflow: approve/deny pending actions
- All endpoints: `require_permission()` enforced, audit logged

#### Evidence Router (`evidence/evidence.py`)
All 7 endpoints enforce OPA policy decisions via `require_decision()` (Security Spine `POST /v1/policies/decide`):
- `POST /v1/evidence:export` — create export request (202); OPA URI: `/v1/evidence:export`
- `GET /v1/evidence/exports/{id}` — get status; OPA URI: `/v1/evidence/exports/*`
- `GET /v1/evidence/exports` — list exports (status/type/time filters); OPA URI: `/v1/evidence/exports`
- `GET /v1/evidence/exports/{id}/stream` — SSE live status stream; OPA URI: `/v1/evidence/exports/*`
- `GET /v1/evidence/exports/{id}/download?format=csv` — presigned URL; OPA URI: `/v1/evidence/exports/*`
- `POST /v1/evidence/verify` — evidence integrity verification; OPA URI: `/v1/evidence/verify`
- `GET /v1/evidence/templates` — list available export templates; OPA URI: `/v1/evidence/templates`

#### Telemetry Router (`telemetry/telemetry.py`)
8 endpoints enforce OPA policy decisions via `require_decision()` (Security Spine `POST /v1/policies/decide`):
- `POST /v1/telemetry/events:ingest` — internal/testing ingestion; OPA URI: `/v1/telemetry/events:ingest`
- `POST /v1/telemetry:query` — event query with filters; OPA URI: `/v1/telemetry:query`
- `GET /v1/telemetry/summary` — telemetry summary; OPA URI: `/v1/telemetry/summary`
- `GET /v1/telemetry/tools/{tool_id}/health` — tool health; OPA URI: `/v1/telemetry/tools/*`
- `GET /v1/telemetry/connectors/{connector_id}/health` — connector health; OPA URI: `/v1/telemetry/connectors/*`
- `GET /v1/telemetry/memory/health` — memory health; OPA URI: `/v1/telemetry/memory/health`
- `GET /v1/telemetry/runs/{run_id}/timeline` — run timeline; OPA URI: `/v1/telemetry/runs/*`
- `GET /v1/telemetry/traces/{trace_id}/timeline` — trace timeline; OPA URI: `/v1/telemetry/traces/*`
- `POST /v1/telemetry/fetch_event_info` — **natural-language → SQL → paginated event query** (stream or JSON); OPA URI: `/v1/telemetry/fetch_event_info` — delegates to `LLMSQLService` then `NormalizedEventsDB.execute_llm_sql_query()`

2 health endpoints are **public** (no auth required):
- `GET /v1/telemetry/modules/health` — all-module health snapshot
- `GET /v1/telemetry/module/{module_name}/health` — single-module health snapshot

#### Events Router (`events/events.py`)
- Internal HTTP ingestion endpoint (testing only; production path is Kafka)

**Common API patterns:**
- `UUID` type for all `export_id` path params (422 on malformed)
- `Enum` types for `format` and `status` query params
- `ValueError` → 422 on create, → 400 on update/download
- `HTTPException` re-raised as-is to prevent double-wrapping
- `require_permission()` called before any business logic

---

### COMPONENT 5 — Database Access Layer

**Location:** `db_operations/`  
**Purpose:** Typed async database operations with safe UUID handling, timezone-aware timestamps, and tenant-scoped queries.

`NormalizedEventsDB` and `AnomaliesDB` are separate data-access classes over different tables (`normalized_events`, `anomalies`) in the same TimescaleDB/PostgreSQL database instance.

**Classes:**

| Class | File | Responsibility |
|-------|------|----------------|
| `NormalizedEventsDB` | `normalized_events_db.py` | Insert, query, filter normalized events |
| `AnomaliesDB` | `anomalies_db.py` | Insert and query anomalies |
| `EvidenceExportsDB` | `evidence_exports_db.py` | CRUD for evidence export records |
| `AdminActionsDB` | `admin_actions_db.py` | CRUD for admin actions |
| `PostureDB` | `posture_db.py` | Tenant posture snapshots and change history |
| `RedisClient` | `redis_client.py` | Redis connection helper |

**Cross-cutting patterns:**
- All `export_id` / UUID parameters wrapped in `try: self._to_uuid(value) except ValueError: return None` — never propagates as 500
- All `completed_at`, `generated_at` timestamps use `datetime.now(timezone.utc)` (timezone-aware)
- `update_export_status()` accepts optional `tenant_id` — adds WHERE clause when provided (tenant-scoped updates)
- `get_export_by_id()` — internal worker method, no tenant scoping
- Database URL: `settings.DATABASE_URL` (asyncpg driver), pool size configurable

**Row-Level Security (RLS):**

All application DB connections use the `app_user` PostgreSQL role (non-superuser). This is required for RLS enforcement — superusers bypass RLS even with `FORCE ROW LEVEL SECURITY`.

At the start of every `get_db()` session, `database.py` sets both RLS session variables in a single round-trip:
```python
await session.execute(
    text("SELECT set_config('app.current_tenant_id', :tenant_id, false), "
         "set_config('app.current_region', :region, false)"),
    {"tenant_id": tenant_id, "region": region or ""},
)
```

RLS policies active on two tables:

| Table | Policy Name | Isolation |
|-------|-------------|-----------|
| `normalized_events` | `tenant_region_isolation_policy` | `tenant_id` matches session var AND (`region` matches session var OR session var is empty = all regions) |
| `evidence_exports` | `evidence_exports_tenant_region_isolation` | Same COALESCE pattern |

`EvidenceExportWorker` (`services/evidence/export_worker.py`) uses `AsyncSessionLocal()` directly and is not wrapped by `get_db()`. It must manually issue the `set_config` call at the start of `_process_payload` using `tenant_id` and `region` from the Kafka payload. Without this, RLS would block all its `normalized_events` queries.

`app_user` is created by `db/init-app-user.sql` (mounted as a Docker init script) with `SELECT, INSERT, UPDATE, DELETE` on all tables. `DATABASE_URL` in all compose services must reference `app_user`, not the superuser role.

---

### COMPONENT 6 — Security Layer

**Location:** `security/`  
**Purpose:** Authentication, authorisation, secrets, and audit trail.

**Sub-components:**

#### 6a. JWT Validator (`auth/jwt_validator.py`)
- Production: validates HS256 (local secret) or RS256 (Keycloak JWKS)
- Misconfiguration (missing secret/issuer/audience) returns **503** with generic message
- Specific missing setting logged internally (not exposed to caller)
- `TokenData`: sub, tenant_id, realm_roles, client_roles

#### 6b. Auth Service (`services/auth_service.py`)
- `get_current_user` FastAPI dependency
- Dev-mode: requires `AUTH_DEV_MODE=true` + non-prod `APP_ENV` + empty `JWT_SECRET_KEY` (all three)
- Returns `_DEV_USER` (all roles, tenant=`tenant-dev`) in dev mode

#### 6c. RBAC Service (`security/rbac/rbac_service.py`)
- `require_permission(user, permission)` — raises 403 if not satisfied
- Role → permissions mapping (hierarchical)
- Approval-required check for destructive admin actions

#### 6d. Secrets (`security/secrets/`)
- HashiCorp Vault integration for credential retrieval
- `settings.VAULT_URL`, `settings.VAULT_ROLE`

#### 6e. Audit (`security/audit/`)
- Every admin action logged to `audit_trail` DB table
- Fields: action_type, actor_id, tenant_id, timestamp, result, metadata

#### 6f. OPA Decision Service (`integration/security_spine/security_spine_client.py`)
- `SecuritySpineClient.evaluate_policy(user_token, api_uri, api_verb, request_context)` calls `POST /v1/policies/decide` at `SECURITY_SPINE_URL`
- `require_decision(api_uri, api_verb)` — FastAPI dependency used by Telemetry, Evidence, and Admin endpoints:
  1. Extracts JWT from `Authorization: Bearer` header
  2. Reads request body as context for `POST`/`PUT`/`PATCH`
  3. Calls `SecuritySpineClient.evaluate_policy()`
  4. Returns **HTTP 403** if `decision != "allow"`; fails closed on timeout or Security Spine error
- **Dev-mode bypass:** requires `AUTH_DEV_MODE=true` and a non-production `APP_ENV` (exact match or `<name>-...` variant from `NON_PROD_ENVS`); returns `allow` without calling Security Spine
- **Scope:** Telemetry, Evidence, and Admin API routes use Decision API checks via `require_decision()`. Admin handlers also apply local permission checks via `require_permission()`.

---

### COMPONENT 7 — Object Storage (S3Client)

**Location:** `storage/s3_client.py`  
**Purpose:** Async wrapper over boto3 S3 for MinIO-compatible object storage.

**Methods:**
| Method | Usage |
|--------|-------|
| `upload_object(bucket, key, data)` | Raw event archive (small objects) |
| `upload_object_multipart(bucket, key, data)` | Evidence bundles (potentially large) |
| `object_exists(bucket, key)` | Guard before presigned URL generation |
| `generate_presigned_url(bucket, key, expiration)` | Download links (1h expiry) |
| `ensure_buckets_exist(buckets)` | Worker startup check |

**Async strategy:** `asyncio.to_thread()` wraps synchronous boto3 calls.  
**Endpoint:** configurable via `settings.S3_ENDPOINT_URL` (MinIO in dev, AWS S3 in prod).

---

### COMPONENT 8 — Metrics Collector

**Location:** `core/metrics.py`  
**Purpose:** In-process Prometheus metric registration and update. Single instance shared across ingestion and service layers.

Full metrics catalogue (70+ metrics across 7 domains) is documented in **LLD Section 10**. Summary of families:

| Family | Type | Domain |
|--------|------|--------|
| `requests_total`, `request_duration_seconds`, `active_connections`, `tokens_total`, `errors_total` | Counter / Histogram / Gauge | All products |
| `events_processed_total`, `module_events_total`, `module_errors_total`, `module_latency_ms` | Counter / Histogram | Ingestion pipeline |
| `platform_event_region_total`, `platform_correlation_keys_total`, `platform_token_count_total`, `platform_byte_count_total` | Counter | Platform-wide |
| `hub_runs_total`, `hub_steps_total`, `hub_run_latency_ms`, `hub_step_latency_ms`, `hub_policy_denials_total`, `hub_budget_exceeded_total`, `hub_active_runs` | Counter / Histogram / Gauge | Hub |
| `connectors_calls_total`, `connectors_latency_ms`, `connectors_residency_denied_total`, `connectors_response_filtered_total`, `connectors_rate_limited_total` | Counter / Histogram | Connectors |
| `memory_search_total`, `memory_search_latency_ms`, `memory_cache_total`, `memory_model_switch_total`, `memory_index_switch_total`, `memory_access_denied_total` | Counter / Histogram | Memory |
| `canvas_*` (7 metrics) | Counter / Gauge | Canvas |
| `marketplace_*` (4 metrics) | Counter | Marketplace |
| `controltower_*` (4 metrics) | Counter / Histogram | Control Tower / Anomaly |
| `tool_*`, `artifact_*`, `lineage_*`, `export_*`, `policy_*` (27 metrics) | Counter / Histogram / Gauge | Tools domain |

**Scrape endpoint:** `/metrics` (Prometheus ASGI app mounted in `__main__.py`)  
**Scrape interval:** 15s (configured in `prometheus.yml`)

---

### COMPONENT 9 — Event Library (Shared Package)

**Location:** `event-library/src/event_library/`  
**Purpose:** Reusable Kafka event schema and publishing SDK used by all platform modules to emit events in a standard format.

**Key classes:**

| Class | Responsibility |
|-------|---------------|
| `EventContext` | Carries caller-supplied context fields (tenant_id, trace_id, run_id, tool_id, …) |
| `KafkaEvent` | Canonical on-wire schema with all envelope fields |
| `KafkaEventService` | Assembles `KafkaEvent` from `EventContext`, fills defaults, emits via `KafkaPublishService` |
| `KafkaPublishService` | Low-level confluent_kafka producer wrapper |

**Wire schema (KafkaEvent):**
```json
{
  "event_id": "uuid",
  "event_type": "hub.run.completed",
  "schema_version": "1.0",
  "tenant_id": "tenant-xyz",
  "region": "us-east-1",
  "event_time": "2026-04-02T09:00:00Z",
  "trace_id": "w3c-trace-id",
  "run_id": "uuid",
  "step_id": "uuid",
  "actor_type": "user|system|agent",
  "status": "success|failure|denied|pending",
  "latency_ms": 1234,
  "token_count": 500,
  "payload": { ... }
}
```

---

### COMPONENT 10 — Correlation Engine

**Location:** `correlation/`  
**Purpose:** Cross-product event stitching by `run_id` (Hub run → all product calls) and `trace_id` (W3C distributed trace).

**Status:** Interface implemented, SQL queries stubbed with TODO for full implementation.

**Planned operations:**
- `correlate_by_run_id(run_id, tenant_id)` — all events for a Hub run, ordered by time, grouped by step
- `correlate_by_trace_id(trace_id, tenant_id)` — full distributed trace across products
- `build_event_graph(key, key_type, tenant_id)` — graph structure for timeline visualisation

---

### COMPONENT 11 — Admin Services

**Location:** `services/admin/`  
**Purpose:** Business logic for tenant governance operations.

| Service | File | Responsibility |
|---------|------|----------------|
| `PostureService` | `posture_service.py` | Tenant posture snapshot: enabled connectors, installed assets, Hub/Memory/Tools config |
| `ControlService` | `control_service.py` | Execute control actions against external product APIs (disable/enable/pause) |
| `BudgetService` | `budget_service.py` | Read and update tenant spending budgets |
| `ApprovalService` | `approval_service.py` | Approval workflow: submit, approve, deny pending actions |

**External API calls** (CircuitBreaker pattern intended):  
`HUB_API_URL`, `TOOLS_API_URL`, `MEMORY_API_URL`, `MARKETPLACE_API_URL`, `CONNECTORS_API_URL`

---

### COMPONENT 12 — OpenTelemetry Observability (Future)

**Location:** `otel/`  
**Purpose:** Add distributed tracing and richer telemetry correlation across API, Kafka, DB, and storage operations.

**Planned sub-components:**

1. OTel SDK instrumentation in FastAPI + async workers
2. OTel Collector deployment configuration
3. OTLP exporters to Tempo/Jaeger (traces), Loki (logs), and optional metrics sinks
4. Trace context propagation across Kafka event headers (`traceparent`)

**Planned interfaces:**

| Interface | Direction | Protocol |
|-----------|-----------|----------|
| Control Tower services | OUT | OTLP gRPC/HTTP |
| OTel Collector | IN/OUT | OTLP, processor pipelines |
| Trace backend | OUT | OTLP / vendor protocol |

**Planned implementation note:**  
This component is not yet deployed; configuration and rollout assets will be tracked under `otel/`.

---

### COMPONENT 13 — Health Polling System

**Location:** `scheduler_service/health_check_scheduler.py`, `scheduler_main.py`  
**Purpose:** Background scheduler that polls all platform module `/health/ready` endpoints every 60 seconds and caches health status in Redis for consumption by the Telemetry API.  
**Full design detail:** `polling_api/HEALTH_POLLING_SYSTEM_NEW.md`

**Sub-components:**

| Class | Responsibility |
|-------|---------------|
| `HealthMonitorService` | Orchestrates APScheduler, manages concurrent module polling |
| `HealthChecker` | Makes HTTP requests to `/health/ready`; falls back to `/health` **only** on connection error or timeout (not on any HTTP response, even non-200) |
| `HealthStatusCalculator` | Derives `healthy`/`degraded`/`unreachable` from response and failure count; **never sets `unknown`** |
| `HealthCache` | Reads/writes `ModuleHealthData` to Redis (`ct:health:{module}`, TTL 120s) |

**Status values:**
- **Scheduler writes:** `healthy` | `degraded` | `unreachable`
- **API layer returns:** `unknown` — when no Redis data exists (TTL expired, never polled, module not configured, or first startup)

**Interfaces:**

| Interface | Direction | Protocol |
|-----------|-----------|----------|
| Module `/health/ready` endpoints | OUT | HTTP GET (async, timeout 10s) |
| Module `/health` endpoints (fallback) | OUT | HTTP GET — only on connection error/timeout |
| Redis (`ct:health:{module}`) | OUT | aioredis SET/GET, TTL 120s |
| Telemetry API (`health_service.py`) | IN (read) | Redis GET |

**Key constants:**

| Constant | Value |
|----------|-------|
| Poll interval | 60 seconds |
| Redis TTL | 120 seconds |
| HTTP timeout | 10 seconds |
| Unreachable threshold | 3 consecutive failures |

**Response Parsing Behavior:**

| API Response | Behavior |
|--------------|----------|
| Has `sub_services` | Parses each sub-service; calculates `critical_all_healthy` and `non_critical_failures` |
| No `sub_services` key | `critical_all_healthy = True` → **HEALTHY** |
| Empty JSON `{}` | `critical_all_healthy = True` → **HEALTHY** |
| Non-JSON + HTTP 200 | `critical_all_healthy = True` → **HEALTHY** |
| Non-JSON + HTTP != 200 | `critical_all_healthy = False` → **DEGRADED/UNREACHABLE** |

---

### COMPONENT 14 — LLM-to-SQL Natural Language Query Service

**Location:** `services/llm_sql_service.py`, `api_endpoints/telemetry/telemetry.py`, `db_operations/normalized_events_db.py`  
**Purpose:** Convert a free-text natural-language prompt into a safe SQL `SELECT` statement using a hosted LLM (Anthropic Claude via LiteLLM proxy), then execute it against `normalized_events` under RLS with API-controlled pagination. Returns paginated results as NDJSON stream or JSON.

**Sub-components:**

#### 14a. LLMSQLService (`services/llm_sql_service.py`)
Core translation engine with a 4-tier caching pipeline:

| Tier | Mechanism | Token cost | Details |
|------|-----------|-----------|---------|
| Fast path | `_build_fast_path_sql()` | 0 | Deterministic SQL for well-known intent patterns |
| In-memory cache | `_request_cache` dict | 0 | Key: `sha256(prompt:tenant_id)`, process lifetime |
| Redis cache | `ct:llm_sql:{sha256}` | 0 | TTL 300s (`LLM_SQL_CACHE_TTL_SECONDS`) |
| LiteLLM API | `POST /v1/chat/completions` (Claude) | prompt + completion tokens | Stores result in tiers 2 & 3 |

**Key methods:**
- `call_litellm_sql_generator(prompt, tenant_id)` — 4-tier entry point; returns `"sql: …"` or `"error: …"`
- `build_system_prompt(caller_tenant_id)` — builds tenant-scoped prompt with schema and CRITICAL OUTPUT FORMAT instructions
- `_extract_sql_from_response(content)` — strips markdown fences, `Note:` / `Explanation:` paragraphs; returns `(sql_string, note_or_None)`
- `_normalize_llm_output(content)` — wraps extraction; returns normalised `sql:` or `error:` prefixed string
- `_validate_uuid(value, field_name)` — UUID format validation returning `(is_valid, error_message)`
- `get_last_llm_usage()` — returns `{prompt_tokens, completion_tokens, source}`

#### 14b. Endpoint Handler (`api_endpoints/telemetry/telemetry.py` — `generate_sql_and_query_events()`)
Orchestrates the full pipeline:
1. Validate prompt not empty
2. Pre-validate UUID references (`_validate_prompt_uuids()`) before LLM call
3. Call `LLMSQLService.call_litellm_sql_generator()`
4. Route `error:` → `{"error": …}` response; `sql:` → DB execution
5. Ensure SQL starts with `SELECT`
6. Route to streaming (`StreamingResponse`, `application/x-ndjson`) or non-streaming (`JSONResponse`) path
7. Serialize all rows through `serialize_row_for_json()` (consistent `Z`-suffix UTC datetimes, UUID→str)

#### 14c. DB Execution (`db_operations/normalized_events_db.py` — `execute_llm_sql_query()`)
Safety transformations applied before execution:
- Strip trailing semicolons + any `LIMIT`/`OFFSET` from the LLM SQL
- Run `COUNT(*)` subquery for `total_count`
- Append API-controlled `LIMIT`/`OFFSET`
- Execute under the active RLS session context (tenant isolation enforced at DB layer regardless of LLM output)

**Interfaces:**

| Interface | Direction | Protocol |
|-----------|-----------|----------|
| HTTP client | IN | FastAPI REST (`POST /v1/telemetry/fetch_event_info`) |
| LiteLLM proxy | OUT | HTTP POST (`/v1/chat/completions`) |
| Redis | OUT (cache) | aioredis GET/SET, `ct:llm_sql:{sha256}` |
| TimescaleDB (`normalized_events`) | OUT (query) | SQLAlchemy async, RLS-enforced |

**Key design decisions:**
- The LLM generates SQL; the DB layer never executes it verbatim — pagination and semicolons are always controlled by the API layer.
- RLS provides a defence-in-depth guarantee: even a tenant-unscoped LLM query is filtered at the DB level.
- SQL is cached (Redis + in-memory); DB results are always queried fresh.
- Both streaming and non-streaming paths run through the same `serialize_row_for_json()` for consistent output format.

**Environment variables:**

| Variable | Default | Purpose |
|----------|---------|--------|
| `LITELLM_API_BASE` | `http://localhost:4000` | LiteLLM proxy base URL |
| `LITELLM_MODEL` | `us.anthropic.claude-sonnet-4-5-20250929-v1:0` | Claude model identifier |
| `LITELLM_API_KEY` | — | API key forwarded to proxy |
| `LLM_SQL_CACHE_TTL_SECONDS` | `300` | Redis TTL for cached SQL strings |

---

### COMPONENT 15 — Token Usage Accounting Service (Future)

**Location:** `services/usage/` (planned), `api_endpoints/telemetry/` (planned), `db_operations/llm_usage_db.py` (planned)
**Purpose:** Maintain a tenant-scoped ledger of LLM token usage and cost at Control Tower so operators can query spend, detect anomalies, and support chargeback/showback. The design supports two ingestion approaches.

**Approach A — LiteLLM Spend Log Collector**

Control Tower periodically pulls usage records from the LiteLLM admin API (for example `GET /spend/logs/v2?page=1&page_size=50&start_date=YYYY-MM-DD&end_date=YYYY-MM-DD`) and normalizes them into a `llm_usage_events` ledger.

**Planned sub-components:**
1. `LiteLLMUsageCollector` — scheduled poller with pagination, watermarking, and retry logic.
2. `LiteLLMUsageNormalizer` — maps provider/model usage payloads to a canonical token-usage event schema.
3. `UsageLedgerService` — upserts canonical records, deduplicates by request/response identifiers, and computes aggregate spend views.

**Approach B — Producer-emitted Usage Events**

Each product module emits a usage event through the shared Event Library whenever it completes an LLM call. Control Tower consumes those events through Kafka and stores them in the same canonical ledger.

**Planned sub-components:**
1. `UsageEventProducerContract` — shared schema in `event-library/` for token, cost, model, tenant, trace, run, and module metadata.
2. `UsageEventIngestionAdapter` — Control Tower consumer path that validates and normalizes usage events.
3. `UsageLedgerService` — shared persistence and aggregation layer reused by both approaches.

**Canonical usage fields (planned):**
- `usage_event_id`
- `tenant_id`
- `region`
- `source_module`
- `provider`
- `model`
- `request_id`
- `trace_id`
- `run_id`
- `prompt_tokens`
- `completion_tokens`
- `total_tokens`
- `input_cost`
- `output_cost`
- `total_cost`
- `captured_at`

**Interfaces:**

| Interface | Direction | Protocol |
|-----------|-----------|----------|
| LiteLLM admin API (`/spend/logs/v2`) | IN | HTTP GET with pagination + date filters |
| Product usage events | IN | Kafka via Event Library schema |
| TimescaleDB / PostgreSQL (`llm_usage_events`) | OUT | SQLAlchemy async |
| Future usage APIs / dashboards | OUT | FastAPI + Grafana |

**Design trade-offs:**
- Approach A is faster to adopt for centrally routed LiteLLM traffic and can backfill historical data, but it depends on LiteLLM API access and may miss usage generated outside that gateway.
- Approach B captures module context more accurately (`tenant_id`, `run_id`, `trace_id`, business operation), but requires all producer teams to emit consistent usage events.
- Recommended target state: support both, using producer-emitted events as the primary source of truth and LiteLLM polling as reconciliation/backfill.

---

## 2.1 Future Development Alignment

Detailed product roadmap, gates, and delivery sequencing are maintained in `docs/FUTURE_DEVELOPMENT.md`.

This Component Design document includes only component-level alignment from that roadmap:

1. Ownership boundaries per capability.
2. Interfaces and dependencies between ingestion, admin, evidence, anomaly, and security components.
3. Service responsibilities for MVP and scale-out patterns that impact component boundaries.

---

## 2.2 Sequence Diagrams (Component Interactions)

The following sequence diagrams describe cross-component behavior for the main platform flows.

### Ingestion Component Flow

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
  participant Producer as Product Module
  participant Kafka as Kafka
  participant Ingestion as Ingestion Pipeline
  participant Anomaly as EventLevelDetector
  participant Metrics as MetricsCollector
  participant Storage as RawArchive/MinIO
  participant DB as NormalizedEventsDB

  Producer->>Kafka: Emit event
  Ingestion->>Kafka: Consume event
  Ingestion->>Storage: Archive raw payload
  Ingestion->>Anomaly: Evaluate event rules
  Ingestion->>Metrics: Record counters/histograms
  Ingestion->>DB: Batch write normalized events
  Ingestion->>Kafka: Commit offsets
```

### Admin Control Component Flow

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
  participant User as Admin User
  participant API as Admin Router
  participant Security as Auth + RBAC
  participant Approval as ApprovalService
  participant Control as ControlService
  participant External as Product Admin API
  participant Audit as AuditService/DB

  User->>API: Submit admin action
  API->>Security: Validate identity/permission
  API->>Approval: Check approval workflow
  alt approved or not required
    API->>Control: Execute command
    Control->>External: Invoke external control API
    External-->>Control: Execute result
    API->>Audit: Persist action outcome
    API-->>User: Success/Failure response
  else pending approval
    API->>Audit: Persist pending action
    API-->>User: Accepted (pending)
  end
```

### Evidence Export Component Flow

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
  participant Client as UI/Client
  participant API as Evidence API
  participant ExportDB as EvidenceExportsDB
  participant Kafka as Kafka
  participant Worker as EvidenceExportWorker
  participant Object as MinIO/S3
  participant Bridge as ExportEventBridge
  participant Redis as Redis

  Client->>API: Create export request
  API->>ExportDB: Insert pending export
  API->>Kafka: Publish export job
  Worker->>Kafka: Consume export job
  Worker->>ExportDB: Update processing state
  Worker->>Object: Upload export artifacts
  Worker->>ExportDB: Update completed/failed state
  Worker->>Kafka: Publish export status
  Bridge->>Kafka: Consume status event
  Bridge->>Redis: Fan-out status + replay history
  Client->>API: Subscribe SSE/download
  API->>Redis: Stream status
  API-->>Client: Real-time status + URL
```

### Pattern Detection Component Flow

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
  participant Scheduler as PatternDetectorService
  participant Detector as PatternLevelDetector
  participant Query as Query Engine
    participant DB as normalized_events table
    participant AnomalyDB as anomalies table
  Query->>DB: Execute windowed aggregate query
  DB-->>Detector: Query results
  Detector->>AnomalyDB: Persist matched anomalies
```

### Health Polling Component Flow

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
    participant APScheduler as APScheduler (60s)
    participant Monitor as HealthMonitorService
    participant Checker as HealthChecker
    participant Module as Module /health/ready
    participant Calculator as HealthStatusCalculator
    participant Redis as HealthCache (Redis)
    participant API as Telemetry API

    APScheduler->>Monitor: Trigger poll cycle
    Monitor->>Checker: check_module_health(config)
    Checker->>Module: GET /health/ready
    Module-->>Checker: HTTP response + sub_services JSON
    Checker->>Calculator: calculate_status(api_health, success, prev_failures)
    Calculator-->>Monitor: (status, failure_count)
    Monitor->>Redis: store ModuleHealthData (TTL=120s)
    API->>Redis: GET ct:health:{module}
    Redis-->>API: ModuleHealthData or null (unknown)
```

---

## 3. Component Interaction Matrix

```
                         │ Ingestion │ Anomaly │ Evidence │ API  │ DB   │ S3   │ Redis │ Kafka │ Metrics │ Sec.Spine│
─────────────────────────┼───────────┼─────────┼──────────┼──────┼──────┼──────┼───────┼───────┼─────────┼──────────┤
Ingestion Pipeline       │     —     │ writes  │    —     │  —   │ RW   │  W   │   —   │  R    │   W     │    —     │
Anomaly Detection Engine │  reads    │   —     │    —     │  —   │ RW   │  —   │   —   │  —    │   —     │    —     │
Evidence Export Worker   │     —     │   —     │   RW     │  —   │  W   │  W   │   —   │  RW   │   —     │    —     │
Export Event Bridge      │     —     │   —     │    —     │  —   │  —   │  —   │   W   │  R    │   —     │    —     │
API Layer (evidence)     │     —     │   —     │  calls   │  —   │  R   │  R   │  R    │  W    │   —     │  calls   │
API Layer (admin)        │     —     │   —     │  calls   │  —   │  RW  │  —   │   —   │  —    │   —     │    —     │
API Layer (telemetry)    │  calls    │   R     │    —     │  —   │  R   │  —   │   —   │  —    │   R     │  calls   │
MetricsCollector         │  called   │   —     │  called  │ served│  —  │  —   │   —   │  —    │   —     │    —     │
Health Polling System    │     —     │   —     │    —     │  —   │  —   │  —   │   W   │  —    │   —     │    —     │
```

> Health Polling System writes to Redis only. The Telemetry API reads those Redis keys via `health_service.py`.
> Security Spine (Sec.Spine) column: `calls` = `require_decision()` calls `POST /v1/policies/decide` on every request. Evidence, Telemetry, and Admin API layers call it. Admin API also enforces local RBAC via `require_permission()`.

---

## 4. Configuration Reference

All settings in `config.py` (Pydantic `BaseSettings`, loaded from environment / `.env`):

| Setting | Default | Purpose |
|---------|---------|---------|
| `APP_ENV` | `dev` | Environment name; gates dev-mode auth |
| `AUTH_DEV_MODE` | `false` | Enable dev-mode JWT bypass |
| `DATABASE_URL` | `postgresql://...` | TimescaleDB connection |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis for SSE pub/sub |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Kafka broker |
| `KAFKA_TOPICS` | `hub,tools,connectors,memory,canvas,marketplace` | Topic list in generic runtime; compose sets one topic per consumer service |
| `S3_ENDPOINT_URL` | `http://localhost:9000` | MinIO endpoint |
| `S3_BUCKET` | `control-tower-raw-events` | Raw event archive bucket |
| `EVIDENCE_STORAGE_BUCKET` | `control-tower-evidence` | Evidence bundles bucket |
| `EVIDENCE_EXPORT_RETENTION_DAYS` | `90` | Max export time window |
| `EVIDENCE_EXPORT_WORKER_COUNT` | `2` | Parallel export workers |
| `ANOMALY_DETECTION_ENABLED` | `true` | Toggle anomaly engine |
| `JWT_SECRET_KEY` | `` | HS256 secret; empty = Keycloak mode |
| `KEYCLOAK_ISSUER` | `` | Keycloak realm issuer URL |
| `KEYCLOAK_AUDIENCE` | `` | Expected JWT audience |

---

## 5. Error Handling Strategy

| Scenario | Response |
|---------|----------|
| Invalid UUID path param | 422 (FastAPI automatic, UUID type annotation) |
| Invalid enum query param | 422 (FastAPI automatic, Enum type annotation) |
| Validation error in service | ValueError → 422 (create) or 400 (update/download) |
| Resource not found | 404 |
| Permission denied | 403 |
| Auth misconfiguration | 503 (not 500; prevents config leakage) |
| Invalid JWT | 401 |
| DB UUID parse failure | Graceful None return (try/except in DB layer) |
| S3 object not found | 404 from download endpoint |
| Export format unavailable | 400 with `Available: {list}` detail |
| Worker loop exception | Log + continue (worker does not crash) |
| Format conversion failure (CSV/PDF) | Log + skip format (export still completes with available formats) |
