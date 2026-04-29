# Low Level Design — AI Control Tower

**Project:** 312826 Control Tower  
**Version:** 1.0  
**Date:** April 2, 2026

---

## 1. Module Breakdown

### 1.1 Entry Point — `__main__.py`

**Startup sequence (lifespan):**
1. Conditionally start `EventConsumer` based on runtime role (`DISABLE_CONSUMER` in API role).
2. Start `EvidenceExportWorker` (`EVIDENCE_EXPORT_WORKER_COUNT` parallel async tasks, max 2).
3. Start `ExportEventBridge` (Kafka → Redis bridge, separate consumer group).
4. Mount FastAPI routers: `/v1/admin`, `/v1/events`, `/v1/evidence`, `/v1/telemetry`.
5. Mount Prometheus ASGI app at `/metrics`.
6. Apply CORS middleware from `settings.ALLOWED_ORIGINS`.

**Shutdown sequence (lifespan):**
1. Stop `EventConsumer` (flush pending batch, commit Kafka offsets)
2. Stop `EvidenceExportWorker` (flush Kafka producer)
3. Stop `ExportEventBridge`

**Compose runtime roles (dev):**
1. `api` runs HTTP API + metrics, with ingestion disabled.
2. Domain consumers (`hub-consumer`, `tools-consumer`, `canvas-consumer`, `connectors-consumer`, `memory-consumer`, `marketplace-consumer`) run ingestion with domain-specific topic/group configuration.
3. `pattern-detector` runs scheduled pattern anomaly detection **and** the health polling scheduler (`scheduler_main.py`) — both run within the same container; there is no separate `scheduler-service` container.

---

## 2. Ingestion Layer

### 2.1 Event Consumer — `ingestion/consumer.py`

**Class:** `EventConsumer`

**Kafka configuration:**
- Bootstrap server: `control-tower-kafka:9092` (compose service DNS)
- Topic binding: `settings.KAFKA_TOPICS` is set per consumer service (single domain topic in compose)
- Consumer group: set per consumer service (`ct-hub-group`, `ct-tools-group`, `ct-canvas-group`, `ct-connectors-group`, `ct-memory-group`, `ct-marketplace-group`)
- Batch commit: N=20 messages OR T=2 seconds, whichever comes first

**Processing loop per message:**
```
poll(timeout=1.0)
    │
    ├── Deserialized JSON
    ├── EventValidator.validate(event)
    │       ├── PASS → continue
    │       └── FAIL → log + skip (no Kafka commit)
    │
    ├── RawArchive.store(event)
    │       └── S3 key: {tenant_id}/{region}/{date}/{event_id}.json
    │
    ├── EventNormalizer.normalize(event)
    │       └── Routes to per-module processor (HubProcessor, ToolsProcessor, …)
    │
    ├── EventLevelDetector.get_anomalies(normalized_event)
    │       └── Returns list[AnomalyData] or []
    │
    ├── MetricsCollector.record_event(normalized_event)
    │       └── Increments Prometheus counters/histograms
    │
    └── PendingBatchItem(normalized_event, anomaly_data, kafka_msg)
            └── Enqueued to BatchCommitter
```

**BatchCommitter (asyncio.Queue consumer):**
```
Dequeue items (max N=20 or 2s timeout)
    │
    ├── NormalizedEventsDB.batch_insert(session, events)
    ├── AnomaliesDB.batch_insert(session, anomalies) [if any]
    └── consumer.commit() for last kafka_msg in batch
```

---

### 2.2 Event Validator — `ingestion/event_validator.py`

**Required fields:** `event_id`, `event_type`, `tenant_id`, `event_time`  
**Validation rules:**
- `event_type` must match `{category}.{action}` pattern
- `tenant_id` must not be empty
- `event_time` must be parseable ISO timestamp
- Schema version checked if present

Returns `(is_valid: bool, errors: list[str])`

---

### 2.3 Event Normalizer — `ingestion/normalizers/event_normalizer.py`

**Routing:** splits `event_type` on `.` → first segment = category → dispatches to processor.

| Category | Processor Class | File |
|----------|----------------|------|
| `hub` | `HubProcessor` | `processors/hub_processor.py` |
| `canvas` | `CanvasProcessor` | `processors/canvas_processor.py` |
| `tools` | `ToolsProcessor` | `processors/tools_processor.py` |
| `connectors` | `ConnectorsProcessor` | `processors/connectors_processor.py` |
| `memory` | `MemoryProcessor` | `processors/memory_processor.py` |
| `marketplace` | `MarketplaceProcessor` | `processors/marketplace_processor.py` |

**Output model** (unified `NormalizedEvent`):

| Field | Type | Source |
|-------|------|--------|
| `event_id` | UUID | from raw event |
| `event_time` | TIMESTAMP WITH TZ | from raw event |
| `tenant_id` | str(64) | from raw event |
| `region` | str(16) | from raw event |
| `event_type` | str(128) | from raw event |
| `event_category` | str(32) | derived (first segment of event_type) |
| `trace_id` | str(64) | W3C trace context propagated from product |
| `run_id` | UUID | Hub run ID (propagated across products) |
| `step_id` | UUID | Hub step ID |
| `tool_id` | str(128) | from tools events |
| `connector_id` | str(128) | from connectors events |
| `status` | str(32) | success\|failure\|denied\|pending |
| `latency_ms` | int | from raw event |
| `token_count` | int | from LLM events |
| `error_code` | str | from failure events |
| `raw_payload` | JSONB | full raw event |

---

### 2.4 Raw Archive — `ingestion/storage/raw_archive.py`

**Class:** `RawArchive`  
**Storage:** MinIO/S3 via `S3Client`  
**Key format:** `{tenant_id}/{region}/{event_time[:10]}/{event_id}.json`  
**Bucket:** `settings.S3_BUCKET` (`control-tower-raw-events`)  
**Content-Type:** `application/json`

---

## 3. Health Polling System

Full design detail: `polling_api/HEALTH_POLLING_SYSTEM_NEW.md`.

### 3.1 HealthMonitorService — `scheduler_service/health_check_scheduler.py`

**Class:** `HealthMonitorService`

**Lifecycle:**
- Launched by `scheduler_main.py` within the `pattern-detector` container (no separate `scheduler-service` container)
- `APScheduler` with `IntervalTrigger` fires every `POLL_INTERVAL_SECONDS` (default 60s)
- Polls all configured modules concurrently

**Configuration constants:**

| Constant | Value | Purpose |
|----------|-------|---------|
| `POLL_INTERVAL_SECONDS` | 60 | Polling cadence |
| `HEALTH_CACHE_TTL_SECONDS` | 120 | Redis TTL per key (survives one missed poll) |
| `HTTP_TIMEOUT_SECONDS` | 10 | Per-module HTTP timeout |
| `CONSECUTIVE_FAILURES_FOR_UNREACHABLE` | 3 | Failures before `unreachable` status |

---

### 3.2 HealthChecker

- Tries `ready_endpoint` (`/health/ready`) first
- Falls back to `health_endpoint` (`/health`) **only** if the first request fails with a connection error or timeout — if any HTTP response is received (even non-200), the result is returned immediately without fallback
- Parses JSON response to extract sub-service health, critical flags, and non-critical failures
- Returns `(ApiHealth, check_success: bool)`

**Endpoint Fallback Logic:**
```
Request /health/ready
        │
        ▼
┌───────────────────┐
│ Connection error  │─── YES ──► Request /health (fallback)
│ or timeout?       │
└────────┬──────────┘
         │ NO
         ▼
    HTTP Response?
         │
         ▼
      RETURN
```

---

### 3.3 HealthStatusCalculator

**Status determination logic (scheduler-assigned — written to Redis):**

| Condition | Status |
|-----------|--------|
| HTTP 200 + `critical_all_healthy=true` + no non-critical failures | `healthy` |
| HTTP 200 + non-critical failures only | `degraded` |
| HTTP failure + consecutive failures < 3 | `degraded` |
| HTTP 200 + `critical_all_healthy=false` | `unreachable` |
| Consecutive HTTP failures >= 3 | `unreachable` |

> **Important:** The scheduler **never** sets `unknown` status. `unknown` is returned by the **API layer** (`health_service.py`) when no Redis data exists for a module. This happens when: the module is not configured, the Redis TTL has expired (120s), the service has not yet completed its first poll cycle, or Redis was flushed.

On recovery: consecutive failures counter resets to 0.

**Consecutive Failure Tracking:**

| Poll # | HTTP Result | Previous Failures | New Failures | Status |
|--------|-------------|-------------------|--------------|--------|
| 1 | FAIL | 0 | 1 | DEGRADED |
| 2 | FAIL | 1 | 2 | DEGRADED |
| 3 | FAIL | 2 | 3 | UNREACHABLE |
| 4 | FAIL | 3 | 4 | UNREACHABLE |
| 5 | SUCCESS | 4 | 0 | HEALTHY (reset) |

---

### 3.4 HealthCache — Redis

**Key format:** `ct:health:{module_name}`  
**TTL:** 120 seconds  
**TTL > poll interval** ensures data survives one missed poll cycle.

**Stored model (`ModuleHealthData`):**
- `module`, `status`, `checked_at`, `latency_ms`, `consecutive_failures`
- `last_success_at`, `api_health` (raw endpoint response)

---

### 3.5 Health API Endpoints — `api_endpoints/health/health.py`

| Endpoint | Description |
|----------|-------------|
| `GET /v1/telemetry/modules/health` | Returns health snapshot for all 6 modules |
| `GET /v1/telemetry/modules/{module_name}/health` | Returns health snapshot for one module |

Data is served from Redis cache. The API layer returns `status=unknown` (never written by the scheduler) when:
1. Module name is not in `get_module_configs()` (never polled)
2. Redis TTL (120s) expired — no poll in 120+ seconds
3. First startup — before the first poll cycle completes
4. Redis was flushed — all keys deleted

---

### 3.6 Module Configuration

| Module | Base URL Setting | Health Endpoint | Ready Endpoint |
|--------|-----------------|-----------------|----------------|
| hub | `HUB_API_URL` | `/health` | `/health/ready` |
| tools | `TOOLS_API_URL` | `/health` | `/health/ready` |
| connectors | `CONNECTORS_API_URL` | `/health` | `/health/ready` |
| memory | `MEMORY_API_URL` | `/health` | `/health/ready` |
| marketplace | `MARKETPLACE_API_URL` | `/health` | `/health/ready` |
| canvas | `CANVAS_API_URL` | `/health` | `/health/ready` |

> **Note:** Tools and Connectors use the same endpoint for both `health_endpoint` and `ready_endpoint` as they may not have separate ready endpoints.

---

### 3.7 Response Parsing Behavior

| API Response | Scheduler Behavior |
|--------------|-------------------|
| Has `sub_services` | Parses each sub-service; calculates `critical_all_healthy` and `non_critical_failures` |
| Has `critical_all_healthy` in response | Uses API-provided value (overrides calculated) |
| Has `non_critical_failures` in response | Uses API-provided value (overrides calculated) |
| No `sub_services` key | `critical_all_healthy = True`, `non_critical_failures = []` |
| Empty JSON `{}` | `critical_all_healthy = True` → **HEALTHY** |
| Non-JSON response + HTTP 200 | `critical_all_healthy = True` → **HEALTHY** |
| Non-JSON response + HTTP != 200 | `critical_all_healthy = False` → leads to **DEGRADED/UNREACHABLE** |

---

## 4. Anomaly Detection Engine

### 3.1 Event-Level Detector — `anomaly/event_level_detector.py`

**Class:** `EventLevelDetector`

**Lifecycle:**
- Initialised once at startup via `get_engine()` singleton
- `initialize()`: loads YAML rules from `anomaly/rules/`, builds `event_type_index`
- `get_anomalies(event)`: O(k) lookup where k = rules matching event_type

**Rule schema (YAML):**
```yaml
id: RULE_001
name: Budget Exceeded
event_types: ["hub.budget.exceeded"]
severity: high
condition:
  field: status
  operator: eq
  value: failure
message: "Budget limit exceeded for run {run_id}"
```

**Index structure:** `dict[event_type → list[Rule]]`  
Detected anomalies returned as `list[dict]` for batch insert by committer.

---

### 3.2 Pattern-Level Detector — `anomaly/pattern_level_detector.py`

**Class:** `PatternLevelDetector`  
**Trigger:** Scheduled polling (via `PatternDetectorService`)

**Rule types:**
| Type | SQL pattern | Example |
|------|-------------|---------|
| `rate_spike` | COUNT(*) in window > threshold | Failure rate > 10% in 5 min |
| `latency_regression` | P99 latency > threshold | P99 > 3000ms in 15 min |
| `error_rate` | failures / total > threshold | Error rate > 5% in 1 hour |
| `absence` | COUNT(*) == 0 in window | No hub.run events in 10 min |
| `sequential_failures` | N consecutive failures | 5 consecutive connector failures |

Rules loaded from `anomaly/config/*.yaml` per domain.

---

## 4. Evidence Export Subsystem

### 4.1 Export Request Flow — `services/evidence/export_service.py`

**`create_export(request, requester)`:**
1. Validate time window:
   - timezone consistency (both aware or both naive)
   - `end > start`
   - `window_days <= settings.EVIDENCE_EXPORT_RETENTION_DAYS` (default 90)
2. Extract `tenant_id`, `region`, `user_id`, `role` from requester dict
3. Validate `requested_format` against `SUPPORTED_FORMATS = {"json", "csv", "pdf"}`
4. INSERT `evidence_exports` row (status=`pending`, `progress_percent=0`)
5. `export_worker.enqueue(payload)` — non-blocking Kafka produce with delivery callback
6. `notification_service.publish_export_status(...)` — produces to `controltower.evidence.export.status`
7. Return `EvidenceExportStatusResponse` (202)

**`get_export_status(export_id, tenant_id)`:**
1. DB lookup by `export_id` + `tenant_id`
2. `_detect_available_formats()` — for `completed` exports, HEAD-checks all 3 format keys in S3 and merges with DB `available_formats`

**`get_download_url(export_id, tenant_id, format)`:**
1. DB lookup
2. Validate format against `SUPPORTED_FORMATS`
3. Check format in row's `available_formats`
4. `_storage_location_for_format()` — resolves bucket/key by deriving from `storage_path` or constructing from tenant+export_id
5. `s3_client.object_exists(bucket, key)` — guard before presigned URL generation
6. `s3_client.generate_presigned_url(bucket, key, expiration=3600)`

---

### 4.2 Export Worker — `services/evidence/export_worker.py`

**Class:** `EvidenceExportWorker`  
**Consumer group:** `settings.EVIDENCE_EXPORT_CONSUMER_GROUP`  
**Topic:** `settings.EVIDENCE_EXPORT_TOPIC` (`controltower.evidence.export.requests`)  
**Workers:** up to 2 concurrent async tasks

**Per-message processing:**
```
Deserialize payload
    │
    ├── Load export row (get_export_by_id) — worker-internal validation
    ├── Verify tenant_id matches payload
    ├── Verify status == "pending" (skip if re-delivered)
    │
    ├── Set RLS session context (worker uses AsyncSessionLocal directly, not get_db()):
    │       SELECT set_config('app.current_tenant_id', :tenant_id, false),
    │              set_config('app.current_region',    :region,    false)
    │   -- Required because get_db() is not called in the worker path; without this,
    │   -- the app_user role's RLS policies would block all normalized_events queries.
    │
    ├── UPDATE status=processing, progress=10%, step=querying_normalized_events
    │
    ├── Page through normalized_events (limit=1000, offset increments)
    │       └── UPDATE progress 10–90% per page
    │
    ├── Build export_doc = {export_id, tenant_id, generated_at (UTC), events[]}
    ├── json.dumps → json_content, SHA-256 checksum
    │
    ├── Ensure S3 bucket exists
    │
    ├── UPDATE status=processing, progress=90%, step=uploading_to_storage
    │
    ├── Multipart upload JSON → s3://{tenant_bucket}/exports/{export_id}.json
    ├── [if csv requested] json_to_csv() → upload .csv
    ├── [if pdf requested] json_to_pdf() → upload .pdf
    │       └── Per-format errors are non-fatal; format skipped from available_formats
    │
    └── UPDATE status=completed, available_formats=[...], checksum, size_bytes
            └── Publish completion notification
```

**Failure handling:**  
`except Exception` at outer level → UPDATE status=failed, error_message set, wrapped in try-except so worker loop survives DB errors.

---

### 4.3 Export Event Bridge — `services/evidence/export_event_bridge.py`

**Purpose:** Kafka → Redis fan-out for multi-instance SSE safety  
**Consumer group:** `settings.EVIDENCE_EXPORT_STREAM_CONSUMER_GROUP` (separate from worker)

**Per-message:**
1. Parse JSON notification
2. `redis.publish("export.status.{export_id}", raw_json)`
3. `redis.lpush("export.history.{export_id}", raw_json)` — ring buffer
4. `redis.ltrim("export.history.{export_id}", 0, 49)` — max 50 entries
5. `redis.expire("export.history.{export_id}", 7200)` — 2h TTL

---

### 4.4 SSE Stream — `api_endpoints/evidence/evidence.py`

**Endpoint:** `GET /v1/evidence/exports/{export_id}/stream`

**Security check before opening stream:** verifies export exists AND belongs to `current_user.tenant_id`.

**Generator logic:**
1. Subscribe to Redis channel BEFORE reading history (avoid race)
2. Replay history (lrange, newest-first → reversed → oldest-first)
   - Tenant-check each event
   - Dedup by `event_id` into `seen` set
   - Early return if terminal state in history
3. Live loop: `pubsub.get_message(timeout=1.0)`
   - Tenant-check, dedup
   - Yield `data: {raw}\n\n`
   - Keepalive comment every 20s
   - Return on `status in (completed, failed)`
4. `finally`: unsubscribe + `redis.close()`

---

### 4.5 Format Converters — `services/evidence/export_format_converter.py`

**`json_to_csv(json_str, export_type) → str`:**
- Parses JSON → extracts `events` array (or uses root if list)
- `_flatten_dict()` — recursive key flattening with `.` separator; lists → JSON string
- `csv.DictWriter` — all unique flattened keys as columns

**`json_to_pdf(json_str, export_type, export_id) → bytes`:**
- ReportLab `SimpleDocTemplate` (letter size, in-memory BytesIO)
- Metadata table: export_type, generated_at, record_count, checksum (truncated to 16 chars)
- Events table: up to 100 rows, columns = ID / Type / Time / Status / Category
- Lazy import via `_ensure_reportlab()` to handle missing package gracefully

---

## 5. API Layer

### 5.1 Auth — `services/auth_service.py`

**`get_current_user(credentials)` dependency:**
- If `_is_dev_mode()` → return `_DEV_USER` (all roles, tenant=`tenant-dev`)
- Else → `validate_keycloak_token(token)` → `_token_data_to_user_dict()`

The returned user dict includes `tenant_id` and `region` extracted from the JWT claims. These values flow through `get_tenant_db()` → `get_db(tenant_id, region)`, which sets both RLS session variables:
```python
await session.execute(
    text("SELECT set_config('app.current_tenant_id', :tenant_id, false), "
         "set_config('app.current_region', :region, false)"),
    {"tenant_id": tenant_id, "region": region or ""},
)
```
An empty `region` (token has no region claim) triggers the COALESCE fallback in the RLS policy — the query sees all regions for that tenant.

**`_is_dev_mode()`:** requires ALL three:
1. `settings.AUTH_DEV_MODE == True`
2. `settings.APP_ENV in {dev, local, test}`
3. `settings.JWT_SECRET_KEY` is empty

**Error responses:**  
- Missing config → 503 (not 500)  
- Invalid token → 401  
- Insufficient permission → 403

---

### 5.2 RBAC — `security/rbac/rbac_service.py`

**Role hierarchy:**
```
control_tower_security_admin
    └── control_tower_admin
            └── control_tower_operator
                    └── control_tower_viewer
```

**Permissions by role:**
| Role | Permissions |
|------|-------------|
| viewer | `control_tower:viewer` |
| operator | viewer + `control_tower:operator` |
| admin | operator + `control_tower:admin` |
| security_admin | admin + `control_tower:security_admin` |

---

### 5.2.1 OPA Decision Enforcement — `require_decision()`

Telemetry and Evidence endpoints use OPA policy decisions (via Security Spine) instead of local RBAC. The `require_decision(api_uri, api_verb)` FastAPI dependency:

1. Extracts the JWT bearer token from the `Authorization` header.
2. For `POST`/`PUT`/`PATCH` requests, reads and parses the request body as JSON context.
3. Calls `SecuritySpineClient.evaluate_policy(token, api_uri, verb, context)` → `POST /v1/policies/decide` at `SECURITY_SPINE_URL`.
4. Returns HTTP **403** if `decision != "allow"`; fails closed on any timeout or error.

**Dev-mode bypass:** When `AUTH_DEV_MODE=true`, returns `{"decision": "allow", "dev_mode": True}` without calling Security Spine.

**OPA-protected endpoints — Telemetry (8 endpoints):**

| Full Path | Method | OPA Policy URI |
|-----------|--------|----------------|
| `/v1/telemetry/events:ingest` | POST | `/v1/telemetry/events:ingest` |
| `/v1/telemetry:query` | POST | `/v1/telemetry:query` |
| `/v1/telemetry/summary` | GET | `/v1/telemetry/summary` |
| `/v1/telemetry/tools/{tool_id}/health` | GET | `/v1/telemetry/tools/*` |
| `/v1/telemetry/connectors/{connector_id}/health` | GET | `/v1/telemetry/connectors/*` |
| `/v1/telemetry/memory/health` | GET | `/v1/telemetry/memory/health` |
| `/v1/telemetry/runs/{run_id}/timeline` | GET | `/v1/telemetry/runs/*` |
| `/v1/telemetry/traces/{trace_id}/timeline` | GET | `/v1/telemetry/traces/*` |

**OPA-protected endpoints — Evidence (7 endpoints):**

| Full Path | Method | OPA Policy URI |
|-----------|--------|----------------|
| `/v1/evidence:export` | POST | `/v1/evidence:export` |
| `/v1/evidence/exports/{export_id}` | GET | `/v1/evidence/exports/*` |
| `/v1/evidence/exports` | GET | `/v1/evidence/exports` |
| `/v1/evidence/exports/{export_id}/stream` | GET | `/v1/evidence/exports/*` |
| `/v1/evidence/exports/{export_id}/download` | GET | `/v1/evidence/exports/*` |
| `/v1/evidence/verify` | POST | `/v1/evidence/verify` |
| `/v1/evidence/templates` | GET | `/v1/evidence/templates` |

**Public endpoints (no auth):** `GET /v1/telemetry/modules/health`, `GET /v1/telemetry/module/{module_name}/health`

**Source files:** `security/rbac/rbac_service.py` (`require_decision`), `integration/security_spine/security_spine_client.py` (`SecuritySpineClient`)

---

### 5.3 Admin API — `api_endpoints/admin/admin.py`

| Endpoint | Method | Permission | Description |
|----------|--------|------------|-------------|
| `/tenants/{tenant_id}/posture` | GET | viewer | Tenant posture snapshot |
| `/tenants/{tenant_id}/posture/history` | GET | viewer | Posture change history |
| `/tenants/{tenant_id}/connectors/{id}/disable` | POST | operator | Disable connector |
| `/tenants/{tenant_id}/connectors/{id}/enable` | POST | operator | Enable connector |
| `/tenants/{tenant_id}/tools/{id}/disable` | POST | operator | Disable tool |
| `/tenants/{tenant_id}/assets/{id}/disable` | POST | operator | Disable asset version |
| `/tenants/{tenant_id}/workflows/pause` | POST | operator | Pause scheduled workflows |
| `/tenants/{tenant_id}/emergency-kill-switch` | POST | admin | Emergency kill switch |
| `/tenants/{tenant_id}/budgets` | GET/PUT | operator | Budget management |
| `/actions/{id}/approve` | POST | admin | Approve pending action |
| `/actions/{id}/deny` | POST | admin | Deny pending action |
| `/actions` | GET | viewer | List all admin actions |

---

### 5.4 Telemetry API — `api_endpoints/telemetry/telemetry.py`

| Endpoint | Method | Auth Mechanism | OPA Policy URI | Description |
|----------|--------|----------------|----------------|-------------|
| `/v1/telemetry/events:ingest` | POST | `require_decision()` | `/v1/telemetry/events:ingest` | Internal test ingestion endpoint |
| `/v1/telemetry:query` | POST | `require_decision()` | `/v1/telemetry:query` | Filtered event query |
| `/v1/telemetry/summary` | GET | `require_decision()` | `/v1/telemetry/summary` | Telemetry summary |
| `/v1/telemetry/tools/{tool_id}/health` | GET | `require_decision()` | `/v1/telemetry/tools/*` | Tool health metrics |
| `/v1/telemetry/connectors/{connector_id}/health` | GET | `require_decision()` | `/v1/telemetry/connectors/*` | Connector health metrics |
| `/v1/telemetry/memory/health` | GET | `require_decision()` | `/v1/telemetry/memory/health` | Memory health metrics |
| `/v1/telemetry/runs/{run_id}/timeline` | GET | `require_decision()` | `/v1/telemetry/runs/*` | Run event timeline |
| `/v1/telemetry/traces/{trace_id}/timeline` | GET | `require_decision()` | `/v1/telemetry/traces/*` | Cross-product trace timeline |
| `/v1/telemetry/modules/health` | GET | None (public) | — | Live health snapshot for all modules |
| `/v1/telemetry/module/{module_name}/health` | GET | None (public) | — | Live health snapshot for one module |
| `/v1/telemetry/fetch_event_info` | POST | `require_decision()` | `/v1/telemetry/fetch_event_info` | Natural-language → SQL → paginated `normalized_events` query (streaming or JSON) |

---

### 5.5 LLM SQL Service — `services/llm_sql_service.py`

**Purpose:** Converts a free-text natural-language prompt to a safe SQL `SELECT` statement using a hosted LLM proxy, returning either `sql: <SELECT …>` or `error: <message>`. Includes a 4-tier caching pipeline to minimise LLM token spend.

---

#### 5.5.1 Entry Point — `call_litellm_sql_generator(prompt, tenant_id)`

**4-tier lookup pipeline (short-circuits on first hit):**

| Tier | Mechanism | Token cost | Key / TTL |
|------|-----------|-----------|----------|
| 1 — Fast path | `_build_fast_path_sql()` — deterministic SQL for well-known intent patterns | 0 | n/a |
| 2 — In-memory cache | `_request_cache` dict, keyed by `sha256(prompt:tenant_id)` | 0 | process lifetime |
| 3 — Redis cache | `ct:llm_sql:{sha256}` | 0 | `LLM_SQL_CACHE_TTL_SECONDS` (default 300s) |
| 4 — LiteLLM API | `POST {LITELLM_API_BASE}/v1/chat/completions` using Claude model | prompt + completion tokens | stores result in tiers 2 & 3 |

**Returns:** raw LLM content string (prefixed `sql:` or `error:`).

**Usage tracking** — `get_last_llm_usage()` returns `{prompt_tokens, completion_tokens, source}` where `source` ∈ `{fast_path, in_memory_cache, redis_cache, litellm}`.

---

#### 5.5.2 Fast Path — `_build_fast_path_sql(prompt, tenant_id)`

Statically matches a small set of common intent patterns (exact phrase or regex) and returns a deterministic SQL string, bypassing the LLM entirely.

`_KNOWN_CATEGORIES = {"hub", "tools", "connectors", "memory", "canvas", "marketplace"}`

---

#### 5.5.3 System Prompt — `build_system_prompt(caller_tenant_id)`

Constructed once per request; includes:
- `normalized_events` schema (all column names and types)
- Tenant isolation instruction: always include `WHERE tenant_id = '<caller_tenant_id>'`
- **CRITICAL OUTPUT FORMAT** block:
  - Respond with exactly one line: `sql: <single SELECT statement>` or `error: <reason>`
  - No markdown, no code fences, no notes, no explanations after the SQL
  - Strip all `LIMIT`/`OFFSET` from generated SQL (the API layer controls pagination)

---

#### 5.5.4 Output Normalisation — `_normalize_llm_output(content)` and `_extract_sql_from_response(content)`

**`_extract_sql_from_response(content)`** — strips non-SQL content from LLM output:
1. If content contains a ` ```sql … ``` ` code block → extract SQL inside block.
2. If content contains a bare ` ``` ` fence → extract content before the fence.
3. Strips trailing `Note:`, `Explanation:`, `Please note` paragraphs.
4. Returns `(sql_string, note_or_None)` — `note_or_None` is logged but not returned to the caller.

**`_normalize_llm_output(content)`** — calls `_extract_sql_from_response()` internally; returns:
- `"sql: <pure SELECT>"` when a SELECT statement is extracted
- `"error: <message>"` when LLM returned an error or non-SELECT content

---

#### 5.5.5 UUID Validation — `_validate_uuid()` and `_validate_prompt_uuids()` (in `telemetry.py`)

`_validate_uuid(value, field_name)` — validates a string is a well-formed UUID; returns `(is_valid: bool, error_message: str | None)`.

`_validate_prompt_uuids(prompt)` — scans the prompt for `step <id>`, `run <id>`, `trace <id>` patterns using regex; calls `_validate_uuid()` on each; returns a user-friendly error string or `None`.

Pre-validation occurs **before** the LLM call, returning immediately with `{"error": "Invalid UUID format for step_id: 'step-001'. Expected a valid UUID (e.g., 550e8400-e29b-41d4-a716-446655440000)."}`.

---

#### 5.5.6 `fetch_event_info` Endpoint Handler — `generate_sql_and_query_events()`

**Request model:** `SQLPromptRequest`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `prompt` | `str` | required | Natural-language question |
| `stream` | `bool` | `False` | NDJSON stream or JSON response |
| `limit` | `int` | `100` | Max rows per page |
| `offset` | `int` | `0` | Starting row |

**Processing pipeline:**
```
1. Empty prompt guard              →  return {"error": "Prompt cannot be empty"}
2. _validate_prompt_uuids(prompt)  →  return {"error": "…"} on invalid UUID format
3. call_litellm_sql_generator()    →  raw_response
4. raw_response starts "error:"   →  return {"error": <message without prefix>}
5. raw_response starts "sql:"     →  _extract_sql_from_response() → pure SQL string
6. SQL does not start SELECT       →  return {"error": "Only SELECT queries are permitted"}
7a. stream=True   →  StreamingResponse (NDJSON, application/x-ndjson)
7b. stream=False  →  JSONResponse
```

**Streaming NDJSON chunk types:**
```jsonc
{"type": "meta",  "sql": "…", "pagination": {…}, "diagnostics": {…}}
{"type": "row",   …}   // one line per result row, serialized
{"type": "done",  "streamed_count": N, "diagnostics": {…}, "next_offset": …}
```
Pagination loop: `page_size = min(200, limit)`; fetches pages until `has_more == False`.

**Non-streaming JSON response:**
```json
{
  "sql": "SELECT …",
  "results": [{…}, …],
  "pagination": {"total_count": N, "limit": 100, "offset": 0, "has_more": false},
  "diagnostics": {"source": "litellm", "prompt_tokens": 412, "completion_tokens": 38}
}
```

**Row serialisation — `serialize_row_for_json(row)`:**
- `datetime` → ISO 8601 string with `Z` suffix (UTC normalised from `+00:00`)
- `UUID` → string
- Recurse into nested `dict` and `list` values

---

#### 5.5.7 Database Execution — `NormalizedEventsDB.execute_llm_sql_query()`

**Location:** `db_operations/normalized_events_db.py`

**Safety transformations applied before execution:**
1. Strip trailing semicolons from the LLM SQL.
2. Remove any `LIMIT …` or `OFFSET …` clause injected by the LLM (regex strip).
3. Wrap in `SELECT COUNT(*) FROM (<cleaned_sql>) AS _ct` → `total_count`.
4. Append `LIMIT :limit OFFSET :offset` controlled by API parameters.
5. Execute under the current session's RLS context (`app.current_tenant_id` already set by `get_db()`).

**Returns:** `{"results": [dict, …], "pagination": {"total_count": int, "limit": int, "offset": int, "has_more": bool}}`

---

#### 5.5.8 Environment Variables

| Variable | Default | Purpose |
|----------|---------|--------|
| `LITELLM_API_BASE` | `http://localhost:4000` | LiteLLM proxy base URL |
| `LITELLM_MODEL` | `us.anthropic.claude-sonnet-4-5-20250929-v1:0` | Model identifier |
| `LITELLM_API_KEY` | — | API key forwarded to proxy |
| `LLM_SQL_CACHE_TTL_SECONDS` | `300` | Redis TTL for cached SQL strings |

---

### 5.6 Evidence API — `api_endpoints/evidence/evidence.py`

All endpoints enforce OPA policy decisions via `require_decision()`. Tenant ownership is additionally verified at the service layer before any DB or S3 operation.

| Endpoint | Method | Auth Mechanism | OPA Policy URI | Description |
|----------|--------|----------------|----------------|-------------|
| `/v1/evidence:export` | POST | `require_decision()` | `/v1/evidence:export` | Create export request; returns 202 + `export_id` |
| `/v1/evidence/exports/{export_id}` | GET | `require_decision()` | `/v1/evidence/exports/*` | Get export status and `available_formats` |
| `/v1/evidence/exports` | GET | `require_decision()` | `/v1/evidence/exports` | List exports with status/type/time filters |
| `/v1/evidence/exports/{export_id}/stream` | GET | `require_decision()` | `/v1/evidence/exports/*` | SSE live status stream (Redis Pub/Sub fan-out) |
| `/v1/evidence/exports/{export_id}/download` | GET | `require_decision()` | `/v1/evidence/exports/*` | Typed `ExportFormat` enum; returns presigned S3 URL |
| `/v1/evidence/verify` | POST | `require_decision()` | `/v1/evidence/verify` | Evidence integrity verification (SHA-256 checksum) |
| `/v1/evidence/templates` | GET | `require_decision()` | `/v1/evidence/templates` | List available export templates |

---

## 6. Database Schema (key tables)

`normalized_events` and `anomalies` are separate tables in the same TimescaleDB/PostgreSQL instance.

### 6.1 `normalized_events` (TimescaleDB hypertable)
```sql
PRIMARY KEY (event_time, event_id)
PARTITION BY RANGE (event_time)     -- 1-day chunks
SPACE PARTITION BY tenant_id         -- 4 partitions

Indexes: event_time, tenant_id, event_type, trace_id, run_id, tool_id, connector_id, action_id

-- Row-Level Security (enforced via app_user non-superuser role):
ALTER TABLE normalized_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE normalized_events FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_region_isolation_policy ON normalized_events
    USING (
        tenant_id = current_setting('app.current_tenant_id', true)
        AND (
            COALESCE(current_setting('app.current_region', true), '') = ''
            OR region = current_setting('app.current_region', true)
        )
    );
-- Session variables set at query start via get_db():
--   set_config('app.current_tenant_id', tenant_id, false)
--   set_config('app.current_region',    region,    false)  -- '' = all regions
```

### 6.2 `anomalies`
```sql
anomaly_id UUID PK
tenant_id  VARCHAR(64)
rule_id    VARCHAR(64)
severity   VARCHAR(16)   -- critical|high|medium|low|info
event_id   UUID          -- triggering event (nullable for pattern anomalies)
detected_at TIMESTAMP WITH TZ
resolved_at TIMESTAMP WITH TZ
status     VARCHAR(16)   -- open|acknowledged|resolved
details    JSONB
```

### 6.3 `evidence_exports`
```sql
export_id         UUID PK
tenant_id         VARCHAR(64)
region            VARCHAR(32)   -- region from JWT claim at export request time; scopes RLS filtering
export_type       VARCHAR(64)   -- AUDIT_TIMELINE|RESIDENCY_REPORT|ACCESS_CHANGES|INSTALL_ACTIVE
status            VARCHAR(16)   -- pending|processing|completed|failed
progress_percent  INTEGER
current_step      VARCHAR(64)
available_formats TEXT[]        -- ['json','csv','pdf']
storage_path      VARCHAR(256)  -- s3://bucket/key (JSON canonical)
checksum_sha256   VARCHAR(64)
size_bytes        BIGINT
completed_at      TIMESTAMP WITH TZ (timezone-aware)
error_message     TEXT

-- Row-Level Security (enforced via app_user non-superuser role):
ALTER TABLE evidence_exports ENABLE ROW LEVEL SECURITY;
ALTER TABLE evidence_exports FORCE ROW LEVEL SECURITY;
CREATE POLICY evidence_exports_tenant_region_isolation ON evidence_exports
    USING (
        tenant_id = current_setting('app.current_tenant_id', true)
        AND (
            COALESCE(current_setting('app.current_region', true), '') = ''
            OR region = current_setting('app.current_region', true)
        )
    );
```

### 6.4 `admin_actions`
```sql
action_id    UUID PK
tenant_id    VARCHAR(64)
action_type  VARCHAR(64)
status       VARCHAR(16)   -- pending|approved|denied|executing|completed|failed
requester_id VARCHAR(128)
approver_id  VARCHAR(128)
request_data JSONB
result_data  JSONB
created_at   TIMESTAMP WITH TZ
```

---

## 7. Kafka Topics Summary

| Topic | Producer | Consumer | Consumer Group |
|-------|----------|----------|----------------|
| `hub` | Hub module | `hub-consumer` | `ct-hub-group` |
| `canvas` | Canvas module | `canvas-consumer` | `ct-canvas-group` |
| `tools` | Tools module | `tools-consumer` | `ct-tools-group` |
| `connectors` | Connectors module | `connectors-consumer` | `ct-connectors-group` |
| `memory` | Memory module | `memory-consumer` | `ct-memory-group` |
| `marketplace` | Marketplace module | `marketplace-consumer` | `ct-marketplace-group` |
| `controltower.evidence.export.requests` | ExportService | EvidenceExportWorker | `control-tower-evidence-exporter-v1` |
| `controltower.evidence.export.status` | ExportWorker + NotificationService | ExportEventBridge | `control-tower-sse-bridge-v1` |

---

## 7.1 Compose Infrastructure Notes (Dev)

1. Kafka runs in KRaft mode (`KAFKA_PROCESS_ROLES=broker,controller`) with `CLUSTER_ID` and `KAFKA_CONTROLLER_QUORUM_VOTERS` configured.
2. Redis is exposed on host port `6380` and remains reachable as `redis:6379` from compose services.
3. Grafana is included as a first-class observability service and depends on Prometheus.
4. Topic-per-consumer deployment improves domain isolation and enables per-domain horizontal scaling.

---

## 8. Redis Key Namespace

| Key pattern | Type | Purpose | TTL |
|-------------|------|---------|-----|
| `export.status.{export_id}` | Channel (Pub/Sub) | Live SSE fan-out | — |
| `export.history.{export_id}` | List (ring buffer) | SSE reconnect replay | 2h |
| `ct:health:{module}` | String (JSON) | Module health snapshot from scheduler | 120s |
| `ct:llm_sql:{sha256}` | String | LLM-generated SQL keyed by SHA-256 of `prompt:tenant_id` | 300s (`LLM_SQL_CACHE_TTL_SECONDS`) |

---

## 9. MinIO/S3 Bucket Layout

| Bucket | Content | Key Pattern |
|--------|---------|-------------|
| `control-tower-raw-events` | Raw event JSON | `{tenant_id}/{region}/{date}/{event_id}.json` |
| `control-tower-evidence-{tenant}` | Evidence bundles | `exports/{export_id}.json`, `.csv`, `.pdf` |

---

## 10. Metrics Exposed to Prometheus

All metrics are registered under the `reinvention_ai` namespace.  
**Source:** `core/metrics.py` → `MetricsCollector._init_default_metrics()` and `_init_tools_metrics()`

---

### 10.1 Platform / Generic Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `reinvention_ai_requests_total` | Counter | product, operation, status | Total HTTP requests |
| `reinvention_ai_request_duration_seconds` | Histogram | product, operation | HTTP request duration |
| `reinvention_ai_active_connections` | Gauge | product | Active connections per product |
| `reinvention_ai_tokens_total` | Counter | product, model, type | LLM tokens (type = input\|output) |
| `reinvention_ai_errors_total` | Counter | product, error_type | Application errors |
| `reinvention_ai_events_processed_total` | Counter | type, status | Events processed by type and status |
| `reinvention_ai_module_events_total` | Counter | module, event_type, status, severity, region | All ingested events by module |
| `reinvention_ai_module_errors_total` | Counter | module, event_type, error_code | Error events by module |
| `reinvention_ai_module_latency_ms` | Histogram | module, event_type | Latency from ingested events (ms) |
| `reinvention_ai_platform_event_region_total` | Counter | region | Event volume per region |
| `reinvention_ai_platform_correlation_keys_total` | Counter | coverage | Correlation key coverage (both\|trace_only\|run_only\|none) |
| `reinvention_ai_platform_token_count_total` | Counter | module | Token count from ingested events |
| `reinvention_ai_platform_byte_count_total` | Counter | module | Byte count from ingested events |

---

### 10.2 Hub KPI Metrics

Triggered by event types: `hub.run.*`, `hub.step.*`, `hub.policy.denied`, `hub.budget.exceeded`

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_hub_runs_total` | Counter | status | `hub.run.completed`, `hub.run.failed`, `hub.run.cancelled`, `hub.run.timed_out` |
| `reinvention_ai_hub_steps_total` | Counter | status | `hub.step.completed`, `hub.step.failed`, `hub.step.cancelled`, `hub.step.skipped`, `hub.step.retried` |
| `reinvention_ai_hub_run_latency_ms` | Histogram | — | `hub.run.completed` (uses `latency_ms` field) |
| `reinvention_ai_hub_step_latency_ms` | Histogram | — | `hub.step.completed` (uses `latency_ms` field) |
| `reinvention_ai_hub_policy_denials_total` | Counter | — | `hub.policy.denied` |
| `reinvention_ai_hub_budget_exceeded_total` | Counter | — | `hub.budget.exceeded` |
| `reinvention_ai_hub_active_runs` | Gauge | — | Incremented on `hub.run.created`; decremented on terminal run events |

---

### 10.3 Connectors KPI Metrics

Triggered by event types: `connectors.call.*`, `connectors.residency.denied`, `connectors.response.filtered`, `connectors.rate_limited`

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_connectors_calls_total` | Counter | status | `connectors.call.*` |
| `reinvention_ai_connectors_latency_ms` | Histogram | — | `connectors.call.completed` (uses `latency_ms` field) |
| `reinvention_ai_connectors_residency_denied_total` | Counter | — | `connectors.residency.denied` |
| `reinvention_ai_connectors_response_filtered_total` | Counter | — | `connectors.response.filtered` |
| `reinvention_ai_connectors_rate_limited_total` | Counter | — | `connectors.rate_limited` |

---

### 10.4 Memory KPI Metrics

Triggered by event types: `memory.search.*`, `memory.cache.*`, `memory.model_version.changed`, `memory.index_version.changed`, `memory.access.denied`

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_memory_search_total` | Counter | status | `memory.search.executed`, `memory.search.failed`, `memory.search.truncated` |
| `reinvention_ai_memory_search_latency_ms` | Histogram | — | `memory.search.executed` (uses `latency_ms` field) |
| `reinvention_ai_memory_cache_total` | Counter | result (hit\|miss) | `memory.cache.hit`, `memory.cache.miss` |
| `reinvention_ai_memory_model_switch_total` | Counter | — | `memory.model_version.changed` |
| `reinvention_ai_memory_index_switch_total` | Counter | — | `memory.index_version.changed` |
| `reinvention_ai_memory_access_denied_total` | Counter | — | `memory.access.denied` |

---

### 10.5 Canvas KPI Metrics

Triggered by event types: `canvas.document.*`, `canvas.export.*`, `canvas.collaboration.*`, `canvas.hitl.*`

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_canvas_document_created_total` | Counter | — | `canvas.document.created` |
| `reinvention_ai_canvas_document_updated_total` | Counter | — | `canvas.document.updated` |
| `reinvention_ai_canvas_export_requested_total` | Counter | — | `canvas.export.requested` |
| `reinvention_ai_canvas_hitl_requested_total` | Counter | — | `canvas.hitl.approval.requested` |
| `reinvention_ai_canvas_hitl_completed_total` | Counter | — | `canvas.hitl.approval.completed` |
| `reinvention_ai_canvas_collaboration_sessions_active` | Gauge | — | Incremented on `canvas.collaboration.started`; decremented on `canvas.collaboration.ended` |
| `reinvention_ai_canvas_hitl_pending_active` | Gauge | — | Incremented on `canvas.hitl.approval.requested`; decremented on `canvas.hitl.approval.completed` |

---

### 10.6 Marketplace KPI Metrics

Triggered by event types: `marketplace.agent.*`, `marketplace.asset.*`

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_marketplace_asset_installed_total` | Counter | — | `marketplace.agent.installed`, `marketplace.asset.installed` |
| `reinvention_ai_marketplace_asset_rollback_total` | Counter | — | `marketplace.agent.rollback`, `marketplace.asset.rollback` |
| `reinvention_ai_marketplace_asset_approved_total` | Counter | — | `marketplace.agent.approved`, `marketplace.asset.approved` |
| `reinvention_ai_marketplace_asset_deprecated_total` | Counter | — | `marketplace.asset.deprecated` |

---

### 10.7 Control Tower & Anomaly KPI Metrics

Triggered by event types: `controltower.admin.action.*`, `controltower.evidence.*`, `controltower.anomaly.detected`

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_controltower_admin_actions_total` | Counter | status | `controltower.admin.action.*` |
| `reinvention_ai_controltower_evidence_exports_total` | Counter | status (completed\|failed) | `controltower.evidence.exported`, `controltower.evidence.export.failed` |
| `reinvention_ai_controltower_anomalies_total` | Counter | severity | `controltower.anomaly.detected` (severity from `payload.severity`) |
| `reinvention_ai_controltower_anomaly_detection_latency_seconds` | Histogram | — | `controltower.anomaly.detected` (uses `payload.detection_latency_s`) |

---

### 10.8 Tools Domain Metrics

Registered via `_init_tools_metrics()`. Populated by `process_event()` for all `tools.*` event types.

#### Invocation & Execution Counters

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_tool_invoked_total` | Counter | tenant_id, region, tool_id | `tools.tool.invoked` |
| `reinvention_ai_tool_completed_total` | Counter | tenant_id, region, tool_id, status | `tools.tool.completed` (status=success), `tools.tool.failed` (status=failure) |
| `reinvention_ai_tool_failures_total` | Counter | tenant_id, region, tool_id, error_code | `tools.tool.failed` |
| `reinvention_ai_tool_timed_out_total` | Counter | tenant_id, region, tool_id | `tools.tool.timed_out` |
| `reinvention_ai_tool_rate_limited_total` | Counter | tenant_id, region, tool_id | `tools.tool.rate_limited` |
| `reinvention_ai_tool_retried_total` | Counter | tenant_id, region, tool_id | `tools.tool.retried` |
| `reinvention_ai_tool_latency_ms` | Histogram | tenant_id, region, tool_id | `tools.tool.completed`, `tools.tool.failed`, `tools.tool.timed_out` |

#### Artifact Counters

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_artifact_created_total` | Counter | tenant_id, region, tool_id, artifact_type | `tools.artifact.created` |
| `reinvention_ai_artifact_versioned_total` | Counter | tenant_id, region, artifact_id | `tools.artifact.versioned` |
| `reinvention_ai_artifact_deleted_total` | Counter | tenant_id, region, deletion_type | `tools.artifact.deleted` |
| `reinvention_ai_artifact_accessed_total` | Counter | tenant_id, region, access_type | `tools.artifact.accessed` |
| `reinvention_ai_artifact_corrupted_total` | Counter | tenant_id, region, artifact_id, error_code | `tools.artifact.corrupted` |

#### Lineage Counters

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_lineage_recorded_total` | Counter | tenant_id, region, tool_id | `tools.lineage.recorded` |
| `reinvention_ai_lineage_failed_total` | Counter | tenant_id, region, tool_id, error_code | `tools.lineage.failed` |

#### Export & Policy Counters

| Metric | Type | Labels | Triggering Event Types |
|--------|------|--------|------------------------|
| `reinvention_ai_export_requested_total` | Counter | tenant_id, region, export_format | `tools.export.requested` |
| `reinvention_ai_export_completed_total` | Counter | tenant_id, region, export_format | `tools.export.completed` |
| `reinvention_ai_export_denied_total` | Counter | tenant_id, region, denial_reason | `tools.export.denied` |
| `reinvention_ai_export_failed_total` | Counter | tenant_id, region, error_code | `tools.export.failed` |
| `reinvention_ai_policy_denied_total` | Counter | tenant_id, region, tool_id, policy_id | `tools.policy.denied` |

#### Computed Rate & Latency Gauges (process-local)

> These gauges are recomputed in-process on every relevant event using rolling counters and a sliding window of the last 500 latency samples. They are **not** persisted across restarts.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `reinvention_ai_tool_success_rate` | Gauge | tenant_id, region, tool_id | `successes / invocations` |
| `reinvention_ai_tool_failure_rate` | Gauge | tenant_id, region, tool_id | `failures / invocations` |
| `reinvention_ai_tool_avg_latency_ms` | Gauge | tenant_id, region, tool_id | Rolling average latency (ms) |
| `reinvention_ai_tool_p99_latency_ms` | Gauge | tenant_id, region, tool_id | Approximate p99 from last 500 samples |
| `reinvention_ai_export_success_rate` | Gauge | tenant_id, region | `completed / requested` |
| `reinvention_ai_export_denial_rate` | Gauge | tenant_id, region | `denied / requested` |
| `reinvention_ai_artifact_version_count` | Gauge | tenant_id, region, artifact_id | Latest observed artifact version number |
| `reinvention_ai_top_failing_tool_count` | Gauge | tenant_id, region, tool_id | Cumulative failure count per tool since process start |

---

### 10.9 Event Type → Metric Routing Summary

Complete catalogue of all event types handled by `record_event_kpis()` and `process_event()`:

| Domain | Event Type | Metrics Updated |
|--------|-----------|-----------------|
| **Hub** | `hub.run.created` | `hub_active_runs` (increment) |
| | `hub.run.completed` | `hub_runs_total`, `hub_run_latency_ms`, `hub_active_runs` (decrement) |
| | `hub.run.failed` | `hub_runs_total`, `hub_active_runs` (decrement) |
| | `hub.run.cancelled` | `hub_runs_total`, `hub_active_runs` (decrement) |
| | `hub.run.timed_out` | `hub_runs_total`, `hub_active_runs` (decrement) |
| | `hub.step.completed` | `hub_steps_total`, `hub_step_latency_ms` |
| | `hub.step.failed` | `hub_steps_total` |
| | `hub.step.cancelled` | `hub_steps_total` |
| | `hub.step.skipped` | `hub_steps_total` |
| | `hub.step.retried` | `hub_steps_total` |
| | `hub.policy.denied` | `hub_policy_denials_total` |
| | `hub.budget.exceeded` | `hub_budget_exceeded_total` |
| **Connectors** | `connectors.call.*` | `connectors_calls_total` |
| | `connectors.call.completed` | `connectors_latency_ms` |
| | `connectors.residency.denied` | `connectors_residency_denied_total` |
| | `connectors.response.filtered` | `connectors_response_filtered_total` |
| | `connectors.rate_limited` | `connectors_rate_limited_total` |
| **Memory** | `memory.search.executed` | `memory_search_total`, `memory_search_latency_ms` |
| | `memory.search.failed` | `memory_search_total` |
| | `memory.search.truncated` | `memory_search_total` |
| | `memory.cache.hit` | `memory_cache_total{result="hit"}` |
| | `memory.cache.miss` | `memory_cache_total{result="miss"}` |
| | `memory.model_version.changed` | `memory_model_switch_total` |
| | `memory.index_version.changed` | `memory_index_switch_total` |
| | `memory.access.denied` | `memory_access_denied_total` |
| **Canvas** | `canvas.document.created` | `canvas_document_created_total` |
| | `canvas.document.updated` | `canvas_document_updated_total` |
| | `canvas.export.requested` | `canvas_export_requested_total` |
| | `canvas.collaboration.started` | `canvas_collaboration_sessions_active` (increment) |
| | `canvas.collaboration.ended` | `canvas_collaboration_sessions_active` (decrement) |
| | `canvas.hitl.approval.requested` | `canvas_hitl_requested_total`, `canvas_hitl_pending_active` (increment) |
| | `canvas.hitl.approval.completed` | `canvas_hitl_completed_total`, `canvas_hitl_pending_active` (decrement) |
| **Marketplace** | `marketplace.agent.installed` | `marketplace_asset_installed_total` |
| | `marketplace.asset.installed` | `marketplace_asset_installed_total` |
| | `marketplace.agent.rollback` | `marketplace_asset_rollback_total` |
| | `marketplace.asset.rollback` | `marketplace_asset_rollback_total` |
| | `marketplace.agent.approved` | `marketplace_asset_approved_total` |
| | `marketplace.asset.approved` | `marketplace_asset_approved_total` |
| | `marketplace.asset.deprecated` | `marketplace_asset_deprecated_total` |
| **Control Tower** | `controltower.admin.action.*` | `controltower_admin_actions_total` |
| | `controltower.evidence.exported` | `controltower_evidence_exports_total{status="completed"}` |
| | `controltower.evidence.export.failed` | `controltower_evidence_exports_total{status="failed"}` |
| | `controltower.anomaly.detected` | `controltower_anomalies_total`, `controltower_anomaly_detection_latency_seconds` |
| **Tools** | `tools.tool.invoked` | `tool_invoked_total`, `tool_success_rate`, `tool_failure_rate`, `top_failing_tool_count` |
| | `tools.tool.completed` | `tool_completed_total`, `tool_latency_ms`, `tool_avg_latency_ms`, `tool_p99_latency_ms`, `tool_success_rate` |
| | `tools.tool.failed` | `tool_completed_total`, `tool_failures_total`, `tool_latency_ms`, `tool_failure_rate`, `top_failing_tool_count` |
| | `tools.tool.timed_out` | `tool_timed_out_total`, `tool_latency_ms`, `tool_failure_rate`, `top_failing_tool_count` |
| | `tools.tool.rate_limited` | `tool_rate_limited_total` |
| | `tools.tool.retried` | `tool_retried_total` |
| | `tools.artifact.created` | `artifact_created_total` |
| | `tools.artifact.versioned` | `artifact_versioned_total`, `artifact_version_count` |
| | `tools.artifact.deleted` | `artifact_deleted_total` |
| | `tools.artifact.accessed` | `artifact_accessed_total` |
| | `tools.artifact.corrupted` | `artifact_corrupted_total` |
| | `tools.lineage.recorded` | `lineage_recorded_total` |
| | `tools.lineage.failed` | `lineage_failed_total` |
| | `tools.export.requested` | `export_requested_total`, `export_success_rate`, `export_denial_rate` |
| | `tools.export.completed` | `export_completed_total`, `export_success_rate` |
| | `tools.export.denied` | `export_denied_total`, `export_denial_rate` |
| | `tools.export.failed` | `export_failed_total` |
| | `tools.policy.denied` | `policy_denied_total` |

> **Note:** All `tools.*` events are also routed through `record_event_kpis()` which increments the unified `module_events_total`, `module_latency_ms`, `platform_event_region_total`, and `platform_correlation_keys_total` counters before `process_event()` handles the tools-specific metrics.

---

## 10.10 Future Development Alignment

Detailed scope, sequencing, and release planning are maintained in `docs/FUTURE_DEVELOPMENT.md`.

This LLD intentionally includes only implementation-driving details from that roadmap:

1. API/event contracts required for build and integration.
2. Correlation keys and required telemetry fields.
3. RBAC, audit, and approval requirements for admin actions.
4. MVP/GA engineering readiness checks that affect implementation and testing.

---

## Sequence Diagrams (Module Flows)

The following sequence diagrams capture implementation-critical behavior across the major module flows.

### Telemetry Ingestion (Domain Consumer)

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
   participant Producer as Producer Module
   participant Kafka as Kafka Topic
   participant Consumer as Domain Consumer
   participant Validator as EventValidator
   participant Normalizer as EventNormalizer
   participant Archive as RawArchive/MinIO
   participant Metrics as MetricsCollector
    participant DB as normalized_events table

   Producer->>Kafka: Publish domain event
   Consumer->>Kafka: Poll message
   Consumer->>Validator: validate(event)
   alt invalid event
      Validator-->>Consumer: validation errors
      Consumer-->>Consumer: Log and skip commit
   else valid event
      Consumer->>Archive: store raw payload
      Consumer->>Normalizer: normalize(event)
      Consumer->>Metrics: record_event(normalized)
      Consumer->>DB: batch insert normalized/anomalies
      Consumer->>Kafka: Commit offset
   end
```

### Admin Control Action (RBAC + Audit)

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
   participant User as Admin User
   participant API as Admin API
   participant Auth as Auth/RBAC
   participant Approval as Approval Service
   participant Control as Control Service
   participant External as External Product API
   participant Audit as Audit Trail DB

   User->>API: POST admin action
   API->>Auth: Validate token + permission
   alt unauthorized
      Auth-->>API: 401/403
      API-->>User: Reject request
   else authorized
      API->>Approval: Check approval requirement
      alt approval required
         Approval-->>API: pending
         API->>Audit: Log requested action
         API-->>User: Accepted/Pending
      else immediate execution
         API->>Control: Execute action
         Control->>External: Call control endpoint
         External-->>Control: Result
         API->>Audit: Log completed/failed action
         API-->>User: Action result
      end
   end
```

### Evidence Export (Request to Download)

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
   participant User as API Client
   participant API as Evidence API
   participant DB as EvidenceExportsDB
   participant Kafka as Kafka
   participant Worker as Export Worker
   participant S3 as MinIO/S3
   participant Bridge as ExportEventBridge
   participant Redis as Redis PubSub

   User->>API: POST /v1/evidence:export
   API->>DB: Create pending export row
   API->>Kafka: Publish export request
   API-->>User: 202 export_id

   Worker->>Kafka: Consume export request
   Worker->>DB: Set status=processing
   Worker->>DB: Query normalized events
   Worker->>S3: Upload json/csv/pdf
   Worker->>DB: Set status=completed
   Worker->>Kafka: Publish export status

   Bridge->>Kafka: Consume export status
   Bridge->>Redis: Publish and append history
   User->>API: GET stream/download
   API->>Redis: Stream status events
   API-->>User: SSE updates + download URL
```

### Pattern Anomaly Detection (Scheduled)

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
   participant Scheduler as PatternDetectorService
   participant Detector as PatternLevelDetector
    participant DB as normalized_events table
    participant AnomalyDB as anomalies table
   participant Alert as Alert Hook

   Scheduler->>Detector: Run detection cycle
   Detector->>DB: Execute rule query window
   DB-->>Detector: Aggregated metrics
   alt threshold breached
      Detector->>AnomalyDB: Insert anomaly record
      Detector->>Alert: Emit alert event/hook
   else no breach
      Detector-->>Scheduler: No anomalies
   end
```

### Correlation Timeline Query

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
   participant User as Ops User
   participant API as Telemetry API
   participant Correlation as Correlation Service
    participant DB as normalized_events table

   User->>API: GET run/trace timeline
   API->>Correlation: correlate_by_run_id/trace_id
   Correlation->>DB: Query by trace_id + run_id + tenant
   DB-->>Correlation: Ordered event set
   Correlation-->>API: Correlated timeline model
   API-->>User: Timeline response
```

### Health Polling (Scheduled)

// Generated by GitHub Copilot
```mermaid
sequenceDiagram
    participant Scheduler as APScheduler (60s)
    participant Monitor as HealthMonitorService
    participant Checker as HealthChecker
    participant Module as Module /health/ready
    participant Calculator as HealthStatusCalculator
    participant Cache as HealthCache (Redis)
    participant API as Telemetry API
    participant User as Ops User

    Scheduler->>Monitor: Trigger poll cycle
    Monitor->>Checker: check_module_health(config)
    Checker->>Module: GET /health/ready (timeout 10s)
    alt HTTP 200
        Module-->>Checker: JSON with sub_services + critical flags
        Checker->>Calculator: calculate_status(api_health, success=true, prev_failures)
    else HTTP error or timeout
        Checker->>Calculator: calculate_status(api_health, success=false, prev_failures)
    end
    Calculator-->>Monitor: (status, new_failure_count)
    Monitor->>Cache: store ModuleHealthData (TTL=120s)
    User->>API: GET /v1/telemetry/modules/health
    API->>Cache: GET ct:health:{module}
    alt key exists
        Cache-->>API: ModuleHealthData
        API-->>User: status + latency + sub_services
    else TTL expired
        Cache-->>API: null
        API-->>User: status=unknown
    end
```

---

## 11. Future Implementation — OpenTelemetry (`otel/`)

### 11.1 Scope

OpenTelemetry is planned as a future observability layer to complement existing Prometheus metrics.

Planned repository location:

- `otel/`

### 11.2 Planned Components

1. **OTel SDK instrumentation** inside Control Tower services:
   - FastAPI request spans
   - Kafka consumer/producer spans
   - AsyncPG/SQLAlchemy DB spans
   - S3/MinIO client spans
2. **OTel Collector** as a dedicated container/service.
3. **Trace backend** integration (Tempo or Jaeger) using OTLP export, and **log backend** integration with Loki.
4. Optional log correlation by injecting `trace_id`/`span_id` into structured logs.

### 11.3 Planned Data Path

```
Control Tower Services
   └── OTLP (gRPC/HTTP)
       └── OTel Collector (future container)
           ├── traces  -> Tempo/Jaeger
           ├── metrics -> Prometheus remote write or OTLP backend
           └── logs    -> Loki (or compatible log backend)
```

### 11.4 Planned Config Artifacts

Future files under `otel/` are expected to include:

1. Collector config (`otel-collector-config.yaml`)
2. Environment overrides (`dev`, `staging`, `prod`)
3. Sampling and processor policies
4. Exporter endpoint definitions and auth settings
