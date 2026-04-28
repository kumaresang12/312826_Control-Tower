# Future Development Roadmap - Control Tower

Project: 312826 Control Tower
Version: 1.0
Date: April 6, 2026

---

## 0. Current Implementation Status (as of April 2026)

> This section reflects the as-built state derived from the architecture documents ([HLD.md](HLD.md), [LLD.md](LLD.md), [COMPONENT_DESIGN.md](COMPONENT_DESIGN.md)). Items marked **Implemented** have full design documentation and working components. Items marked **Not Yet Implemented** remain in the roadmap.

### Implemented ✅

| Capability | Sprint Ref | Detail |
|-----------|-----------|--------|
| Unified telemetry ingestion — all 6 producers (Hub, Canvas, Tools, Connectors, Memory, Marketplace) | S1–S5 | EventValidator, EventNormalizer, 6 module processors, BatchCommitter (N=20 / 2s) |
| Raw event archive to MinIO | S1 | Per-tenant/region/date key format in `control-tower-raw-events` bucket |
| Prometheus metrics collection + Grafana dashboards | S1 | In-process MetricsCollector, `/metrics` endpoint, KPI dashboard JSON |
| Event-level anomaly detection (YAML rule engine) | S6 | YAML rules per domain; O(k) lookup; single-event violations (budget exceeded, auth denied, etc.) |
| Pattern-level anomaly detection (scheduled SQL) | S6 | PatternDetectorService: rate_spike, latency_regression, error_rate, absence, sequential_failures |
| Evidence export pipeline | S6 | EvidenceExportWorker (async, 2 workers), ExportEventBridge (Kafka→Redis), SSE status stream, presigned URLs |
| Evidence output formats | S6 | JSON, CSV, PDF (ReportLab); format errors non-fatal |
| Evidence export types | S6 | AUDIT_TIMELINE, RESIDENCY_REPORT, ACCESS_CHANGES, INSTALL_ACTIVE |
| Admin API — full suite | S3–S5 | Tenant posture, connector/tool/asset disable/enable, emergency kill-switch, budget GET/PUT, workflow pause, action approve/deny |
| Telemetry API — full suite | S2–S4 | Event query, run timeline, trace timeline, tool/connector/memory health; correlation via trace_id/run_id |
| Health Polling System | Beyond S6 | APScheduler (60s) → HealthMonitorService → HealthChecker → HealthStatusCalculator → Redis cache (TTL 120s); `/v1/telemetry/modules/health` endpoints; runs inside `pattern-detector` container (no separate `scheduler-service`) |
| HashiCorp Vault integration | S1 | Secrets management via VaultService |
| Audit trail | S1 | Every admin action written to `audit_trail`; basis for evidence exports |
| TimescaleDB schema | S1 | `normalized_events` (hypertable), `anomalies`, `evidence_exports`, `admin_actions`, `posture` |
| Redis (SSE pub/sub + health cache) | S1/S6 | Export status fan-out (ring buffer, 2h TTL) + per-module health keys |
| Kafka KRaft mode + domain-scoped consumers | S1 | 6 topic-consumer-group pairs; no Zookeeper |
| Event correlation engine | S2 | CorrelationService + TimelineBuilder (trace_id/run_id/invocation_id) |
| Event Library (shared package) | S1 | `KafkaEventService`, `KafkaEvent`, `EventContext` as shared producer library |
| OPA Decision API integration — `require_decision()` + Security Spine client | S1 | `SecuritySpineClient` (`integration/security_spine/security_spine_client.py`) calls `POST /v1/policies/decide`; enforced on 8 telemetry + 7 evidence endpoints via `require_decision()` FastAPI dependency; fails closed on deny or timeout; dev-mode bypass via `AUTH_DEV_MODE` |
| JWT authentication + Keycloak integration | S1 | `validate_keycloak_token()` in `services/auth_service.py`; RS256 JWT validation against Keycloak JWKS; `region` claim extracted from token and propagated to RLS session context via `get_db()` |
| Row-Level Security (tenant_id + region isolation) | S1/S6 | PostgreSQL RLS on `normalized_events` (`tenant_region_isolation_policy`) and `evidence_exports` (`evidence_exports_tenant_region_isolation`); `app_user` non-superuser role required; COALESCE pattern allows empty region = all-regions access; `set_config` called in `get_db()` and manually in `export_worker.py`; `db/init-app-user.sql` creates `app_user` on fresh volume |
| LLM-to-SQL Natural Language Query API | Beyond S6 | `POST /v1/telemetry/fetch_event_info`; `services/llm_sql_service.py` + `db_operations/normalized_events_db.execute_llm_sql_query()`; 4-tier caching (fast-path → in-memory → Redis `ct:llm_sql:{sha256}`, TTL 300s → LiteLLM/Claude); SQL safety stripping (LIMIT/OFFSET/semicolons); RLS-enforced execution; NDJSON streaming and JSON response paths; UUID pre-validation; `serialize_row_for_json()` for consistent output |

### Not Yet Implemented 🔲

| Capability | Sprint Ref | Notes |
|-----------|-----------|-------|
| Admin UI / Console front-end | S1+ | API layer is complete; no frontend component exists yet |
| 4-role RBAC enforcement (full role hierarchy wiring) | S1 | Roles are defined (`control_tower_viewer`, `operator`, `admin`, `security_admin`) and enforced via `require_permission()` on admin endpoints; OPA `rbac` policy module wiring in Security Spine is pending full validation |
| OpenTelemetry instrumentation | Future | Planned in HLD §8; `otel/` directory created with `FUTURE_IMPLEMENTATION.txt` |
| Multi-region deployment + validation | S7 | Infrastructure, regional routing, and load/soak testing |
| Load / soak testing + pen-test readiness pack | S7 | Non-functional test execution and results |
| Hardening cycle #1 (formal security test pass) | S6/S7 | Code complete; formal hardening cycle not confirmed completed |
| LLM token usage accounting and cost governance | S8/S9 | Planned canonical usage ledger in Control Tower; supports either LiteLLM spend-log polling (`/spend/logs/v2`) or producer-emitted usage events |
| Advanced governance posture dashboards (policy drift, controls coverage) | S8 | GA scope |
| Version / deprecation compatibility tracking | S9 | GA scope |
| Incident evidence bundle automation | S10 | GA scope; incident declaration + automated evidence capture on incident open |
| Approval gating for high-impact admin actions | S11 | GA scope; approval API stubs exist but full gating workflow not enforced |
| Evidence signing / immutability (tamper detection) | S12 | GA scope |
| DR preparation + backup/restore verification | S13 | GA scope |
| Performance hardening (index tuning, query caching) | S14 | GA scope |
| Pen-test execution + remediation | S15 | GA scope |
| DR drills + incident readiness | S16 | GA scope |
| GA release package + contract lock | S17 | GA scope |

---

## 1. Detailed Description (Elaborated)

### 1.1 Product Identity

Control Tower is the enterprise Operations + Governance + Admin Console for the Reinvention.ai platform.

It provides:
- A unified tenant admin plane (identity/roles, quotas, settings, approvals routing)
- A unified observability plane (runs, tool usage, connector calls, memory queries, marketplace installs)
- A governance plane (policy posture, compliance status, evidence exports, audit timelines)
- A cost/usage plane (chargeback/showback, budgets, anomaly detection)
- A release and compatibility plane (what versions are installed where, compatibility risks, deprecation tracking)

It is independently marketable as:
- Enterprise AI platform admin and governance control tower
- Ops and compliance cockpit for AI workflows, tools, memory, and connectors

### 1.2 What Control Tower Owns (Hard Boundary)

- Admin UI + Admin APIs (tenant/region configuration, read-mostly but with controlled write operations)
- Normalized telemetry model (ingesting events from Hub/Tools/Connectors/Memory/Marketplace)
- Operational query APIs (for example, failures by region/connector/tool/version)
- Evidence exports (audit trails, control evidence bundles, compliance reporting)
- Anomaly detection rules (non-ML is acceptable for MVP; patterns/thresholds)
- Cross-product health status computation and SLO views

### 1.3 What Control Tower Explicitly Does Not Own

- It does not execute workflows (Hub)
- It does not store artifacts (Tools)
- It does not broker tokens or call external systems (Connectors)
- It does not do vector retrieval (Enterprise Memory)
- It does not govern asset install lifecycle (Marketplace); it surfaces and routes approvals as needed

### 1.4 Enterprise Posture (Why Control Tower Is Non-negotiable)

Without Control Tower:
- Ops are blind in multi-region environments
- Regulated customers cannot get evidence without manual engineering work
- Support becomes unscalable (ask five teams for logs)

Control Tower must enable:
- Fast triage and remediation
- Audit-ready evidence on-demand
- Predictable admin controls (kill switches, throttles, disable assets/connectors)

---

## 2. Features and Deliverables (Elaborated)

> See **Section 0** for the full implementation status table. The labels below reflect April 2026 state.

### 2.1 MVP (S1-S7): Admin + Unified Telemetry + Evidence v1 + Global

A) Unified telemetry ingestion v1 — **IMPLEMENTED ✅**
- Ingest and normalize events from Hub, Tools, Connectors, Enterprise Memory, and Marketplace
- Minimum scope: subscribe, validate, store normalized events, provide queries

B) Tenant admin controls v1 — **IMPLEMENTED ✅** (API layer; Admin UI pending)
- View tenant posture:
  - Enabled connectors, installed assets, active tool versions, memory settings, hub settings
- Minimal control write operations:
  - Pause scheduled workflows (Hub integration; GA depth)
  - Disable connector for tenant (Connectors integration)
  - Disable asset version for tenant (Marketplace integration)
  - Set quotas and budgets (Hub + Connectors + Memory where applicable)

C) Ops cockpit v1 — **IMPLEMENTED ✅** (API queries; UI dashboards pending)
- Views:
  - Run failures by region/tenant/workflow
  - Connector failure rate by connector/version
  - Tool error rate by tool/version
  - Memory retrieval latency and deny rates
- Drill-down:
  - Incident summary -> run/step -> tool/connector invocation references
- Correlation:
  - trace_id + run_id used to stitch timeline
- **Natural-language event query** — `POST /v1/telemetry/fetch_event_info` accepts a free-text prompt, converts it to SQL via LLM (Anthropic Claude, LiteLLM proxy, 4-tier cache), executes against `normalized_events` under RLS, returns NDJSON stream or JSON with pagination (implemented beyond S6 scope; see LLD §5.5 and Component Design §14)

D) Evidence exports v1 — **IMPLEMENTED ✅**
- One-click export bundles:
  - Last 30 days audit timeline (config changes + approvals + invocations)
  - Residency denials report
  - Access control changes report
  - What is installed and active report
- Output formats: JSON + CSV + PDF (MVP may use JSON/CSV, GA adds polished PDF packs)

E) Anomaly detection v1 — **IMPLEMENTED ✅**
- Rule-based anomalies:
  - Spike in connector denies
  - Spike in tool failures
  - Sudden increase in export-denied events
  - p99 latency regressions per region
- Alert routing hooks:
  - Incident systems integration (can be stubbed if out of MVP scope)

MVP deliverables (hard artifacts)
- Control Tower OpenAPI + event ingestion schemas — **IMPLEMENTED ✅**
- Normalized telemetry schema (Ops Event Model) — **IMPLEMENTED ✅**
- Evidence export templates + definitions — **IMPLEMENTED ✅** (4 types: AUDIT_TIMELINE, RESIDENCY_REPORT, ACCESS_CHANGES, INSTALL_ACTIVE)
- Dashboards + SLOs + alerts — **PARTIAL** (Prometheus + Grafana dashboards implemented; UI-based SLO views pending)
- Hardening cycle #1 + pen-test readiness pack (before MVP) — **PENDING** 🔲
- Evidence matrix baseline — **PENDING** 🔲

### 2.2 GA (S8-S17): Enterprise Ops + Governance at Scale — **NOT YET IMPLEMENTED 🔲**

- Advanced governance posture dashboards (controls coverage, policy drift)
- Token usage governance and chargeback support:
  - Track tenant/module/model token usage and cost centrally in Control Tower
  - Support LiteLLM spend-log ingestion and producer-emitted usage events
  - Expose usage trends, anomalies, and evidence-ready spend reports
- Release/deprecation management support:
  - Version compatibility tracking across tenants
  - Deprecation deadlines and migration tracking
- Incident workflow improvements:
  - Guided triage playbooks
  - Automated evidence capture on incident
- DR drills and resiliency hardening
- Pen-test passed + evidence automation

---

## 3. Autonomy and Exit Gates (Elaborated)

### 3.1 Autonomy

Control Tower squad owns:
- Telemetry model + ingestion pipeline
- Admin UI and API layer
- Evidence export structure and query logic
- Operational views and triage flows

Requires alignment for:
- Event schema versions from all other squads
- Admin control endpoints (Hub/Tools/Connectors/Memory/Marketplace)
- Security requirements for admin actions (RBAC, approvals, audit)

### 3.2 Exit Gates

Gate A - Design-ready
- ADRs signed:
  - Normalized telemetry model and required fields
  - Correlation strategy (trace_id, run_id, invocation_id)
  - Admin action taxonomy and audit requirements
  - Evidence export formats and required sections
- Threat model covers:
  - Admin privilege abuse
  - Cross-tenant visibility leakage
  - Evidence tampering or incomplete evidence
  - Event ingestion spoofing

Gate B - Build-ready
- Multi-region Control Tower deployed
- Event ingestion pipeline stable for at least Hub + one other producer
- CI/CD + IaC + secrets configured
- AuthN/AuthZ integrated with security spine

Gate C - MVP release-ready (end S7)
- All producer products integrated (Hub, Tools, Connectors, Memory, Marketplace)
- Core admin controls working (disable/kill-switch primitives)
- Evidence exports produce required reports reliably
- Hardening #1 complete + pen-test readiness pack
- Runbooks and drills validated

Gate D - GA release-ready (end S17)
- Advanced governance posture + deprecation tracking
- DR drills complete, measured RTO/RPO
- Pen-test passed + remediation verified
- Evidence automation matured (scheduled exports, incident bundles)

---

## 4. Parallel Tracks/Streams (Elaborated)

1. Telemetry ingestion and normalization
2. Ops query APIs and correlation
3. Admin controls and configuration management
4. Evidence exports and reporting
5. Dashboards and triage UX
6. Anomaly rules and alert routing
7. Security and RBAC (admin plane)
8. Operations and DR
9. Cross-squad contract coordination (event schemas and admin endpoints)

---

## 5. Architectural Assumptions, Choices, and Contract Specs (Elaborated)

### 5.1 Assumptions

- All producer products emit events with stable envelopes and schema versions
- Tenants are region-pinned; Control Tower must show per-region views
- Admin actions require strong RBAC + audit logging; some actions may require approvals (GA depth)

### 5.2 Key Choices

- Event-driven ingestion: Control Tower is downstream consumer of platform events
- Normalized telemetry store (separate from raw event archives):
  - Raw events retained for forensic
  - Normalized model for fast queries
- Read-heavy admin plane with limited, guarded write controls
- Correlation-first design:
  - trace_id/run_id/invocation_id mandatory keys in the telemetry model
- Evidence exports generated from normalized store + signed snapshots (GA depth)

### 5.3 Contract Specs (Strict)

Required event fields (all producers must provide):
- tenant_id, region, timestamp, event_type, schema_version, trace_id
- Entity IDs where applicable: run_id, step_id, tool_id, connector_id, asset_id

Admin API actions must:
- Be idempotent
- Emit audit events
- Require RBAC roles and optional approvals

---

## 6. Detailed Design (Elaborated)

### 6.1 Minimum APIs and Events

Telemetry APIs
- POST /v1/telemetry/events:ingest (internal ingestion endpoint; API exists for testing)
- POST /v1/telemetry:query
  - Filters: tenant, region, time, event types, entity IDs
- GET /v1/telemetry/runs/{run_id}/timeline
- GET /v1/telemetry/connectors/{connector_id}/health
- GET /v1/telemetry/tools/{tool_id}/health

Admin APIs
- GET /v1/tenants/{tenant_id}/posture
  - Connectors enabled, marketplace installs, hub settings, memory settings, tools versions
- POST /v1/tenants/{tenant_id}:disableConnector
- POST /v1/tenants/{tenant_id}:disableAssetVersion
- PUT /v1/tenants/{tenant_id}/budgets
- POST /v1/incidents:declare (optional MVP)
- GET /v1/incidents/{incident_id}/evidenceBundle (GA depth)

Evidence export APIs
- POST /v1/evidence:export
  - Types: audit timeline, residency report, access changes, install/active report
- GET /v1/evidence/exports/{export_id}

Events emitted by Control Tower
- controltower.admin.action.requested|completed|failed
- controltower.evidence.exported
- controltower.anomaly.detected
- controltower.policy.posture.changed (GA)

### 6.1A OPA Decision API Integration — **IMPLEMENTED ✅**

The OPA Decision API is integrated via `SecuritySpineClient` (`integration/security_spine/security_spine_client.py`) and the `require_decision()` FastAPI dependency (`security/rbac/rbac_service.py`).

**Implemented architecture:**
- `require_decision(api_uri, api_verb)` is applied as a FastAPI dependency on all Telemetry and Evidence endpoints (15 total).
- On each request it extracts the bearer JWT from the `Authorization` header and (for POST/PUT/PATCH) reads the request body as context.
- `SecuritySpineClient.evaluate_policy(token, api_uri, verb, context)` calls `POST /v1/policies/decide` at the Security Spine service.
- The Security Spine decodes JWT claims and extracts:
  - tenant identity from token claims / issuer realm
  - `sub` as `input.identity.user_id`
  - merged realm and client roles as `input.identity.roles`
  - `azp` and `aud` as JWT context for downstream policy evaluation
- The Security Spine builds the OPA input envelope and calls `POST /v1/data/authz/v1/decision`.
- OPA returns `allow` or `deny` plus reasons and any waiver metadata.
- `require_decision()` returns HTTP **403** if `decision != "allow"`; fails closed on timeout or error.
- Dev-mode bypass: when `AUTH_DEV_MODE=true`, returns `allow` without calling Security Spine.

**Protected endpoints (15 total):** 8 telemetry + 7 evidence — see LLD.md for full list.

**Planned OPA policy modules (configured in Security Spine, not in Control Tower):**
- `tenant_isolation`
- `product_access`
- `jwt_validation`
- `api_access`
- `graphql_access`
- `control_tower_access`
- `agent_access`
- `connector_access`
- `tool_access`
- `rbac`
- `residency`

**Aggregation rule (Security Spine):**
- Final decision is `allow` only if every active module allows.
- Final decision is `deny` if any active module denies.
- Response payload includes decision, reasons, waivers applied, tenant context, and trace metadata.

Vault remains a separate secrets-management concern (`security/secrets/`); authorization runs through the dedicated Decision API to OPA bridge.

### 6.2 Service Ownership Boundaries

Control Tower owns:
- Telemetry consumer services and normalized store
- Admin APIs and console UI
- Evidence export generator
- Rule-based anomaly engine

Control Tower does not own:
- Producer event emission
- Underlying settings stores in other products (it can proxy or call admin APIs)

### 6.3 Realistic First-release Slicing

MVP (S1-S7)
- S1: telemetry model + ingestion skeleton; basic UI shell
- S2: Hub events integrated + run timeline view
- S3: Connectors events + connector health dashboards + disable connector action
- S4: Tools events + artifact/export dashboards + disable tool/asset version (via Marketplace)
- S5: Marketplace events + posture view + install/active report
- S6: Evidence exports v1 + anomaly rules v1 + hardening #1
- S7: full integration + multi-region load/soak + pen-test readiness pack

GA (S8-S17)
- Posture coverage completeness and drift detection
- Deprecation/version compatibility tracking
- Incident evidence bundles automation
- DR drills + pen-test pass

---

## 7. Data Classification and Residency Matrix (Elaborated)

| Data Element | Classification | Residency | Stored | Retention | Notes |
|---|---|---|---|---|---|
| Raw platform events | Restricted | In-region | Yes | Long | Forensic |
| Normalized telemetry | Restricted | In-region | Yes | Long | Ops queries |
| Admin action logs | Restricted | In-region | Yes | Long | Evidence |
| Evidence exports | Restricted | In-region | Yes | Per policy | Can be signed |
| Tenant posture snapshots | Restricted | In-region | Yes | Long | Audit |
| Alerts/anomalies | Internal/Restricted | In-region | Yes | Medium | Operations |

Control Tower must minimize:
- Never store raw payload contents (artifact contents, connector payloads)
- Store references/hashes only

---

## 8. Functional and Non-functional Test Strategy (Including Regulatory)

### 8.1 Functional Tests

- Telemetry ingestion and schema validation (reject invalid)
- Correlation correctness across Hub/tool/connector events linked by IDs
- Admin action correctness:
  - Disable connector triggers Connectors API and emits audit event
  - Disable asset version triggers Marketplace controls and logs
- Evidence export correctness:
  - Includes required fields and time windows
  - Matches source-of-truth references

### 8.2 Non-functional Tests

- Query performance (p95/p99) for common ops queries
- Ingestion throughput under event storms (backpressure)
- Multi-region performance and availability
- Chaos tests:
  - Event bus delays
  - Partial producer outages
  - Ingestion service restart
- Security tests:
  - Cross-tenant visibility — verified via DB-level RLS (`tenant_region_isolation_policy`); `app_user` cannot see other tenants' rows regardless of application-layer filtering
  - Region isolation — verified via RLS COALESCE pattern; token with `region=us-east-1` sees only us-east-1 events; token with no region claim sees all regions for that tenant
  - RBAC enforcement
  - Tamper detection for evidence outputs (GA depth: signed exports)

### 8.3 Regulatory Requirements

- Evidence completeness: audit of admin changes + approvals + disables
- Residency reporting: region of execution for runs and connector invocations
- Access control proof: role assignments and admin actions recorded
- Data minimization: confirm payload-free storage with log scanning tests

---

## 9. Platform Readiness Gates (Elaborated)

MVP (S7)
- All producer event sources integrated
- Core posture view accurate
- Kill-switch admin actions operational and audited
- Evidence exports v1 reliable and repeatable
- Hardening #1 complete + pen-test readiness pack
- Runbooks validated via tabletop and controlled failure drills

GA (S17)
- DR drills complete, RTO/RPO measured
- Pen-test passed + remediations verified
- Evidence automation (scheduled + incident bundles)
- Deprecation/version drift management complete

---

## 10. LLM/Agent Specific Controls (Control Tower-specific)

Control Tower does not generate end-user AI output, but it governs AI behavior controls:
- Kill switches for high-risk tools/connectors/asset versions
- Budget controls and enforcement visibility (per-tenant budgets for runtime, calls, tokens)
- Prompt/version drift monitoring from Memory/Tools/Marketplace signals
- Evidence for model/index versions used (Memory)
- Admin approvals for enabling high-risk assets/connectors (GA)

### 10.1 Future LLM Token Usage Accounting Design

Control Tower should maintain a tenant-scoped token-usage ledger so FinOps, operations, and compliance teams can answer questions such as:
- Which tenant, module, and model consumed tokens in a given period?
- What spend was routed through LiteLLM versus direct provider access?
- Which runs, traces, or exports drove unusual token spikes?

Two future implementation approaches are supported.

**Approach A — Poll LiteLLM spend logs**

Control Tower runs a scheduled collector that calls the LiteLLM admin API (for example `GET /spend/logs/v2`) with pagination and date filters, then writes normalized usage rows into a canonical `llm_usage_events` ledger.

Design points:
1. Maintain a watermark by `end_date` plus the last processed LiteLLM request identifier.
2. Deduplicate records on `(request_id, model, captured_at)`.
3. Normalize `prompt_tokens`, `completion_tokens`, `total_cost`, provider/model metadata, and tenant/user context when present.
4. Use reconciliation jobs to re-pull a small overlap window to tolerate delayed writes.

Strengths:
- Fastest path when all LLM traffic already goes through LiteLLM.
- Supports backfill from historical spend logs.
- No dependency on producer-team changes.

Limitations:
- Tenant/run/trace context may be incomplete unless propagated into LiteLLM metadata.
- Does not cover traffic that bypasses LiteLLM.

**Approach B — Producer-emitted usage events**

Each product module emits a canonical usage event through the Event Library after an LLM call completes. Control Tower consumes those events through Kafka and persists them into the same `llm_usage_events` ledger.

Planned event content:
- `tenant_id`, `region`, `source_module`
- `provider`, `model`, `request_id`
- `trace_id`, `run_id`, `step_id` when available
- `prompt_tokens`, `completion_tokens`, `total_tokens`
- `input_cost`, `output_cost`, `total_cost`
- `status`, `error_code`, `captured_at`

Strengths:
- Best module-level business context for chargeback, anomaly detection, and evidence exports.
- Captures usage even when modules do not route through LiteLLM.
- Fits naturally into Control Tower's event-driven ingestion model.

Limitations:
- Requires every producer team to implement and maintain the contract.
- Historical backfill is harder unless paired with a separate data source.

**Recommended roadmap**

1. Start with LiteLLM polling to stand up a usable central ledger quickly.
2. Add producer-emitted usage events as the long-term source of truth for contextual accuracy.
3. Reconcile both feeds in Control Tower and flag mismatches as an operational anomaly class.

---

## 11. Lifecycle Realities (Hard Truths)

- If event schemas drift, Control Tower breaks; strict event contract governance is required
- Admin actions are high risk without approvals and least privilege; RBAC + audit must be early
- Evidence exports must be deterministic and reproducible
- Multi-region troubleshooting requires mandatory correlation keys

---

## 12. Detailed Sprint Execution Plan (S1-S17)

| Status | Sprint | Deliverables | Key Activities | User Stories (Explicit) | Exit Gates | Show and Tell |
|---|---|---|---|---|---|---|
| ✅ Implemented | S1 | Telemetry model v0 + ingestion skeleton + UI shell | Define normalized event model; ingest pipeline stub; basic dashboard scaffold | Ingest sample events; view events by tenant/region | Gate A entry | Ingest + query demo |
| ✅ Implemented | S2 | Hub integration + run timeline view | Subscribe to Hub events; implement run timeline; correlation by run_id/trace_id | View run timeline; filter by failure state | Gate B | Run timeline demo |
| ✅ Implemented | S3 | Connectors integration + disable connector action | Ingest connector events; connector health view; add disable connector API (audited) | View connector failures; disable connector for tenant | Gate B | Disable connector demo |
| ✅ Implemented | S4 | Tools integration + artifact/export posture | Ingest tool+artifact events; tool health views; export-denied dashboard | View tool errors by version; view export denials | Gate C partial | Tool posture demo |
| ✅ Implemented | S5 | Marketplace integration + posture snapshot v1 | Ingest marketplace events; installed/active assets view; compatibility warnings | View installed assets; show deprecated versions in tenant | Gate C partial | Tenant posture demo |
| ⚠️ Partial | S6 | Evidence exports v1 + anomaly rules v1 + hardening #1 | Build export templates; rule-based anomaly detection; security testing; evidence matrix | Export audit timeline; alert on spike in denies | Gate C partial | Evidence export demo |
| 🔲 Pending | S7 (MVP) | Multi-region validation + load/soak + pen-test readiness pack | Ingestion under storm; query performance; runbooks; readiness pack | p99 query meets SLO; exports consistent | MVP Gate | MVP walkthrough + readiness review |
| 🔲 Planned | S8 | Governance posture dashboard (GA) | Controls coverage view; policy drift indicators | Show posture gaps by tenant | GA Gate A | Posture dashboard demo |
| 🔲 Planned | S9 | Version/deprecation tracking | Track versions installed vs supported; deprecation deadlines | Tenant deprecation report | Gate B | Deprecation report demo |
| 🔲 Planned | S10 | Incident evidence bundle v1 | Incident declaration; evidence snapshot on incident open | Generate incident evidence | Gate B | Incident bundle demo |
| 🔲 Planned | S11 | Advanced RBAC + approvals for admin actions | Add approval gating for high-impact actions | Disable connector requires approval | Gate C partial | Approval-gated action demo |
| 🔲 Planned | S12 | Evidence signing/immutability (GA depth) | Signed export bundles; tamper detection | Verify evidence signature | Gate C partial | Signed evidence demo |
| 🔲 Planned | S13 | DR prep + restore verification | Backup/restore telemetry stores; validation scripts | Restore telemetry store | Gate C | Restore demo |
| 🔲 Planned | S14 | Performance hardening | Index tuning; caching of normalized queries | p99 meets GA SLO | Gate C | Performance demo |
| 🔲 Planned | S15 | Hardening #2 + pen-test execution | Pen-test; remediation; retest; evidence automation | Findings closed | Gate D entry | Findings closure |
| 🔲 Planned | S16 | DR drills + incident readiness | Full DR drill; tabletop; final runbooks | RTO/RPO met | Gate D | DR drill demo |
| 🔲 Planned | S17 (GA) | GA lock + release package | Contract lock; docs; support readiness; evidence automation | GA signoff | GA Gate | GA rehearsal |

> **S1 status note:** The telemetry skeleton and core platform foundations are implemented. OPA Decision API integration is implemented via `require_decision()` and `SecuritySpineClient` for 15 endpoints (8 telemetry + 7 evidence). JWT authentication and Keycloak integration are implemented — RS256 JWT validation, `region` claim extraction, and RLS session context (`set_config`) are all active. PostgreSQL Row-Level Security for both `tenant_id` and `region` is implemented and verified on `normalized_events` and `evidence_exports`. Full 4-role RBAC enforcement wiring in Security Spine OPA remains pending.

> **S6 status note:** Evidence exports v1, anomaly detection v1 (both event-level and pattern-level), Admin API, and Telemetry API are fully implemented. The Health Polling System (not originally in S6 scope) is also implemented. Hardening cycle #1 and the formal pen-test readiness pack are pending.

> **Additional implemented capability not in original sprint plan:** Health Polling System (APScheduler + HealthMonitorService + HealthChecker + HealthStatusCalculator + Redis cache + health API endpoints) — implemented beyond S6 scope. See `polling_api/HEALTH_POLLING_SYSTEM_NEW.md`.

> **Additional implemented capability not in original sprint plan:** LLM-to-SQL Natural Language Query API (`POST /v1/telemetry/fetch_event_info`) — implemented beyond S6 scope. Converts natural-language prompts to SQL via Anthropic Claude (LiteLLM proxy), with 4-tier caching (fast-path, in-memory, Redis TTL 300s, LiteLLM), RLS-enforced DB execution, SQL safety transformations, UUID pre-validation, and both NDJSON streaming and JSON response paths. See `services/llm_sql_service.py` and LLD Section 5.5.

---

## 13. Contract Register (Expanded)

### 13.1 Cross-squad Dependency Contracts

- Control Tower <-> Hub: run/step events, budgets, schedule controls (GA)
- Control Tower <-> Connectors: invocation events + disable connector admin API
- Control Tower <-> Tools: tool invocation + artifact/export events
- Control Tower <-> Marketplace: asset install/activation events + disable asset/version controls
- Control Tower <-> Memory: search/ingest events + model/index version events
- Control Tower <-> Security spine: RBAC roles, audit sinks, approval records

### 13.2 Must/Shall Spec

- Control Tower must provide cross-product correlation by trace/run IDs
- Control Tower must enforce strong RBAC and audit every admin action
- Control Tower must produce deterministic evidence exports
- Control Tower shall provide kill switches and throttles for tenant safety

### 13.3 Contract Freeze Plan

- S1: normalized telemetry model draft
- S2: run timeline schema freeze + Hub event mapping freeze
- S3: connector health schema freeze + disable connector API contract freeze
- S4: tools posture schema freeze
- S5: posture snapshot schema freeze + marketplace mapping freeze
- S6: evidence export schema freeze + anomaly rules spec freeze
- S17: GA contract lock

### 13.4 Minimum Contracts List

Namespaces:
- controltower.telemetry/*
- controltower.posture/*
- controltower.admin/*
- controltower.evidence/*
- controltower.alerts/*

Schemas:
- NormalizedEvent, RunTimeline, ConnectorHealth, ToolHealth
- TenantPostureSnapshot, AdminActionAudit
- EvidenceExportRequest/Result
- AnomalyRule, AlertEvent

Events:
- Admin actions, exports, anomalies

Artifact types (references only):
- References to export artifacts stored per policy; avoid storing raw data payloads

### 13.5 Minimal Contract Test Suite

- Event ingestion schema validation tests
- Correlation correctness tests
- RBAC and cross-tenant isolation tests
- Evidence export consistency tests
- Admin action idempotency + audit emission tests
- Performance smoke tests for queries under load

---

## 14. Policy Appendix + Ready-to-use Control-to-test Evidence Matrix

### 14.1 Policy Appendix (Control Tower-specific)

- RBAC policy for admin roles: viewer, operator, security admin, tenant admin
- Approval policy for high-impact actions (GA): disable connector, disable asset, budget changes for regulated tenants
- Evidence retention policy:
  - Audit timelines retained long-term
  - Incident bundles retained per policy

### 14.2 Control-to-test Evidence Matrix

| Control Area | Control Statement | Test | Evidence | Frequency | Owner |
|---|---|---|---|---|---|
| RBAC | Only authorized roles can administer tenants | RBAC tests | RBAC audit report | Every build | Security |
| Isolation | Tenant A cannot see Tenant B telemetry | Isolation tests | Isolation report | Every build | QA |
| Audit | Admin actions always audited | Audit tests | Admin audit log | Every release | Backend |
| Evidence | Evidence exports deterministic and complete | Export regression tests | Export bundles + checksums | Every release | QA |
| Residency | Residency denials visible and exportable | Residency mapping tests | Residency report | Every release | SDET |
| Integrity | Evidence cannot be tampered (GA) | Signature tests | Signature verification logs | Every release | Security |

---

## 15. Failure-mode Playbook (Expanded)

- Event storm -> ingestion backpressure; degraded mode; ensure no data loss
- Producer schema drift -> quarantine events; alert producer; compatibility adapters
- Cross-tenant leakage bug (sev-0) -> freeze access; incident; audit review
- Admin action misuse (sev-0) -> require approvals; revoke roles; evidence capture
- Evidence export wrong/incomplete -> block exports; fix; reissue; customer communication
- Query latency spike -> index tuning; caching; isolate tenants
- Multi-region outage -> regional failover posture; DR plan (GA)

---

## 16. Product Packaging + Module SKU Matrix

| SKU | Includes | Excludes | Target |
|---|---|---|---|
| Control Tower Core (MVP) | Telemetry + posture + basic admin actions + evidence exports v1 | Incident bundles, signed evidence, deprecation management | Enterprise ops |
| Control Tower Enterprise (GA) | Governance posture + deprecation tracking + incident bundles + signed evidence + DR readiness | None | Regulated Fortune 50 |

Add-ons:
- Advanced chargeback/showback
- Managed Ops (service offering)

---

## 17. Operations Runbooks (Expanded)

MVP runbooks:
- RB-001 Event ingestion backlog/storm response
- RB-002 Producer schema drift handling (quarantine + mapping patch)
- RB-003 Cross-tenant isolation incident response (sev-0)
- RB-004 Admin role compromise response
- RB-005 Evidence export incident (block, reissue, validate)
- RB-006 Query latency degradation response
- RB-007 Disable connector/asset emergency procedure

GA runbooks:
- RB-008 DR drill execution and restore verification
- RB-009 Incident evidence bundle generation procedure
- RB-010 Signed evidence verification and audit response
- RB-011 Pen-test remediation workflow
- RB-012 Deprecation/migration campaign operations
