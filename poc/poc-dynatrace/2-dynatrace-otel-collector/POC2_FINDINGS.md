# POC 2 — Dynatrace OTel Collector

## Objective
Evaluate OpenTelemetry auto-instrumentation with the Dynatrace OTel Collector for the Control Tower Python/FastAPI application running in Docker on WSL2. No code changes to application logic — instrumentation via wrapper command and environment variables only.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  Docker Compose Stack                                           │
│                                                                 │
│  ┌───────────┐  ┌──────────────┐  ┌───────────────────────┐   │
│  │    api    │  │ hub-consumer │  │ scheduler-service │...  │   │
│  │  :otel    │  │   :otel      │  │      :otel        │     │   │
│  │opentelemetry-instrument wrapping each service            │   │
│  └─────┬─────┘  └──────┬───────┘  └──────────┬────────────┘   │
│        │               │                      │                 │
│        └───────────────┴──────────────────────┘                │
│                        │ OTLP/gRPC :4317                        │
│                        ▼                                        │
│        ┌───────────────────────────────────┐                   │
│        │  dynatrace-otel-collector         │                   │
│        │  - Receives traces, metrics, logs │                   │
│        │  - cumulativetodelta processor    │                   │
│        │  - Forwards to Dynatrace          │                   │
│        └───────────────┬───────────────────┘                   │
└────────────────────────┼──────────────────────────────────────-┘
                         │ OTLP/HTTP
                         ▼
              Dynatrace SaaS
       (nrh57182.live.dynatrace.com)
```

---

## Prerequisites

### 1. Python Packages (installed in Dockerfile.otel)

These must be installed into the app's virtual environment (`/opt/venv`), NOT system Python.

```dockerfile
RUN /usr/local/bin/uv pip install --python /opt/venv \
    opentelemetry-distro \
    opentelemetry-exporter-otlp \
    opentelemetry-instrumentation-fastapi \
    opentelemetry-instrumentation-sqlalchemy \
    opentelemetry-instrumentation-redis \
    opentelemetry-instrumentation-httpx \
    opentelemetry-instrumentation-asyncpg \
    opentelemetry-instrumentation-logging
```

**Why `uv pip install --python /opt/venv` and not `pip install`?**
- This project uses `uv` as the package manager, not pip
- The app runs inside a venv at `/opt/venv` — packages installed to system Python are invisible to the app
- Using `opentelemetry-bootstrap -a install` won't work here because it requires pip

| Package | What it instruments |
|---|---|
| `opentelemetry-distro` | Core SDK + auto-instrumentation bootstrap |
| `opentelemetry-exporter-otlp` | OTLP exporter (sends to collector) |
| `opentelemetry-instrumentation-fastapi` | HTTP routes, request/response spans |
| `opentelemetry-instrumentation-sqlalchemy` | SQL queries, connection pool metrics |
| `opentelemetry-instrumentation-redis` | Redis commands as spans |
| `opentelemetry-instrumentation-httpx` | Outbound HTTP calls as spans |
| `opentelemetry-instrumentation-asyncpg` | Async PostgreSQL queries |
| `opentelemetry-instrumentation-logging` | Bridges Python `logging` → OTel logs |

---

### 2. Token Generation

You need a **Dynatrace API Token** (different from the PaaS token used in POC 1).

**Steps:**
1. Go to `https://nrh57182.apps.dynatrace.com`
2. Navigate to **Settings → Access Tokens**
3. Click **Generate new token**
4. Name it: `control-tower-otel-poc`
5. Enable these scopes:
   - `openTelemetryTrace.ingest`
   - `metrics.ingest`
   - `logs.ingest`
6. Click **Generate** and copy immediately (not shown again)

**Token format:** `dt0c01.XXXXXXXX.YYYYYYYY`

Put the token in `poc/2-dynatrace-otel-collector/.env`:

```env
DT_ENDPOINT=https://nrh57182.live.dynatrace.com/api/v2/otlp
DT_API_TOKEN=dt0c01.your-token-here
```

> **Note:** `.env` is gitignored. Never commit the actual token. Use `.env.example` as the template.

---

## How Auto-Instrumentation Works

### The `opentelemetry-instrument` Wrapper

No code changes are needed. The service launch command is prefixed with `opentelemetry-instrument`:

```yaml
# Normal launch:
command: ["python", "-m", "reinvention_ai_control_tower"]

# With OTel auto-instrumentation:
command: ["opentelemetry-instrument", "python", "-m", "reinvention_ai_control_tower"]
```

At startup, `opentelemetry-instrument`:
1. Scans all installed packages in the venv
2. Activates instrumentation for each detected library (FastAPI, SQLAlchemy, Redis, etc.)
3. Starts sending telemetry to the collector

### Key Environment Variables

```yaml
environment:
  - OTEL_SERVICE_NAME=control-tower-api          # service name shown in Dynatrace
  - OTEL_TRACES_EXPORTER=otlp                    # export traces via OTLP
  - OTEL_METRICS_EXPORTER=otlp                   # export metrics via OTLP
  - OTEL_LOGS_EXPORTER=otlp                      # export logs via OTLP
  - OTEL_EXPORTER_OTLP_ENDPOINT=http://dynatrace-otel-collector:4317
  - OTEL_EXPORTER_OTLP_PROTOCOL=grpc
  - OTEL_RESOURCE_ATTRIBUTES=service.namespace=reinvention-ai,deployment.environment=dev
  - OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED=true
```

---

## OTel Collector Configuration

File: `poc/2-dynatrace-otel-collector/otel-collector-config.yaml`

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318

processors:
  cumulativetodelta:
    max_staleness: 25h        # Required — Dynatrace needs delta metrics, not cumulative

exporters:
  otlp_http:
    endpoint: "${env:DT_ENDPOINT}"
    headers:
      Authorization: "Api-Token ${env:DT_API_TOKEN}"
  debug:
    verbosity: basic          # Logs telemetry to collector stdout (remove in production)

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: []
      exporters: [otlp_http, debug]
    metrics:
      receivers: [otlp]
      processors: [cumulativetodelta]
      exporters: [otlp_http, debug]
    logs:
      receivers: [otlp]
      processors: []
      exporters: [otlp_http, debug]
```

**Important:**
- `cumulativetodelta` processor is mandatory for metrics — Dynatrace rejects cumulative metrics
- `debug` exporter is useful during POC to verify data is flowing through the collector
- `${env:DT_ENDPOINT}` and `${env:DT_API_TOKEN}` are read from the `.env` file at runtime

---

## Application Logs — What Works and What Doesn't

### What Gets Captured Automatically

OTel auto-instrumentation hooks into Python's standard `logging` module. Any library or framework that uses `logging.getLogger(...)` internally will have its logs captured.

**Captured automatically:**
- `uvicorn` access logs
- `APScheduler` job execution logs (seen in Dynatrace: "Running job Module Health Polling...")
- `SQLAlchemy` query logs
- Any code using `logging.info(...)`, `logging.error(...)`, etc.

**NOT captured:**
- `structlog` logs — structlog has its own rendering pipeline and bypasses the standard `logging` module
- `print()` / stdout output — not captured
- Business logic logs written via structlog (alerts, metrics, audit in `core/`)

### Why structlog Logs Don't Appear

This project uses `structlog` in `core/alerts.py`, `core/metrics.py`, `core/audit.py`, `core/dashboard.py`. Structlog outputs directly without going through Python's `logging` module, so OTel's hook doesn't see them.

**To capture structlog logs (future work — requires one code change):**
```python
# In __main__.py startup
import structlog
structlog.configure(
    logger_factory=structlog.stdlib.LoggerFactory()  # Route structlog → standard logging
)
```
This single line makes all structlog output flow through standard `logging`, which OTel then captures.

### Log-to-Trace Stitching (Automatic)

When a log is emitted inside an active OTel span, Dynatrace automatically links it:
- OTel injects `trace_id` and `span_id` into the log record
- In Dynatrace → open a trace → click a span → related logs appear inline
- Works automatically for standard `logging` — no extra config needed

---

## What Metrics Are Captured Automatically

| Metric | Source | Notes |
|---|---|---|
| `http.server.request.duration` | FastAPI instrumentation | Latency histogram by route/method/status |
| `http.server.active_requests` | FastAPI instrumentation | In-flight requests gauge |
| `db.client.connections.usage` | SQLAlchemy instrumentation | Connection pool usage |
| `db.client.connections.idle` | SQLAlchemy instrumentation | Idle connections |
| Redis command spans | Redis instrumentation | Spans per command, no metrics |
| HTTPX outbound spans | HTTPX instrumentation | Outbound HTTP spans, no metrics |

**Visible in Dynatrace:**
- `Applications & Microservices → Services` — request rate, error rate, p50/p90/p99 latency
- `Observe & Explore → Metrics` — search `http.server` or `db.client`
- `Applications & Microservices → Distributed Traces` — full trace per request

### Business Metrics (Not Captured Automatically)

The app already exposes Prometheus metrics at `/metrics` (`reinvention_ai_tool_invoked_total`, `reinvention_ai_tool_failures_total`, `reinvention_ai_tool_latency_ms`, etc. defined in `core/metrics.py`).

**To get these into Dynatrace** — add a `prometheus` receiver to the collector config:

```yaml
receivers:
  prometheus:
    config:
      scrape_configs:
        - job_name: control-tower-api
          scrape_interval: 30s
          static_configs:
            - targets: ['api:8000']
```

This is zero code change — the collector scrapes `/metrics` and forwards to Dynatrace.

---

## What Is NOT Captured (Gaps)

| Gap | Reason | Fix |
|---|---|---|
| Kafka consumer traces | No OTel Kafka instrumentation installed | Add `opentelemetry-instrumentation-confluent-kafka` |
| structlog business logs | structlog bypasses standard logging | Bridge structlog → logging (one line) |
| Business metrics | App exposes Prometheus, collector doesn't scrape | Add prometheus receiver to collector config |
| Kafka message throughput | Requires manual OTel SDK counter | Manual `meter.create_counter()` calls |

---

## Results

| Feature | Status |
|---|---|
| HTTP request traces (FastAPI) | ✅ Working — confirmed in Dynatrace Services view |
| Request latency p50/p90/p99 | ✅ Working — 1.2ms / 3.6ms / ~5ms |
| SQLAlchemy query spans | ✅ Working |
| Redis command spans | ✅ Working |
| APScheduler logs | ✅ Visible in Dynatrace Logs |
| Log-to-trace stitching | ✅ Automatic for standard logging |
| Business metrics (Prometheus) | ⚠️ Not yet — collector scraping not configured |
| structlog application logs | ❌ Not captured — structlog bypass |
| Kafka consumer traces | ❌ Not captured — no Kafka instrumentation |

---

## Files Created

```
poc/2-dynatrace-otel-collector/
├── Dockerfile.otel               # Extends base image with OTel packages
├── docker-compose.otel.yml       # Override — adds collector + wraps all services
├── otel-collector-config.yaml    # Collector: receivers, processors, exporters
├── .env                          # Dynatrace credentials (gitignored)
├── .env.example                  # Credentials template (safe to commit)
└── POC2_FINDINGS.md              # This file
```

---

## Run Commands

```bash
# Step 1 — Build base image
docker-compose build

# Step 2 — Build OTel-instrumented image
docker build \
  -f poc/2-dynatrace-otel-collector/Dockerfile.otel \
  -t reinvention/control-tower:otel .

# Step 3 — Start full stack with OTel collector and instrumented services
docker-compose \
  -f docker-compose.yml \
  -f poc/2-dynatrace-otel-collector/docker-compose.otel.yml \
  --env-file poc/2-dynatrace-otel-collector/.env \
  up -d

# Step 4 — Verify collector is receiving data
docker logs dynatrace-otel-collector --tail 30

# Expected output (confirms data is flowing):
# "otelcol.signal": "traces", "resource spans": 1, "spans": 32
# "otelcol.signal": "logs", "resource logs": 1, "log records": 3
```

### Troubleshooting

```bash
# Check if OTel packages are in the venv (not system Python)
docker exec control-tower-api /opt/venv/bin/python -c "import opentelemetry; print('OK')"

# Check PYTHONPATH is set correctly by opentelemetry-instrument
docker exec control-tower-api env | grep PYTHONPATH
# Expected: PYTHONPATH=/opt/venv/lib/python3.13/site-packages/opentelemetry/instrumentation/auto_instrumentation:/app

# Check OTel env vars are set
docker exec control-tower-api env | grep OTEL
```

---

## Key Learnings

1. **Package installation must target the venv** — the project uses `uv` and a venv at `/opt/venv`. Installing via `pip install` goes to system Python which the app cannot see.
2. **`opentelemetry-bootstrap` cannot be used here** — it requires pip, not uv. Packages must be listed explicitly.
3. **`cumulativetodelta` processor is mandatory** — Dynatrace rejects cumulative metrics; the processor converts them before forwarding.
4. **Docker Compose override merges, not replaces** — `image` and `command` are replaced; `environment` and `ports` are merged.
5. **structlog is invisible to OTel** — only standard Python `logging` is captured by auto-instrumentation.
6. **APScheduler job logs appear in Dynatrace** — APScheduler uses standard `logging` internally so its job execution logs are captured automatically.
7. **Old docker-compose v1 (1.29.2) has a ContainerConfig bug** — workaround: remove stale containers with `docker rm -f` before bringing the stack up.

---

## Conclusion

**OTel auto-instrumentation with the Dynatrace Collector works for Python/FastAPI in Docker with zero application code changes.**

HTTP traces, latency metrics, DB query spans, and framework logs flow end-to-end to Dynatrace automatically. The main gaps are Kafka consumer tracing and structlog logs, both of which require targeted additions (one extra package + one config line respectively).

**Recommended next step:** POC 3 — Standard OTel Collector, which replaces the Dynatrace collector image with the community `otel/opentelemetry-collector-contrib` image to compare behaviour and vendor-neutrality.
