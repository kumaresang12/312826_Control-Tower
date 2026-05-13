# PoC — OTel Logs → Kafka → Consumer for Cross-Service Trace Stitching

## Why

Events arriving at our Kafka domain topics (`hub`, `tools`, `canvas`, …) don't
carry a meaningful `trace_id` from the producer, so we can't correlate the
events that belong to the same business flow across services.

Idea: have producers emit events as **Python logger statements** instead of (or
in addition to) raw Kafka publishes. With OTel logging auto-instrumentation
enabled, every log inside an active span gets stamped with that span's
`trace_id`. Route those logs through the OTel collector to a dedicated Kafka
topic and have a consumer extract the `trace_id` from the OTLP envelope and
merge it into the event payload before persistence.

## End-to-end flow (verified)

```
POST /test-otel-log
  └─► api: logger.info(json.dumps(event))         [event["trace_id"] = ""]
       └─► OTel auto-instr (LoggingHandler bridge)
            └─► OTLP/gRPC → otel-collector :4317
                 └─► kafka exporter (encoding: otlp_proto)
                      └─► Kafka topic "otel-logs"
                           └─► otel-logs-consumer (KAFKA_TOPICS=otel-logs)
                                └─► _unwrap_otel_logs()
                                      • ExportLogsServiceRequest.ParseFromString
                                      • for each log record:
                                          - parse body string → JSON
                                          - merge rec.trace_id.hex() into event
                                          - yield JSON bytes
                                └─► existing _process_message path
                                      • validator → normalizer → batch commit
                                └─► TimescaleDB normalized_events row
                                      ✓ trace_id populated by OTel
```

End-state proof from the test run:

```
event_id    e39e9765-95b4-47b2-9ee6-206b50312f05
event_type  tools.invoked
trace_id    0900fd5f537d68cf4b2a2282e3cd1908   ← injected by OTel, not the producer
```

## Files changed

| File | Change |
|---|---|
| `otel-collector-config.yml` | New `kafka/logs` exporter (`encoding: otlp_proto`); `logs` pipeline now fans out to Loki **and** Kafka. |
| `docker-compose.yml` | `init-kafka` creates the `otel-logs` topic; new `otel-logs-consumer` service (port 8012:8005, `ANOMALY_DETECTION_ENABLED=false`). |
| `k8s/kafka-topics-init.yaml` | Adds `otel-logs` topic creation (3 partitions, RF 1). |
| `k8s/consumers.yaml` | New `otel-logs-consumer` Deployment + Service. |
| `src/reinvention_ai_control_tower/ingestion/consumer.py` | Imports `ExportLogsServiceRequest`; adds `OTEL_LOGS_TOPIC` constant; new `_unwrap_otel_logs()` generator; poll loop dispatches OTLP envelopes through unwrap before `_process_message`. |
| `src/reinvention_ai_control_tower/__main__.py` | New `POST /test-otel-log` endpoint that emits an OTel-instrumented log matching the `EventValidator` schema. |

No new pip dependencies — `opentelemetry-proto` is already transitively pulled
in via `opentelemetry-exporter-otlp-proto-grpc`.

## Key design decisions

### Why `encoding: otlp_proto` (not `otlp_json` or `raw`)
- `raw` would strip the OTLP envelope and discard the OTel-injected `trace_id`
  — defeats the point.
- `otlp_proto` keeps full fidelity, matches what other downstream OTel
  components natively consume, and is 3–5× smaller / faster than `otlp_json`.
- The consumer-side parsing cost is ~10 lines of generated-protobuf code.

### Why a separate `otel-logs` topic / consumer
- The existing per-domain consumers (`hub-consumer`, `tools-consumer`, …) read
  raw JSON events. Mixing OTLP-protobuf bytes into those topics would break
  them. A dedicated topic + consumer isolates the PoC and lets the two paths
  coexist while we evaluate.

### Why unwrap at the poll-loop boundary, not inside `_process_message`
- One OTLP Kafka message can carry N log records. By unwrapping at the
  boundary, `_process_message` keeps its 1-message → 1-event contract and the
  validator/normalizer/committer code stays untouched.

## Operational gotchas we hit

1. **Collector version drift.** The compose image is `:latest` (currently
   v0.151), and the kafka exporter moved `topic`/`encoding` under per-signal
   sub-blocks (`logs:`, `traces:`, `metrics:`). Older docs / k8s manifests at
   the top-level format crash-loop the collector. Pin the image.

2. **Topic is firehose-y.** With `OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED=true`
   every log line — including the OTel SDK's own gRPC retry warnings —
   gets exported. The unwrap function silently skips non-JSON bodies, but the
   topic still gathers volume and CPU we don't need.

3. **Validator schema is strict.** Need:
   - `event_type` must be namespaced (`tools.invoked`, not `tool_invoked`)
   - `user_id` required at top-level or inside `actor`
   - `trace_id` is required (we leave it `""` and let the consumer merge in
     the OTel value)

4. **Anomaly detection needs a rules file per domain.** With
   `DOMAIN=otel-logs`, the engine looks for `otel-logs-rules.yaml`. Until that
   exists we set `ANOMALY_DETECTION_ENABLED=false` for this consumer.

5. **Consumer self-telemetry.** The new consumer container is also auto-
   instrumented and tries to ship its own traces/logs to `localhost:4317` by
   default. Noisy but harmless. Setting
   `OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317` would silence it.

## How to run locally

```bash
# 1. Bring up everything we need
docker compose up -d kafka init-kafka otel-collector api otel-logs-consumer

# 2. Wait until api is healthy
until curl -sf http://localhost:8005/health >/dev/null; do sleep 1; done

# 3. Fire a test event
curl -X POST http://localhost:8005/test-otel-log \
  -H 'content-type: application/json' \
  -d '{"event_type":"tools.invoked","event_category":"tools"}'

# 4. ~30s later (collector batch flush), check the DB
docker exec control-tower-timescaledb psql -U user -d control_tower_db -c "
  SELECT substring(event_id::text,1,8), event_type, substring(trace_id,1,16) AS trace, event_time
  FROM normalized_events ORDER BY event_time DESC LIMIT 5;"
```

Useful tails:

```bash
# Producer-side log line (trace_id empty here — added in flight)
docker logs -f control-tower-api 2>&1 | grep --line-buffered '"event_id"'

# Consumer-side successful commits
docker logs -f control-tower-otel-logs-consumer 2>&1 \
  | grep --line-buffered "Committer flushed"

# Topic offsets / consumer group lag
docker exec control-tower-kafka kafka-consumer-groups \
  --bootstrap-server control-tower-kafka:9092 \
  --describe --group ct-otel-logs-group
```

## Follow-ups before this is production-ready

- **Filter the topic.** Add a `filter` processor in the collector that only
  forwards log records whose body parses as a Control Tower event (or whose
  logger name matches a dedicated `control_tower.events` logger). Today the
  consumer wastes cycles on every gRPC retry warning the SDK emits.
- **Pin the collector image.** `:latest` broke us once already on a config
  schema change. Use `otel/opentelemetry-collector-contrib:0.151.0` (or
  whichever version is stable in our stack).
- **Decide on relationship to per-domain topics.** Either:
  - Keep `otel-logs` as a parallel path (current PoC), or
  - Use `topic_from_attribute` on the kafka exporter so log records route to
    `hub` / `tools` / `canvas` based on `event_category`, and remove the
    `otel-logs-consumer`.
- **Anomaly rules.** Either author `otel-logs-rules.yaml` or, if the topic
  routes per-domain (option above), this becomes a non-issue.
- **Latency.** Collector batches default to 30s in our config — fine for a
  PoC, but compare against the latency requirements before rolling out.
- **Consider the "header" alternative.** `opentelemetry-instrumentation-confluent-kafka`
  (already in `pyproject.toml`, just not in `OTEL_PYTHON_INSTRUMENTATIONS`)
  would inject W3C `traceparent` into Kafka message headers on the producer
  side, and consumers could extract it from headers. That's the canonical
  OTel pattern for Kafka and avoids the OTel-logs detour entirely. Worth a
  second PoC to compare.

## Test event schema

```json
{
  "event_id": "<uuid>",
  "event_type": "tools.invoked",                  // must be namespaced
  "event_category": "tools",
  "event_time": "2026-05-13T10:00:00Z",
  "schema_version": "1.0.0",
  "tenant_id": "demo-tenant",
  "region": "us-east-1",
  "trace_id": "",                                  // left empty; OTel fills it
  "run_id": "<uuid>",
  "user_id": "demo-user"                           // required by validator
}
```
