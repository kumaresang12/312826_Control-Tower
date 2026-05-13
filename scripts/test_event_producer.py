"""
Test Event Producer — module-wise ingestion + DLQ validation testing.

Covers every scenario:
  ✅  VALID   — one valid event per module (tools, memory, canvas, hub, connectors, marketplace)
  ❌  STAGE 1 — envelope validation failure (missing required envelope fields)
  ❌  STAGE 2 — module JSON schema failure (wrong event_type prefix, missing tool_id)
  ❌  STAGE 3 — payload Pydantic schema failure (missing required payload fields)

Usage:
    # From project root (docker stack must be running):
    python scripts/test_event_producer.py

    # Target a specific scenario group only:
    python scripts/test_event_producer.py --scenario valid
    python scripts/test_event_producer.py --scenario stage1
    python scripts/test_event_producer.py --scenario stage2
    python scripts/test_event_producer.py --scenario stage3

    # Watch DLQ for a specific module:
    python scripts/test_event_producer.py --watch-dlq tools
    python scripts/test_event_producer.py --watch-dlq memory
"""

from __future__ import annotations

import argparse
import json
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer

# ── Connection ────────────────────────────────────────────────────────────────
BOOTSTRAP = "control-tower-kafka:9092"

# ── Helpers ───────────────────────────────────────────────────────────────────

def _now() -> str:
    return datetime.now(timezone.utc).isoformat()

def _uuid() -> str:
    return str(uuid.uuid4())

# Minimal valid envelope fields shared by all events.
def _base(event_type: str, **overrides) -> dict:
    return {
        "event_id":       _uuid(),
        "event_type":     event_type,
        "event_time":     _now(),
        "schema_version": "v1.0.0",
        "tenant_id":      "acme-corp",
        "region":         "us-east-1",
        "trace_id":       _uuid(),
        "run_id":         _uuid(),
        "user_id":        "test-user-001",
        "actor_type":     "system",
        "status":         "success",
        **overrides,
    }


# ══════════════════════════════════════════════════════════════════════════════
# VALID EVENTS — should pass all stages and land in {module}_event_details
# ══════════════════════════════════════════════════════════════════════════════

VALID_EVENTS: list[tuple[str, dict]] = [

    # ── tools — invocation (backend) ─────────────────────────────────────────
    ("tools", _base(
        "tools.tool.invoked",
        tool_id="tools.rfp.generateSummary",
        latency_ms=450,
        payload={
            "tool_id":        "tools.rfp.generateSummary",
            "version":        "1.2.0",
            "classification": "internal",
            "artifact_type":  "document",
        },
    )),

    ("tools", _base(
        "tools.tool.completed",
        tool_id="tools.rfp.generateSummary",
        latency_ms=1200,
        payload={
            "tool_id":    "tools.rfp.generateSummary",
            "version":    "1.2.0",
            "latency_ms": 1200,
        },
    )),

    ("tools", _base(
        "tools.tool.failed",
        tool_id="tools.rfp.generateSummary",
        payload={
            "tool_id":      "tools.rfp.generateSummary",
            "version":      "1.2.0",
            "error_message": "Upstream timeout after 5000ms",
        },
    )),

    # ── tools — invocation (MCP) ───────────────────────────────────────────────
    ("tools", _base(
        "tools.tool.invoked.mcp",
        tool_id="tools.rfp.generateSummary",
        payload={"tool_id": "tools.rfp.generateSummary"},
    )),

    ("tools", _base(
        "tools.tool.completed.mcp",
        tool_id="tools.rfp.generateSummary",
        latency_ms=634,
        payload={"tool_id": "tools.rfp.generateSummary", "latency_ms": 634},
    )),

    # ── tools — artifact ──────────────────────────────────────────────────────
    ("tools", _base(
        "tools.artifact.created",
        payload={
            "artifact_type": "STRUCTURED_JSON",
            "version":       "1.0.0",
            "tags":          ["rfp", "summary"],
            "size_bytes":    2048,
        },
    )),

    ("tools", _base(
        "tools.artifact.versioned",
        payload={
            "artifact_type":  "STRUCTURED_JSON",
            "version":        "2.0.0",
            "parent_version": "1.0.0",
            "change_summary": "Re-generated with updated model",
            "size_bytes":     2200,
        },
    )),

    # ── tools — lifecycle ─────────────────────────────────────────────────────
    ("tools", _base(
        "tools.tool.registered",
        tool_id="tools.rfp.generateSummary",
        payload={
            "tool_id":           "tools.rfp.generateSummary",
            "version":           "1.0.0",
            "registration_type": "mcp",
            "registered_by":     "system_admin",
        },
    )),

    ("tools", _base(
        "tools.tool.deprecated",
        tool_id="tools.rfp.generateSummary",
        payload={
            "tool_id":             "tools.rfp.generateSummary",
            "version":             "1.0.0",
            "deprecation_reason":  "Replaced by v2.0.0",
            "replacement_version": "2.0.0",
            "deprecated_at":       "2026-08-01T00:00:00+00:00",
        },
    )),

    # ── tools — LLM usage ─────────────────────────────────────────────────────
    ("tools", _base(
        "tools.llm.usage.recorded",
        payload={
            "idempotency_key":      "e04c5d984c5d439ef09eb0fe" + _uuid().replace("-", "")[:24],
            "tenant_id":            "acme-corp",
            "model_name":           "claude-opus-4-6",
            "provider":             "ms_foundry",
            "input_tokens":         745225,
            "output_tokens":        22599,
            "total_tokens":         767824,
            "end_to_end_latency_ms": 362184,
            "cost_status":          "not_available",
            "module_name":          "tools",
            "operation_name":       "generate_file_with_skills",
            "tool_id":              "tools.rfp.generatePresentationClaudeSkills",
            "source_event_id":      _uuid(),
            "outcome":              "success",
            "metadata": {
                "tool_namespace": "tools.rfp.generatePresentationClaudeSkills",
                "phase":          "initial",
                "stop_reason":    "end_turn",
            },
        },
    )),

    # ── memory — LLM token usage (uses TokenUsagePayload fields) ─────────────
    ("memory", _base(
        "memory.llm.answer.token_usage",
        payload={
            "purpose":           "answer_generation",
            "llm_model":         "claude-sonnet-4-6",
            "prompt_tokens":     800,
            "completion_tokens": 320,
            "total_tokens":      1120,
            "latency_ms":        1200,
        },
    )),

    ("memory", _base(
        "memory.llm.rerank.token_usage",
        payload={
            "purpose":           "reranking",
            "llm_model":         "claude-haiku-4-5",
            "prompt_tokens":     450,
            "completion_tokens": 90,
            "total_tokens":      540,
            "latency_ms":        380,
        },
    )),

    # ── memory ────────────────────────────────────────────────────────────────
    ("memory", _base(
        "memory.ingestion.completed",
        payload={
            "ingestion_id":           _uuid(),
            "chunk_count":            42,
            "total_latency_ms":       3200,
            "classification_context": "legal",
            "language":               "en",
        },
    )),

    ("memory", _base(
        "memory.retrieval.completed",
        payload={
            "query_hash":       "sha256-abc123",
            "result_count":     5,
            "cache_used":       False,
            "total_latency_ms": 180,
        },
    )),

    ("memory", _base(
        "memory.ingestion.embedding.completed",
        payload={
            "ingestion_id":    _uuid(),
            "chunk_count":     20,
            "embedding_model": "text-embedding-3-small",
            "latency_ms":      640,
        },
    )),

    # ── canvas — session ──────────────────────────────────────────────────────
    ("canvas", _base(
        "canvas.session.created",
        payload={
            "recipient_user_id": _uuid(),
            "actor_id":          _uuid(),
            "actor_name":        "Alice",
            "chat_id":           _uuid(),
            "project_id":        _uuid(),
            "project_name":      "Q3 RFP Project",
            "session_type":      "co-pilot",
        },
    )),

    ("canvas", _base(
        "canvas.session.updated",
        payload={
            "recipient_user_id": _uuid(),
            "actor_id":          _uuid(),
            "actor_name":        "Alice",
            "chat_id":           _uuid(),
            "project_id":        _uuid(),
            "project_name":      "Q3 RFP Project",
            "session_type":      "co-pilot",
        },
    )),

    # ── canvas — project ──────────────────────────────────────────────────────
    ("canvas", _base(
        "canvas.project.created",
        payload={
            "recipient_user_id": _uuid(),
            "actor_id":          _uuid(),
            "actor_name":        "Alice",
            "project_id":        _uuid(),
            "project_name":      "Q3 RFP Project",
            "owner_user_id":     _uuid(),
        },
    )),

    # ── canvas — journey step ─────────────────────────────────────────────────
    ("canvas", _base(
        "canvas.journey_step.added",
        payload={
            "recipient_user_id": _uuid(),
            "actor_id":          _uuid(),
            "actor_name":        "Alice",
            "journey_id":        _uuid(),
            "project_id":        _uuid(),
            "project_name":      "Q3 RFP Project",
            "phase_id":          _uuid(),
            "phase_name":        "Discovery",
            "step_id":           _uuid(),
            "step_name":         "Stakeholder Review",
            "step_index":        1,
        },
    )),

    ("canvas", _base(
        "canvas.journey_step.removed",
        payload={
            "recipient_user_id": _uuid(),
            "actor_id":          _uuid(),
            "actor_name":        "Alice",
            "journey_id":        _uuid(),
            "project_id":        _uuid(),
            "project_name":      "Q3 RFP Project",
            "phase_id":          _uuid(),
            "phase_name":        "Discovery",
            "step_id":           _uuid(),
            "step_name":         "Stakeholder Review",
        },
    )),

    # ── canvas — CT task notifications (tools topic) ──────────────────────────
    ("tools", _base(
        "tools.control_tower_task.project_details_updated",
        payload={
            "recipient_user_id": "user-target-1",
            "actor_name":        "Anita",
            "project_id":        _uuid(),
            "project_name":      "Bluewave",
        },
    )),

    ("tools", _base(
        "tools.control_tower_task.team_member_added",
        payload={
            "recipient_user_id": "user-target-1",
            "actor_name":        "Anita",
            "project_id":        _uuid(),
            "project_name":      "Bluewave",
            "added_user_id":     "user-target-2",
            "added_user_name":   "Jordan Lee",
        },
    )),

    ("tools", _base(
        "tools.control_tower_task.task_assigned",
        payload={
            "recipient_user_id": "user-target-1",
            "actor_name":        "Anita",
            "project_name":      "Bluewave",
            "task_type":         "review",
            "phase_name":        "Discovery",
            "step_name":         "Stakeholder Interview",
        },
    )),

    # ── hub ───────────────────────────────────────────────────────────────────
    ("hub", _base(
        "hub.workflow.started",
        workflow_id=_uuid(),
        payload={
            "workflow_name": "onboarding-flow",
            "initiated_by":  "user-001",
        },
    )),

    ("hub", _base(
        "hub.workflow.completed",
        workflow_id=_uuid(),
        latency_ms=5200,
        payload={
            "workflow_name": "onboarding-flow",
            "step_count":    7,
        },
    )),

    # ── connectors ────────────────────────────────────────────────────────────
    ("connectors", _base(
        "connectors.connector.invoked",
        connector_id="sharepoint-prod",
        payload={
            "connector_name": "SharePoint Online",
            "operation":      "sync",
        },
    )),

    ("connectors", _base(
        "connectors.sync.completed",
        connector_id="sharepoint-prod",
        latency_ms=2100,
        payload={
            "connector_name": "SharePoint Online",
            "items_synced":   154,
        },
    )),

    # ── marketplace ───────────────────────────────────────────────────────────
    ("marketplace", _base(
        "marketplace.asset.published",
        payload={
            "asset_name":  "Contract Analyser v2",
            "asset_type":  "tool",
            "publisher_id": "partner-acme",
        },
    )),

    ("marketplace", _base(
        "marketplace.asset.installed",
        payload={
            "asset_name":   "Contract Analyser v2",
            "installed_by": "user-001",
        },
    )),
]


# ══════════════════════════════════════════════════════════════════════════════
# STAGE 1 FAILURES — missing or malformed envelope fields → envelope_validation DLQ
# ══════════════════════════════════════════════════════════════════════════════

STAGE1_EVENTS: list[tuple[str, dict]] = [

    # Missing event_id
    ("tools", {
        # event_id absent
        "event_type":     "tools.tool.invoked",
        "event_time":     _now(),
        "schema_version": "v1.0.0",
        "tenant_id":      "acme-corp",
        "region":         "us-east-1",
        "trace_id":       _uuid(),
        "run_id":         _uuid(),
        "user_id":        "user-001",
        "payload":        {"tool_id": "tools.rfp.generateSummary"},
    }),

    # Missing tenant_id
    ("memory", {
        "event_id":       _uuid(),
        "event_type":     "memory.ingestion.completed",
        "event_time":     _now(),
        "schema_version": "v1.0.0",
        # tenant_id absent
        "region":         "us-east-1",
        "trace_id":       _uuid(),
        "run_id":         _uuid(),
        "user_id":        "user-001",
        "payload":        {"ingestion_id": _uuid(), "chunk_count": 10, "total_latency_ms": 500},
    }),

    # Missing schema_version
    ("canvas", {
        "event_id":   _uuid(),
        "event_type": "session.created",
        "event_time": _now(),
        # schema_version absent
        "tenant_id":  "acme-corp",
        "region":     "us-east-1",
        "trace_id":   _uuid(),
        "run_id":     _uuid(),
        "user_id":    "user-001",
    }),

    # Missing user_id (and no actor field)
    ("hub", {
        "event_id":       _uuid(),
        "event_type":     "hub.workflow.started",
        "event_time":     _now(),
        "schema_version": "v1.0.0",
        "tenant_id":      "acme-corp",
        "region":         "us-east-1",
        "trace_id":       _uuid(),
        "run_id":         _uuid(),
        # user_id absent, actor absent → Stage 1 fails
    }),

    # Invalid schema_version format
    ("tools", {
        "event_id":       _uuid(),
        "event_type":     "tools.tool.invoked",
        "event_time":     _now(),
        "schema_version": "bad-version",    # fails regex ^v?\d+\.\d+\.\d+$
        "tenant_id":      "acme-corp",
        "region":         "us-east-1",
        "trace_id":       _uuid(),
        "run_id":         _uuid(),
        "user_id":        "user-001",
        "payload":        {"tool_id": "tools.rfp.generateSummary"},
    }),

    # event_type prefix doesn't match any known category
    ("memory", {
        "event_id":       _uuid(),
        "event_type":     "unknown.module.event",     # can't derive event_category
        "event_time":     _now(),
        "schema_version": "v1.0.0",
        "tenant_id":      "acme-corp",
        "region":         "us-east-1",
        "trace_id":       _uuid(),
        "run_id":         _uuid(),
        "user_id":        "user-001",
    }),
]


# ══════════════════════════════════════════════════════════════════════════════
# STAGE 2 FAILURES — module JSON schema violation → schema_validation DLQ
# ══════════════════════════════════════════════════════════════════════════════

STAGE2_EVENTS: list[tuple[str, dict]] = [

    # tools.tool.* allOf rule: payload.tool_id is required — absent here
    ("tools", _base(
        "tools.tool.invoked",
        tool_id=None,
        payload={
            # tool_id missing → tools_schema.json allOf fails
            "version":        "1.0.0",
            "classification": "internal",
        },
    )),

    # tools.artifact.* allOf rule: artifact_type + version required — absent
    ("tools", _base(
        "tools.artifact.created",
        payload={
            # artifact_type and version missing → allOf fails
            "size_bytes": 1024,
        },
    )),

    # canvas event sent to memory topic — memory_schema.json enforces ^memory\.
    # canvas.* prefix fails the pattern check → Stage 2 DLQ
    ("memory", _base(
        "canvas.task.assign_failed",     # wrong prefix for memory topic
        payload={
            "recipient_user_id": "user-42",
            "actor_id":          "a-1",
            "actor_name":        "Bob",
            "project_id":        _uuid(),
            "project_name":      "Demo",
            "journey_id":        _uuid(),
            "phase_id":          _uuid(),
            "phase_name":        "Phase 1",
            "step_id":           _uuid(),
            "step_name":         "Step 1",
            "task_id":           _uuid(),
            "task_type":         "review",
            "target_user_id":    "user-99",
            "error_message":     "Assign failed",
        },
    )),

    # tools.tool.* sent with invocation_id that is not a string (type violation)
    ("tools", _base(
        "tools.tool.invoked",
        payload={
            "tool_id":        "tools.rfp.generateSummary",
            "invocation_id":  12345,    # should be string or null per schema
            "version":        "1.0.0",
        },
    )),

    # session.created sent to canvas topic — canvas_schema.json enforces ^canvas\.
    # "session.created" (no canvas. prefix) fails pattern check → Stage 2 DLQ
    ("canvas", _base(
        "session.created",
        payload={
            "recipient_user_id": _uuid(),
            "actor_id":          _uuid(),
            "actor_name":        "Alice",
            "chat_id":           _uuid(),
            "project_id":        _uuid(),
            "project_name":      "Q3 RFP Project",
            "session_type":      "co-pilot",
        },
    )),
]


# ══════════════════════════════════════════════════════════════════════════════
# STAGE 3 FAILURES — Pydantic payload model violation → schema_validation DLQ
# (sub_stage = payload_schema)
# ══════════════════════════════════════════════════════════════════════════════

STAGE3_EVENTS: list[tuple[str, dict]] = [

    # memory.ingestion.completed — missing required: chunk_count, total_latency_ms
    ("memory", _base(
        "memory.ingestion.completed",
        payload={
            "ingestion_id": _uuid(),
            # chunk_count missing
            # total_latency_ms missing
            "classification_context": "legal",
            "language": "en",
        },
    )),

    # memory.ingestion.failed — missing required: failed_step, error
    ("memory", _base(
        "memory.ingestion.failed",
        status="failure",
        payload={
            "ingestion_id": _uuid(),
            # failed_step missing
            # error missing
            "retry_count": 3,
        },
    )),

    # memory.retrieval.completed — missing required: query_hash, result_count, total_latency_ms
    ("memory", _base(
        "memory.retrieval.completed",
        payload={
            "cache_used": True,
            # query_hash missing
            # result_count missing
            # total_latency_ms missing
        },
    )),

    # canvas.session.created — missing required: actor_id, actor_name, chat_id, project_id, project_name, session_type
    ("canvas", _base(
        "canvas.session.created",
        payload={
            "recipient_user_id": _uuid(),
            # All other required fields missing
        },
    )),

    # canvas.journey_step.added — missing required: journey_id, phase_id, step_id, step_name, step_index
    ("canvas", _base(
        "canvas.journey_step.added",
        payload={
            "recipient_user_id": _uuid(),
            "actor_id":          _uuid(),
            "actor_name":        "Alice",
            "project_id":        _uuid(),
            "project_name":      "Demo",
            "phase_name":        "Phase 1",
            # journey_id, phase_id, step_id, step_name, step_index missing
        },
    )),

    # tools.tool.registered — missing required: version, registration_type, registered_by
    ("tools", _base(
        "tools.tool.registered",
        payload={
            "tool_id":   "tools.rfp.generateSummary",
            "schema_uri": "https://schemas.example.com/tool/v1",
            # version, registration_type, registered_by missing
        },
    )),

    # memory.ingestion.dlq.routed — missing required: retry_count, dlq_topic, last_error
    ("memory", _base(
        "memory.ingestion.dlq.routed",
        payload={
            "ingestion_id": _uuid(),
            # retry_count, max_retries, dlq_topic, last_error missing
        },
    )),
]


# ══════════════════════════════════════════════════════════════════════════════
# Producer
# ══════════════════════════════════════════════════════════════════════════════

def _delivery_report(err, msg):
    if err:
        print(f"  ✗ Delivery failed [{msg.topic()}]: {err}")
    else:
        print(f"  → Delivered to {msg.topic()} [partition {msg.partition()}, offset {msg.offset()}]")


def produce(events: list[tuple[str, dict]], label: str) -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP})

    print(f"\n{'═' * 60}")
    print(f"  {label}  ({len(events)} events)")
    print(f"{'═' * 60}")

    for topic, event in events:
        key   = event.get("event_type", "unknown")
        value = json.dumps(event).encode()
        print(f"\n  [{topic}] {event.get('event_type', '—')}")
        producer.produce(topic, key=key.encode(), value=value, callback=_delivery_report)
        producer.poll(0)

    producer.flush(timeout=10)


# ══════════════════════════════════════════════════════════════════════════════
# DLQ watcher — reads messages from {module}.dlq
# ══════════════════════════════════════════════════════════════════════════════

def watch_dlq(module: str, timeout_s: int = 20) -> None:
    topic = f"{module}.dlq"
    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           f"dlq-watcher-{uuid.uuid4()}",
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])

    print(f"\n{'═' * 60}")
    print(f"  Watching DLQ: {topic}  (timeout {timeout_s}s)")
    print(f"{'═' * 60}\n")

    deadline = time.time() + timeout_s
    received = 0

    try:
        while time.time() < deadline:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"  Consumer error: {msg.error()}")
                continue

            received += 1
            try:
                envelope = json.loads(msg.value().decode())
                stage      = envelope.get("rejection_stage", "—")
                err_type   = envelope.get("error_type", "—")
                err_detail = envelope.get("error_detail", "—")[:120]
                orig_type  = (envelope.get("original_event") or {}).get("event_type", "—")
                print(f"  ┌─ DLQ message #{received}")
                print(f"  │  original_event.event_type : {orig_type}")
                print(f"  │  rejection_stage           : {stage}")
                print(f"  │  error_type                : {err_type}")
                print(f"  └─ error_detail              : {err_detail}")
                print()
            except Exception as e:
                print(f"  Could not parse DLQ message: {e}")
    finally:
        consumer.close()

    print(f"  Total DLQ messages received: {received}")


# ══════════════════════════════════════════════════════════════════════════════
# Main
# ══════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="Control Tower test event producer")
    parser.add_argument(
        "--scenario",
        choices=["valid", "stage1", "stage2", "stage3", "all"],
        default="all",
        help="Which scenario group to produce (default: all)",
    )
    parser.add_argument(
        "--watch-dlq",
        metavar="MODULE",
        choices=["hub", "tools", "canvas", "connectors", "memory", "marketplace"],
        help="Instead of producing, watch the DLQ for a specific module",
    )
    parser.add_argument(
        "--dlq-timeout",
        type=int,
        default=20,
        help="Seconds to watch the DLQ before exiting (default: 20)",
    )
    args = parser.parse_args()

    if args.watch_dlq:
        watch_dlq(args.watch_dlq, timeout_s=args.dlq_timeout)
        return

    if args.scenario in ("valid", "all"):
        produce(VALID_EVENTS, "✅  VALID — should insert into {module}_event_details")

    if args.scenario in ("stage1", "all"):
        produce(STAGE1_EVENTS, "❌  STAGE 1 FAILURES — envelope_validation → DLQ")

    if args.scenario in ("stage2", "all"):
        produce(STAGE2_EVENTS, "❌  STAGE 2 FAILURES — module_schema → DLQ")

    if args.scenario in ("stage3", "all"):
        produce(STAGE3_EVENTS, "❌  STAGE 3 FAILURES — payload_schema → DLQ")

    print("\n✔ All events published. Allow ~5 seconds for batch commit, then verify.\n")


if __name__ == "__main__":
    main()
