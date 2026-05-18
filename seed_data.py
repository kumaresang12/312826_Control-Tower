"""
Seed script — generates real activity across Kafka, Redis, and PostgreSQL
so that all three Grafana dashboards show live data.

Run inside the API container:
    docker compose exec api python seed_data.py

What it does:
  1. Publishes 60 valid events across all 6 Kafka topics
     → consumers write rows to event_fact + module detail tables
     → PostgreSQL shows inserts, transactions, active connections
  2. Writes and reads 200 Redis keys with TTLs
     → Redis dashboard shows commands/sec, memory, hit rate
  3. Runs 10 analytical queries directly on control_tower_db
     → PostgreSQL shows sequential scans, index hits, cache usage
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

# ── 1. Kafka ──────────────────────────────────────────────────────────────────

from confluent_kafka import Producer

KAFKA_BROKER = "control-tower-kafka:9092"

EVENTS_PER_TOPIC = 10

TOPIC_EVENTS = {
    "tools": [
        {
            "event_type": "tools.tool.invoked",
            "status": "success",
            "latency_ms": random.randint(80, 400),
            "tool_id": f"tool-{random.randint(1,5)}",
            "payload": {"version": "1.0.0", "classification": "Internal", "artifact_type": "structured_json"},
        },
        {
            "event_type": "tools.tool.completed",
            "status": "success",
            "latency_ms": random.randint(200, 800),
            "tool_id": f"tool-{random.randint(1,5)}",
            "artifact_id": str(uuid.uuid4()),
            "payload": {"tool_version": "1.0.0", "confidence_score": round(random.uniform(0.7, 0.99), 2)},
        },
        {
            "event_type": "tools.tool.failed",
            "status": "failure",
            "latency_ms": random.randint(1000, 5000),
            "tool_id": f"tool-{random.randint(1,5)}",
            "payload": {"tool_version": "1.0.0", "error_message": "MCP timeout", "retry_count": 2},
        },
    ],
    "memory": [
        {
            "event_type": "memory.ingestion.completed",
            "status": "success",
            "latency_ms": random.randint(500, 3000),
            "payload": {"ingestion_id": f"ing-{uuid.uuid4().hex[:8]}", "chunk_count": random.randint(10, 100), "total_latency_ms": 2800, "classification_context": "SOP", "language": "EN"},
        },
        {
            "event_type": "memory.retrieval.completed",
            "status": "success",
            "latency_ms": random.randint(200, 1500),
            "payload": {"query_hash": f"sha256:{uuid.uuid4().hex}", "result_count": random.randint(3, 10), "cache_used": random.choice([True, False]), "total_latency_ms": 900},
        },
        {
            "event_type": "memory.retrieval.cache.hit",
            "status": "success",
            "latency_ms": random.randint(5, 30),
            "payload": {"query_hash": f"sha256:{uuid.uuid4().hex}", "cache_latency_ms": 12},
        },
    ],
    "hub": [
        {
            "event_type": "hub.workflow.started",
            "status": "success",
            "latency_ms": None,
            "payload": {"workflow_name": "rfp_pipeline", "workflow_type": "agentic", "step_count": 5},
        },
        {
            "event_type": "hub.workflow.completed",
            "status": "success",
            "latency_ms": random.randint(5000, 30000),
            "payload": {"workflow_name": "rfp_pipeline", "steps_executed": 5, "total_tokens_used": random.randint(5000, 20000)},
        },
        {
            "event_type": "hub.workflow.failed",
            "status": "failure",
            "latency_ms": random.randint(1000, 10000),
            "payload": {"workflow_name": "rfp_pipeline", "failed_step": "memory_retrieval", "retry_count": 1},
        },
    ],
    "canvas": [
        {
            "event_type": "project.created",
            "status": "success",
            "latency_ms": random.randint(50, 200),
            "payload": {"actor_name": "Anita", "project_name": f"Project-{random.randint(100,999)}", "owner_user_id": "user-001"},
        },
        {
            "event_type": "session.created",
            "status": "success",
            "latency_ms": random.randint(30, 150),
            "payload": {"actor_name": "Anita", "project_name": "Bluewave", "session_title": "Strategy Session", "session_type": "planning", "chat_id": f"chat-{uuid.uuid4().hex[:8]}"},
        },
        {
            "event_type": "journey.created",
            "status": "success",
            "latency_ms": random.randint(40, 180),
            "payload": {"actor_name": "Anita", "project_name": "Bluewave", "chat_id": f"chat-{uuid.uuid4().hex[:8]}", "phase_count": 3},
        },
    ],
    "connectors": [
        {
            "event_type": "connectors.sync.completed",
            "status": "success",
            "latency_ms": random.randint(2000, 8000),
            "connector_id": f"connector-sfdc-{random.randint(1,3)}",
            "payload": {"connector_name": "salesforce_crm", "records_fetched": random.randint(500, 2000), "byte_count": random.randint(1000000, 10000000), "null_rate": round(random.uniform(0.01, 0.05), 3)},
        },
        {
            "event_type": "connectors.sync.failed",
            "status": "failure",
            "latency_ms": random.randint(1000, 5000),
            "connector_id": f"connector-sfdc-{random.randint(1,3)}",
            "payload": {"connector_name": "salesforce_crm", "error_message": "API rate limit exceeded", "retry_count": 3},
        },
        {
            "event_type": "connectors.connector.rate_limited",
            "status": "failure",
            "latency_ms": None,
            "connector_id": f"connector-sfdc-{random.randint(1,3)}",
            "payload": {"connector_name": "salesforce_crm", "retry_after_seconds": 60, "requests_this_window": 1000},
        },
    ],
    "marketplace": [
        {
            "event_type": "marketplace.asset.installed",
            "status": "success",
            "latency_ms": random.randint(500, 2000),
            "payload": {"asset_name": "rfp-summarizer", "asset_version": "2.1.0", "installed_by": "user-001"},
        },
        {
            "event_type": "marketplace.asset.updated",
            "status": "success",
            "latency_ms": random.randint(300, 1500),
            "payload": {"asset_name": "rfp-summarizer", "from_version": "2.0.0", "to_version": "2.1.0"},
        },
        {
            "event_type": "marketplace.asset.uninstalled",
            "status": "success",
            "latency_ms": random.randint(100, 500),
            "payload": {"asset_name": "legacy-connector", "uninstalled_by": "user-002", "reason": "deprecated"},
        },
    ],
}

TENANT_ID = "acme-corp"
REGION = "us-east-1"

def _make_envelope(topic: str, event_def: dict) -> dict:
    run_id = str(uuid.uuid4())
    envelope = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_def["event_type"],
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "1.0.0",
        "tenant_id": TENANT_ID,
        "region": REGION,
        "trace_id": uuid.uuid4().hex,
        "run_id": run_id,
        "actor_type": random.choice(["user", "system"]),
        "user_id": f"user-{random.randint(1, 10):03d}",
    }
    if event_def.get("status"):
        envelope["status"] = event_def["status"]
    if event_def.get("latency_ms") is not None:
        envelope["latency_ms"] = event_def["latency_ms"]
    if event_def.get("tool_id"):
        envelope["tool_id"] = event_def["tool_id"]
    if event_def.get("artifact_id"):
        envelope["artifact_id"] = event_def["artifact_id"]
    if event_def.get("connector_id"):
        envelope["connector_id"] = event_def["connector_id"]
    if event_def.get("payload"):
        envelope["payload"] = event_def["payload"]
    return envelope


def publish_kafka_events():
    print("\n── Kafka: publishing events ──────────────────────────────")
    producer = Producer({"bootstrap.servers": KAFKA_BROKER})
    total = 0
    for topic, event_templates in TOPIC_EVENTS.items():
        for _ in range(EVENTS_PER_TOPIC):
            template = random.choice(event_templates)
            # Re-randomise latency each iteration
            template = dict(template)
            if template.get("latency_ms") is not None:
                template["latency_ms"] = random.randint(50, 5000)
            envelope = _make_envelope(topic, template)
            producer.produce(
                topic,
                key=TENANT_ID,
                value=json.dumps(envelope).encode(),
            )
            total += 1
        producer.flush()
        print(f"  {topic:<15} {EVENTS_PER_TOPIC} events published")
    print(f"  Total: {total} events across {len(TOPIC_EVENTS)} topics")


# ── 2. Redis ──────────────────────────────────────────────────────────────────

import redis as redis_lib

REDIS_URL = "redis://control-tower-redis:6379/0"
NUM_REDIS_OPS = 200

def exercise_redis():
    print("\n── Redis: writing and reading keys ──────────────────────")
    r = redis_lib.from_url(REDIS_URL, decode_responses=True)

    # Write keys with TTL
    for i in range(NUM_REDIS_OPS):
        key = f"seed:tenant:{TENANT_ID}:query:{uuid.uuid4().hex[:8]}"
        value = json.dumps({"result_count": random.randint(1, 20), "cached_at": datetime.now(timezone.utc).isoformat()})
        r.setex(key, 300, value)  # 5-minute TTL

    # Read back (generates cache hits)
    keys = r.keys(f"seed:tenant:{TENANT_ID}:query:*")
    hits = 0
    for key in keys[:100]:
        if r.get(key):
            hits += 1

    # Pipeline burst (shows commands/sec spike in Grafana)
    pipe = r.pipeline()
    for i in range(100):
        pipe.incr(f"seed:counter:{i % 10}")
    pipe.execute()

    # Hash operations (shows different command types)
    r.hset("seed:summary", mapping={
        "total_events": str(NUM_REDIS_OPS),
        "tenant": TENANT_ID,
        "seeded_at": datetime.now(timezone.utc).isoformat(),
    })

    print(f"  Wrote {NUM_REDIS_OPS} keys with TTL")
    print(f"  Read {hits} keys back (cache hits)")
    print(f"  Ran 100-command pipeline burst")
    r.close()


# ── 3. PostgreSQL ─────────────────────────────────────────────────────────────

import asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

DB_URL = "postgresql+asyncpg://user:pass@control-tower-timescaledb:5432/control_tower_db"

ANALYTICAL_QUERIES = [
    "SELECT COUNT(*) FROM event_fact",
    "SELECT module_name, COUNT(*) FROM event_fact GROUP BY module_name",
    "SELECT event_type, AVG(latency_ms) FROM event_fact WHERE latency_ms IS NOT NULL GROUP BY event_type ORDER BY AVG(latency_ms) DESC LIMIT 10",
    "SELECT tenant_id, status, COUNT(*) FROM event_fact GROUP BY tenant_id, status",
    "SELECT DATE_TRUNC('hour', event_time) AS hour, COUNT(*) FROM event_fact GROUP BY hour ORDER BY hour DESC LIMIT 24",
    "SELECT * FROM event_fact ORDER BY event_time DESC LIMIT 50",
    "SELECT COUNT(*) FROM tools_event_details",
    "SELECT COUNT(*) FROM memory_event_details",
    "SELECT action, COUNT(*) FROM tools_event_details GROUP BY action",
    "SELECT operation, COUNT(*) FROM memory_event_details GROUP BY operation ORDER BY COUNT(*) DESC",
]

async def exercise_postgres():
    print("\n── PostgreSQL: running analytical queries ────────────────")
    engine = create_async_engine(DB_URL, pool_size=5)
    async with engine.connect() as conn:
        for i, query in enumerate(ANALYTICAL_QUERIES, 1):
            try:
                result = await conn.execute(sa.text(query))
                rows = result.fetchall()
                print(f"  Query {i:02d}: {len(rows)} rows — {query[:60]}…")
            except Exception as e:
                print(f"  Query {i:02d}: skipped ({e})")
    await engine.dispose()


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 60)
    print("Control Tower — seed data generator")
    print("=" * 60)

    publish_kafka_events()
    exercise_redis()
    asyncio.run(exercise_postgres())

    print("\n── Done ──────────────────────────────────────────────────")
    print("Wait 10–15s for consumers to process Kafka events, then")
    print("refresh Grafana dashboards. Set time range to 'Last 15 min'.")
    print("=" * 60)
