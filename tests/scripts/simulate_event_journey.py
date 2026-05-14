
import asyncio
import json
import uuid
import time
import os
import sys
import logging
from datetime import datetime, timezone
import boto3
from botocore.client import Config

# Add src to path
current_dir = os.path.dirname(os.path.abspath(__file__))
src_path = os.path.join(current_dir, "..", "..", "src")
sys.path.append(src_path)

from confluent_kafka import Producer
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy import text
from reinvention_ai_control_tower.config import settings

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("simulation")

KAFKA_BROKER = settings.KAFKA_BOOTSTRAP_SERVERS
DB_URL = settings.DATABASE_URL
S3_ENDPOINT = settings.S3_ENDPOINT_URL
S3_ACCESS_KEY = settings.AWS_ACCESS_KEY_ID
S3_SECRET_KEY = settings.AWS_SECRET_ACCESS_KEY
S3_BUCKET = settings.S3_BUCKET

def get_producer():
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'client.id': 'simulation-script',
        'socket.timeout.ms': 5000,
    }
    return Producer(conf)

def delivery_report(err, msg):
    if err:
        logger.error(f"Message delivery failed: {err}")

def print_table(headers, rows):
    # Calculate column widths
    col_widths = [len(h) for h in headers]
    for row in rows:
        for i, val in enumerate(row):
            col_widths[i] = max(col_widths[i], len(str(val)))
    
    # Format string
    fmt = " | ".join([f"{{:<{w}}}" for w in col_widths])
    separator = "-+-".join(["-" * w for w in col_widths])
    
    # Print
    print(fmt.format(*headers))
    print(separator)
    for row in rows:
        print(fmt.format(*[str(val) for val in row]))
    print()

async def verify_events_in_db(trace_id: str, expected_count: int):
    """Verify that events for the trace reached the database."""
    logger.info(f"Verifying trace {trace_id} in database...")
    
    engine = create_async_engine(DB_URL)
    
    async with engine.begin() as conn:
        # Retry logic for eventual consistency
        for i in range(10):
            result = await conn.execute(
                                text(
                                        """
                                        SELECT
                                            f.event_type,
                                            f.status,
                                            f.latency_ms,
                                            f.region,
                                            f.actor_type,
                                            f.user_id,
                                            f.module_name,
                                            t.payload AS tools_payload,
                                            c.payload AS connectors_payload,
                                            h.payload AS hub_payload,
                                            ca.payload AS canvas_payload,
                                            m.payload AS memory_payload
                                        FROM event_fact f
                                        LEFT JOIN tools_event_details t
                                            ON f.event_id = t.event_id AND f.event_time = t.event_time
                                        LEFT JOIN connectors_event_details c
                                            ON f.event_id = c.event_id AND f.event_time = c.event_time
                                        LEFT JOIN hub_event_details h
                                            ON f.event_id = h.event_id AND f.event_time = h.event_time
                                        LEFT JOIN canvas_event_details ca
                                            ON f.event_id = ca.event_id AND f.event_time = ca.event_time
                                        LEFT JOIN memory_event_details m
                                            ON f.event_id = m.event_id AND f.event_time = m.event_time
                                        WHERE f.trace_id = :trace_id
                                        ORDER BY f.event_time
                                        """
                                ),
                {"trace_id": trace_id}
            )
            rows = result.fetchall()
            
            if len(rows) >= expected_count:
                break
            
            logger.info(f"Found {len(rows)}/{expected_count} events. Retrying in 1s...")
            await asyncio.sleep(1.0)
            
    await engine.dispose()
    
    logger.info(f"\nCaptured Events for Trace {trace_id}:")
    
    table_rows = []
    for i, row in enumerate(rows, 1):
        # Identify details
        details = ""
        payload = {}
        if row.module_name == "tools":
            payload = row.tools_payload or {}
        elif row.module_name == "connectors":
            payload = row.connectors_payload or {}
        elif row.module_name == "hub":
            payload = row.hub_payload or {}
        elif row.module_name == "canvas":
            payload = row.canvas_payload or {}
        elif row.module_name == "memory":
            payload = row.memory_payload or {}
        
        if row.event_type == "hub.run.completed":
            details = f"Tokens: {payload.get('output_tokens', '?')}"
        elif row.event_type == "connectors.call.completed":
            details = f"Latency: {payload.get('latency_ms', '?')}ms"
        elif row.event_type == "tools.tool.completed":
            details = f"Latency: {payload.get('latency_ms', '?')}ms"
        elif row.event_type == "tools.artifact.created":
            details = f"Artifact: {payload.get('artifact_id', '?')}"
        elif row.event_type == "canvas.document.updated":
             details = f"Document: {payload.get('document_id', '?')}"
        
        actor_info = f"{row.actor_type}:{row.user_id}"

        table_rows.append([
            i, 
            row.event_type, 
            row.status, 
            row.region,
            actor_info,
            details
        ])
        
    print_table(["Step", "Event Type", "Status", "Region", "Actor", "Details"], table_rows)
    
    if len(rows) != expected_count:
        logger.error(f"Verification Failed! Expected {expected_count} events, found {len(rows)}")
    else:
        logger.info("Verification Successful: All events captured.")

async def verify_events_in_s3(trace_id: str, expected_count: int):
    """Verify that events for the trace reached S3."""
    logger.info(f"\nVerifying trace {trace_id} in S3...")
    
    s3 = boto3.client('s3',
                      endpoint_url=S3_ENDPOINT,
                      aws_access_key_id=S3_ACCESS_KEY,
                      aws_secret_access_key=S3_SECRET_KEY,
                      config=Config(signature_version='s3v4'),
                      region_name='us-east-1')
    
    found_count = 0
    
    # List objects in the raw events bucket
    # Note: Structure is usually YYYY/MM/DD/event_id.json or similar.
    # Since we don't know the exact path easily without scanning, we'll scan recent.
    # Limitation: This might be slow if bucket is huge, but fine for simulation.
    
    try:
        paginator = s3.get_paginator('list_objects_v2')
        pages = paginator.paginate(Bucket=S3_BUCKET)
        
        found_events = []
        
        for page in pages:
            if 'Contents' not in page:
                continue
                
            for obj in page['Contents']:
                # Read object
                resp = s3.get_object(Bucket=S3_BUCKET, Key=obj['Key'])
                content = json.loads(resp['Body'].read())
                
                if content.get('trace_id') == trace_id:
                    found_count += 1
                    found_events.append(content['event_type'])
        
        logger.info(f"Found {found_count}/{expected_count} events in S3.")
        logger.info(f"Events in S3: {found_events}")
        
        if found_count != expected_count:
             logger.error(f"S3 Verification Failed! Expected {expected_count}, found {found_count}")
        else:
             logger.info("S3 Verification Successful.")
             
    except Exception as e:
        logger.error(f"Failed to verify S3: {e}")

async def simulate_service_call(producer, service_name, event_type, payload, correlation_ids, region="us-east-1", tenant_id="tenant-simulation"):
    """Simulate a service emitting an event."""
    event_id = str(uuid.uuid4())
    event_id = str(uuid.uuid4())
    
    event = {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": datetime.now(timezone.utc).isoformat(),
        "schema_version": "v1.0.0",
        "tenant_id": tenant_id,
        "region": region,
        "trace_id": correlation_ids.get("trace_id"),
        "run_id": correlation_ids.get("run_id"),
        "step_id": correlation_ids.get("step_id"),
        "actor": {"user_id": "sim-user", "actor_type": "user"},
        "payload": payload
    }
    
    # Send to Kafka
    producer.produce(
        event_type, # Topic = Event Type for granularity
        key=event_id,
        value=json.dumps(event).encode('utf-8'),
        callback=delivery_report
    )
    producer.poll(0)
    
    # Simulate processing time
    await asyncio.sleep(0.1) 
    return event

async def run_journey(region: str, tenant_id: str):
    producer = get_producer()
    
    # Correlation Identifiers
    trace_id = str(uuid.uuid4())
    run_id = str(uuid.uuid4())
    step_id = str(uuid.uuid4())
    
    ids = {"trace_id": trace_id, "run_id": run_id, "step_id": step_id}
    
    logger.info(f"Starting Journey for Region: {region} | Tenant: {tenant_id}")
    
    # 1. Canvas: Document Created
    await simulate_service_call(producer, "Canvas", "canvas.document.created", 
                              {"document_id": str(uuid.uuid4()), "operation": "create"}, ids, region, tenant_id)
    
    # 2. Hub: Run Created
    await simulate_service_call(producer, "Hub", "hub.run.created", 
                              {"workflow_id": str(uuid.uuid4()), "status": "pending"}, ids, region, tenant_id)
    
    # 3. Hub: Step Started
    await simulate_service_call(producer, "Hub", "hub.step.started", 
                              {"step_name": "data-gathering", "status": "running"}, ids, region, tenant_id)
    
    # 4. Connectors: Call Started
    await simulate_service_call(producer, "Connectors", "connectors.call.started", 
                              {"connector_id": "jira", "operation": "fetch"}, ids, region, tenant_id)
    
    # 5. Connectors: Call Completed
    await simulate_service_call(producer, "Connectors", "connectors.call.completed", 
                              {"connector_id": "jira", "status": "success", "latency_ms": 120}, ids, region, tenant_id)
    
    # 6. Tools: Tool Invoked
    await simulate_service_call(producer, "Tools", "tools.tool.invoked", 
                              {"tool_id": "summarizer", "input_tokens": 500}, ids, region, tenant_id)
    
    # 7. Memory: Search
    memory_id = str(uuid.uuid4())
    await simulate_service_call(producer, "Memory", "memory.search.executed", 
                              {"memory_id": memory_id, "query": "context", "latency_ms": 15}, ids, region, tenant_id)
    
    # 8. Tools: Tool Completed
    await simulate_service_call(producer, "Tools", "tools.tool.completed", 
                              {"tool_id": "summarizer", "output_tokens": 100, "status": "success", "latency_ms": 450}, ids, region, tenant_id)

    # 9. Hub: Step Completed
    await simulate_service_call(producer, "Hub", "hub.step.completed", 
                              {"status": "success", "total_tokens": 600}, ids, region, tenant_id)
    
    # 10. Hub: Run Completed
    await simulate_service_call(producer, "Hub", "hub.run.completed", 
                              {"status": "completed", "latency_ms": 2500, "output_tokens": 100, "total_tokens": 600}, ids, region, tenant_id)

    logger.info(f"events produced for {region}. Flushing...")
    producer.flush()
    
    # Verify in DB
    await verify_events_in_db(trace_id, expected_count=10)
    
    # Verify in S3
    await verify_events_in_s3(trace_id, expected_count=10)

async def test_invalid_tenant():
    """Negative Config Test: Ensure invalid tenant IDs are rejected."""
    logger.info("\nRunning Negative Test: Invalid Tenant ID Validation...")
    producer = get_producer()
    trace_id = str(uuid.uuid4())
    ids = {"trace_id": trace_id}
    
    # Produce event with invalid tenant
    # Tenant regex is ^[a-zA-Z0-9-]{3,64}$
    invalid_tenant = "bad_tenant!@#" 
    
    await simulate_service_call(producer, "Canvas", "canvas.document.created", 
                              {"document_id": "doc-1", "operation": "create"}, ids, 
                              region="us-east-1", tenant_id=invalid_tenant)
    
    producer.flush()
    
    # Verify it is NOT in the database
    logger.info(f"Verifying rejection for trace {trace_id}...")
    engine = create_async_engine(DB_URL)
    
    async with engine.begin() as conn:
        # Give it a moment to potentially be processed (and rejected)
        await asyncio.sleep(2.0)
        
        result = await conn.execute(
            text("SELECT count(*) FROM event_fact WHERE trace_id = :trace_id"),
            {"trace_id": trace_id}
        )
        count = result.scalar()
        
    await engine.dispose()
    
    if count == 0:
        logger.info(f"Negative Test Passed: Event with tenant '{invalid_tenant}' was correctly rejected (DB Count: 0).")
    else:
        logger.error(f"Negative Test Failed: Invalid tenant event was stored! (DB Count: {count})")


async def run_simulation():
    # 1. Run for US Region
    await run_journey("us-east-1", "tenant-us")
    
    # 2. Run for EU Region
    await run_journey("eu-west-1", "tenant-eu")
    
    # 3. Run for Cross-Region Tenant (Same tenant, different regions)
    logger.info("\nRunning Cross-Region Tenant Simulation (tenant-global)...")
    await run_journey("ap-south-1", "tenant-global")
    await run_journey("us-west-2",  "tenant-global")
    
    # 4. Run Negative Validation Test
    await test_invalid_tenant()

if __name__ == "__main__":
    try:
        asyncio.run(run_simulation())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        logger.error(f"Simulation failed: {e}")
