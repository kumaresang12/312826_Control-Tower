import json
import uuid
import time
import sys
import os
from datetime import datetime, timezone

# Add src to path
current_dir = os.path.dirname(os.path.abspath(__file__))
src_path = os.path.join(current_dir, "..", "..", "src")
sys.path.append(src_path)

from confluent_kafka import Producer
from reinvention_ai_control_tower.config import settings


def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def produce_test_events(count=5):
    # Use 127.0.0.1 for local connection to Docker Kafka
    # If settings.KAFKA_BOOTSTRAP_SERVERS is already an IP, no replacement happens
    bootstrap_servers = settings.KAFKA_BOOTSTRAP_SERVERS.replace("localhost", "127.0.0.1").replace("kafka:9092", "127.0.0.1:9092")
    
    print(f"Connecting to Kafka at: {bootstrap_servers}")
    print("If this hangs, check if Kafka is running and reachable on this port.")
    
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'client.id': 'test-producer-host',
        'socket.timeout.ms': 5000,
        'message.timeout.ms': 10000,
    }
    
    try:
        producer = Producer(conf)
    except Exception as e:
        print(f"Failed to create producer: {e}")
        return

    # Define event types and their corresponding topics (simple product names)
    # Format: (topic, event_type)
    events = [
        ("hub", "hub.run.created"), 
        ("hub", "hub.step.started"), 
        ("hub", "hub.budget.exceeded"),          # Trigger
        ("canvas", "canvas.document.created"), 
        ("tools", "tools.tool.invoked"), 
        ("tools", "tools.export.denied"),          # Trigger
        ("connectors", "connectors.call.started"),
        ("connectors", "connectors.policy.denied")      # Trigger
    ]
    
    try:
        for i in range(count):
            # Select topic and event type
            topic, event_type = events[i % len(events)]
            
            trace_id = str(uuid.uuid4())
            run_id = str(uuid.uuid4())
            
            # Randomly inject errors and latency for anomaly testing
            import random
            is_error = random.random() < 0.2  # 20% error rate
            is_slow = random.random() < 0.2   # 20% slow requests
            
            payload = {
                "status": "error" if is_error else "completed",
                "latency_ms": 1500 if is_slow else 150,  # 1.5s > 0.5s threshold
                "token_usage": {"total_tokens": 100}
            }
            
            if is_error:
                payload["error_code"] = "SIMULATED_ERROR"
                payload["error_message"] = "Simulated anomaly for testing"

            if event_type.startswith("tools."):
                payload["tool_id"] = "tool-123"
            if event_type.startswith("connectors."):
                payload["connector_id"] = "connector-abc"
            if event_type.startswith("hub."):
                payload["workflow_id"] = str(uuid.uuid4())
            if event_type.startswith("canvas."):
                payload["document_id"] = str(uuid.uuid4())
            if "memory" in event_type: # event_id handles memory events if needed
                 payload["memory_id"] = str(uuid.uuid4())
            if "marketplace" in event_type:
                 payload["asset_id"] = "asset-xyz"

            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": event_type,
                "event_time": datetime.now(timezone.utc).isoformat(),
                "schema_version": "v1.0.0",
                "tenant_id": "tenant-test",
                "region": "us-east-1",
                "trace_id": trace_id,
                "run_id": run_id,
                "actor": {"user_id": "test-user", "actor_type": "user"},
                "payload": payload
            }

            print(f"Producing event {i+1}/{count} (type: {event_type}) to topic: {topic}...")
            producer.produce(
                topic,
                key=event["event_id"],
                value=json.dumps(event).encode("utf-8"),
                callback=delivery_report
            )
            time.sleep(0.1)
        
        print("\nFlushing pending messages...")
        producer.flush(timeout=5)
        
    except KeyboardInterrupt:
        print("\nStopping producer...")
    except Exception as e:
        print(f"Error during production: {e}")

if __name__ == "__main__":
    produce_test_events(10)
    print("\nProduction run finished.")


