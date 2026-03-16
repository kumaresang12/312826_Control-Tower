"""
Dual-Path Event Processing POC (Continuous Mode)
=================================================

This version runs CONTINUOUS event generation - keeps generating events
indefinitely until you stop it with Ctrl+C.

Perfect for:
- Long-running demos
- Testing Grafana dashboards with live data
- Observing TimescaleDB compression and retention policies
- Load testing the dual-path architecture

Usage:
  python3 dual_path_monitoring_poc_continuous.py

To stop:
  Press Ctrl+C

Author: Integration Hub Team
Date: February 17, 2026
"""

import time
import json
import uuid
import random
from datetime import datetime, timedelta
from typing import Dict, List, Optional
import threading
from collections import defaultdict

# Prometheus client
from prometheus_client import Counter, Gauge, Histogram, start_http_server, generate_latest

# PostgreSQL/TimescaleDB
try:
    import psycopg2
    from psycopg2.extras import execute_batch
    TIMESCALEDB_AVAILABLE = True
except ImportError:
    TIMESCALEDB_AVAILABLE = False
    print("⚠️  psycopg2 not installed. TimescaleDB path will be simulated.")


# ========================================
# CONFIGURATION
# ========================================

CONFIG = {
    'prometheus': {
        'port': 8000,
        'metrics_path': '/metrics'
    },
    'timescaledb': {
        'host': 'localhost',
        'port': 5433,
        'database': 'integration_hub',
        'user': 'hub_user',
        'password': 'hub_password'
    },
    'hub_runtime': {
        'event_rate': 5,  # Reduced to 5 events/sec for continuous mode
        'continuous_mode': True,  # Run forever
        'tenants': ['tenant_001', 'tenant_002', 'tenant_003'],
        'regions': ['us-east-1', 'us-west-2', 'eu-west-1'],
        'workflows': ['order_fulfillment_v2', 'payment_processing_v1', 'inventory_sync_v3'],
        'step_types': ['tool.call', 'connector.call', 'transform', 'policy.check']
    }
}


# ========================================
# PATH 1: PROMETHEUS METRICS EXPORTER
# ========================================

class PrometheusMetricsExporter:
    """In-process metrics exporter for Prometheus."""
    
    def __init__(self):
        # Run Metrics
        self.run_started_total = Counter(
            'hub_run_started_total',
            'Total number of runs started',
            ['tenant_id', 'region', 'workflow_id']
        )
        
        self.run_completed_total = Counter(
            'hub_run_completed_total',
            'Total number of runs completed',
            ['tenant_id', 'region', 'workflow_id', 'status']
        )
        
        self.run_duration_seconds = Histogram(
            'hub_run_duration_seconds',
            'Run execution duration in seconds',
            ['tenant_id', 'region', 'workflow_id', 'status'],
            buckets=(1, 5, 10, 30, 60, 120, 300, 600, 1800)
        )
        
        self.runs_active_gauge = Gauge(
            'hub_runs_active_gauge',
            'Number of currently running workflows',
            ['tenant_id', 'region', 'workflow_id']
        )
        
        # Step Metrics
        self.step_started_total = Counter(
            'hub_step_started_total',
            'Total number of steps started',
            ['tenant_id', 'region', 'workflow_id', 'step_type']
        )
        
        self.step_completed_total = Counter(
            'hub_step_completed_total',
            'Total number of steps completed',
            ['tenant_id', 'region', 'workflow_id', 'step_type', 'status']
        )
        
        self.events_processed_total = Counter(
            'hub_events_processed_total',
            'Total events processed',
            ['tenant_id', 'region', 'event_type']
        )
        
        print("✅ Prometheus Metrics Exporter initialized")
    
    def process_event(self, event: Dict):
        """Process a single event and update metrics"""
        event_type = event.get('event_type', '')
        
        if event_type == 'hub.run.started':
            self._handle_run_started(event)
        elif event_type in ['hub.run.completed', 'hub.run.failed']:
            self._handle_run_completed(event)
        elif event_type == 'hub.step.started':
            self._handle_step_started(event)
        elif event_type in ['hub.step.completed', 'hub.step.failed']:
            self._handle_step_completed(event)
        
        self.events_processed_total.labels(
            tenant_id=event['tenant_id'],
            region=event['region'],
            event_type=event_type
        ).inc()
    
    def _handle_run_started(self, event: Dict):
        labels = {
            'tenant_id': event['tenant_id'],
            'region': event['region'],
            'workflow_id': event['workflow_id']
        }
        self.run_started_total.labels(**labels).inc()
        self.runs_active_gauge.labels(**labels).inc()
    
    def _handle_run_completed(self, event: Dict):
        labels = {
            'tenant_id': event['tenant_id'],
            'region': event['region'],
            'workflow_id': event['workflow_id'],
            'status': event['status']
        }
        self.run_completed_total.labels(**labels).inc()
        
        gauge_labels = {k: v for k, v in labels.items() if k != 'status'}
        self.runs_active_gauge.labels(**gauge_labels).dec()
        
        duration_sec = event.get('duration_ms', 0) / 1000.0
        self.run_duration_seconds.labels(**labels).observe(duration_sec)
    
    def _handle_step_started(self, event: Dict):
        labels = {
            'tenant_id': event['tenant_id'],
            'region': event['region'],
            'workflow_id': event['workflow_id'],
            'step_type': event['step_type']
        }
        self.step_started_total.labels(**labels).inc()
    
    def _handle_step_completed(self, event: Dict):
        labels = {
            'tenant_id': event['tenant_id'],
            'region': event['region'],
            'workflow_id': event['workflow_id'],
            'step_type': event['step_type'],
            'status': event['status']
        }
        self.step_completed_total.labels(**labels).inc()


# ========================================
# PATH 2: TIMESCALEDB STORAGE
# ========================================

class TimescaleDBStorage:
    """Stores events in TimescaleDB for long-term analysis."""
    
    def __init__(self, config: Dict):
        self.config = config
        self.conn = None
        self.buffer = []
        self.buffer_size = 100
        self.initialized = False
        self.insert_count = 0
        
        if TIMESCALEDB_AVAILABLE:
            try:
                self._connect()
                self.initialized = True
                print("✅ TimescaleDB Storage initialized")
            except Exception as e:
                print(f"⚠️  TimescaleDB connection failed: {e}")
        else:
            print("⚠️  TimescaleDB not available - running in simulation mode")
    
    def _connect(self):
        """Connect to TimescaleDB"""
        self.conn = psycopg2.connect(
            host=self.config['host'],
            port=self.config['port'],
            database=self.config['database'],
            user=self.config['user'],
            password=self.config['password']
        )
        self.conn.autocommit = False
    
    def store_event(self, event: Dict):
        """Buffer event for batch insertion"""
        self.buffer.append(event)
        
        if len(self.buffer) >= self.buffer_size:
            self.flush()
    
    def flush(self):
        """Flush buffered events to database"""
        if not self.buffer:
            return
        
        if not self.initialized:
            self.buffer.clear()
            return
        
        run_events = []
        step_events = []
        
        for event in self.buffer:
            event_type = event.get('event_type', '')
            if event_type.startswith('hub.run.'):
                run_events.append(event)
            elif event_type.startswith('hub.step.'):
                step_events.append(event)
        
        cursor = self.conn.cursor()
        
        try:
            if run_events:
                for event in run_events:
                    event.setdefault('workflow_version', 1)
                    event.setdefault('duration_ms', None)
                    event.setdefault('error_code', None)
                    event.setdefault('error_message', None)
                    event.setdefault('metadata', '{}')
                
                run_sql = """
                    INSERT INTO hub_run_events (
                        event_time, tenant_id, region,
                        run_id, workflow_id, workflow_version,
                        event_type, status, duration_ms,
                        error_code, error_message,
                        metadata
                    ) VALUES (
                        %(timestamp)s, %(tenant_id)s, %(region)s,
                        %(run_id)s, %(workflow_id)s, %(workflow_version)s,
                        %(event_type)s, %(status)s, %(duration_ms)s,
                        %(error_code)s, %(error_message)s,
                        %(metadata)s::jsonb
                    )
                """
                execute_batch(cursor, run_sql, run_events, page_size=100)
            
            if step_events:
                for event in step_events:
                    event.setdefault('step_name', event.get('step_id', 'unknown'))
                    event.setdefault('duration_ms', None)
                    event.setdefault('error_code', None)
                    event.setdefault('error_message', None)
                    event.setdefault('metadata', '{}')
                
                step_sql = """
                    INSERT INTO hub_step_events (
                        event_time, tenant_id, region,
                        run_id, step_id, step_name, step_type,
                        event_type, status, duration_ms,
                        error_code, error_message,
                        metadata
                    ) VALUES (
                        %(timestamp)s, %(tenant_id)s, %(region)s,
                        %(run_id)s, %(step_id)s, %(step_name)s, %(step_type)s,
                        %(event_type)s, %(status)s, %(duration_ms)s,
                        %(error_code)s, %(error_message)s,
                        %(metadata)s::jsonb
                    )
                """
                execute_batch(cursor, step_sql, step_events, page_size=100)
            
            self.conn.commit()
            self.insert_count += 1
            
            # Print progress every 10 batches
            if self.insert_count % 10 == 0:
                print(f"✅ Inserted batch #{self.insert_count} ({len(self.buffer)} events)")
            
        except Exception as e:
            print(f"❌ Error inserting events: {e}")
            self.conn.rollback()
        finally:
            cursor.close()
            self.buffer.clear()
    
    def close(self):
        """Close database connection"""
        self.flush()
        if self.conn:
            self.conn.close()


# ========================================
# HUB RUNTIME SIMULATOR
# ========================================

class HubRuntimeSimulator:
    """Simulates Integration Hub runtime generating events continuously."""
    
    def __init__(self, config: Dict, metrics_exporter: PrometheusMetricsExporter,
                 db_storage: TimescaleDBStorage):
        self.config = config
        self.metrics_exporter = metrics_exporter
        self.db_storage = db_storage
        self.run_count = 0
        print("✅ Hub Runtime Simulator initialized")
    
    def generate_event(self, event_type: str, **kwargs) -> Dict:
        """Generate a canonical event"""
        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': event_type,
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'tenant_id': kwargs.get('tenant_id'),
            'region': kwargs.get('region'),
        }
        event.update(kwargs)
        
        if 'metadata' in event and isinstance(event['metadata'], dict):
            event['metadata'] = json.dumps(event['metadata'])
        
        return event
    
    def emit_event(self, event: Dict):
        """Emit event to both paths"""
        self.metrics_exporter.process_event(event)
        self.db_storage.store_event(event)
    
    def simulate_run(self, tenant_id: str, region: str, workflow_id: str):
        """Simulate a complete workflow run"""
        run_id = str(uuid.uuid4())
        started_at = datetime.utcnow()
        
        # RUN STARTED
        event = self.generate_event(
            'hub.run.started',
            tenant_id=tenant_id,
            region=region,
            run_id=run_id,
            workflow_id=workflow_id,
            workflow_version=1,
            status='running',
            metadata={}
        )
        self.emit_event(event)
        
        # Simulate 3-5 steps
        num_steps = random.randint(3, 5)
        all_steps_success = True
        
        for step_index in range(num_steps):
            step_id = str(uuid.uuid4())
            step_type = random.choice(self.config['step_types'])
            
            # STEP STARTED
            event = self.generate_event(
                'hub.step.started',
                tenant_id=tenant_id,
                region=region,
                run_id=run_id,
                workflow_id=workflow_id,
                step_id=step_id,
                step_type=step_type,
                status='running',
                metadata={}
            )
            self.emit_event(event)
            
            time.sleep(random.uniform(0.05, 0.2))  # Faster for continuous mode
            
            success = random.random() > 0.10
            status = 'success' if success else 'failed'
            
            # STEP COMPLETED
            event = self.generate_event(
                'hub.step.completed' if success else 'hub.step.failed',
                tenant_id=tenant_id,
                region=region,
                run_id=run_id,
                workflow_id=workflow_id,
                step_id=step_id,
                step_type=step_type,
                status=status,
                duration_ms=random.randint(50, 1000),
                error_code='EXECUTION_ERROR' if not success else None,
                metadata={}
            )
            self.emit_event(event)
            
            if not success:
                all_steps_success = False
                break
        
        # RUN COMPLETED
        completed_at = datetime.utcnow()
        duration_ms = int((completed_at - started_at).total_seconds() * 1000)
        status = 'success' if all_steps_success else 'failed'
        
        event = self.generate_event(
            'hub.run.completed' if all_steps_success else 'hub.run.failed',
            tenant_id=tenant_id,
            region=region,
            run_id=run_id,
            workflow_id=workflow_id,
            workflow_version=1,
            duration_ms=duration_ms,
            status=status,
            error_code='STEP_FAILED' if not all_steps_success else None,
            metadata={}
        )
        self.emit_event(event)
        
        self.run_count += 1
        
        # Print progress every 50 runs
        if self.run_count % 50 == 0:
            print(f" Generated {self.run_count} runs...")
        
        return all_steps_success
    
    def run_continuous(self):
        """Run continuous event generation"""
        print(f"\n Starting CONTINUOUS event generation...")
        print(f"   Event rate: {self.config['event_rate']} runs/sec")
        print(f"   Press Ctrl+C to stop\n")
        
        start_time = time.time()
        
        try:
            while True:
                tenant_id = random.choice(self.config['tenants'])
                region = random.choice(self.config['regions'])
                workflow_id = random.choice(self.config['workflows'])
                
                self.simulate_run(tenant_id, region, workflow_id)
                
                time.sleep(1.0 / self.config['event_rate'])
                
        except KeyboardInterrupt:
            print("\n\n⚠️  Stopping event generation...")
            self.db_storage.flush()
            
            elapsed = time.time() - start_time
            print(f"\n Statistics:")
            print(f"   Total runs: {self.run_count}")
            print(f"   Duration: {elapsed:.1f}s")
            print(f"   Average rate: {self.run_count/elapsed:.2f} runs/sec")


# ========================================
# MAIN POC
# ========================================

def main():
    """Main POC entry point"""
    
    print("=" * 70)
    print("Dual-Path Event Processing POC (CONTINUOUS MODE)")
    print("=" * 70)
    print("\nInitializing components...")
    
    # Initialize PATH 1: Prometheus Metrics Exporter
    metrics_exporter = PrometheusMetricsExporter()
    
    # Start Prometheus HTTP server on all interfaces
    try:
        start_http_server(CONFIG['prometheus']['port'], addr='0.0.0.0')
        print(f"✅ Prometheus metrics server started on http://0.0.0.0:{CONFIG['prometheus']['port']}")
        print(f"   Access metrics at: http://localhost:{CONFIG['prometheus']['port']}/metrics")
    except Exception as e:
        print(f"⚠️  Could not start Prometheus server: {e}")
        return
    
    # Initialize PATH 2: TimescaleDB Storage
    db_storage = TimescaleDBStorage(CONFIG['timescaledb'])
    
    # Initialize Hub Runtime Simulator
    hub_runtime = HubRuntimeSimulator(
        CONFIG['hub_runtime'],
        metrics_exporter,
        db_storage
    )
    
    print("\n" + "=" * 70)
    print("All components initialized successfully!")
    print("=" * 70)
    
    # Run continuous simulation
    hub_runtime.run_continuous()
    
    # Close database connection
    db_storage.close()
    print("\n✅ POC stopped gracefully")


if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        print(f"\n\n❌ Error: {e}")
        import traceback
        traceback.print_exc()
