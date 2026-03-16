# Dual-Path Monitoring POC - Continuous Mode

**Version:** 1.0  
**Date:** February 20, 2026  
**Author:** Integration Hub Team

---

## 📋 Overview

This Python script simulates Integration Hub's runtime event processing through a **dual-path monitoring architecture**. It continuously generates workflow execution events and processes them through two parallel paths:

- **PATH 1:** Real-time metrics → Prometheus (in-memory, instant queries)
- **PATH 2:** Long-term storage → TimescaleDB (persistent, historical analysis)

### Key Features

✅ **Continuous Operation** - Runs indefinitely until stopped (Ctrl+C)  
✅ **Realistic Simulation** - Multi-tenant, multi-region workflow events  
✅ **Dual-Path Processing** - Same events, two independent destinations  
✅ **Graceful Degradation** - PATH 1 works even if PATH 2 fails  
✅ **Production-Ready Patterns** - Batch inserts, buffering, error handling  

---

## 🎯 Use Cases

| Use Case | Description |
|----------|-------------|
| **Long-Running Demos** | Keep dashboards populated with live data |
| **Grafana Testing** | Test dashboard queries with realistic data flow |
| **Compression Testing** | Observe TimescaleDB compression policies in action |
| **Load Testing** | Stress-test the dual-path architecture |
| **Dashboard Development** | Build and refine visualizations with live metrics |

---

## 🏗️ Architecture

```
Integration Hub Runtime
        |
        |-- emits events -->
        |
        +---> [PATH 1: Metrics Exporter]  ---> Prometheus ---> Grafana
        |     (in-process, immediate)
        |
        +---> [PATH 2: Database Writer]   ---> TimescaleDB ---> BI Tools
              (buffered, batch insert)
```

## Components

### 1. Hub Runtime Simulator
- Generates realistic workflow events
- Simulates runs with 3-5 steps each
- 10% failure rate for testing
- Configurable event rate, tenants, regions, workflows

### 2. Prometheus Metrics Exporter (PATH 1)
**Metrics:**
- `hub_run_started_total` - Counter
- `hub_run_completed_total` - Counter with status labels
- `hub_run_duration_seconds` - Histogram
- `hub_runs_active_gauge` - Gauge
- `hub_step_started_total` - Counter
- `hub_step_completed_total` - Counter with status labels
- `hub_step_duration_seconds` - Histogram
- `hub_steps_active_gauge` - Gauge
- `hub_policy_checks_total` - Counter
- `hub_budget_exceeded_total` - Counter

**Features:**
- In-process metrics (no network hop)
- HTTP /metrics endpoint on port 8000
- Ready for Prometheus scraping
- Labels: tenant_id, region, workflow_id, step_type, status

### 3. TimescaleDB Storage (PATH 2)
**Tables:**
- `hub_run_events` - Run lifecycle events
- `hub_step_events` - Step execution events

**Features:**
- Hypertables with time-based partitioning (1-day chunks)
- Space partitioning by tenant_id (4 partitions)
- Batch inserts (100 events per batch)
- B-tree indexes on timestamp, tenant_id, workflow_id
- Compression-ready for long-term storage

**Retention:** 2-7 years (vs Prometheus 30 days)

### 4. Dual-Path Query Engine
- Query Prometheus for real-time metrics
- Query TimescaleDB for historical analysis
- Unified interface for both data sources

## Setup Instructions

### Prerequisites

1. **Python 3.10+**
   ```powershell
   python --version
   ```

2. **TimescaleDB (PostgreSQL with TimescaleDB extension)**
   
   **Option A: Docker (Recommended)**
   ```powershell
   docker run -d --name timescaledb `
     -p 5432:5432 `
     -e POSTGRES_PASSWORD=postgres `
     -e POSTGRES_DB=hub_events `
     timescale/timescaledb:latest-pg16
   ```

   **Option B: Local Installation**
   - Download from: https://www.timescale.com/download
   - Install PostgreSQL 16 + TimescaleDB extension
   - Create database: `CREATE DATABASE hub_events;`
   - Enable extension: `CREATE EXTENSION IF NOT EXISTS timescaledb;`

3. **Kafka (Optional - POC runs without it)**
   ```powershell
   # Using Docker Compose
   docker-compose up -d kafka zookeeper
   ```

### Installation

1. **Install Python dependencies:**
   ```powershell
   pip install -r dual_path_monitoring_requirements.txt
   ```

   Or install individually:
   ```powershell
   pip install prometheus-client kafka-python psycopg2-binary
   ```

2. **Verify TimescaleDB connection:**
   ```powershell
   # Test connection
   $env:PGPASSWORD="postgres"; psql -h localhost -U postgres -d hub_events -c "SELECT version();"
   ```

### Configuration

Edit `CONFIG` in `dual_path_monitoring_poc.py`:

```python
CONFIG = {
    'prometheus': {
        'port': 8000,  # Metrics HTTP server port
    },
    'timescaledb': {
        'host': 'localhost',
        'port': 5432,
        'database': 'hub_events',
        'user': 'postgres',
        'password': 'postgres'  # Change for production!
    },
    'hub_runtime': {
        'event_rate': 10,  # events per second
        'simulation_duration': 60,  # seconds
        'tenants': ['tenant_001', 'tenant_002', 'tenant_003'],
        'regions': ['us-east-1', 'us-west-2', 'eu-west-1'],
        'workflows': ['order_fulfillment_v2', 'payment_processing_v1', 'inventory_sync_v3'],
    }
}
```

## Running the POC

### Quick Start

```powershell
python dual_path_monitoring_poc.py
```

### Expected Output

```
======================================================================
Dual-Path Event Processing POC
======================================================================

Initializing components...
✅ Prometheus Metrics Exporter initialized
✅ Prometheus metrics server started on port 8000
   Access metrics at: http://localhost:8000/metrics
✅ TimescaleDB Storage initialized
✅ Hub Runtime Simulator initialized
✅ Dual-Path Query Engine initialized

======================================================================
All components initialized successfully!
======================================================================

🚀 Starting simulation for 60 seconds...
   Event rate: 10/sec
   Tenants: 3
   Workflows: 3

✅ Inserted 100 events to TimescaleDB
✅ Inserted 100 events to TimescaleDB
...

✅ Simulation complete!
   Total runs: 120
   Duration: 60.5s
   Average rate: 1.98 runs/sec

======================================================================
RESULTS
======================================================================

📊 PATH 1: Prometheus Metrics (Real-time)
----------------------------------------------------------------------
   hub_run_started_total{tenant_id="tenant_001",region="us-east-1",workflow_id="order_fulfillment_v2"} 25.0
   hub_run_completed_total{tenant_id="tenant_001",region="us-east-1",workflow_id="order_fulfillment_v2",status="success"} 22.0
   hub_step_completed_total{tenant_id="tenant_001",region="us-east-1",step_type="tool.call",status="success"} 87.0
   ...

💾 PATH 2: TimescaleDB Queries (Historical)
----------------------------------------------------------------------

🏢 Tenant: tenant_001
   Recent runs: 42
     • order_fulfillment_v2: success (1245ms)
     • payment_processing_v1: success (987ms)
     • inventory_sync_v3: failed (543ms)
   Success rate (24h): 88.10%

🏢 Tenant: tenant_002
   Recent runs: 39
   Success rate (24h): 92.31%

======================================================================
POC Complete!
======================================================================

📈 Next Steps:
   1. Access Prometheus metrics: http://localhost:8000/metrics
   2. Query TimescaleDB directly for historical analysis
   3. Configure Grafana to visualize both data sources
   4. Set up recording rules and alerts in Prometheus
```

## Accessing the Data

### 1. Prometheus Metrics (Real-time)

**HTTP Endpoint:**
```powershell
curl http://localhost:8000/metrics
```

**Sample Queries (PromQL):**
```promql
# Run success rate (last 1 hour)
sum(rate(hub_run_completed_total{status="success"}[1h])) / 
sum(rate(hub_run_completed_total[1h])) * 100

# P99 run latency
histogram_quantile(0.99, 
  sum(rate(hub_run_duration_seconds_bucket[5m])) by (le, workflow_id)
)

# Active runs by tenant
sum(hub_runs_active_gauge) by (tenant_id)
```

### 2. TimescaleDB Queries (Historical)

**Connect to database:**
```powershell
$env:PGPASSWORD="postgres"; psql -h localhost -U postgres -d hub_events
```

**Sample Queries (SQL):**

```sql
-- Recent runs for a tenant
SELECT 
    run_id,
    workflow_id,
    status,
    timestamp,
    duration_ms
FROM hub_run_events
WHERE tenant_id = 'tenant_001'
  AND event_type = 'hub.run.completed'
ORDER BY timestamp DESC
LIMIT 10;

-- Success rate by workflow (last 24 hours)
SELECT 
    workflow_id,
    COUNT(*) FILTER (WHERE status = 'success') * 100.0 / COUNT(*) AS success_rate,
    COUNT(*) AS total_runs,
    AVG(duration_ms) AS avg_duration_ms,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms) AS p95_duration_ms
FROM hub_run_events
WHERE event_type = 'hub.run.completed'
  AND timestamp >= NOW() - INTERVAL '24 hours'
GROUP BY workflow_id
ORDER BY total_runs DESC;

-- Step execution patterns
SELECT 
    step_type,
    COUNT(*) AS executions,
    AVG(duration_ms) AS avg_duration_ms,
    COUNT(*) FILTER (WHERE status = 'failed') * 100.0 / COUNT(*) AS failure_rate
FROM hub_step_events
WHERE event_type IN ('hub.step.completed', 'hub.step.failed')
  AND timestamp >= NOW() - INTERVAL '7 days'
GROUP BY step_type
ORDER BY executions DESC;

-- Tenant usage trends (daily)
SELECT 
    DATE_TRUNC('day', timestamp) AS day,
    tenant_id,
    COUNT(*) AS run_count,
    AVG(duration_ms) AS avg_duration_ms
FROM hub_run_events
WHERE event_type = 'hub.run.completed'
  AND timestamp >= NOW() - INTERVAL '30 days'
GROUP BY day, tenant_id
ORDER BY day DESC, tenant_id;

-- Long-running workflows (compliance check)
SELECT 
    run_id,
    workflow_id,
    tenant_id,
    timestamp,
    duration_ms,
    status
FROM hub_run_events
WHERE event_type = 'hub.run.completed'
  AND duration_ms > 3600000  -- > 1 hour
  AND timestamp >= NOW() - INTERVAL '7 days'
ORDER BY duration_ms DESC;
```

## Integration with Grafana

### Add Data Sources

**1. Prometheus:**
- URL: `http://localhost:9090`
- Access: Server (default)

**2. PostgreSQL (TimescaleDB):**
- Host: `localhost:5432`
- Database: `hub_events`
- User: `postgres`
- SSL Mode: disable (for local dev)

### Sample Dashboard Panels

**Run Success Rate (Prometheus):**
```promql
sum(rate(hub_run_completed_total{status="success"}[5m])) by (tenant_id) /
sum(rate(hub_run_completed_total[5m])) by (tenant_id) * 100
```

**Historical Trend (TimescaleDB):**
```sql
SELECT 
    $__timeGroupAlias(timestamp, $__interval),
    COUNT(*) AS "Run Count"
FROM hub_run_events
WHERE 
    $__timeFilter(timestamp)
    AND event_type = 'hub.run.completed'
GROUP BY 1
ORDER BY 1
```

## Troubleshooting

### TimescaleDB Connection Issues

**Error:** `psycopg2.OperationalError: could not connect to server`

**Solutions:**
1. Check if TimescaleDB is running:
   ```powershell
   docker ps | Select-String timescaledb
   ```

2. Verify connection:
   ```powershell
   $env:PGPASSWORD="postgres"; psql -h localhost -U postgres -d hub_events -c "SELECT 1;"
   ```

3. Check logs:
   ```powershell
   docker logs timescaledb
   ```

### Prometheus Metrics Not Showing

**Error:** `OSError: [Errno 48] Address already in use`

**Solutions:**
1. Port 8000 already in use - change port in CONFIG
2. Kill existing process:
   ```powershell
   Get-NetTCPConnection -LocalPort 8000 | Select-Object -ExpandProperty OwningProcess | ForEach-Object { Stop-Process -Id $_ -Force }
   ```

### POC Runs in Simulation Mode

If you see:
```
⚠️  TimescaleDB not available - running in simulation mode
⚠️  kafka-python not installed. Kafka path will be simulated.
```

The POC will still run but won't actually write to databases. Install dependencies:
```powershell
pip install psycopg2-binary kafka-python
```

## Performance Notes

### Batch Insertion
- Buffer size: 100 events
- Reduces database round-trips by 100x
- Typical batch insert: ~50ms for 100 events

### Prometheus Memory
- In-process metrics: <10MB RAM
- No network latency (same process)
- Ideal for low-latency SLAs

### TimescaleDB Compression
- Raw data: ~1KB per event
- Compressed: ~100 bytes per event (10:1 ratio)
- Enable after 7 days:
  ```sql
  SELECT add_compression_policy('hub_run_events', INTERVAL '7 days');
  SELECT add_compression_policy('hub_step_events', INTERVAL '7 days');
  ```

## Next Steps

1. **Add Recording Rules** (Prometheus)
   - Pre-aggregate success rates, latencies
   - Reduce query load on dashboards
   - See: `recording_rules.yml` in the generated document

2. **Configure Alerting** (Prometheus + Alertmanager)
   - HighRunFailureRate (>10%)
   - HubRuntimeDown
   - QueueBacklogCritical
   - See: `alerting_rules.yml` in the generated document

3. **Set Up Retention Policies** (TimescaleDB)
   ```sql
   -- Drop chunks older than 5 years
   SELECT add_retention_policy('hub_run_events', INTERVAL '5 years');
   SELECT add_retention_policy('hub_step_events', INTERVAL '5 years');
   ```

4. **Enable Continuous Aggregates** (TimescaleDB)
   ```sql
   -- Pre-compute hourly success rates
   CREATE MATERIALIZED VIEW hub_run_stats_hourly
   WITH (timescaledb.continuous) AS
   SELECT 
       time_bucket('1 hour', timestamp) AS hour,
       tenant_id,
       workflow_id,
       COUNT(*) AS total_runs,
       COUNT(*) FILTER (WHERE status = 'success') AS success_count,
       AVG(duration_ms) AS avg_duration_ms
   FROM hub_run_events
   WHERE event_type = 'hub.run.completed'
   GROUP BY hour, tenant_id, workflow_id;
   
   SELECT add_continuous_aggregate_policy('hub_run_stats_hourly',
       start_offset => INTERVAL '1 month',
       end_offset => INTERVAL '1 hour',
       schedule_interval => INTERVAL '1 hour');
   ```

5. **Production Hardening**
   - Use connection pooling (pgbouncer)
   - Enable SSL/TLS for PostgreSQL
   - Configure proper retention policies
   - Set up backup/restore procedures
   - Monitor database health (table sizes, chunk health)

## References

- Integration Hub Dual-Path Architecture Document
- Prometheus Documentation: https://prometheus.io/docs/
- TimescaleDB Documentation: https://docs.timescale.com/
- Grafana Documentation: https://grafana.com/docs/
