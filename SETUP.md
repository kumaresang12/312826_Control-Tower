# Control Tower - Setup & Implementation Guide

This document provides a detailed overview of the telemetry pipeline implementation and instructions for setting up the modular, production-ready environment.

---

## Architecture Overview

The Control Tower is a modular, event-driven system designed to monitor AI operations. It consumes events across multiple product domains, validates them, and ensures persistent trackability.

### 1. System Architecture Flow
The diagram below illustrates the path of telemetry data from the product layer to the specialized consumers and final storage.

```mermaid
graph TD
    subgraph Products ["AI Platforms (Simulation)"]
        H["Hub / API"]
        C["Canvas"]
        CN["Connectors"]
        T["Tools"]
        M["Memory"]
        MP["Marketplace"]
    end

    subgraph CTR ["Control Tower (docker-compose.yml)"]
        K{{"Kafka Bus"}}
        
        subgraph Consumers ["Specialized Consumers"]
            HC["Hub Consumer"]
            CC["Canvas Consumer"]
            CNC["Connectors Consumer"]
            TC["Tools Consumer"]
            MC["Memory Consumer"]
            MKC["Marketplace Consumer"]
        end

        subgraph Integration ["Integration Layer (Reactive Logic)"]
            RE["Rule Engine"]
            IC["Integration Client"]
        end
        
        Val["Validation (ADR-005)"]
        Norm["Normalization (ADR-001)"]
    end

    subgraph Storage ["Infrastructure"]
        TSDB[("TimescaleDB (Hypertables)")]
        S3[("MinIO (Raw S3)")]
        Prom[("Prometheus (Metrics)")]
    end

    %% Event Production
    H -- "hub.*" --> K
    C -- "canvas.*" --> K
    CN -- "connectors.*" --> K
    T -- "tools.*" --> K
    M -- "memory.*" --> K
    MP -- "marketplace.*" --> K
    
    %% Event Consumption
    K -- "^hub.*" --> HC
    K -- "^canvas.*" --> CC
    K -- "^connectors.*" --> CNC
    K -- "^tools.*" --> TC
    K -- "^memory.*" --> MC
    K -- "^marketplace.*" --> MKC

    Consumers --> Val
    Val --> Norm
    
    %% Governance Loop (Planned / Scaffolded)
    Norm -.-> RE
    RE -. "Triggers" .-> IC
    IC -. "POST /pause" .-> H
    IC -. "POST /deny" .-> T
    IC -. "POST /disable" .-> CN

    Norm -- "Standardized SQL" --> TSDB
    Val -- "Raw Archival" --> S3
    Consumers -- "/metrics" --> Prom
```

### 2. Modular Orchestration (Docker)
The environment is split into two layers to separate the core product from simulation tools:
- **Core Product (`docker-compose.yml`)**: Contains the production infrastructure (Kafka, TimescaleDB, MinIO, Prometheus) and all 6 Specialized Consumers. 
- **Mock Layer (`docker-compose.mock.yml`)**: Contains the `mock-platform` service (located in `tests/scripts/`) for local simulation and integration testing.

---

## Setup Instructions

### Prerequisites
- Docker & Docker Compose
- Python 3.11+ (for running simulation scripts)

### Step 1: Configuration
Copy the development environment template:
```bash
cp .env.local .env
```
> [!NOTE]
> The `.env` file uses `127.0.0.1` for service URLs to allow scripts on your host machine to connect to the Docker containers.

### Step 2: Deployment
You can deploy the product alone or with the mock platform for testing.

**Option A: Full simulation stack (Recommended for Dev)**
```bash
docker-compose -f docker-compose.yml -f docker-compose.mock.yml up -d --build
```

**Option B: Core product only**
```bash
docker-compose up -d --build
```

### Step 3: Initialization
The application is self-healing. On the first startup, it will automatically:
1. Initialize the **TimescaleDB** schema and hypertables.
2. Create necessary **S3 Buckets** in MinIO.

---

## Integration Client

The **Integration Client** facilitates active governance by enabling Control Tower to send commands back to the product platforms. This loop allows the system to enforce policies (e.g., pausing workflows upon budget overage) in real-time.

> **Note:** The Integration Client Logic is currently **Scaffolded**. The classes exist, and Mock endpoints are available in the simulation environment, but the active wiring in the `EventConsumer` loop is pending implementation.

### Related Files
- **Client Implementation**:
  - `src/reinvention_ai_control_tower/integration/hub/hub_client.py` (Scaffolded)
  - `src/reinvention_ai_control_tower/integration/connectors/connectors_client.py` (Scaffolded)
  - `src/reinvention_ai_control_tower/integration/tools/tools_client.py` (Scaffolded)
- **Mock Implementation**: `tests/scripts/mock_platform.py`
- **Usage**: Intended to be invoked by Rule Engine or Processors (e.g., `src/reinvention_ai_control_tower/ingestion/processors/connectors_processor.py`)

### Endpoints (Mocked)
The client communicates with the following product endpoints (simulated in `mock_platform.py`):

| Product | Action | Method | Endpoint | Description |
|:---|:---|:---|:---|:---|
| **Hub** | Pause Workflows | `POST` | `/hub/tenants/{tenant_id}/workflows/pause` | Pauses all scheduled workflows for a tenant |
| **Tools** | Deny Export | `POST` | `/tools/tenants/{tenant_id}/exports/deny` | Blocks data export operations |
| **Connectors** | Disable Connector | `POST` | `/connectors/tenants/{tenant_id}/connectors/{connector_id}/disable` | Disables a specific connector instance |

---

## Verification & Simulation

### 1. End-to-End Simulation Journey
The journey follows a strict sequence to verify cross-product trace propagation:

```mermaid
sequenceDiagram
    participant Script as Simulation Script
    participant Kafka as Kafka Broker
    participant Consumer as Product Consumer
    participant DB as TimescaleDB
    participant S3 as MinIO (S3)

    Note over Script,S3: Trace ID Initialization
    Script->>Kafka: 1. Produce Granularity Events (Hub, Tools, Canvas)
    Kafka->>Consumer: 2. Distribute to Specialized Instances
    
    activate Consumer
    Consumer->>Consumer: Validate & Normalize
    Consumer->>DB: 3. Persist Event Metadata
    Consumer->>S3: 4. Storage Raw Payload
    deactivate Consumer

    Note over Script,DB: Verification Layer
    Script->>DB: 5. Audit Trace Events Count
    Script->>S3: 6. Audit Payload Archival
    Script-->>Script: 7. Validate Negative Scenarios
```

#### Run Simulation
```bash
python tests/scripts/simulate_event_journey.py
```

### 2. Negative Testing
Test the system's resilience against invalid data or bad tenants.
```bash
python tests/scripts/reproduce_connector_deny.py
```

---

## Monitoring & Visibility

- **Prometheus Dashboard**: [http://localhost:9090](http://localhost:9090)
- **API Documentation (Swagger)**: [http://localhost:8005/docs](http://localhost:8005/docs)
- **MinIO Storage Console**: [http://localhost:9001](http://localhost:9001) (User/Pass: `minioadmin` / `minioadmin`)

---

## Project Structure

- **Orchestration**: `docker-compose.yml`, `docker-compose.mock.yml`
- **Application Logic**: `src/reinvention_ai_control_tower/`
- **Processors**: `src/reinvention_ai_control_tower/ingestion/processors/`
- **Test Scripts**: `tests/scripts/` (Includes `mock_platform.py` and `simulate_event_journey.py`)
- **Dockerfiles**: `Dockerfile` (Product), `tests/scripts/Dockerfile.mock` (Mock Platform)
