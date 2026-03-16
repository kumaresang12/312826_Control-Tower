# Welcome to the Control Tower Module of ReInvention.AI Platform

Control Tower is the enterprise Operations + Governance + Admin Console for the ReInvention.AI platform. It provides:
•	A unified tenant admin plane (identity/roles, quotas, settings, approvals routing)
•	A unified observability plane (runs, tool usage, connector calls, memory queries, marketplace installs)
•	A governance plane (policy posture, compliance status, evidence exports, audit timelines)
•	A cost/usage plane (chargeback/showback, budgets, anomaly detection)
•	A release and compatibility plane (what versions are installed where, compatibility risks, deprecation tracking)
This is independently marketable as:
•	“Enterprise AI platform admin and governance control tower”
•	“Ops and compliance cockpit for AI workflows, tools, memory, and connectors”


## Repository Overview
This repository is structured to ensure efficient navigation and quick access to relevant production code. It is maintained with a focus on clarity, organization, and adherence to best practices.

### Key Features:
- **Source Code Only**: This repository is strictly for source code. Please avoid committing any artifacts.
- **Branching Strategy**: We follow a structured branching model with the following branches ([DevOps principles](https://acn-reinvention-ai.atlassian.net/wiki/spaces/RIAI/pages/51183640/DevOps+principles)):
  - `dev`: For ongoing development.
  - `release`: For preparing production-ready releases.
  - `main`: The stable branch for production.
  - Additional version-related branches may be introduced post-General Availability (GA).
- **Code Ownership**: The `CODEOWNERS` file defines the responsible individuals or teams for maintaining the repository and ensuring compliance with established rules.
- **Dynamic Application Scans**: Bruno collections are maintained in a dedicated folder to support dynamic application scanning needs.

## Development Guidelines
- Follow the [DevOps principles of the ReInvention.AI platform](DevOps principles - Reinvention_AI - Confluence).
- Keep the repository clean and organized for efficient collaboration.
- Leverage templates and actions from the following resources:
  - [Architecture Blueprints](https://github.com/Accenture-NEU/312826_architecture_blueprints)
  - [CI/CD Actions](https://github.com/Accenture-NEU/312826_ci-cd)

## Continuous Integration (CI) Pipeline
As a contributor, you are responsible for the CI pipeline. Ensure that all changes are matching the guidelines in each static branch. Inform the `neu.riai.devops` team about any newly added artifacts that require deployment pipelines into environments.

---

Thank you for contributing to the Control Tower Module! Your work ensures the smooth operation and management of our platform.

# @reinvention-ai/control-tower

> Enterprise command center for AI operations management

## Overview

Control Tower is Reinvention.AI's central command center for monitoring, managing, and governing AI operations across all products. It provides real-time dashboards, alerting, metrics collection, and audit logging.

## Features

- 📊 **Dashboards** - Real-time system health monitoring
- 🚨 **Alerting** - Configurable alerts with severity levels
- 📈 **Metrics** - Prometheus-compatible metrics collection
- 📝 **Audit Logs** - Comprehensive audit trail for compliance
- 🔐 **Governance** - Policy enforcement and access control

## Installation

```bash
uv add reinvention-ai-control-tower

# With API server
uv add "reinvention-ai-control-tower[api]"
```

## Quick Start

```python
from reinvention_ai_control_tower import (
  Dashboard,
  MetricsCollector,
  AlertManager,
  AuditLogger,
  AlertSeverity,
)

# Initialize components
dashboard = Dashboard()
metrics = MetricsCollector()
alerts = AlertManager()
audit = AuditLogger()

# Register components for monitoring
dashboard.register_component("canvas-web", "frontend")
dashboard.register_component("integration-hub", "backend")

# Update status
dashboard.update_component_status("canvas-web", "healthy")

# Record metrics
metrics.record_request(
  product="canvas",
  operation="save_workflow",
  status="success",
  duration=0.5,
)

# Create alerts
alerts.create_alert(
  title="High Latency",
  message="API response time > 1s",
  severity=AlertSeverity.WARNING,
  source="integration-hub",
)

# Audit logging
audit.log_access(
  actor="user@example.com",
  resource="workflow-123",
  resource_type="workflow",
)
```

## Metrics

Control Tower exposes Prometheus-compatible metrics:

```python
# Access Prometheus metrics
from prometheus_client import generate_latest

metrics_output = generate_latest()
```

Default metrics:
- `reinvention_ai_requests_total` - Total requests
- `reinvention_ai_request_duration_seconds` - Request latency
- `reinvention_ai_tokens_total` - Token usage
- `reinvention_ai_errors_total` - Error counts

## License

UNLICENSED - Proprietary software of Reinvention.AI