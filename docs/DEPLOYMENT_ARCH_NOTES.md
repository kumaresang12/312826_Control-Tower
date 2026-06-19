# Control Tower Deployment Architecture Notes

This note explains the grouped Kubernetes manifest structure and the deployment flow used by the root kustomization.

## Scope

Target deploy entrypoint:
- k8s/kustomization.yaml

Grouped folders:
- k8s/app-runtime
- k8s/app-workers
- k8s/observability-core
- k8s/observability-stack
- k8s/platform-exporters

## What Deploys First

Conceptual order (for understanding and troubleshooting):
1. Namespaces
2. App runtime
3. App workers
4. Observability core
5. Observability stack
6. Platform exporters

Pipeline/apply command can still apply all at once from the root kustomization, but the above order is the mental model for dependencies.

## Folder to File Map

### 1) app-runtime
Purpose: API runtime and app-level configuration in control-tower namespace.

Files:
- k8s/app-runtime/configmap.yaml
- k8s/app-runtime/secrets.yaml
- k8s/app-runtime/deployment.yml
- k8s/app-runtime/service.yml
- k8s/app-runtime/ingress.yaml
- k8s/app-runtime/kustomization.yaml

### 2) app-workers
Purpose: background workers in control-tower namespace.

Files:
- k8s/app-workers/consumers.yaml
- k8s/app-workers/scheduler.yaml
- k8s/app-workers/kustomization.yaml

Consumers in consumers.yaml:
- hub-consumer
- tools-consumer
- canvas-consumer
- connectors-consumer
- memory-consumer
- marketplace-consumer

### 3) observability-core
Purpose: OTEL telemetry intake/routing in observability namespace.

Files:
- k8s/observability-core/otel-collector.yaml
- k8s/observability-core/kustomization.yaml

### 4) observability-stack
Purpose: telemetry storage and UI in observability namespace.

Files:
- k8s/observability-stack/prometheus.yaml
- k8s/observability-stack/loki.yaml
- k8s/observability-stack/jaeger.yaml
- k8s/observability-stack/grafana.yaml
- k8s/observability-stack/grafana-dashboards.yaml
- k8s/observability-stack/grafana-ingress.yaml
- k8s/observability-stack/kustomization.yaml
- k8s/observability-stack/dashboards/*

### 5) platform-exporters
Purpose: infra/dependency telemetry feeders in control-tower namespace.

Files:
- k8s/platform-exporters/exporters.yaml
- k8s/platform-exporters/k8s-metrics.yaml
- k8s/platform-exporters/promtail.yaml
- k8s/platform-exporters/kustomization.yaml

Exporters in exporters.yaml:
- postgres-exporter
- postgres-exporter-litellm
- redis-exporter
- kafka-exporter
- elasticsearch-exporter

Infra metrics in k8s-metrics.yaml:
- node-exporter
- kube-state-metrics

Log shipping in promtail.yaml:
- promtail daemonset reads node pod logs and pushes to Loki in observability namespace

## Communication Map

### App telemetry
- App runtime and workers send OTLP telemetry to otel-collector.observability.svc.cluster.local
- Collector routes:
  - traces -> Jaeger
  - logs -> Loki
  - app OTEL metrics -> collector Prometheus exporter endpoint

### Metrics
- Prometheus scrapes:
  - app /metrics endpoints in control-tower
  - otel-collector metrics endpoints in observability
  - exporters in control-tower
  - kube-state-metrics and node-exporter
  - kubelet/cAdvisor

### Logs
- Promtail ships Kubernetes pod logs to Loki
- OTEL logs also arrive in Loki through collector

### Visualization
- Grafana reads from:
  - Prometheus (metrics)
  - Loki (logs)
  - Jaeger (traces)

## Deployment Flow Diagram

```mermaid
flowchart TD
  A[Pipeline or kubectl apply -k k8s] --> B[k8s/kustomization.yaml]

  B --> N1[k8s/namespaces/control-tower.yaml]
  B --> N2[k8s/namespaces/observability.yaml]

  B --> R[k8s/app-runtime]
  B --> W[k8s/app-workers]
  B --> OC[k8s/observability-core]
  B --> OS[k8s/observability-stack]
  B --> PE[k8s/platform-exporters]

  R --> API[control-tower-api + service + ingress]
  W --> C1[Domain consumers]
  W --> SCH[scheduler]

  API --> OTEL[OTEL collector]
  C1 --> OTEL
  SCH --> OTEL

  OC --> OTEL

  OTEL --> J[Jaeger]
  OTEL --> L[Loki]
  OTEL --> P[Prometheus scrape endpoint]

  OS --> P
  OS --> L
  OS --> J
  OS --> G[Grafana + grafana ingress]

  PE --> P
  PE --> L

  G --> VIEW1[Metrics dashboards]
  G --> VIEW2[Logs Explore]
  G --> VIEW3[Trace drilldown]
```

## Quick Verify Checklist (Post Deploy)

1. Namespaces exist: control-tower, observability.
2. App pods are running in control-tower.
3. OTEL collector is running in observability.
4. Prometheus targets show app, collector, exporters, and k8s jobs as UP.
5. Loki receives logs from promtail and OTEL.
6. Grafana datasources (Prometheus, Loki, Jaeger) are healthy.
7. Grafana ingress path is reachable.

## Notes

- Root kustomization is the authoritative deployment entrypoint.
- The grouping is for clarity and ownership, while preserving compatibility with pipeline usage of k8s/ path.
