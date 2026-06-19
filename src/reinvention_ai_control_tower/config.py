"""
Application configuration
"""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings"""

    # Application
    APP_NAME: str = "Control Tower API"
    VERSION: str = "1.0.0"
    REGION: str = "us-east-1"
    APP_ENV: str = "dev"
    DEBUG: bool = False

    # Database (TimescaleDB)
    DATABASE_URL: str = (
        "postgresql://user:pass@localhost:5432/control_tower_db"
    )
    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 10

    # Redis
    REDIS_URL: str = "redis://127.0.0.1:6379/0"
    REDIS_CACHE_TTL: int = 3600
    REDIS_HEALTH_TTL_SECONDS: int = 120

    # Health Polling
    HEALTH_POLLING_ENABLED: bool = True
    HEALTH_POLLING_INTERVAL_SECONDS: int = 60
    HEALTH_POLLING_TIMEOUT_SECONDS: int = 5
    HEALTH_POLLING_RETRY_COUNT: int = 1
    HEALTH_POLLING_RETRY_BACKOFF_SECONDS: float = 0.5
    HEALTH_POLLING_JITTER_SECONDS: float = 1.0
    HEALTH_LATENCY_THRESHOLD_MS: int = 3000
    HEALTH_CIRCUIT_BREAKER_THRESHOLD: int = 3
    HEALTH_CIRCUIT_BREAKER_RESET_SECONDS: int = 120
    HEALTH_ENDPOINT_PATH: str = "/health"

    # Kafka (Event Bus)
    KAFKA_BOOTSTRAP_SERVERS: str = "127.0.0.1:9092"
    KAFKA_CONSUMER_GROUP: str = "control-tower-ingestion-v4"
    # Default topics (simple product names)
    KAFKA_TOPICS: str = "hub,tools,connectors,memory,canvas,marketplace"
    SCHEMA_REGISTRY_URL: str = "http://localhost:8081"

    # S3 Storage (Raw Events Archive)
    S3_ENDPOINT_URL: str = "http://localhost:9000"
    S3_PUBLIC_URL: str = "http://localhost:9000"  # Overridden in k8s with public MinIO subdomain
    S3_BUCKET: str = "control-tower-raw-events"
    AWS_REGION: str = "us-east-1"
    AWS_ACCESS_KEY_ID: str = "minioadmin"
    AWS_SECRET_ACCESS_KEY: str = "minioadmin"

    # Security Spine
    SECURITY_SPINE_URL: str = "https://security-spine.example.com"
    OPA_URL: str = "http://localhost:8181"
    OPA_TIMEOUT: int = 5
    DECISION_API_ENABLED: bool = False
    DECISION_API_TIMEOUT_SECONDS: float = 2.0

    # Vault
    VAULT_URL: str = "http://localhost:8200"
    VAULT_ROLE: str = "control-tower-role"
    VAULT_TIMEOUT: int = 5

    # Security
    AUTH_DEV_MODE: bool = False
    JWT_SECRET_KEY: str = ""
    JWT_ALGORITHM: str = "HS256"
    KEYCLOAK_ISSUER: str = ""
    KEYCLOAK_JWKS_BASE_URL: str = ""
    KEYCLOAK_AUDIENCE: str = ""
    # Keycloak coordinates shared across canvas → tools → control-tower.
    # KEYCLOAK_ISSUER is built from these at deploy time (configmap).
    KEYCLOAK_URL: str = ""
    REALM: str = ""
    # Keycloak signs tokens with RS256, verified against the realm's public
    # JWKS (not JWT_SECRET_KEY). Mirrors the Tools service implementation.
    KEYCLOAK_ALGORITHM: str = "RS256"
    # JWKS endpoint; when empty it is derived from the issuer as
    # "<KEYCLOAK_ISSUER>/protocol/openid-connect/certs".
    KEYCLOAK_JWKS_URL: str = ""
    # When False (dev/sandbox) the token is decoded WITHOUT signature
    # verification; when True the RS256 signature is verified via JWKS.
    VERIFY_TOKEN_SIGNATURE: bool = False
    # Fallback tenant when the token carries no tenant_id claim.
    DEFAULT_TENANT_ID: str = "all"
    ALLOWED_ORIGINS: list[str] = ["*"]
    # Environment names that qualify as non-production for the dev-mode auth bypass.
    # Each entry matches its exact name and any "<name>-..." variant (e.g. "dev-eu").
    NON_PROD_ENVS: list[str] = ["dev", "local", "test"]

    # Evidence Export
    EVIDENCE_EXPORT_RETENTION_DAYS: int = 90
    EVIDENCE_STORAGE_BUCKET: str = "control-tower-evidence"
    EVIDENCE_EXPORT_TOPIC: str = "controltower.evidence.export.requests"
    EVIDENCE_EXPORT_NOTIFICATION_TOPIC: str = "controltower.evidence.export.status"
    EVIDENCE_EXPORT_CONSUMER_GROUP: str = "control-tower-evidence-exporter-v1"
    # Separate consumer group for the SSE bridge so it never interferes with
    # the export-worker consumer group offsets.
    EVIDENCE_EXPORT_STREAM_CONSUMER_GROUP: str = "control-tower-sse-bridge-v1"
    EVIDENCE_EXPORT_WORKER_COUNT: int = 2

    # External Product APIs (for admin actions)
    HUB_API_URL: str = "http://localhost:8001"
    TOOLS_API_URL: str = "http://localhost:8002"
    MEMORY_API_URL: str = "http://localhost:8003"
    MARKETPLACE_API_URL: str = "http://localhost:8004"
    CONNECTORS_API_URL: str = "http://localhost:8006"
    CANVAS_API_URL: str = "http://localhost:8007"

    # Consumer service health URLs (internal to control-tower namespace)
    HUB_CONSUMER_URL: str = "http://hub-consumer:8005"
    TOOLS_CONSUMER_URL: str = "http://tools-consumer:8005"
    MEMORY_CONSUMER_URL: str = "http://memory-consumer:8005"
    MARKETPLACE_CONSUMER_URL: str = "http://marketplace-consumer:8005"
    CONNECTORS_CONSUMER_URL: str = "http://connectors-consumer:8005"
    CANVAS_CONSUMER_URL: str = "http://canvas-consumer:8005"

    # Anomaly Detection
    ANOMALY_DETECTION_ENABLED: bool = True

    # Batch commit (count + time hybrid): fewer DB commits, better throughput
    BATCH_COMMIT_SIZE: int = 20
    BATCH_COMMIT_MAX_WAIT_S: float = 2.0
    # ALERT_ROUTING_CONFIG_PATH: str = "config/alert-routing.yaml"

    # Incident Management
    # PagerDuty dispatch toggle. When False, incidents are persisted to the
    # incidents DB only and no external PagerDuty event is sent (local/test mode).
    # Set to True (with a routing key) to re-enable external escalation.
    PAGERDUTY_ENABLED: bool = False
    PAGERDUTY_EVENTS_API_URL: str = "https://events.pagerduty.com/v2/enqueue"
    PAGERDUTY_ROUTING_KEY: str = ""
    PAGERDUTY_REST_API_URL: str = "https://api.pagerduty.com"
    PAGERDUTY_REST_API_TOKEN: str = ""
    PAGERDUTY_WEBHOOK_SECRET: str = ""
    PAGERDUTY_TIMEOUT_SECONDS: int = 10
    PAGERDUTY_SYNC_LOG_LIMIT: int = 100
    INCIDENT_WEBHOOK_MAX_BYTES: int = 1048576
    CONTROL_TOWER_BASE_URL: str = "http://localhost:8005"
    INCIDENT_DEFAULT_ENVIRONMENT: str = "staging"
    INCIDENT_DEFAULT_TEAM: str = "AI Platform"
    ALERTMANAGER_WEBHOOK_BEARER_TOKEN: str = ""

    # Monitoring
    PROMETHEUS_PORT: int = 9090
    JAEGER_ENDPOINT: str = ""

    # Logs UI Configuration
    LOKI_URL: str = "http://loki.observability.svc.cluster.local:3100"
    JAEGER_URL: str = "http://jaeger.observability.svc.cluster.local:16686"

    class Config:
        env_file = ".env"
        case_sensitive = True
        extra = "ignore"


settings = Settings()

