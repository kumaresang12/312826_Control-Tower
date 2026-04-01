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

    # Kafka (Event Bus)
    KAFKA_BOOTSTRAP_SERVERS: str = "127.0.0.1:9092"
    KAFKA_CONSUMER_GROUP: str = "control-tower-ingestion-v4"
    # Default topics (simple product names)
    KAFKA_TOPICS: str = "hub,tools,connectors,memory,canvas,marketplace"
    SCHEMA_REGISTRY_URL: str = "http://localhost:8081"

    # S3 Storage (Raw Events Archive)
    S3_ENDPOINT_URL: str = "http://localhost:9000"
    S3_BUCKET: str = "control-tower-raw-events"
    AWS_REGION: str = "us-east-1"
    AWS_ACCESS_KEY_ID: str = "minioadmin"
    AWS_SECRET_ACCESS_KEY: str = "minioadmin"

    # Security Spine
    SECURITY_SPINE_URL: str = "https://security-spine.example.com"
    OPA_URL: str = "http://localhost:8181"
    OPA_TIMEOUT: int = 5

    # Vault
    VAULT_URL: str = "http://localhost:8200"
    VAULT_ROLE: str = "control-tower-role"
    VAULT_TIMEOUT: int = 5

    # Security
    AUTH_DEV_MODE: bool = False
    JWT_SECRET_KEY: str = ""
    JWT_ALGORITHM: str = "HS256"
    KEYCLOAK_ISSUER: str = ""
    KEYCLOAK_AUDIENCE: str = ""
    ALLOWED_ORIGINS: list[str] = ["*"]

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

    # Anomaly Detection
    ANOMALY_DETECTION_ENABLED: bool = True

    # Batch commit (count + time hybrid): fewer DB commits, better throughput
    BATCH_COMMIT_SIZE: int = 20
    BATCH_COMMIT_MAX_WAIT_S: float = 2.0
    # ALERT_ROUTING_CONFIG_PATH: str = "config/alert-routing.yaml"

    # Monitoring
    PROMETHEUS_PORT: int = 9090
    JAEGER_ENDPOINT: str = ""

    class Config:
        env_file = ".env"
        case_sensitive = True
        extra = "ignore"


settings = Settings()
