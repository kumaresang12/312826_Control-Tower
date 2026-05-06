"""
SQLAlchemy Database Models for Control Tower

Based on normalized-telemetry-schema.sql
"""

from datetime import datetime
from typing import Optional, List
from uuid import UUID, uuid4

from sqlalchemy import (
    Column,
    String,
    Integer,
    BigInteger,
    Boolean,
    Text,
    DateTime,
    ARRAY,
    Index,
    CheckConstraint,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID, JSONB, TIMESTAMP
from sqlalchemy.orm import declarative_base
from sqlalchemy.sql import func

# Base class for all models
Base = declarative_base()


class NormalizedEvent(Base):
    """
    Normalized Events Table (TimescaleDB hypertable)
    
    Stores normalized events from all platform products for fast operational queries.
    Partitioned by event_time for time-series performance.
    """
    
    __tablename__ = "normalized_events"
    __mapper_args__ = {
        "eager_defaults": False,  # Disable insertmanyvalues optimization for composite PK
    }
    
    # Time partitioning (TimescaleDB hypertable partition key)
    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    
    # Multi-tenant isolation (mandatory)
    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)
    
    # Event identity - composite PK with event_time for TimescaleDB
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    event_type = Column(String(128), nullable=False, index=True)
    event_category = Column(String(32), nullable=False, index=True)  # hub|tools|connectors|memory|canvas|marketplace|admin
    schema_version = Column(String(16), nullable=False)
    
    # Correlation keys (critical for cross-product stitching)
    trace_id = Column(String(64), index=True)  # W3C trace context
    run_id = Column(PG_UUID(as_uuid=True), index=True)  # Hub run ID (propagated)
    step_id = Column(PG_UUID(as_uuid=True), index=True)  # Hub step ID (propagated)
    invocation_id = Column(PG_UUID(as_uuid=True))  # Per-call invocation ID
    
    # Entity references (null if not applicable)
    workflow_id = Column(PG_UUID(as_uuid=True))
    tool_id = Column(String(128), index=True)
    connector_id = Column(String(128), index=True)
    artifact_id = Column(PG_UUID(as_uuid=True))
    memory_id = Column(PG_UUID(as_uuid=True))
    asset_id = Column(PG_UUID(as_uuid=True))
    document_id = Column(PG_UUID(as_uuid=True))
    action_id = Column(PG_UUID(as_uuid=True), index=True)  # Admin action ID
    export_id = Column(PG_UUID(as_uuid=True))  # Evidence export ID
    anomaly_id = Column(PG_UUID(as_uuid=True))  # Anomaly ID
    
    # Actor
    user_id = Column(String(128))
    actor_type = Column(String(32))  # user|system|agent
    
    # Outcome
    status = Column(String(32))  # success|failure|denied|pending|completed
    error_code = Column(String(64))
    error_message = Column(Text)
    
    # Metrics (for SLO tracking)
    latency_ms = Column(Integer)
    token_count = Column(Integer)
    byte_count = Column(BigInteger)
    
    # Searchable payload (extracted fields only, no raw data)
    payload_summary = Column(JSONB, index=True)  # GIN index
    
    # Audit
    ingested_at = Column(TIMESTAMP(timezone=True), server_default=func.now())
    raw_event_ref = Column(String(256))  # S3 path to raw event
    
    # Composite indexes (defined in __table_args__)
    __table_args__ = (
        # Primary query pattern: tenant-only sessions (no region in JWT)
        Index("idx_normalized_tenant_time", "tenant_id", "event_time", postgresql_ops={"event_time": "DESC"}),

        # Region-scoped RLS: used when both tenant_id AND region are set in the
        # session context. Covering index avoids a post-filter on the tenant scan.
        Index("idx_normalized_tenant_region_time", "tenant_id", "region", "event_time", postgresql_ops={"event_time": "DESC"}),

        # Correlation queries: by trace_id or run_id
        Index("idx_normalized_trace", "trace_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("trace_id").isnot(None)),
        Index("idx_normalized_run", "run_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("run_id").isnot(None)),
        Index("idx_normalized_step", "step_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("step_id").isnot(None)),
        # Event type queries
        Index("idx_normalized_type_time", "event_type", "event_time", postgresql_ops={"event_time": "DESC"}),
        Index("idx_normalized_category_time", "event_category", "event_time", postgresql_ops={"event_time": "DESC"}),
        # Status queries (focus on failures/denials)
        Index("idx_normalized_failures", "tenant_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("status").in_(["failure", "denied"])),
        # Entity-specific queries
        Index("idx_normalized_connector", "connector_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("connector_id").isnot(None)),
        Index("idx_normalized_tool", "tool_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("tool_id").isnot(None)),
        # Extended schema queries
        Index("idx_normalized_action", "action_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("action_id").isnot(None)),
        Index("idx_normalized_export", "export_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("export_id").isnot(None)),
        Index("idx_normalized_anomaly", "anomaly_id", "event_time", postgresql_ops={"event_time": "DESC"}, postgresql_where=Column("anomaly_id").isnot(None)),
    )


class AdminAction(Base):
    """
    Admin Actions Table
    
    Tracks all administrative control actions with approval workflow.
    """
    
    __tablename__ = "admin_actions"
    
    action_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    action_type = Column(String(32), nullable=False, index=True)  # CTW-A001, CTW-A002, etc.
    action_name = Column(String(64), nullable=False)  # human-readable name
    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)
    
    # Target
    target_product = Column(String(32), nullable=False)  # hub|tools|connectors|marketplace
    target_resource_type = Column(String(32), nullable=False)  # connector|tool|asset|workflow
    target_resource_id = Column(String(128), nullable=False)
    
    # Requester
    requester_user_id = Column(String(128), nullable=False)
    requester_role = Column(String(64), nullable=False)
    justification = Column(Text, nullable=False)
    
    # Approval (if required)
    approval_required = Column(Boolean, default=False)
    approval_id = Column(PG_UUID(as_uuid=True))
    approver_user_id = Column(String(128))
    approver_role = Column(String(64))
    approval_decision = Column(String(16))  # approved|denied
    approval_time = Column(TIMESTAMP(timezone=True))
    approval_comment = Column(Text)
    
    # Execution
    status = Column(String(16), nullable=False, default="pending", index=True)  # pending|approved|denied|executing|completed|failed
    requested_at = Column(TIMESTAMP(timezone=True), server_default=func.now(), index=True)
    executed_at = Column(TIMESTAMP(timezone=True))
    execution_duration_ms = Column(Integer)
    downstream_response = Column(JSONB)
    error_message = Column(Text)
    
    # Rollback
    rollback_available = Column(Boolean, default=False)
    rollback_action_id = Column(PG_UUID(as_uuid=True))
    
    # Incident (for emergency bypass)
    incident_id = Column(String(64))
    bypass_approval = Column(Boolean, default=False)
    
    # Audit
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())
    updated_at = Column(TIMESTAMP(timezone=True), server_default=func.now(), onupdate=func.now())
    
    __table_args__ = (
        Index("idx_admin_actions_tenant", "tenant_id", "requested_at", postgresql_ops={"requested_at": "DESC"}),
        Index("idx_admin_actions_status", "status", "requested_at", postgresql_ops={"requested_at": "DESC"}),
        Index("idx_admin_actions_type", "action_type", "requested_at", postgresql_ops={"requested_at": "DESC"}),
    )


class EvidenceExport(Base):
    """
    Evidence Exports Table
    
    Tracks evidence export requests and results.
    """
    
    __tablename__ = "evidence_exports"
    
    export_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    export_type = Column(String(32), nullable=False, index=True)  # AUDIT_TIMELINE, RESIDENCY_REPORT, etc.
    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)
    
    # Time window
    time_window_start = Column(TIMESTAMP(timezone=True), nullable=False)
    time_window_end = Column(TIMESTAMP(timezone=True), nullable=False)
    
    # Filters
    filters = Column(JSONB)
    
    # Requester
    requester_user_id = Column(String(128), nullable=False)
    requester_role = Column(String(64), nullable=False)
    purpose = Column(Text)
    
    # Status
    status = Column(String(16), nullable=False, default="pending", index=True)  # pending|processing|completed|failed
    progress_percent = Column(Integer, default=0)
    current_step = Column(String(64))
    
    # Result
    record_count = Column(Integer)
    checksum_sha256 = Column(String(64))
    available_formats = Column(ARRAY(String))  # ['json', 'csv', 'pdf']
    
    # Storage
    storage_path = Column(String(256))  # S3 path
    size_bytes = Column(BigInteger)
    expires_at = Column(TIMESTAMP(timezone=True))  # Download link expiry
    
    # Signature (GA)
    signature_algorithm = Column(String(32))
    signature_key_id = Column(String(64))
    signature_value = Column(Text)
    signed_at = Column(TIMESTAMP(timezone=True))
    
    # Audit
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now(), index=True)
    completed_at = Column(TIMESTAMP(timezone=True))
    error_message = Column(Text)
    
    __table_args__ = (
        Index("idx_evidence_exports_tenant", "tenant_id", "created_at", postgresql_ops={"created_at": "DESC"}),
        Index("idx_evidence_exports_status", "status", "created_at", postgresql_ops={"created_at": "DESC"}),
        Index("idx_evidence_exports_type", "export_type", "created_at", postgresql_ops={"created_at": "DESC"}),
    )


class Anomaly(Base):
    """
    Anomalies Table
    
    Tracks detected anomalies from rule-based detection.
    """
    
    __tablename__ = "anomalies"
    
    anomaly_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    rule_id = Column(String(32), nullable=False, index=True)  # CTW-AR-001, etc.
    rule_name = Column(String(64), nullable=False)
    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)
    
    # Detection
    severity = Column(String(16), nullable=False, index=True)  # critical|warning|info
    description = Column(Text, nullable=False)
    
    detected_at = Column(TIMESTAMP(timezone=True), nullable=False, index=True)
    window_start = Column(TIMESTAMP(timezone=True), nullable=False)
    window_end = Column(TIMESTAMP(timezone=True), nullable=False)
    
    # Thresholds
    threshold_value = Column(Text)  # NUMERIC in SQL, using Text for flexibility
    actual_value = Column(Text)  # NUMERIC in SQL, using Text for flexibility
    
    # Context
    context = Column(JSONB)  # Entity IDs, error codes, etc.
    sample_event_ids = Column(ARRAY(PG_UUID(as_uuid=True)))  # Sample events that triggered
    
    # Actions
    actions_taken = Column(JSONB)  # [{action, status, timestamp}]
    
    # Resolution
    status = Column(String(16), nullable=False, default="open", index=True)  # open|acknowledged|resolved
    resolved_at = Column(TIMESTAMP(timezone=True))
    resolution_type = Column(String(32))  # auto_recovered|manual_action|false_positive
    resolution_notes = Column(Text)
    resolved_by = Column(String(128))
    
    # Audit
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())
    updated_at = Column(TIMESTAMP(timezone=True), server_default=func.now(), onupdate=func.now())
    
    __table_args__ = (
        Index("idx_anomalies_tenant_time", "tenant_id", "detected_at", postgresql_ops={"detected_at": "DESC"}),
        Index("idx_anomalies_rule", "rule_id", "detected_at", postgresql_ops={"detected_at": "DESC"}),
        Index("idx_anomalies_severity", "severity", "detected_at", postgresql_ops={"detected_at": "DESC"}),
        Index("idx_anomalies_open", "status", "detected_at", postgresql_ops={"detected_at": "DESC"}, postgresql_where=Column("status") == "open"),
    )


class TenantPostureSnapshot(Base):
    """
    Tenant Posture Snapshots Table
    
    Stores periodic snapshots of tenant configuration.
    """
    
    __tablename__ = "tenant_posture_snapshots"
    
    snapshot_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)
    snapshot_time = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now(), index=True)
    
    # Aggregated posture
    connectors = Column(JSONB)  # [{connector_id, status, version, ...}]
    installed_assets = Column(JSONB)  # [{asset_id, type, version, status, ...}]
    hub_settings = Column(JSONB)  # {max_concurrent_runs, budget, ...}
    memory_settings = Column(JSONB)  # {model_version, index_version, ...}
    tools_settings = Column(JSONB)  # {enabled_tools, export_enabled, ...}
    
    # Change tracking
    change_since_last = Column(JSONB)  # Changes since last snapshot
    
    # Audit
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())
    
    __table_args__ = (
        Index("idx_posture_snapshots_tenant", "tenant_id", "snapshot_time", postgresql_ops={"snapshot_time": "DESC"}),
    )


class PostureChange(Base):
    """
    Posture Change Log Table
    
    Tracks individual posture changes for audit trail.
    """
    
    __tablename__ = "posture_changes"
    
    change_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)
    change_time = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now(), index=True)
    
    # Change details
    change_type = Column(String(32), nullable=False, index=True)  # connector_enabled, asset_installed, etc.
    resource_type = Column(String(32), nullable=False)  # connector|asset|setting
    resource_id = Column(String(128), nullable=False)
    
    previous_state = Column(JSONB)
    new_state = Column(JSONB)
    
    # Actor
    changed_by_user_id = Column(String(128))
    changed_by_role = Column(String(64))
    action_id = Column(PG_UUID(as_uuid=True))  # Link to admin action if applicable
    
    # Audit
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())
    
    __table_args__ = (
        Index("idx_posture_changes_tenant", "tenant_id", "change_time", postgresql_ops={"change_time": "DESC"}),
        Index("idx_posture_changes_type", "change_type", "change_time", postgresql_ops={"change_time": "DESC"}),
    )

