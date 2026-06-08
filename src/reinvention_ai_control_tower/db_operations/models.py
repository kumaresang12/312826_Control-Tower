"""
SQLAlchemy Database Models for Control Tower

Based on normalized-telemetry-schema.sql
"""

from datetime import datetime
from typing import Optional, List
from uuid import UUID, uuid4

from sqlalchemy import (
    Column,
    Numeric,
    Float,
    String,
    Integer,
    BigInteger,
    Boolean,
    Text,
    DateTime,
    ARRAY,
    Index,
    CheckConstraint,
    ForeignKey,
    text,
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


# ---------------------------------------------------------------------------
# Module-specific routing tables (TimescaleDB hypertables, 180/120-day retention)
# ---------------------------------------------------------------------------

class EventFact(Base):
    """
    Event Fact Table — shared ledger row for every event (all modules).

    Stores envelope / outcome fields common to all modules.
    Paired 1-to-1 with a row in the matching {module}_event_details table.
    TimescaleDB hypertable partitioned by event_time (180-day retention).
    """

    __tablename__ = "event_fact"
    __mapper_args__ = {"eager_defaults": False}

    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)

    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)

    # Module that produced the event
    module_name = Column(String(32), nullable=False, index=True)  # hub|tools|memory|canvas|connectors|marketplace
    event_type = Column(String(128), nullable=False, index=True)
    sub_topic = Column(String(64), index=True)  # e.g. "tool.invoked", "project.archived" — Prometheus label
    schema_version = Column(String(16))

    # Annotation (canvas uses these; available to all modules)
    description = Column(Text)
    severity = Column(String(16), index=True)  # info|warning|error|critical — Prometheus label

    # Correlation
    trace_id = Column(String(64), index=True)
    run_id = Column(PG_UUID(as_uuid=True), index=True)
    step_id = Column(PG_UUID(as_uuid=True))
    invocation_id = Column(PG_UUID(as_uuid=True))

    # Actor
    user_id = Column(String(128))
    actor_type = Column(String(32))

    # Outcome
    status = Column(String(32))
    error_code = Column(String(64))

    # Key metrics
    latency_ms = Column(Integer)
    token_count = Column(Integer)

    # Audit
    ingested_at = Column(TIMESTAMP(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("idx_event_fact_tenant_time", "tenant_id", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_event_fact_module_time", "module_name", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_event_fact_subtopic_time", "sub_topic", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("sub_topic").isnot(None)),
        Index("idx_event_fact_severity_time", "severity", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("severity").isnot(None)),
        Index("idx_event_fact_trace", "trace_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("trace_id").isnot(None)),
        Index("idx_event_fact_run", "run_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("run_id").isnot(None)),
        Index("idx_event_fact_type_time", "event_type", "event_time",
              postgresql_ops={"event_time": "DESC"}),
    )


class ToolsEventDetail(Base):
    """
    Tools module event details (TimescaleDB hypertable, 120-day retention).
    One row per tools.* event, linked to event_fact by (event_time, event_id).

    Common payload fields are promoted to typed columns so Prometheus metrics
    can label-by them without JSONB extraction. Tail/event-specific fields
    (tags, metadata, deletion_reason, etc.) stay in `payload`.
    """

    __tablename__ = "tools_event_details"
    __mapper_args__ = {"eager_defaults": False}

    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True)

    # Denormalised for efficient partition-local queries
    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)

    # Event type (promoted from event_fact for self-contained detail queries)
    event_type = Column(String(128), index=True)

    # Identity / correlation
    tool_id = Column(String(128), index=True)
    invocation_id = Column(PG_UUID(as_uuid=True))
    artifact_id = Column(String(256), index=True)  # may be UUID or "artifact://..." URI

    # Promoted from payload — useful Prometheus labels
    version = Column(String(64))                       # tool / artifact version (e.g. "1.0.0")
    artifact_type = Column(String(64), index=True)     # structured_json | pdf | ...
    classification = Column(String(32), index=True)    # Internal | Confidential | ...
    lineage_record_id = Column(String(128))

    # Metrics
    size_bytes = Column(BigInteger)                    # artifact / payload size
    byte_count = Column(BigInteger)

    # Outcome detail
    error_code = Column(String(64))
    error_message = Column(Text)

    # Tail / event-specific fields (registration metadata, deprecation reason, kill switch state, etc.)
    payload = Column(JSONB)

    __table_args__ = (
        Index("idx_tools_detail_tenant_time", "tenant_id", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_tools_detail_tool", "tool_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("tool_id").isnot(None)),
        Index("idx_tools_detail_artifact", "artifact_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("artifact_id").isnot(None)),
        Index("idx_tools_detail_artifact_type", "artifact_type", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("artifact_type").isnot(None)),
    )


class MemoryEventDetail(Base):
    """
    Memory module event details (TimescaleDB hypertable, 120-day retention).
    """

    __tablename__ = "memory_event_details"
    __mapper_args__ = {"eager_defaults": False}

    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True)

    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)

    event_type = Column(String(128), index=True)

    # Memory-specific fields
    operation = Column(String(64))        # search|retrieve|store|delete|...
    memory_id = Column(PG_UUID(as_uuid=True), index=True)
    query_text = Column(Text)
    result_count = Column(Integer)

    # Metrics
    latency_ms = Column(Integer)
    byte_count = Column(BigInteger)

    # Outcome detail
    error_code = Column(String(64))
    error_message = Column(Text)

    payload = Column(JSONB)

    __table_args__ = (
        Index("idx_memory_detail_tenant_time", "tenant_id", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_memory_detail_memory_id", "memory_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("memory_id").isnot(None)),
    )


class CanvasEventDetail(Base):
    """
    Canvas module event details (TimescaleDB hypertable, 120-day retention).

    Canvas events span: project lifecycle, member changes, and task assignments
    inside a journey > phase > step > task hierarchy.  Common fields across
    these are promoted to typed columns; everything else stays in `payload`.
    """

    __tablename__ = "canvas_event_details"
    __mapper_args__ = {"eager_defaults": False}

    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True)

    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)

    event_type = Column(String(128), index=True)

    # Project context (in EVERY canvas event)
    # Nullable: canvas.session.* events may not have a project_id
    project_id = Column(PG_UUID(as_uuid=True), index=True, nullable=True)
    project_name = Column(String(256))
    owner_user_id = Column(PG_UUID(as_uuid=True), index=True)
    actor_name = Column(String(256))

    # Member / task target user
    # (added/removed for member events, assigned/unassigned for task events)
    target_user_id = Column(PG_UUID(as_uuid=True), index=True)
    target_user_name = Column(String(256))

    # Task hierarchy (only set for canvas.task.* events)
    journey_id = Column(PG_UUID(as_uuid=True), index=True)
    phase_id = Column(String(64))
    phase_name = Column(String(128))
    canvas_step_id = Column(PG_UUID(as_uuid=True), index=True)   # not envelope step_id
    canvas_step_name = Column(String(256))
    task_id = Column(PG_UUID(as_uuid=True), index=True)
    task_status = Column(String(32), index=True)                  # Prometheus label
    task_type = Column(String(64), index=True)                    # Prometheus label
    chat_id = Column(String(64))

    # Outcome / metric tail
    byte_count = Column(BigInteger)
    error_code = Column(String(64))
    error_message = Column(Text)

    # Tail / event-specific fields (e.g. all_member_user_ids array)
    payload = Column(JSONB)

    __table_args__ = (
        Index("idx_canvas_detail_tenant_time", "tenant_id", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_canvas_detail_project", "project_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("project_id").isnot(None)),
        Index("idx_canvas_detail_task", "task_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("task_id").isnot(None)),
        Index("idx_canvas_detail_journey", "journey_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("journey_id").isnot(None)),
    )


class HubEventDetail(Base):
    """
    Hub module event details (TimescaleDB hypertable, 120-day retention).
    """

    __tablename__ = "hub_event_details"
    __mapper_args__ = {"eager_defaults": False}

    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True)

    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)

    event_type = Column(String(128), index=True)

    # Hub-specific fields
    workflow_id = Column(PG_UUID(as_uuid=True), index=True)
    model_name = Column(String(128))

    # Token usage
    input_tokens = Column(Integer)
    output_tokens = Column(Integer)
    total_tokens = Column(Integer)

    # Metrics
    byte_count = Column(BigInteger)

    # Outcome detail
    error_code = Column(String(64))
    error_message = Column(Text)

    payload = Column(JSONB)

    __table_args__ = (
        Index("idx_hub_detail_tenant_time", "tenant_id", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_hub_detail_workflow", "workflow_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("workflow_id").isnot(None)),
    )


class ConnectorsEventDetail(Base):
    """
    Connectors module event details (TimescaleDB hypertable, 120-day retention).
    """

    __tablename__ = "connectors_event_details"
    __mapper_args__ = {"eager_defaults": False}

    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True)

    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)

    event_type = Column(String(128), index=True)

    # Connectors-specific fields
    connector_id = Column(String(128), index=True)
    operation = Column(String(64))        # sync|auth|query|ingest|...
    auth_method = Column(String(64))

    # Metrics
    byte_count = Column(BigInteger)

    # Outcome detail
    error_code = Column(String(64))
    error_message = Column(Text)

    payload = Column(JSONB)

    __table_args__ = (
        Index("idx_connectors_detail_tenant_time", "tenant_id", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_connectors_detail_connector", "connector_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("connector_id").isnot(None)),
    )


class MarketplaceEventDetail(Base):
    """
    Marketplace module event details (TimescaleDB hypertable, 120-day retention).
    """

    __tablename__ = "marketplace_event_details"
    __mapper_args__ = {"eager_defaults": False}

    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True)

    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)

    event_type = Column(String(128), index=True)

    # Marketplace-specific fields
    asset_id = Column(PG_UUID(as_uuid=True), index=True)
    operation = Column(String(64))        # install|uninstall|list|view|publish|...
    version = Column(String(64))

    # Metrics
    byte_count = Column(BigInteger)

    # Outcome detail
    error_code = Column(String(64))
    error_message = Column(Text)

    payload = Column(JSONB)

    __table_args__ = (
        Index("idx_marketplace_detail_tenant_time", "tenant_id", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_marketplace_detail_asset", "asset_id", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("asset_id").isnot(None)),
    )


class LlmUsageDetail(Base):
    """
    Cross-cutting LLM usage table (TimescaleDB hypertable, 180-day retention).

    Captures every token-usage event regardless of originating module:
      - memory.llm.answer.token_usage
      - memory.llm.rerank.token_usage
      - memory.llm.embedding.token_usage
      - memory.arc.*.token_usage
      - memory.method_one.sa.token_usage
      - tools.llm.usage.recorded
      - llm.usage.recorded

    total_cost_usd is always populated: either forwarded from the event
    or computed from total_tokens × per-model rate when cost is missing/NA/0.
    """

    __tablename__ = "llm_usage"
    __mapper_args__ = {"eager_defaults": False}

    event_time = Column(TIMESTAMP(timezone=True), nullable=False, primary_key=True)
    event_id = Column(PG_UUID(as_uuid=True), primary_key=True)

    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False)

    # Which event produced this row
    event_type = Column(String(128), nullable=False, index=True)

    # Model identification
    model_name = Column(String(128), index=True)
    provider = Column(String(64))

    # Token counts
    input_tokens = Column(Integer)
    output_tokens = Column(Integer)
    total_tokens = Column(Integer)

    # Cost — computed from token counts × per-model rate if not provided
    total_cost_usd = Column(Numeric(precision=18, scale=8))

    # Linkage
    module_name = Column(String(32), index=True)
    operation_name = Column(String(128))
    tool_id = Column(String(128), index=True)

    __table_args__ = (
        Index("idx_llm_usage_tenant_time", "tenant_id", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_llm_usage_model_time", "model_name", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("model_name").isnot(None)),
        Index("idx_llm_usage_event_type", "event_type", "event_time",
              postgresql_ops={"event_time": "DESC"}),
        Index("idx_llm_usage_module", "module_name", "event_time",
              postgresql_ops={"event_time": "DESC"},
              postgresql_where=Column("module_name").isnot(None)),
    )


class Incident(Base):
    """Local incident shell persisted before and after PagerDuty synchronization."""

    __tablename__ = "incidents"

    incident_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_number = Column(String(64), nullable=False, unique=True, index=True)
    tenant_id = Column(String(64), nullable=False, index=True)
    region = Column(String(16), nullable=False, index=True)
    anomaly_id = Column(PG_UUID(as_uuid=True), index=True)

    pagerduty_incident_id = Column(String(64), index=True)
    pagerduty_dedup_key = Column(String(255), index=True)

    title = Column(String(256), nullable=False)
    summary = Column(Text)
    status = Column(String(32), nullable=False, default="pending_external", index=True)
    priority = Column(String(16), nullable=False, default="P2", index=True)
    severity = Column(String(32), nullable=False, default="critical", index=True)
    source = Column(String(32), nullable=False, default="monitor", index=True)

    service_name = Column(String(128), index=True)
    team_name = Column(String(128), index=True)
    environment = Column(String(64), index=True)
    monitor_name = Column(String(256))
    owner_user_id = Column(Text, index=True)
    owner_name = Column(String(256))
    incident_commander_user_id = Column(Text, index=True)
    incident_commander_name = Column(String(256))

    opened_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now(), index=True)
    acknowledged_at = Column(TIMESTAMP(timezone=True))
    resolved_at = Column(TIMESTAMP(timezone=True))
    last_synced_at = Column(TIMESTAMP(timezone=True))
    context = Column(JSONB)

    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())
    updated_at = Column(TIMESTAMP(timezone=True), server_default=func.now(), onupdate=func.now())

    __table_args__ = (
        Index("idx_incidents_tenant_opened", "tenant_id", "opened_at", postgresql_ops={"opened_at": "DESC"}),
        Index("idx_incidents_tenant_status_opened", "tenant_id", "status", "opened_at", postgresql_ops={"opened_at": "DESC"}),
    )


class IncidentTrigger(Base):
    """Trigger evidence showing which monitor and metric opened an incident."""

    __tablename__ = "incident_triggers"

    trigger_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_id = Column(PG_UUID(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False, index=True)
    rule_id = Column(String(128), nullable=False, index=True)
    rule_name = Column(String(256))
    monitor_id = Column(String(128), index=True)
    monitor_name = Column(String(256))
    metric_name = Column(String(256))
    threshold_value = Column(String(128))
    observed_value = Column(String(128))
    labels_json = Column(JSONB)
    source_payload = Column(JSONB)
    fired_at = Column(TIMESTAMP(timezone=True), nullable=False, index=True)
    last_fired_at = Column(TIMESTAMP(timezone=True), nullable=False)
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("idx_incident_triggers_incident_fired", "incident_id", "fired_at", postgresql_ops={"fired_at": "DESC"}),
    )


class IncidentActivityLog(Base):
    """Timeline entries shown in the incident activity log."""

    __tablename__ = "incident_activity_log"

    activity_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_id = Column(PG_UUID(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False, index=True)
    external_event_id = Column(String(128), index=True)
    source = Column(String(32), nullable=False, index=True)
    event_type = Column(String(64), nullable=False, index=True)
    summary = Column(Text, nullable=False)
    actor_name = Column(String(256))
    actor_type = Column(String(64))
    occurred_at = Column(TIMESTAMP(timezone=True), nullable=False, index=True)
    details_json = Column(JSONB)
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("idx_incident_activity_incident_occurred", "incident_id", "occurred_at", postgresql_ops={"occurred_at": "DESC"}),
    )


class IncidentStatusHistory(Base):
    """
    Append-only log of every incident status change, driven by metrics/alerts.

    One row per transition (e.g. firing → open → acknowledged → resolved, or the
    alert-state words inactive/pending/firing/degraded as they arrive). Powers the
    incident "history" timeline in the UI via GET /v1/monitors/{id}/history.
    Distinct from incident_activity_log (a broader event feed): this table is
    specifically the status timeline with previous→new + the source that drove it.
    """

    __tablename__ = "incident_history"

    history_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_id = Column(PG_UUID(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False, index=True)
    previous_status = Column(String(32), index=True)            # NULL on the first/opening entry
    status = Column(String(32), nullable=False, index=True)     # new status after the change
    source = Column(String(32), nullable=False, default="metrics", index=True)  # prometheus / alertmanager / control_tower / pagerduty
    note = Column(Text)
    changed_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now(), index=True)
    details_json = Column(JSONB)
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("idx_incident_history_incident_changed", "incident_id", "changed_at", postgresql_ops={"changed_at": "DESC"}),
    )


class IncidentNotificationTarget(Base):
    """Notification targets linked to an incident across channels/providers."""

    __tablename__ = "incident_notification_targets"

    target_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_id = Column(PG_UUID(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False, index=True)
    channel_type = Column(String(64), nullable=False, index=True)
    channel_target = Column(String(256), nullable=False)
    provider_name = Column(String(128))
    recipient_count = Column(Integer, nullable=False, default=0)
    recipients_json = Column(JSONB)
    config_json = Column(JSONB)
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())
    updated_at = Column(TIMESTAMP(timezone=True), server_default=func.now(), onupdate=func.now())


class IncidentNotificationEvent(Base):
    """Delivery history for each notification channel used by an incident."""

    __tablename__ = "incident_notification_events"

    notification_event_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_id = Column(PG_UUID(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="CASCADE"), nullable=False, index=True)
    target_id = Column(PG_UUID(as_uuid=True), ForeignKey("incident_notification_targets.target_id", ondelete="SET NULL"), index=True)
    external_event_id = Column(String(128), index=True)
    channel_type = Column(String(64), nullable=False, index=True)
    channel_target = Column(String(256), nullable=False)
    delivery_status = Column(String(32), nullable=False, index=True)
    delivery_message = Column(Text)
    occurred_at = Column(TIMESTAMP(timezone=True), nullable=False, index=True)
    details_json = Column(JSONB)
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("idx_incident_notification_events_incident_occurred", "incident_id", "occurred_at", postgresql_ops={"occurred_at": "DESC"}),
    )


class PagerDutyWebhookEvent(Base):
    """Immutable audit log of PagerDuty webhooks received by Control Tower."""

    __tablename__ = "pagerduty_webhook_events"

    webhook_event_id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    pagerduty_event_id = Column(String(128), index=True)
    event_type = Column(String(64), nullable=False, index=True)
    pagerduty_incident_id = Column(String(64), index=True)
    pagerduty_dedup_key = Column(String(255), index=True)
    received_at = Column(TIMESTAMP(timezone=True), nullable=False, index=True)
    payload_json = Column(JSONB)
    processed_at = Column(TIMESTAMP(timezone=True))
    processing_status = Column(String(32), nullable=False, default="received", index=True)
    error_message = Column(Text)
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())


# ────────────────────────────────────────────────────────────────────────────
# Monitor dashboard tables (see docs/MONITORING_DASHBOARD_ARCHITECTURE.md §6.4)
#
# These back the SRE monitor dashboard's data layer. Today the monitor catalog
# still lives in `api_endpoints/monitors/catalog.py` (Python dict) — these
# tables exist so the assembler can be migrated to read from the DB without
# another schema change later.
#
# FK ordering: `users` must exist before `monitor_metadata` (owner_user_id
# references it). SQLAlchemy's create_all() resolves the dependency
# automatically by inspecting ForeignKey columns, so declaration order in
# this file doesn't matter at runtime.
# ────────────────────────────────────────────────────────────────────────────


class User(Base):
    """
    A person who owns or operates a monitor. Today owner is two literal
    strings (owner_name, owner_short) embedded in each Monitor dataclass in
    catalog.py. When the catalog migrates to the DB, this table becomes the
    join target for `monitor_metadata.owner_user_id`.
    """
    __tablename__ = "users"

    id           = Column(Text, primary_key=True)         # e.g. "tomas.castro"
    name         = Column(Text)                            # "Tomás Castro"
    short_name   = Column(Text)                            # "Tomás"
    avatar_url   = Column(Text)
    slack_handle = Column(Text)                            # "@tomas"


class MonitorMetadata(Base):
    """
    Full monitor definition — both the operational metadata (owner, team,
    priority) AND the query definition (PromQL expr, threshold, unit) that
    Prometheus alone doesn't carry. Joined at API-assembly time with live
    Prometheus values to produce a MonitorListItem / MonitorDetailResponse.

    This is the runtime source of truth (Option A): the assembler reads
    monitors from this table via `catalog_store.get_catalog()`, and the
    write endpoints (POST/PUT/DELETE /v1/monitors) let users add monitors at
    runtime without a code deploy. The Python `catalog.py` dict is retained
    only as the backfill seed and as a fallback when the table is empty.

    Column ↔ catalog.Monitor field mapping is 1:1: rule_id↔id, plus the
    query-definition columns added below (expr, unit, threshold_*, …).
    """
    __tablename__ = "monitor_metadata"

    rule_id        = Column(Text, primary_key=True)        # matches catalog dict key / Monitor.id

    # ── Operational metadata ──
    title          = Column(Text)                          # human-readable monitor name
    description    = Column(Text)
    team           = Column(Text)                          # "Platform" / "Data" / "Infra" / ...
    priority       = Column(Text)                          # "P1" / "P2" / "P3" / "P4"
    category       = Column(Text)                          # "Latency" / "Errors" / ...

    owner_user_id  = Column(Text, ForeignKey("users.id", ondelete="SET NULL"))
    owner_name     = Column(Text)                          # denormalized for the hot list path
    owner_short    = Column(Text)
    runbook_url    = Column(Text)

    # ── Query definition (the bits that used to live only in catalog.py) ──
    expr                 = Column(Text)                    # PromQL — single instant/range value
    unit                 = Column(Text)                    # "rps" / "ms" / "percent" / "bytes" / "short"
    service              = Column(Text)
    env                  = Column(Text)
    region               = Column(Text)
    cluster              = Column(Text)
    threshold_value      = Column(Float)                   # NULL → informational monitor
    threshold_comparator = Column(Text)                    # ">" / "<" / ">=" / "<=" / "==" / "!="
    evaluated_every_ms   = Column(Integer, nullable=False, server_default="60000")
    show_on_dashboard    = Column(Boolean, nullable=False, server_default="true")  # default-view tile?

    # ── Conditions tab (monitor type / aggregation / warn+crit / policy) ──
    monitor_type            = Column(Text, server_default="metric")    # metric / forecast / slo / composite
    aggregation             = Column(Text, server_default="rate")      # rate / p95 / p99 / avg / sum / max
    evaluation_window_ms    = Column(Integer, server_default="300000")
    threshold_warn          = Column(Float)
    threshold_critical      = Column(Float)
    recovery_threshold      = Column(Float)
    no_data_policy          = Column(Text, server_default="ignore")    # ignore / alert / ok
    flapping_required_evals = Column(Integer, server_default="3")
    flapping_window_ms      = Column(Integer, server_default="300000")
    # Permissions (who can edit / mute). Kept inline rather than a separate
    # table — single-row read for the Conditions tab; defaults derive from team.
    edit_team               = Column(Text)
    edit_scope              = Column(Text)
    mute_team               = Column(Text)
    mute_scope              = Column(Text)
    # Mute state — muted_until in the future ⇒ monitor renders as "muted"
    # (suppresses firing/degraded in the dashboard). NULL ⇒ not muted.
    muted_until             = Column(TIMESTAMP(timezone=True))
    muted_by                = Column(Text)
    mute_reason             = Column(Text)
    # NOTE: no related_monitor_ids column. Correlated monitors are discovered
    # dynamically at read time (shared service tag, ranked by live Pearson
    # correlation) — never stored per-row. See assembler._build_correlated_monitors.

    created_at     = Column(
        TIMESTAMP(timezone=True), nullable=False,
        server_default=func.now(),
    )
    updated_at     = Column(
        TIMESTAMP(timezone=True), nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    __table_args__ = (
        Index("idx_monitor_metadata_team",     "team"),
        Index("idx_monitor_metadata_priority", "priority"),
        Index("idx_monitor_metadata_category", "category"),
    )


class Deploy(Base):
    """
    Deployment / config-change event for one service. Powers the "Recent
    deploys / changes" panel in the monitor detail view. Today the API
    returns a hard-coded stub list ([a4bb, b769]) — once this table is
    populated (via GitHub Actions webhook → POST /v1/webhooks/deploy),
    the stub in assembler.assemble_insights() can be replaced with a real
    SELECT.
    """
    __tablename__ = "deploys"

    id           = Column(Text, primary_key=True)          # short SHA or release ID
    service      = Column(Text, nullable=False)            # which service was deployed
    version      = Column(Text)                            # semver / tag / branch ref
    deployed_by  = Column(Text)                            # username or "ci-bot"
    deployed_at  = Column(TIMESTAMP(timezone=True), nullable=False)

    __table_args__ = (
        # Dominant access pattern: "what was deployed on service X in the
        # last hour?" → service first, then deployed_at DESC.
        Index(
            "idx_deploys_service_time",
            "service", "deployed_at",
            postgresql_ops={"deployed_at": "DESC"},
        ),
    )


class MaintenanceWindow(Base):
    """
    A scheduled maintenance window for one monitor. While `now` is between
    starts_at and ends_at, the monitor renders as "muted" automatically —
    backs the "Mute · Maintenance window" menu action. Distinct from the
    ad-hoc `monitor_metadata.muted_until` (manual mute-for-N): a window is a
    planned start/end you can set in advance and cancel.

    Created via create_all() (new table → no ALTER needed).
    """
    __tablename__ = "maintenance_windows"

    id          = Column(BigInteger, primary_key=True, autoincrement=True)
    rule_id     = Column(
        Text,
        ForeignKey("monitor_metadata.rule_id", ondelete="CASCADE"),
        nullable=False,
    )
    starts_at   = Column(TIMESTAMP(timezone=True), nullable=False)
    ends_at     = Column(TIMESTAMP(timezone=True), nullable=False)
    reason      = Column(Text)
    created_by  = Column(Text)
    created_at  = Column(
        TIMESTAMP(timezone=True), nullable=False, server_default=func.now(),
    )

    __table_args__ = (
        # "which windows are active/upcoming for this monitor?" → rule_id, ends_at.
        Index("idx_maintenance_rule_ends", "rule_id", "ends_at"),
    )
