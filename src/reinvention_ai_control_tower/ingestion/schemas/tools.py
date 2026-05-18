"""
Payload schemas for all tools module events.

Covers Backend and MCP Server sources from the Canvas sheet of
Module Event Emission to CT.xlsx.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Optional

from .base import BasePayload


# ─────────────────────────────────────────────────────────────────────────────
# Tool Lifecycle
# ─────────────────────────────────────────────────────────────────────────────

class ToolMetadata(BasePayload):
    title: Optional[str] = None
    description: Optional[str] = None
    domain: Optional[str] = None


class ToolPolicyAnnotations(BasePayload):
    allowed_classifications: list[str] = []
    required_redaction: Optional[bool] = None


class ToolsToolRegistered(BasePayload):
    """tools.tool.registered"""
    tool_id: str
    version: str
    registration_type: str
    registered_by: str
    schema_uri: Optional[str] = None
    metadata: Optional[ToolMetadata] = None
    policy_annotations: Optional[ToolPolicyAnnotations] = None


class ToolsToolDeprecated(BasePayload):
    """tools.tool.deprecated"""
    version: str
    deprecation_reason: str
    replacement_version: Optional[str] = None
    support_ends_at: Optional[datetime] = None
    deprecated_at: datetime


class ToolsToolRetired(BasePayload):
    """tools.tool.retired"""
    version: str
    retirement_reason: str
    replacement_version: Optional[str] = None
    retired_at: datetime


# ─────────────────────────────────────────────────────────────────────────────
# Kill Switch
# ─────────────────────────────────────────────────────────────────────────────

class ToolsTenantKillSwitchUpdated(BasePayload):
    """tools.tenant.kill_switch_updated — tool_id IS NULL for this event"""
    kill_switch_enabled: bool
    reason: str
    expires_at: Optional[datetime] = None
    enabled_at: datetime


# ─────────────────────────────────────────────────────────────────────────────
# Tool Invocation (Backend)
# ─────────────────────────────────────────────────────────────────────────────

class ToolsToolInvokedBackend(BasePayload):
    """tools.tool.invoked — Backend source"""
    tool_id: str


class ToolsToolFailedBackend(BasePayload):
    """tools.tool.failed — Backend source"""
    tool_id: str
    error_message: str
    
# Add LLM usage event schema matching the sample payload
class ToolsLlmUsageRecorded(BasePayload):
    """tools.llm.usage.recorded"""
    event_schema_version: str
    recorded_at: str
    module_name: str
    operation_name: str
    tool_id: str
    provider: str
    model_name: str
    request_id: str
    source_event_id: str
    tenant_id: str
    trace_id: str
    run_id: Optional[str] = None
    region: str
    user_id_hash: Optional[str] = None
    status: str
    outcome: str
    input_tokens: Optional[int] = None
    output_tokens: Optional[int] = None
    total_tokens: Optional[int] = None
    end_to_end_latency_ms: Optional[int] = None
    cost_usd: Optional[str] = None
    cost_status: Optional[str] = None
    error_type: Optional[str] = None
    idempotency_key: str
    metadata: Optional[dict[str, Any]] = None


class ToolsToolCompletedBackend(BasePayload):
    """tools.tool.completed — Backend source"""
    version: Optional[str] = None
    tool_id: str
    artifact_id: Optional[str] = None
    latency_ms: int


# ─────────────────────────────────────────────────────────────────────────────
# Tool Invocation (MCP Server)
# ─────────────────────────────────────────────────────────────────────────────

class ToolsToolInvokedMcp(BasePayload):
    """tools.tool.invoked — MCP Server source"""
    tool_id: str


class ToolsToolFailedMcp(BasePayload):
    """tools.tool.failed — MCP Server source"""
    error_message: str


class ToolsToolCompletedMcp(BasePayload):
    """tools.tool.completed — MCP Server source"""
    tool_id: str
    latency_ms: int


# ─────────────────────────────────────────────────────────────────────────────
# Artifact Lifecycle
# ─────────────────────────────────────────────────────────────────────────────

class ToolsArtifactCreated(BasePayload):
    """tools.artifact.created"""
    artifact_type: str
    version: str
    classification: Optional[str] = None
    tags: list[str] = []
    size_bytes: Optional[int] = None
    lineage_record_id: Optional[str] = None
    tool_id: Optional[str] = None


class ToolsArtifactVersioned(BasePayload):
    """tools.artifact.versioned"""
    artifact_type: str
    version: str
    parent_version: str
    change_summary: Optional[str] = None
    size_bytes: Optional[int] = None


class ToolsArtifactDeleted(BasePayload):
    """tools.artifact.deleted"""
    artifact_type: str
    version: str
    deleted_by: str
    deletion_reason: Optional[str] = None
    deleted_at: datetime
