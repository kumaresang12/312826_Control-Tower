"""Payload schemas for hub module events (hub.*)."""
from __future__ import annotations

from typing import Optional

from .base import BasePayload


class HubWorkflowStarted(BasePayload):
    """hub.workflow.started"""
    workflow_name: str
    initiated_by: Optional[str] = None
    step_count: Optional[int] = None


class HubWorkflowCompleted(BasePayload):
    """hub.workflow.completed"""
    workflow_name: str
    step_count: Optional[int] = None
    latency_ms: Optional[int] = None


class HubWorkflowFailed(BasePayload):
    """hub.workflow.failed"""
    workflow_name: str
    failed_step: Optional[str] = None
    error_code: Optional[str] = None
    error_message: Optional[str] = None


class HubWorkflowStepStarted(BasePayload):
    """hub.workflow.step.started"""
    workflow_name: str
    step_name: str
    step_index: Optional[int] = None


class HubWorkflowStepCompleted(BasePayload):
    """hub.workflow.step.completed"""
    workflow_name: str
    step_name: str
    latency_ms: Optional[int] = None


class HubWorkflowStepFailed(BasePayload):
    """hub.workflow.step.failed"""
    workflow_name: str
    step_name: str
    error_code: Optional[str] = None
    error_message: Optional[str] = None


class HubStreamStarted(BasePayload):
    """hub.stream.started"""
    model: str
    timestamp: float
    status: str
    description: Optional[str] = None
    severity: Optional[str] = None


class HubStreamCompleted(BasePayload):
    """hub.stream.completed"""
    timestamp: float | str
    is_task_complete: bool
    task_name: str
    task_response: str
    latency_ms: int
    total_characters: int
    total_chunks: int
    model: Optional[str] = None
    total_time_ms: Optional[int] = None
    description: Optional[str] = None
    severity: Optional[str] = None


class HubJourneyExecutionStarted(BasePayload):
    """hub.journey.execution.started"""
    timestamp: float | str
    total_steps: int
    workflow_id: Optional[str] = None
    status: Optional[str] = None
    message: Optional[str] = None
    event_message: Optional[str] = None
    description: Optional[str] = None
    severity: Optional[str] = None


class HubJourneyExecutionCompleted(BasePayload):
    """hub.journey.execution.completed"""
    timestamp: float | str
    total_steps: int
    steps_completed: int
    steps_failed: int
    steps_skipped: int
    status: Optional[str] = None
    workflow_id: Optional[str] = None
    journey_id: Optional[str] = None
    message: Optional[str] = None
    event_message: Optional[str] = None
    description: Optional[str] = None
    severity: Optional[str] = None


class HubStepExecutionStarted(BasePayload):
    """hub.step.execution.started"""
    timestamp: float | str
    step_number: int
    step_name: str
    agent_id: str
    eventMessage: Optional[str] = None
    step_id: Optional[str] = None
    agent_used: Optional[str] = None
    matched_agent_name: Optional[str] = None
    mcp_tool_name: Optional[str] = None
    tool_chain: Optional[list[str]] = None
    description: Optional[str] = None
    severity: Optional[str] = None


class HubStepExecutionCompleted(BasePayload):
    """hub.step.execution.completed"""
    timestamp: float | str
    step_number: int
    step_name: str
    agent_id: str
    output_length: int
    duration_ms: int
    eventMessage: Optional[str] = None
    step_description: Optional[str] = None
    error: Optional[str] = None
    latency_ms: Optional[int] = None
    mcp_tool_name: Optional[str] = None
    tool_chain: Optional[list[str]] = None
    model: Optional[str] = None
    description: Optional[str] = None
    severity: Optional[str] = None


class HubStepExecutionFailed(BasePayload):
    """hub.step.execution.failed"""
    timestamp: float | str | None = None
    step_number: int
    step_name: str
    agent_id: str
    error: str
    duration_ms: int
    output_length: int | None = None
    eventMessage: Optional[str] = None
    status: Optional[str] = None
    mcp_tool_name: Optional[str] = None
    tool_chain: Optional[list[str]] = None
    description: Optional[str] = None
    severity: Optional[str] = None


class HubStepExecutionRetry(BasePayload):
    """hub.step.execution.retry"""
    timestamp: float | str
    step_number: int
    step_name: str
    agent_id: str
    retry_attempt: int
    max_attempts: int
    retry_reason: str
    retry_type: str
    eventMessage: Optional[str] = None
    description: Optional[str] = None
    severity: Optional[str] = None


class HubResourceNotFound(BasePayload):
    """hub.resource.not_found"""
    error: str
    error_message: str
    http_status: int
    endpoint: str
    method: str
    description: Optional[str] = None
    severity: Optional[str] = None


class HubAuthFailed(BasePayload):
    """hub.auth.failed"""
    error: str
    error_message: str
    http_status: int
    endpoint: str
    method: str
    description: Optional[str] = None
    severity: Optional[str] = None


class HubStateConflict(BasePayload):
    """hub.state.conflict"""
    error: str
    error_message: str
    http_status: int
    endpoint: str
    method: str
    description: Optional[str] = None
    severity: Optional[str] = None
