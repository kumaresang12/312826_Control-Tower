"""
Payload schemas for hub module events (hub.*).
"""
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
