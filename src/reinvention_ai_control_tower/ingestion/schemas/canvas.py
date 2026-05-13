"""
Payload schemas for canvas module events.

All canvas-owned event types follow the canvas.* prefix convention so the
module schema validator (which enforces ^canvas\\.) accepts them.

  tools.control_tower_task.*       — CT task notifications (tools prefix, tools topic)
  canvas.project.*                 — project lifecycle
  canvas.journey.*                 — journey lifecycle
  canvas.journey_phase.*           — phase management
  canvas.journey_step.*            — step management
  canvas.task.*                    — canvas task operations
  canvas.session.*                 — session lifecycle
"""
from __future__ import annotations

from typing import Any, Optional

from .base import BasePayload


# ─────────────────────────────────────────────────────────────────────────────
# Shared sub-models
# ─────────────────────────────────────────────────────────────────────────────

class FieldChanges(BasePayload):
    """Generic old/new value map used in *.updated events."""
    old: Any = None
    new: Any = None


# ─────────────────────────────────────────────────────────────────────────────
# tools.control_tower_task.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasCTTaskProjectDetailsUpdated(BasePayload):
    """tools.control_tower_task.project_details_updated"""
    recipient_user_id: str
    actor_name: str
    project_id: str
    project_name: str


class CanvasCTTaskTeamMemberAdded(BasePayload):
    """tools.control_tower_task.team_member_added"""
    recipient_user_id: str
    actor_name: str
    project_id: str
    project_name: str
    added_user_id: str
    added_user_name: str


class CanvasCTTaskTeamMemberRemoved(BasePayload):
    """tools.control_tower_task.team_member_removed"""
    recipient_user_id: str
    actor_name: str
    project_id: str
    project_name: str
    removed_user_id: str
    removed_user_name: str


class CanvasCTTaskProjectArchived(BasePayload):
    """tools.control_tower_task.project_archived"""
    recipient_user_id: str
    actor_name: str
    project_id: str
    project_name: str


class CanvasCTTaskProjectRestored(BasePayload):
    """tools.control_tower_task.project_restored"""
    recipient_user_id: str
    actor_name: str
    project_id: str
    project_name: str


class CanvasCTTaskTaskAssigned(BasePayload):
    """tools.control_tower_task.task_assigned"""
    recipient_user_id: str
    actor_name: str
    project_name: str
    task_type: str
    phase_name: str
    step_name: str
    workflow_id: Optional[str] = None
    step_id: Optional[str] = None


class CanvasCTTaskTaskUnassigned(BasePayload):
    """tools.control_tower_task.task_unassigned"""
    recipient_user_id: str
    actor_name: str
    project_name: str
    task_type: str
    phase_name: str
    step_name: str
    workflow_id: Optional[str] = None
    step_id: Optional[str] = None


# ─────────────────────────────────────────────────────────────────────────────
# project.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasProjectCreated(BasePayload):
    """canvas.project.created"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    owner_user_id: str


class CanvasProjectFailed(BasePayload):
    """canvas.project.failed"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    owner_user_id: str
    error_message: str


# ─────────────────────────────────────────────────────────────────────────────
# journey.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasJourneyCreated(BasePayload):
    """canvas.journey.created"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    chat_id: Optional[str] = None
    phase_count: int
    step_count: int


# ─────────────────────────────────────────────────────────────────────────────
# journey_phase.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasJourneyPhaseAdded(BasePayload):
    """canvas.journey_phase.added"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    phase_order: int


class CanvasJourneyPhaseUpdated(BasePayload):
    """canvas.journey_phase.updated"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    changed_fields: list[str]
    changes: dict[str, Any]


# ─────────────────────────────────────────────────────────────────────────────
# journey_step.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasJourneyStepAdded(BasePayload):
    """canvas.journey_step.added"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    step_id: str
    step_name: str
    step_index: int


class CanvasJourneyStepUpdated(BasePayload):
    """canvas.journey_step.updated"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    step_id: str
    step_name: str
    changed_fields: list[str]
    changes: dict[str, Any]


class CanvasJourneyStepRemoved(BasePayload):
    """canvas.journey_step.removed"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    step_id: str
    step_name: str


class CanvasJourneyStepTeamMemberAdded(BasePayload):
    """canvas.journey_step.team_member.added"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    step_id: str
    step_name: str
    added_user_id: str
    added_user_name: str


class CanvasJourneyStepTeamMemberRemoved(BasePayload):
    """canvas.journey_step.team_member.removed"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    step_id: str
    step_name: str
    removed_user_id: str
    removed_user_name: str


class CanvasJourneyStepCreationFailed(BasePayload):
    """canvas.journey_step.creation_failed"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    step_name: str
    error_message: str


# ─────────────────────────────────────────────────────────────────────────────
# canvas.task.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasTaskAssignFailed(BasePayload):
    """canvas.task.assign_failed"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    journey_id: str
    phase_id: str
    phase_name: str
    step_id: str
    step_name: str
    task_id: str
    task_type: str
    target_user_id: str
    error_message: str


# ─────────────────────────────────────────────────────────────────────────────
# session.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasSessionCreated(BasePayload):
    """canvas.session.created"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    chat_id: str
    project_id: str
    project_name: str
    session_title: Optional[str] = None
    session_type: str


class CanvasSessionUpdated(BasePayload):
    """canvas.session.updated"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    chat_id: str
    project_id: str
    project_name: str
    session_title: Optional[str] = None
    session_type: str


class CanvasSessionCreateFailed(BasePayload):
    """canvas.session.create_failed"""
    recipient_user_id: str
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    session_type: str
    error_message: str
