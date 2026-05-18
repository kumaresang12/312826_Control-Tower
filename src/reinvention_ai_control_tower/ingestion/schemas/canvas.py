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
# project.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasProjectCreated(BasePayload):
    """canvas.project.created"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    owner_user_id: str
    description: str
    severity: str


class CanvasProjectFailed(BasePayload):
    """canvas.project.failed"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    owner_user_id: str
    error_message: str


class CanvasProjectUpdated(BasePayload):
    """canvas.project.updated"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    owner_user_id: str
    description: str
    severity: str


class CanvasProjectTeamMemberAdded(BasePayload):
    """canvas.project.team_member.added"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    added_user_id: str
    added_user_name: str
    description: str
    severity: str


class CanvasProjectTeamMemberRemoved(BasePayload):
    """canvas.project.team_member.removed"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    removed_user_id: str
    removed_user_name: str
    description: str
    severity: str


class CanvasProjectArchived(BasePayload):
    """canvas.project.archived"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    description: str
    severity: str


class CanvasProjectRestored(BasePayload):
    """canvas.project.restored"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    description: str
    severity: str


# ─────────────────────────────────────────────────────────────────────────────
# journey.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasJourneyCreated(BasePayload):
    """canvas.journey.created"""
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


class CanvasTaskAssigned(BasePayload):
    """canvas.task.assigned"""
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
    assigned_user_id: str
    assigned_user_name: str
    description: str
    severity: str


class CanvasTaskUnassigned(BasePayload):
    """canvas.task.unassigned"""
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
    unassigned_user_id: str
    unassigned_user_name: str
    description: str
    severity: str


# ─────────────────────────────────────────────────────────────────────────────
# session.*
# ─────────────────────────────────────────────────────────────────────────────

class CanvasSessionCreated(BasePayload):
    """canvas.session.created"""
    actor_id: str
    actor_name: str
    chat_id: str
    project_id: str
    project_name: str
    session_type: str


class CanvasSessionUpdated(BasePayload):
    """canvas.session.updated"""
    actor_id: str
    actor_name: str
    chat_id: str
    project_id: str
    project_name: str
    session_type: str



# Generated by GitHub Copilot
class CanvasSessionCreateFailed(BasePayload):
    """canvas.session.create_failed"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    session_type: str
    error_message: str

# Add any missing event types below as needed for full coverage

# Generated by GitHub Copilot
class CanvasProjectDeleted(BasePayload):
    """canvas.project.deleted"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str

class CanvasJourneyDeleted(BasePayload):
    """canvas.journey.deleted"""
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str

class CanvasJourneyPhaseRemoved(BasePayload):
    """canvas.journey_phase.removed"""
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str

class CanvasJourneyPhaseCreationFailed(BasePayload):
    """canvas.journey_phase.creation_failed"""
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_name: str
    error_message: str

class CanvasJourneyPhaseRestored(BasePayload):
    """canvas.journey_phase.restored"""
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str

class CanvasJourneyStepRestored(BasePayload):
    """canvas.journey_step.restored"""
    actor_id: str
    actor_name: str
    journey_id: str
    project_id: str
    project_name: str
    phase_id: str
    phase_name: str
    step_id: str
    step_name: str

class CanvasTaskCompleted(BasePayload):
    """canvas.task.completed"""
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
    completed_user_id: str
    completed_user_name: str
    description: str
    severity: str

class CanvasTaskCreationFailed(BasePayload):
    """canvas.task.creation_failed"""
    actor_id: str
    actor_name: str
    project_id: str
    project_name: str
    journey_id: str
    phase_id: str
    phase_name: str
    step_id: str
    step_name: str
    task_type: str
    error_message: str

class CanvasSessionDeleted(BasePayload):
    """canvas.session.deleted"""
    actor_id: str
    actor_name: str
    chat_id: str
    project_id: str
    project_name: str
    session_type: str

class CanvasSessionRestored(BasePayload):
    """canvas.session.restored"""
    actor_id: str
    actor_name: str
    chat_id: str
    project_id: str
    project_name: str
    session_type: str
