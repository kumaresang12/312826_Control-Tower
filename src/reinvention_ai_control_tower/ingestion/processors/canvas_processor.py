"""
Canvas Event Processor

Maps every canvas.* event into:
  fact_fields   → event_fact (envelope + sub_topic/description/severity)
  detail_fields → canvas_event_details (project/member/task columns + tail payload)
"""

from typing import Any, Dict

from reinvention_ai_control_tower.ingestion.processors.base_processor import BaseProcessor


class CanvasProcessor(BaseProcessor):
    """Processes Canvas events"""

    async def normalize(self, event: Dict[str, Any]) -> Dict[str, Any]:
        payload = event.get("payload") or {}

        fact_fields = self._extract_fact_fields(event, "canvas")

        # Resolve target_user_id / target_user_name from the various sub-topic
        # specific keys.  The sub_topic in event_fact tells you which action
        # this user was the target of (added/removed/assigned/unassigned).
        target_user_id = (
            payload.get("added_user_id")
            or payload.get("removed_user_id")
            or payload.get("assigned_user_id")
            or payload.get("unassigned_user_id")
        )
        target_user_name = (
            payload.get("added_user_name")
            or payload.get("removed_user_name")
            or payload.get("assigned_user_name")
            or payload.get("unassigned_user_name")
        )

        # Backward-compat summary consumed by NormalizedEventsDB.
        payload_summary = {
            k: v
            for k, v in {
                "project_id":           payload.get("project_id"),
                "project_name":         payload.get("project_name"),
                "actor_name":           payload.get("actor_name"),
                "added_user_id":        payload.get("added_user_id"),
                "added_user_name":      payload.get("added_user_name"),
                "removed_user_id":      payload.get("removed_user_id"),
                "removed_user_name":    payload.get("removed_user_name"),
                "task_id":              payload.get("task_id"),
                "task_type":            payload.get("task_type"),
                "task_status":          payload.get("task_status"),
                "phase_name":           payload.get("phase_name"),
                "step_name":            payload.get("step_name"),
                "assigned_user_id":     payload.get("assigned_user_id"),
                "unassigned_user_id":   payload.get("unassigned_user_id"),
                "error_message":        payload.get("error_message"),
            }.items()
            if v is not None and v != ""
        }

        detail_fields = {
            "event_time": fact_fields["event_time"],
            "event_id": fact_fields["event_id"],
            "tenant_id": fact_fields["tenant_id"],
            "region": fact_fields["region"],
            "event_type": fact_fields.get("event_type"),

            # Project context
            "project_id": payload.get("project_id"),
            "project_name": payload.get("project_name"),
            "owner_user_id": payload.get("owner_user_id"),
            "actor_name": payload.get("actor_name"),

            # Member / task target user
            "target_user_id": target_user_id,
            "target_user_name": target_user_name,

            # Task hierarchy (only set on canvas.task.* events)
            "journey_id": payload.get("journey_id"),
            "phase_id": payload.get("phase_id"),
            "phase_name": payload.get("phase_name"),
            "canvas_step_id": payload.get("step_id"),
            "canvas_step_name": payload.get("step_name"),
            "task_id": payload.get("task_id"),
            "task_status": payload.get("task_status"),
            "task_type": payload.get("task_type"),
            "chat_id": payload.get("chat_id"),

            # Outcome / metrics tail
            "byte_count": payload.get("byte_count"),
            "error_code": fact_fields.get("error_code"),
            "error_message": payload.get("error_message"),

            # Tail payload — full payload kept for fields not promoted
            "payload": payload or None,
            "payload_summary": payload_summary,
        }

        return {"fact_fields": fact_fields, "detail_fields": detail_fields}
