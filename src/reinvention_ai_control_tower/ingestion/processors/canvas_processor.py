from typing import Dict, Any
from reinvention_ai_control_tower.ingestion.processors.base_processor import BaseProcessor

class CanvasProcessor(BaseProcessor):
    """Processes Canvas events"""
    
    async def normalize(
        self,
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Normalize Canvas event to Ops Event Model.
        """
        normalized = self._extract_common_fields(event)

        normalized["event_category"] = "canvas"

        payload = event.get("payload", {}) or {}

        # workflow_id and asset_id at root level (null for most canvas events)
        normalized["workflow_id"] = event.get("workflow_id")
        normalized["asset_id"] = event.get("asset_id")

        # step_id: root is null for project events; task events carry it in payload
        normalized["step_id"] = event.get("step_id") or payload.get("step_id")

        # error_code and token_count are at root level — base processor does not extract these
        normalized["error_code"] = event.get("error_code")
        normalized["token_count"] = event.get("token_count")

        # Metrics
        normalized["latency_ms"] = event.get("latency_ms") or payload.get("latency_ms")
        normalized["byte_count"] = payload.get("byte_count")
        normalized["error_message"] = payload.get("error_message")

        normalized["status"] = self._extract_status(event)

        # Build payload_summary from actual canvas payload fields.
        # Fields are event-type specific — missing ones resolve to None and are excluded.
        # project events:   project_id, project_name, actor_name
        # member events:    + added/removed user id & name
        # task events:      + task_id, task_type, task_status, phase_name, step_name,
        #                     assigned_user_id / unassigned_user_id
        normalized["payload_summary"] = {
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

        return normalized

