"""
Logs UI API endpoints (search / context / details / traces + real-time streaming).
"""

from reinvention_ai_control_tower.api_endpoints.logs_ui.logs_router import router as logs_router
from reinvention_ai_control_tower.api_endpoints.logs_ui.stream_router import router as stream_router

# Backwards-compatible alias for the logs UI router.
router = logs_router

__all__ = ["logs_router", "stream_router", "router"]
