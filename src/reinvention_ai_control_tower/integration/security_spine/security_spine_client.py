import httpx
from typing import Dict, Any, Optional
from reinvention_ai_control_tower.config import settings
import logging
import uuid
import json

logger = logging.getLogger(__name__)

class SecuritySpineClient:
    """
    Client for the OPA-backed Authorization Decision API.
    Calls POST /v1/policies/decide and returns allow/deny.
    """

    def __init__(self):
        self.base_url = settings.SECURITY_SPINE_URL.rstrip("/")
        self.timeout = settings.DECISION_API_TIMEOUT_SECONDS  # add to config.py

    async def evaluate_policy(
        self,
        user_token: str,
        api_uri: str,
        api_verb: str,
        request_context: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Evaluate OPA RBAC policy for a given API call.
        Fails closed (deny) if Decision API is unreachable or errors.

        Security: Never fails open. Timeout and connection errors → deny.
        """
        data: Dict[str, Any] = {
            "api": {
                "uri": api_uri,
                "verb": api_verb,
            }
        }
        if request_context:
            data["resource"] = request_context  # piggyback on existing resource field
        payload = {"data": data}
        logger.debug(
            "Decision API request summary: %s",
            json.dumps(
                {
                    "api": data["api"],
                    "has_resource": "resource" in data,
                    "resource_keys": sorted(request_context.keys()) if request_context else [],
                },
                default=str,
            ),
        )
        # headers = {
        #     "Authorization": f"Bearer {user_token}",
        #     "Content-Type": "application/json",
        # }
        

        headers = {
            "Authorization": f"Bearer {user_token}",
            "Content-Type": "application/json",
            "x-trace-id": str(uuid.uuid4()),
            "x-request-id": str(uuid.uuid4()),
        }

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                response = await client.post(
                    f"{self.base_url}/v1/policies/decide",
                    json=payload,
                    headers=headers,
                )
                response.raise_for_status()
                return response.json().get("result", {"decision": "deny"})

        except httpx.TimeoutException:
            logger.error(
                "Decision API timeout for %s %s — failing closed",
                api_verb, api_uri
            )
            return {"decision": "deny", "reasons": [{"code": "DECISION_API_TIMEOUT"}]}

        except httpx.HTTPStatusError as exc:
            logger.error(
                "Decision API HTTP error %s for %s %s",
                exc.response.status_code, api_verb, api_uri
            )
            return {"decision": "deny", "reasons": [{"code": "DECISION_API_ERROR"}]}

        except Exception:
            logger.exception("Unexpected error calling Decision API — failing closed")
            return {"decision": "deny", "reasons": [{"code": "DECISION_API_UNAVAILABLE"}]}