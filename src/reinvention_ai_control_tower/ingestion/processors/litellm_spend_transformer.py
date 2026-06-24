"""
LiteLLM Spend Transformer

Transforms LiteLLM SpendLogs records into Control Tower KafkaEvent format.
"""

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from reinvention_ai_control_tower.ingestion.processors.model_mapper import (
    ModelMapper,
)

logger = logging.getLogger(__name__)


class LiteLLMSpendTransformer:
    """Transform LiteLLM SpendLogs to KafkaEvent format."""

    @staticmethod
    def transform(
        spend_log: dict[str, Any],
        tenant_id: str,
        region: str = "us-east-1",
    ) -> dict[str, Any]:
        """
        Transform a LiteLLM SpendLog record to Control Tower KafkaEvent format.
        Extracts rich metadata from JSONB fields for full observability.

        Args:
            spend_log: Dictionary with LiteLLM spend log data
            tenant_id: Control Tower tenant ID for this record
            region: Optional region (defaults to "us-east-1")

        Returns:
            Dictionary matching KafkaEvent schema
        """
        try:
            # Extract model info
            model_string = spend_log.get("model")
            model_info = ModelMapper.parse(model_string)
            provider = spend_log.get("custom_llm_provider") or model_info.provider

            # Calculate total tokens — cast defensively; LiteLLM may return strings or decimals
            def _to_int(val) -> int:
                try:
                    return int(val) if val is not None else 0
                except (TypeError, ValueError):
                    return 0

            input_tokens = _to_int(spend_log.get("prompt_tokens"))
            output_tokens = _to_int(spend_log.get("completion_tokens"))
            total_tokens = _to_int(spend_log.get("total_tokens")) or (
                input_tokens + output_tokens
            )

            # Parse event time (startTime is primary)
            event_time = spend_log.get("startTime")
            if isinstance(event_time, str):
                try:
                    event_time = datetime.fromisoformat(
                        event_time.replace("Z", "+00:00")
                    )
                except (ValueError, AttributeError):
                    event_time = datetime.now(timezone.utc)
            elif event_time is None:
                event_time = datetime.now(timezone.utc)

            # Ensure UTC
            if event_time.tzinfo is None:
                event_time = event_time.replace(tzinfo=timezone.utc)

            # Extract metadata from JSONB fields
            # request_tags DB column may be a list (from x-litellm-tags header, e.g. ["feature:chat","env:dev"])
            # or a dict (from metadata.request_tags). Parse list format into a dict, then merge with
            # any request_tags dict already present in the metadata JSONB.
            _raw_request_tags = spend_log.get("request_tags")
            metadata = spend_log.get("metadata") or {}
            if isinstance(_raw_request_tags, dict):
                request_tags = _raw_request_tags
            elif isinstance(_raw_request_tags, list):
                parsed: dict[str, str] = {}
                for tag in _raw_request_tags:
                    if isinstance(tag, str) and ":" in tag:
                        k, _, v = tag.partition(":")
                        parsed[k.strip()] = v.strip()
                request_tags = {**(metadata.get("request_tags") or {}), **parsed}
            else:
                request_tags = metadata.get("request_tags") or {}

            # Extract correlation IDs and caller info from metadata
            # Priority: metadata.ih_correlation_id > request_tags.trace_id > session_id
            # Each caller module passes its own key: {module_name}_correlation_id
            # e.g. ih_correlation_id, memory_correlation_id, chat_correlation_id, etc.
            # Scan metadata for any such key rather than hardcoding module names.
            correlation_id = next(
                (v for k, v in metadata.items() if k.endswith("_correlation_id") and v),
                None,
            ) or request_tags.get("trace_id") or spend_log.get("session_id") or str(uuid.uuid4())

            # Extract feature and environment from tags
            feature = request_tags.get("feature")
            environment = request_tags.get("env")
            product_caller = metadata.get("product_caller") or metadata.get(
                "caller"
            )

            # User identification (prefer end_user over user)
            user_id = spend_log.get("end_user") or spend_log.get("user") or "litellm-system"

            # Tenant routing: prefer team_id (always populated) over passed-in tenant_id
            # team_id in SpendLogs directly maps to the tenant (e.g. "emtenant1")
            team_id = spend_log.get("team_id")
            resolved_tenant_id = team_id or tenant_id

            # Organization ID for additional context
            org_id = spend_log.get("organization_id")

            # Extract cost
            spend_usd = spend_log.get("spend") or 0.0

            # Build KafkaEvent payload
            event: dict[str, Any] = {
                "event_id": str(spend_log.get("request_id") or uuid.uuid4()),
                "event_type": "litellm.spend.recorded",
                "event_category": "litellm",
                "event_time": event_time.isoformat(),
                "schema_version": "v1.0.0",
                "tenant_id": resolved_tenant_id,
                "region": region,
                "trace_id": correlation_id,  # Use extracted correlation ID
                "user_id": user_id,
                "actor_type": "system",
                "status": spend_log.get("status") or "success",
                "latency_ms": spend_log.get("request_duration_ms"),
                "payload": {
                    "litellm_request_id": str(spend_log.get("request_id", "")),
                    "call_type": spend_log.get("call_type"),
                    "model_name": model_info.model_name,
                    "provider": provider,
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                    "total_tokens": total_tokens,
                    "spend_usd": float(spend_usd),
                    "feature": feature,
                    "environment": environment,
                    "product_caller": product_caller,
                    "session_id": spend_log.get("session_id"),
                    "cache_hit": spend_log.get("cache_hit"),
                    "organization_id": org_id,
                    "team_id": spend_log.get("team_id"),
                    "created_at": event_time.isoformat(),
                },
            }

            logger.debug(
                f"Transformed LiteLLM spend log: "
                f"model={model_info.model_name} tokens={total_tokens} cost=${spend_usd} "
                f"user={user_id} correlation_id={correlation_id}"
            )
            return event

        except Exception as e:
            logger.error(
                f"Error transforming LiteLLM spend log: {e}", exc_info=True
            )
            raise
