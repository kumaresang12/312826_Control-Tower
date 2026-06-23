"""
Module Schema Validator

Stage-2 validation: validates module-specific payload structure using
JSON Schema files loaded from ingestion/schemas/{module}_schema.json.
Runs after Pydantic envelope validation (Stage 1).
"""

import json
import logging
import os
from typing import Any

import jsonschema
from jsonschema import ValidationError as JsonSchemaValidationError

logger = logging.getLogger(__name__)

_SCHEMAS_DIR = os.path.join(os.path.dirname(__file__), "schemas")

_SUPPORTED_MODULES = frozenset(
    {
        "hub",
        "tools",
        "memory",
        "canvas",
        "connectors",
        "marketplace",
        "litellm",
    }
)


class ModuleSchemaValidator:
    """
    Validates incoming events against module-specific JSON schemas.

    Schemas are loaded once and cached in-process. Each schema file lives at
    ingestion/schemas/{module}_schema.json.
    """

    def __init__(self) -> None:
        self._cache: dict[str, dict[str, Any]] = {}

    def validate(self, event: dict[str, Any], module_name: str) -> None:
        """
        Validate *event* against the JSON schema for *module_name*.

        Raises:
            ValueError: human-readable message with the first schema violation.
        """
        if module_name not in _SUPPORTED_MODULES:
            raise ValueError(
                f"No JSON schema available for unknown module: {module_name!r}"
            )

        schema = self._load_schema(module_name)

        try:
            jsonschema.validate(instance=event, schema=schema)
        except JsonSchemaValidationError as exc:
            # Provide a concise message suitable for DLQ error_detail
            path = " → ".join(str(p) for p in exc.absolute_path) or "<root>"
            raise ValueError(
                f"Module schema validation failed [{module_name}] "
                f"at {path!r}: {exc.message}"
            ) from exc

    def _load_schema(self, module_name: str) -> dict[str, Any]:
        """Load and cache schema from disk."""
        if module_name not in self._cache:
            schema_path = os.path.join(
                _SCHEMAS_DIR, f"{module_name}_schema.json"
            )
            try:
                with open(schema_path, encoding="utf-8") as fh:
                    self._cache[module_name] = json.load(fh)
                logger.debug("Loaded JSON schema for module %r", module_name)
            except FileNotFoundError:
                raise ValueError(
                    f"JSON schema file not found for module {module_name!r}: "
                    f"{schema_path}"
                )
        return self._cache[module_name]
