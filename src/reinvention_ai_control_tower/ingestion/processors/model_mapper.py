"""
Model Mapper

Parses model names from LiteLLM to extract provider and standardized model name.
Handles various model naming conventions across providers.
"""

import logging
from typing import NamedTuple

logger = logging.getLogger(__name__)


class ModelInfo(NamedTuple):
    """Parsed model information."""
    provider: str
    model_name: str


class ModelMapper:
    """Maps model strings to {provider, model_name}."""

    # Provider patterns: {model_prefix: (provider, model_name_fn)}
    _PROVIDER_MAP = {
        "gpt-": ("openai", lambda m: m),
        "text-davinci": ("openai", lambda m: m),
        "code-davinci": ("openai", lambda m: m),
        "claude-": ("anthropic", lambda m: m),
        "claude-haiku": ("anthropic", lambda m: m),
        "claude-sonnet": ("anthropic", lambda m: m),
        "claude-opus": ("anthropic", lambda m: m),
        "gemini-": ("google", lambda m: m),
        "palm-": ("google", lambda m: m),
        "text-bison": ("google", lambda m: m),
        "command-": ("cohere", lambda m: m),
        "command-light": ("cohere", lambda m: m),
        "command-xlarge": ("cohere", lambda m: m),
        "llama-": ("meta", lambda m: m),
        "mistral": ("mistralai", lambda m: m),
        "mixtral": ("mistralai", lambda m: m),
        "qwen": ("alibaba", lambda m: m),
        "yi-": ("01-ai", lambda m: m),
        "deepseek": ("deepseek", lambda m: m),
        "grok": ("xai", lambda m: m),
    }

    @staticmethod
    def parse(model_string: str | None) -> ModelInfo:
        """
        Parse a model string to extract provider and model name.

        Args:
            model_string: Model name/string from LiteLLM (e.g., "gpt-4-turbo", "claude-3-opus")

        Returns:
            ModelInfo with provider and model_name
        """
        if not model_string:
            return ModelInfo(provider="unknown", model_name="unknown")

        model_string = model_string.strip().lower()

        # Try to match known provider patterns
        for prefix, (provider, _name_fn) in ModelMapper._PROVIDER_MAP.items():
            if model_string.startswith(prefix):
                return ModelInfo(
                    provider=provider,
                    model_name=model_string,
                )

        # Handle special cases and full model matches
        special_cases = {
            "amazon.titan-text-express-v1": ("amazon", "amazon.titan-text-express-v1"),
            "amazon.titan-text-lite-v1": ("amazon", "amazon.titan-text-lite-v1"),
            "amazon.titan-embed-text-v1": ("amazon", "amazon.titan-embed-text-v1"),
            "amazon.titan-embed-text-v2": ("amazon", "amazon.titan-embed-text-v2"),
            "cohere.embed-english-v3": ("cohere", "cohere.embed-english-v3"),
            "cohere.embed-multilingual-v3": ("cohere", "cohere.embed-multilingual-v3"),
        }

        if model_string in special_cases:
            provider, model_name = special_cases[model_string]
            return ModelInfo(provider=provider, model_name=model_name)

        # Fallback: unknown provider
        logger.debug(f"Unknown model: {model_string}")
        return ModelInfo(provider="unknown", model_name=model_string)
