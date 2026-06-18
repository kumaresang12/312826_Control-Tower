"""
Token Pricing Table

Per-token USD costs for LLM/embedding models referenced by token usage events
(`*.token_usage`, `llm.usage.recorded`, etc.). Rates are USD per **single token**
(public list prices divided by 1,000), so cost = total_tokens * rate.

A normalized lookup (lowercase, stripped) is used so producer-supplied model
strings with mixed case still resolve. Unknown models fall back to
DEFAULT_RATE_USD_PER_TOKEN so cost is always populated.
"""

from typing import Optional


DEFAULT_RATE_USD_PER_TOKEN: float = 0.000002


_MODEL_RATES_USD_PER_TOKEN: dict[str, float] = {
    "amazon.titan-text-express-v1":   0.0000013,
    "amazon.titan-text-lite-v1":      0.0000004,
    "amazon.titan-embed-text-v1":     0.0000001,
    "amazon.titan-embed-text-v2":     0.0000001,

    "anthropic.claude-3-haiku":       0.00000125,
    "anthropic.claude-3-sonnet":      0.000009,
    "anthropic.claude-3-opus":        0.0000375,
    "anthropic.claude-3-5-sonnet":    0.000009,

    "claude-haiku-4-5":               0.0000024,
    "claude-sonnet-4-5":              0.000009,
    "claude-sonnet-4-6":              0.000009,
    "claude-opus-4-5":                0.00003,
    "claude-opus-4-6":                0.00003,
    "claude-opus-4-7":                0.00003,

    "gpt-3.5-turbo":                  0.0000015,
    "gpt-4":                          0.00003,
    "gpt-4-turbo":                    0.00002,
    "gpt-4o":                         0.0000075,
    "gpt-4o-mini":                    0.0000004,
    "gpt-5.1-chat":                   0.00003,

    "cohere.embed-english-v3":        0.0000001,
    "cohere.embed-multilingual-v3":   0.0000001,

    # Qwen (Alibaba / Azure)
    "qwen.qwen3-next-80b-a3b":        0.0000006,
    "qwen2.5-72b-instruct":           0.0000004,
    "qwen-turbo":                     0.0000002,
}


def get_rate_usd_per_token(model_name: Optional[str]) -> float:
    """Return per-token USD rate for the given model, or DEFAULT_RATE if unknown."""
    if not model_name:
        return DEFAULT_RATE_USD_PER_TOKEN
    key = str(model_name).strip().lower()
    return _MODEL_RATES_USD_PER_TOKEN.get(key, DEFAULT_RATE_USD_PER_TOKEN)


def calculate_token_cost_usd(total_tokens: Optional[int], model_name: Optional[str]) -> Optional[float]:
    """Compute total token cost in USD. Returns None when total_tokens is missing/invalid."""
    if total_tokens is None:
        return None
    try:
        tokens = int(total_tokens)
    except (TypeError, ValueError):
        return None
    if tokens < 0:
        return None
    rate = get_rate_usd_per_token(model_name)
    return round(tokens * rate, 8)


def is_token_usage_event(event_type: Optional[str]) -> bool:
    """True when an event's type indicates token-accounting (token_usage, usage.recorded, spend.recorded, etc.)."""
    if not event_type:
        return False
    lowered = str(event_type).lower()
    return ("token_usage" in lowered
            or "usage.recorded" in lowered
            or "spend.recorded" in lowered
            or lowered.endswith(".token.usage"))
