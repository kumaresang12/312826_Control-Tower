"""
Unit tests for ModelMapper.parse().

Table-driven tests cover: None/empty input, prefix matches, special-case
exact matches, case insensitivity, whitespace stripping, and unknown fallback.
"""

import pytest

from reinvention_ai_control_tower.ingestion.processors.model_mapper import (
    ModelMapper,
    ModelInfo,
)


# ---------------------------------------------------------------------------
# Table-driven: prefix matches
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("model_string, expected_provider", [
    # OpenAI
    ("gpt-4o",                  "openai"),
    ("gpt-4-turbo",             "openai"),
    ("gpt-3.5-turbo",           "openai"),
    ("text-davinci-003",        "openai"),
    ("code-davinci-002",        "openai"),
    # Anthropic
    ("claude-3-opus-20240229",  "anthropic"),
    ("claude-3-sonnet-20240229","anthropic"),
    ("claude-haiku-3",          "anthropic"),
    ("claude-sonnet-4-5",       "anthropic"),
    ("claude-opus-4",           "anthropic"),
    # Google
    ("gemini-1.5-pro",          "google"),
    ("gemini-pro",              "google"),
    ("palm-2",                  "google"),
    ("text-bison-001",          "google"),
    # Cohere (prefix)
    ("command-r-plus",          "cohere"),
    ("command-light-nightly",   "cohere"),
    ("command-xlarge-nightly",  "cohere"),
    # Meta
    ("llama-3-8b",              "meta"),
    ("llama-2-70b-chat",        "meta"),
    # MistralAI
    ("mistral-7b-instruct",     "mistralai"),
    ("mixtral-8x7b",            "mistralai"),
    # Alibaba
    ("qwen-72b",                "alibaba"),
    # 01-AI
    ("yi-34b",                  "01-ai"),
    # DeepSeek
    ("deepseek-coder",          "deepseek"),
    # xAI
    ("grok-1",                  "xai"),
])
def test_prefix_match(model_string, expected_provider):
    result = ModelMapper.parse(model_string)
    assert result.provider == expected_provider
    assert result.model_name == model_string.strip().lower()


# ---------------------------------------------------------------------------
# Table-driven: special-case exact matches
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("model_string, expected_provider, expected_model_name", [
    ("amazon.titan-text-express-v1",    "amazon", "amazon.titan-text-express-v1"),
    ("amazon.titan-text-lite-v1",       "amazon", "amazon.titan-text-lite-v1"),
    ("amazon.titan-embed-text-v1",      "amazon", "amazon.titan-embed-text-v1"),
    ("amazon.titan-embed-text-v2",      "amazon", "amazon.titan-embed-text-v2"),
    ("cohere.embed-english-v3",         "cohere", "cohere.embed-english-v3"),
    ("cohere.embed-multilingual-v3",    "cohere", "cohere.embed-multilingual-v3"),
])
def test_special_case_exact_match(model_string, expected_provider, expected_model_name):
    result = ModelMapper.parse(model_string)
    assert result.provider == expected_provider
    assert result.model_name == expected_model_name


# ---------------------------------------------------------------------------
# None / empty input
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("model_string", [None, "", "   "])
def test_none_or_empty_returns_unknown(model_string):
    result = ModelMapper.parse(model_string)
    assert result == ModelInfo(provider="unknown", model_name="unknown")


# ---------------------------------------------------------------------------
# Case insensitivity and whitespace stripping
# ---------------------------------------------------------------------------

def test_uppercase_input_is_normalised():
    result = ModelMapper.parse("GPT-4O")
    assert result.provider == "openai"
    assert result.model_name == "gpt-4o"


def test_mixed_case_input_is_normalised():
    result = ModelMapper.parse("Claude-3-Opus-20240229")
    assert result.provider == "anthropic"


def test_leading_trailing_whitespace_stripped():
    result = ModelMapper.parse("  gpt-4  ")
    assert result.provider == "openai"
    assert result.model_name == "gpt-4"


def test_special_case_uppercase_matches():
    result = ModelMapper.parse("AMAZON.TITAN-TEXT-EXPRESS-V1")
    assert result.provider == "amazon"


# ---------------------------------------------------------------------------
# Unknown model fallback
# ---------------------------------------------------------------------------

def test_unknown_model_returns_unknown_provider():
    result = ModelMapper.parse("some-future-model-xyz")
    assert result.provider == "unknown"


def test_unknown_model_preserves_model_name():
    result = ModelMapper.parse("  My-Custom-Model  ")
    assert result.model_name == "my-custom-model"


# ---------------------------------------------------------------------------
# Return type
# ---------------------------------------------------------------------------

def test_returns_model_info_named_tuple():
    result = ModelMapper.parse("gpt-4o")
    assert isinstance(result, ModelInfo)
    assert hasattr(result, "provider")
    assert hasattr(result, "model_name")
