"""
How to talk to each NLP provider (Azure, Bedrock, or a local vLLM server).

Which models each provider offers lives in the models package, which this package depends on.
"""

from cumulus_library.builders.nlp.providers.base import (
    MAX_RETRIES,
    Prompt,
    PromptResponse,
    Provider,
    TokenStats,
    UnreachableModel,
    is_rate_limit_error,
    print_error,
    retry_after_seconds,
    sum_token_stats,
)
from cumulus_library.builders.nlp.providers.bedrock import BedrockProvider
from cumulus_library.builders.nlp.providers.claude_schema import transform_schema
from cumulus_library.builders.nlp.providers.openai_api import (
    AzureProvider,
    OpenAIProvider,
    VllmProvider,
)
from cumulus_library.builders.nlp.providers.registry import PROVIDER_CLASSES

__all__ = [
    "MAX_RETRIES",
    "PROVIDER_CLASSES",
    "AzureProvider",
    "BedrockProvider",
    "OpenAIProvider",
    "Prompt",
    "PromptResponse",
    "Provider",
    "TokenStats",
    "UnreachableModel",
    "VllmProvider",
    "is_rate_limit_error",
    "print_error",
    "retry_after_seconds",
    "sum_token_stats",
    "transform_schema",
]
