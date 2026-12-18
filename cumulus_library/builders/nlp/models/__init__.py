"""
Which models each provider offers, and on what terms.

Each provider has its own catalog module, keyed by our --nlp-model ID, of its own ProviderModel
subclass. The quirks recorded there (IDs, prices, which request features a model accepts) are
part of that provider's API contract, so they live per provider rather than per model.

This package is plain data: it imports no provider SDKs, and the providers package depends on
it (never the other way around).
"""

from cumulus_library.builders.nlp.models.azure import AzureModel
from cumulus_library.builders.nlp.models.base import ProviderModel, TokenPrices
from cumulus_library.builders.nlp.models.bedrock import BedrockModel
from cumulus_library.builders.nlp.models.local import LocalModel
from cumulus_library.builders.nlp.models.registry import (
    MODELS_BY_PROVIDER,
    deprecated_model_ids,
    deprecation_notice,
    find_model,
    get_model,
    model_ids,
    prices_for,
)

__all__ = [
    "MODELS_BY_PROVIDER",
    "AzureModel",
    "BedrockModel",
    "LocalModel",
    "ProviderModel",
    "TokenPrices",
    "deprecated_model_ids",
    "deprecation_notice",
    "find_model",
    "get_model",
    "model_ids",
    "prices_for",
]
