"""
Lookups across every provider's model catalog.

These are plain data reads, so they work without building a provider (which checks
credentials and makes a live request). The enables cost estimation and CLI check.
"""

import dataclasses
from collections.abc import Mapping

from cumulus_library import errors
from cumulus_library.builders.nlp.models import azure, bedrock, local
from cumulus_library.builders.nlp.models.base import ProviderModel, TokenPrices

# Each provider's catalog, by its --nlp-provider name
MODELS_BY_PROVIDER: dict[str, Mapping[str, ProviderModel]] = {
    "azure": azure.MODELS,
    "bedrock": bedrock.MODELS,
    "local": local.MODELS,
}


def model_ids() -> list[str]:
    """
    Every model ID that at least one provider offers.
    """
    return sorted(set().union(*MODELS_BY_PROVIDER.values()))


def _check_model_id(model_id: str | None) -> None:
    if not model_id:
        raise errors.CumulusLibraryError("An NLP model ID must be provided (using --nlp-model).")
    if model_id not in model_ids():
        raise errors.CumulusLibraryError(f"Unknown NLP model ID '{model_id}'")


def find_model(model_id: str | None, provider: str | None) -> ProviderModel | None:
    """
    How a provider offers a model, or None if it doesn't. Raises for an unknown model ID.
    """
    _check_model_id(model_id)
    return MODELS_BY_PROVIDER.get(provider or "local", {}).get(model_id)


def get_model(model_id: str | None, provider: str | None) -> ProviderModel:
    """
    Like find_model(), but raises if the provider doesn't offer the model.
    """
    model = find_model(model_id, provider)
    if not model:
        raise errors.CumulusLibraryError(
            f"Model '{model_id}' does not support the '{provider or 'local'}' provider."
        )
    return model


def prices_for(
    model_id: str | None, provider: str | None, *, use_batching: bool = False
) -> TokenPrices | None:
    """
    The prices a model is billed at on a provider, or None if we don't know them.
    """
    model = find_model(model_id, provider)
    prices = model and model.prices  # local models have none, they cost nothing
    if prices and use_batching and model.batches:
        # Currently, both Azure and Bedrock charge 50% for batch mode.
        # (Copy rather than edit in place - the prices object is shared catalog data.)
        prices = dataclasses.replace(prices, multiplier=0.5)
    return prices
