"""The models we run on Azure OpenAI, and what Azure's API accepts for each."""

import dataclasses
import datetime

from cumulus_library.builders.nlp.models.base import ProviderModel, TokenPrices


@dataclasses.dataclass(frozen=True, kw_only=True)
class AzureModel(ProviderModel):
    """
    A model as Azure OpenAI offers it, and which Chat Completions features it accepts there.
    """

    azure_id: str  # Azure model name, e.g. "gpt-4o" (deployments may be named differently)
    schema: bool = True  # accepts a strict json_schema response format
    temperature: bool = True  # False for models that only accept their default temperature


# Keyed by --nlp-model ID
MODELS: dict[str, AzureModel] = {
    "gpt35": AzureModel(
        azure_id="gpt-35-turbo-0125",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "gpt-35-turbo-0125"
            date=datetime.date(2025, 10, 15),
            new_input_tokens=0.00055,
            output_tokens=0.00165,
        ),
        batches=False,
        schema=False,
        deprecated=True,
    ),
    "gpt4": AzureModel(
        azure_id="gpt-4",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "GPT-4" with 32K context
            date=datetime.date(2025, 10, 15),
            new_input_tokens=0.06,
            output_tokens=0.12,
        ),
        batches=False,
        deprecated=True,
    ),
    "gpt4o": AzureModel(
        azure_id="gpt-4o",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "GPT-4o-2024-1120 Global"
            date=datetime.date(2025, 10, 15),
            new_input_tokens=0.0025,
            cache_read_input_tokens=0.00125,
            output_tokens=0.01,
        ),
        deprecated=True,
    ),
    "gpt5": AzureModel(
        azure_id="gpt-5",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "GPT-5 2025-08-07 Global"
            date=datetime.date(2025, 10, 15),
            new_input_tokens=0.00125,
            cache_read_input_tokens=0.00013,
            output_tokens=0.01,
        ),
        batches=False,
        temperature=False,  # reasoning models only accept their default temperature
        deprecated=True,
    ),
    "gpt54": AzureModel(
        azure_id="gpt-5.4",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "GPT-5.4 (>272k context length) Global" as an upper bound
            # (assumes no batching since that's only available at <272k length)
            date=datetime.date(2026, 6, 16),
            new_input_tokens=0.0050,
            cache_read_input_tokens=0.0005,
            output_tokens=0.02250,
        ),
        batches=False,
        temperature=False,  # reasoning models only accept their default temperature
        deprecated=True,
    ),
    "gpt54-mini": AzureModel(
        azure_id="gpt-5.4-mini",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "GPT-5.4 mini Global"
            date=datetime.date(2026, 6, 16),
            new_input_tokens=0.00075,
            cache_read_input_tokens=0.00008,
            output_tokens=0.00450,
        ),
        batches=False,
        temperature=False,  # reasoning models only accept their default temperature
        deprecated=True,
    ),
    "gpt54-nano": AzureModel(
        azure_id="gpt-5.4-nano",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "GPT-5.4 nano Global"
            date=datetime.date(2026, 6, 16),
            new_input_tokens=0.00020,
            cache_read_input_tokens=0.00002,
            output_tokens=0.00125,
        ),
        batches=False,
        temperature=False,  # reasoning models only accept their default temperature
        deprecated=True,
    ),
    # The GPT-6 cheap tiers. Azure Batch doesn't offer either.
    "gpt6-luna": AzureModel(
        azure_id="gpt-6-luna",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "6-luna" meters (short context, Standard, Global)
            date=datetime.date(2026, 12, 17),
            new_input_tokens=0.00010,
            cache_read_input_tokens=0.00001,
            output_tokens=0.00050,
        ),
        batches=False,
        temperature=False,  # reasoning models only accept their default temperature
    ),
    "gpt62-sol": AzureModel(
        azure_id="gpt-6.2-sol",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "6.2-sol" meters (short context, Standard, Global)
            date=datetime.date(2026, 12, 17),
            new_input_tokens=0.002,
            cache_read_input_tokens=0.0001,
            output_tokens=0.010,
        ),
        batches=False,
        temperature=False,  # reasoning models only accept their default temperature
    ),
    "gpt-oss-120b": AzureModel(
        azure_id="gpt-oss-120b",
        prices=TokenPrices(
            # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
            # "gpt-oss-120b"
            date=datetime.date(2026, 6, 16),
            new_input_tokens=0.00015,
            output_tokens=0.00060,
        ),
        batches=False,
    ),
    "llama4-scout": AzureModel(
        azure_id="Llama-4-Scout-17B-16E-Instruct",
        # prices=TokenPrices(...),  # TODO: find online
        batches=False,
    ),
}
