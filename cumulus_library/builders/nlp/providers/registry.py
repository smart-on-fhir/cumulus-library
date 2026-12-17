"""The provider classes, by their --nlp-provider name."""

from cumulus_library.builders.nlp.providers.base import Provider
from cumulus_library.builders.nlp.providers.bedrock import BedrockProvider
from cumulus_library.builders.nlp.providers.openai_api import AzureProvider, VllmProvider

PROVIDER_CLASSES: dict[str, type[Provider]] = {
    "azure": AzureProvider,
    "bedrock": BedrockProvider,
    "local": VllmProvider,
}
