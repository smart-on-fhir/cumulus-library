"""
A model bound to one provider endpoint, ready to send prompts.

Which models exist, and how each provider offers them, lives in the models package. How to
talk to each provider lives in the providers package.
"""

import json

from cumulus_library import note_utils
from cumulus_library.builders.nlp import caching, models, providers


class ModelClient:
    """
    One model on one provider endpoint: sends prompts through the NLP cache, tracks spend.
    """

    def __init__(self, config: note_utils.NlpConfig, *, deployment: str | None = None):
        self.model_id = config.model
        # Which endpoint this instance talks to. The worker pool builds one Model per
        # deployment and passes it in explicitly; direct callers get the first configured one.
        self.deployment = deployment or next(iter(config.azure_deployments or []), None)

        self.provider_model = models.get_model(config.model, config.provider)
        provider_class = providers.PROVIDER_CLASSES[config.provider or "local"]
        self.provider = provider_class.from_model(
            self.provider_model, config, deployment=self.deployment
        )
        self.prices = models.prices_for(
            config.model, config.provider, use_batching=config.use_batching
        )

    @property
    def stats(self) -> providers.TokenStats:
        return self.provider.stats

    def post_init_check(self) -> None:
        self.provider.post_init_check()

    def prompt(self, prompt: providers.Prompt) -> providers.PromptResponse:
        response, from_cache = caching.cache_wrapper(
            prompt.cache_dir,
            prompt.cache_namespace,
            prompt.cache_checksum,
            lambda x: providers.PromptResponse.from_dict(json.loads(x), prompt.schema),  # from file
            lambda x: json.dumps(x.to_dict()),  # to file
            self.provider.prompt,
            prompt.system,
            prompt.user,
            prompt.schema,
        )
        response.from_cache = from_cache
        return response


def create_model(config: note_utils.NlpConfig, *, deployment: str | None = None) -> ModelClient:
    """
    Builds a model bound to a single endpoint, validating it with a live request.

    :keyword deployment: which Azure deployment to talk to (defaults to the first configured)
    """
    instance = ModelClient(config, deployment=deployment)
    instance.post_init_check()
    return instance
