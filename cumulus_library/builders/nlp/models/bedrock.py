"""The models we run on AWS Bedrock, and what Bedrock's Converse API accepts for each."""

import dataclasses
import datetime

from cumulus_library.builders.nlp.models.base import ProviderModel, TokenPrices


@dataclasses.dataclass(frozen=True, kw_only=True)
class BedrockModel(ProviderModel):
    """A model as Bedrock offers it, and which Converse request features it accepts there."""

    bedrock_id: str  # Bedrock model ID or inference profile, e.g. "us.anthropic.claude-opus-5-5"
    cache: bool = True  # accepts cachePoint blocks
    schema: bool = True  # accepts our forced JSON tool (toolChoice)
    # Constrain answers with Bedrock's native structured output (outputConfig) instead of the
    # forced JSON tool. Needed by models that reject a forced toolChoice. Overrides `schema`.
    structured_output: bool = False
    temperature: bool = True  # False for models that hard-error when sent a temperature


# Several models below have batch inference turned off because Bedrock doesn't offer it for them.
# See the supported list at
# https://docs.aws.amazon.com/bedrock/latest/userguide/batch-inference-supported.html

# Keyed by --nlp-model ID
MODELS: dict[str, BedrockModel] = {
    "gpt-oss-120b": BedrockModel(
        bedrock_id="openai.gpt-oss-120b-1:0",
        prices=TokenPrices(
            # https://aws.amazon.com/bedrock/pricing/ for us-east-1
            date=datetime.date(2025, 10, 15),
            new_input_tokens=0.00015,
            output_tokens=0.0006,
        ),
        cache=False,
    ),
    "llama4-scout": BedrockModel(
        bedrock_id="us.meta.llama4-scout-17b-instruct-v1:0",
        prices=TokenPrices(
            # https://aws.amazon.com/bedrock/pricing/ for us-east-1
            date=datetime.date(2025, 10, 15),
            new_input_tokens=0.00017,
            output_tokens=0.00066,
        ),
        cache=False,
        schema=False,
    ),
    "claude-sonnet45": BedrockModel(
        bedrock_id="us.anthropic.claude-sonnet-4-5-20250929-v1:0",
        prices=TokenPrices(
            # https://aws.amazon.com/bedrock/pricing/ for us-east-1
            date=datetime.date(2025, 10, 15),
            new_input_tokens=0.0033,
            cache_read_input_tokens=0.00033,
            cache_written_input_tokens=0.004125,
            output_tokens=0.0165,
        ),
        deprecated=True,
    ),
    "claude-sonnet46": BedrockModel(
        bedrock_id="us.anthropic.claude-sonnet-4-6",
        prices=TokenPrices(
            # https://aws.amazon.com/bedrock/pricing/ for us-east-1
            date=datetime.date(2025, 10, 15),
            new_input_tokens=0.0033,
            cache_read_input_tokens=0.00033,
            cache_written_input_tokens=0.004125,
            output_tokens=0.0165,
        ),
        deprecated=True,
    ),
    "claude-sonnet55": BedrockModel(
        bedrock_id="us.anthropic.claude-sonnet-5-5",
        prices=TokenPrices(
            # https://aws.amazon.com/bedrock/pricing/ for us-east-1
            date=datetime.date(2026, 12, 17),
            new_input_tokens=0.0022,
            cache_read_input_tokens=0.00011,
            cache_written_input_tokens=0.00275,  # 5-minute cache writes (what we request)
            output_tokens=0.011,
        ),
        batches=False,
        # Rejects a forced toolChoice, use structured output instead
        structured_output=True,
        # Any non-default temperature is a hard error
        temperature=False,
    ),
    "claude-opus48": BedrockModel(
        bedrock_id="us.anthropic.claude-opus-4-8",
        prices=TokenPrices(
            # https://aws.amazon.com/bedrock/pricing/ for us-east-1
            date=datetime.date(2026, 9, 2),
            new_input_tokens=0.005,
            cache_read_input_tokens=0.0005,
            cache_written_input_tokens=0.00625,
            output_tokens=0.025,
        ),
        batches=False,
        # Opus 4.7 and later dropped temperature/top_p entirely - sending one is a hard error
        temperature=False,
        deprecated=True,
    ),
    "claude-opus55": BedrockModel(
        bedrock_id="us.anthropic.claude-opus-5-5",
        prices=TokenPrices(
            # https://aws.amazon.com/bedrock/pricing/ for us-east-1
            date=datetime.date(2026, 12, 17),
            new_input_tokens=0.0044,
            cache_read_input_tokens=0.00022,
            cache_written_input_tokens=0.0055,  # 5-minute cache writes (what we request)
            output_tokens=0.022,
        ),
        batches=False,
        # Rejects a forced toolChoice, use structured output instead
        structured_output=True,
        temperature=False,
    ),
    "claude-haiku55": BedrockModel(
        bedrock_id="us.anthropic.claude-haiku-5-5",
        prices=TokenPrices(
            # https://aws.amazon.com/bedrock/pricing/ for us-east-1
            # (For prompts up to 100K tokens - longer ones are billed at 5x)
            date=datetime.date(2026, 12, 17),
            new_input_tokens=0.00011,
            cache_read_input_tokens=0.000011,
            cache_written_input_tokens=0.0001375,  # 5-minute cache writes (what we request)
            output_tokens=0.00055,
        ),
        batches=False,
        # Accepts the forced tool too, but structured output guarantees a schema-shaped answer.
        # (It also lets Haiku think before answering, which a forced tool call skips.)
        structured_output=True,
        temperature=False,
    ),
}
