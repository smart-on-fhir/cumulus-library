"""
The pieces every provider's model catalog shares.
"""

import dataclasses
import datetime


@dataclasses.dataclass(kw_only=True)
class TokenPrices:
    date: datetime.date  # when these prices were last updated
    # These values are in dollars per 1,000-tokens (e.g. $0.0165/1000-tokens)
    new_input_tokens: float
    cache_read_input_tokens: float = 0
    cache_written_input_tokens: float = 0
    output_tokens: float
    multiplier: float = 1


@dataclasses.dataclass(frozen=True, kw_only=True)
class ProviderModel:
    """
    A model as one provider offers it: that provider's API contract for the model.

    Each provider subclasses this with the fields its API cares about (its own ID for the model,
    which request features that model accepts there). Only the fields every provider shares
    live here.
    """

    prices: TokenPrices | None = None  # None when we don't know them (or it's free, like local)
    batches: bool = True  # batch inference, if the provider offers it for this model
    # On its way out: still runs, but warns when chosen and is listed apart in --nlp-model's help
    deprecated: bool = False
