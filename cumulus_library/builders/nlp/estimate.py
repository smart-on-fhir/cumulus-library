"""
Worst-case cost estimation for an NLP run, without calling a model (--nlp-estimate).

Assumptions in this estimate:
- every note that passes a table's filters gets a response (a 100% response rate), of
  --nlp-response-avg-token-size output tokens
- every input token is billed as a new input token, so no discount for prompt caching
- the on-disk response cache and previously uploaded results are ignored, as if this was the
  first run ever
- Input tokens are estimated from character counts rather than a real tokenizer, since each
  provider tokenizes differently and only some publish their tokenizers. 3 is selected based
  on previously observed tokenization ratios, but is deliberately floored to give us an upper bound.
"""

import dataclasses
import math

import cumulus_fhir_support as cfs
import rich
import rich.table

from cumulus_library import note_utils
from cumulus_library.builders.nlp import driver, models, providers, summary, workflow

CHARS_PER_TOKEN = 3


def count_tokens(text: str) -> int:
    """A conservative (high) estimate of how many tokens a model will see for this text."""
    return math.ceil(len(text) / CHARS_PER_TOKEN)


@dataclasses.dataclass
class NlpEstimate:
    response_tokens: int  # the assumed size of every response
    prices: models.TokenPrices | None
    # Per table: notes that passed its filters (each costing one call), and their tokens
    notes: dict[str, int]
    tokens: dict[str, providers.TokenStats]
    available: int = 0
    had_text: int = 0

    @property
    def total_notes(self) -> int:
        return sum(self.notes.values())

    @property
    def total_tokens(self) -> providers.TokenStats:
        return sum(self.tokens.values(), providers.TokenStats())

    def cost(self, tokens: providers.TokenStats) -> float | None:
        if not self.prices:
            return None
        return summary.calculate_cost(tokens, self.prices)


def estimate_nlp(
    notes: note_utils.NoteSource,
    *,
    nlp_config: note_utils.NlpConfig,
    tables: dict[str, workflow.NlpTask],
    filters: list[cfs.NoteFilter],
) -> NlpEstimate:
    """Counts the tokens a real run over these notes would spend, at worst.

    :param notes: a NoteSource pointing to the location of notes on disk/in S3
    :keyword nlp_config: An NlpConfig, populated from the CLI
    :keyword tables: The contents of the tables key inside of an NLP workflow config
    :keyword filters: One NoteFilter per table, in the same order as tables
    """
    # Validates the model ID too, even though we never talk to the model
    estimate = NlpEstimate(
        response_tokens=nlp_config.response_avg_tokens,
        prices=models.prices_for(
            nlp_config.model, nlp_config.provider, use_batching=nlp_config.use_batching
        ),
        notes=dict.fromkeys(tables, 0),
        tokens={name: providers.TokenStats() for name in tables},
    )

    # The system prompt is the same for every note, so only render and count it once per task
    system_tokens = {
        name: count_tokens(driver.render_system_prompt(task)) for name, task in tables.items()
    }

    for note_res in notes.progress_iter("Estimating NLP cost..."):
        estimate.available += 1
        try:
            text = cfs.get_text_from_note_res(note_res)
        except Exception:  # noqa: S112
            continue
        estimate.had_text += 1

        for (task_name, task), note_filter in zip(tables.items(), filters, strict=True):
            if not note_filter(note_res, text=text):
                continue
            user_tokens = count_tokens(driver.render_user_prompt(task, text))
            estimate.notes[task_name] += 1
            # Every input token is billed as new input: no discount for prompt caching
            estimate.tokens[task_name] += providers.TokenStats(
                new_input_tokens=system_tokens[task_name] + user_tokens,
                output_tokens=estimate.response_tokens,
            )

    return estimate


def print_estimate(estimate: NlpEstimate, *, nlp_config: note_utils.NlpConfig) -> None:
    """Prints the per-table and total worst-case spend, plus the assumptions behind it."""
    provider = nlp_config.provider or "local"
    rich.print(f"\n Worst-case NLP cost estimate ({nlp_config.model} on {provider}):")
    rich.print(f"  Notes available: {estimate.available:,}, with text: {estimate.had_text:,}")

    table = rich.table.Table(box=None, padding=(0, 2))
    table.add_column(" Table")
    for header in ("Notes", "Input tokens", "Output tokens", "Cost"):
        table.add_column(header, justify="right")

    def add_row(name: str, notes: int, tokens: providers.TokenStats, **kwargs) -> None:
        cost = estimate.cost(tokens)
        table.add_row(
            f" {name}",
            f"{notes:,}",
            f"{tokens.new_input_tokens:,}",
            f"{tokens.output_tokens:,}",
            "n/a" if cost is None else f"${cost:,.2f}",
            **kwargs,
        )

    for name, tokens in estimate.tokens.items():
        add_row(name, estimate.notes[name], tokens)
    if len(estimate.tokens) > 1:
        add_row("Total", estimate.total_notes, estimate.total_tokens, style="bold")
    rich.get_console().print(table)

    rich.print(" Assumptions:")
    rich.print(f"  - every considered note gets a {estimate.response_tokens:,}-token response")
    rich.print(f"  - input tokens estimated at {CHARS_PER_TOKEN} characters per token")
    rich.print("  - no prompt caching, response cache, or previously uploaded results")
    if estimate.prices:
        when = summary.format_price_date(estimate.prices)
        rich.print(f"  - prices as of {when}")
        if estimate.prices.multiplier != 1:
            rich.print(f"  - batch pricing ({estimate.prices.multiplier:g}x)")
    elif provider == "local":
        rich.print("  - local models have no per-token cost (pass --nlp-provider to price one)")
    else:
        rich.print(f"  - no known prices for {nlp_config.model} on {provider}")
