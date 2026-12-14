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

from cumulus_library import errors, note_utils
from cumulus_library.builders.nlp import driver, models, summary, workflow

CHARS_PER_TOKEN = 3


def count_tokens(text: str) -> int:
    """A conservative (high) estimate of how many tokens a model will see for this text."""
    return math.ceil(len(text) / CHARS_PER_TOKEN)


@dataclasses.dataclass
class TableEstimate:
    notes: int = 0  # notes that passed this table's filters, each of which costs a call
    input_tokens: int = 0
    output_tokens: int = 0

    @property
    def tokens(self) -> models.TokenStats:
        return models.TokenStats(
            new_input_tokens=self.input_tokens, output_tokens=self.output_tokens
        )


@dataclasses.dataclass
class NlpEstimate:
    response_tokens: int  # the assumed size of every response
    prices: models.TokenPrices | None
    tables: dict[str, TableEstimate]
    available: int = 0
    had_text: int = 0

    @property
    def total(self) -> TableEstimate:
        return TableEstimate(
            notes=sum(t.notes for t in self.tables.values()),
            input_tokens=sum(t.input_tokens for t in self.tables.values()),
            output_tokens=sum(t.output_tokens for t in self.tables.values()),
        )

    def cost(self, table: TableEstimate) -> float | None:
        if not self.prices:
            return None
        return summary.calculate_cost(table.tokens, self.prices)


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
    # Validates the model ID even though we never talk to the model
    model_class = models.get_model_class(nlp_config.model)
    # Fail the way a real run would, rather than quietly pricing a run that can't happen
    model_class.check_provider(nlp_config.provider)
    if nlp_config.use_batching and not model_class.batches_on(nlp_config.provider):
        raise errors.CumulusLibraryError(f"Model {nlp_config.model} does not support batching.")
    estimate = NlpEstimate(
        response_tokens=nlp_config.response_avg_tokens,
        prices=model_class.prices_for(nlp_config.provider, use_batching=nlp_config.use_batching),
        tables={name: TableEstimate() for name in tables},
    )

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
            system, user = driver.render_prompt(task, text)
            table = estimate.tables[task_name]
            table.notes += 1
            table.input_tokens += count_tokens(system) + count_tokens(user)
            table.output_tokens += estimate.response_tokens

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

    def add_row(name: str, row: TableEstimate, **kwargs) -> None:
        cost = estimate.cost(row)
        table.add_row(
            f" {name}",
            f"{row.notes:,}",
            f"{row.input_tokens:,}",
            f"{row.output_tokens:,}",
            "n/a" if cost is None else f"${cost:,.2f}",
            **kwargs,
        )

    for name, row in estimate.tables.items():
        add_row(name, row)
    if len(estimate.tables) > 1:
        add_row("Total", estimate.total, style="bold")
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
