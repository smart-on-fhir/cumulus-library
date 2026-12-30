"""
Console summary of an NLP run: its config, printed up front, and its stats, printed once the
pass over the notes is done.

This is the console counterpart of tracking.py: both read the same NlpConfig and NlpStats, one
for a person watching the build and one for MLflow. Nothing here touches the builder or the
database, so it can be tested by handing it a config or stats directly.
"""

import rich
import rich.markup
import rich.table

from cumulus_library import note_utils
from cumulus_library.builders.nlp import models, providers, run_stats, workflow

# How many words or regexes to spell out per filter, before just counting the rest
MAX_FILTER_VALUES = 3


def print_config(config: note_utils.NlpConfig) -> None:
    """
    Prints the settings this run resolved to, including defaults, so logs record them.

    These apply to every NLP workflow in the run. See print_tasks for what varies by task.

    Rows are listed by hand rather than read off the config, so that sensitive values (like the
    PHI salt, or an MLflow URI with credentials in it) can't end up in the logs by accident.
    """
    rows = [
        ("Model", config.model),
        ("Provider", config.provider),
        ("Chunksize", f"{config.chunksize:,}"),
        ("Concurrency", f"{config.concurrency:,}"),
        ("Batch mode", _yes_no(config.use_batching)),
        ("Clean previous results", _yes_no(config.clean)),
        ("PHI dir", config.phi_dir),
    ]
    # These only mean something for some runs, so leave them out of the others
    if config.provider == "azure":
        deployments = ", ".join(config.azure_deployments) or "(model name)"
        rows.append(("Azure deployments", deployments))
    if config.provider == "bedrock" and config.use_batching:
        rows.append(("Bedrock batch S3 URI", config.bedrock_batch_s3_uri))
        rows.append(("Bedrock batch role", config.bedrock_batch_role))
    if config.select_by_table is not None:
        rows.append(("Select by table override", config.select_by_table))

    table = rich.table.Table(title="NLP configuration")
    table.add_column("Setting", style="green")
    # Fold long paths and ARNs, rather than cutting them off
    table.add_column("Value", style="cyan", overflow="fold")
    for label, value in rows:
        table.add_row(label, rich.markup.escape(str(value or "(not set)")))
    rich.get_console().print(table)


def _yes_no(value: bool) -> str:
    """
    Dead-simple helper to turn a boolean into a yes/no string for the config table.
    """
    return "yes" if value else "no"


def print_tasks(tasks: dict[str, workflow.NlpTask]) -> None:
    """
    Prints the version and note filters that each task in a workflow will use.

    Expects tasks that are already resolved, with any [shared] values and --select-by-table
    applied. Prompts and response schemas are too long to print here, so they are omitted.
    """
    filters = {
        "Select by table": [task.select_by_table for task in tasks.values()],
        "Select by word": [_clip_list(task.select_by_word) for task in tasks.values()],
        "Select by regex": [_clip_list(task.select_by_regex) for task in tasks.values()],
        "Reject by word": [_clip_list(task.reject_by_word) for task in tasks.values()],
        "Reject by regex": [_clip_list(task.reject_by_regex) for task in tasks.values()],
    }
    # Most workflows only use one or two kinds of filter, so skip the columns that'd be empty
    filters = {label: values for label, values in filters.items() if any(values)}

    table = rich.table.Table(title="NLP tasks")
    table.add_column("Task", style="green", overflow="fold")
    table.add_column("Version", style="cyan", justify="right")
    for label in filters:
        table.add_column(label, style="cyan", overflow="fold")
    for idx, (name, task) in enumerate(tasks.items()):
        cells = [name, str(task.version), *(values[idx] or "-" for values in filters.values())]
        table.add_row(*(rich.markup.escape(cell) for cell in cells))
    rich.get_console().print(table)


def _clip_list(values: list[str] | None) -> str:
    """
    Joins a filter's values, only counting the ones past MAX_FILTER_VALUES.
    """
    # If the list is None, treat it as empty; missing filters are a provided None arg, not
    # the absence of an arg and need to be list-coerced accordingly.
    values = values or []
    text = ", ".join(values[:MAX_FILTER_VALUES])
    # Add a little clip summary if we have other values
    if len(values) > MAX_FILTER_VALUES:
        text += f" (+{len(values) - MAX_FILTER_VALUES:,} more)"
    return text


def print_summary(stats: run_stats.NlpStats, *, names: list[str]) -> None:
    """Prints the note counts, any warnings about them, and the token usage."""
    print_note_stats(stats, names=names)
    print_token_stats(stats)


def print_note_stats(stats: run_stats.NlpStats, *, names: list[str]) -> None:
    """Prints where every note went, per table, followed by warnings about anything missing.

    :param names: the table names, in the same order as the per-table lists in stats
    """
    rich.print(" Notes processed:")
    table = rich.table.Table("", "", box=None, show_header=False)
    table.add_row(" Available:", f"{stats.available:,}")
    table.add_row(" Had text:", f"{stats.had_text:,}")
    for idx, name in enumerate(names):
        suffix = f" ({name})" if name else ""
        table.add_row(f" Considered{suffix}:", f"{stats.considered[idx]:,}")
        table.add_row(f" Failed{suffix}:", f"{stats.failed[idx]:,}")
        table.add_row(f" Got response{suffix}:", f"{stats.got_response[idx]:,}")
        # Split the responses by what they cost, so a nearly-free re-run is obvious rather
        # than something you infer from the token block being small.
        table.add_row("   from cache:", f"{stats.from_cache[idx]:,}")
        table.add_row("   fresh LLM calls:", f"{stats.from_model[idx]:,}")
    rich.get_console().print(table)
    if not _print_no_notes_warning(stats):
        _print_filtered_out_warning(stats, names=names)
    _print_failed_warning(stats, names=names)
    _print_throttle_warning(stats)
    _print_stuck_warning(stats)


def print_token_stats(stats: run_stats.NlpStats) -> None:
    """Prints the pooled token usage, and an estimated cost when the model has prices."""
    tokens = stats.token_stats
    rich.print("\n Token usage:")
    table = rich.table.Table("", "", box=None, show_header=False)
    table.add_row(" New input tokens:", f"{tokens.new_input_tokens:,}")
    table.add_row(" Input tokens read from cache:", f"{tokens.cache_read_input_tokens:,}")
    if tokens.cache_written_input_tokens:
        # This stat is only relevant for bedrock, so only show it if it's used
        table.add_row(" Input tokens written to cache:", f"{tokens.cache_written_input_tokens:,}")
    table.add_row(" Output tokens:", f"{tokens.output_tokens:,}")

    # Estimate cost, if provided
    if prices := stats.token_prices:
        table.add_row(
            f" Estimated cost (as of {format_price_date(prices)}):",
            f"${calculate_cost(tokens, prices):.2f}",
        )

    rich.get_console().print(table)


def calculate_cost(tokens: providers.TokenStats, prices: models.TokenPrices) -> float:
    """Dollars spent on these tokens at these prices."""
    cost = (
        tokens.new_input_tokens * prices.new_input_tokens
        + tokens.cache_read_input_tokens * prices.cache_read_input_tokens
        + tokens.cache_written_input_tokens * prices.cache_written_input_tokens
        + tokens.output_tokens * prices.output_tokens
    )
    cost /= 1_000  # all prices are "per 1,000 tokens"
    return cost * prices.multiplier


def format_price_date(prices: models.TokenPrices) -> str:
    return prices.date.strftime("%b %Y")


##########
# Warnings
##########


def _print_warning(message: str) -> None:
    """Prints a warning in the shared style. Highlighting is off, since it lights up numbers."""
    rich.get_console().print(f"\n 🚨[bold red] WARNING:[/] {message}", highlight=False)


def _print_no_notes_warning(stats: run_stats.NlpStats) -> bool:
    """
    Calls out a run that never saw any usable notes, which otherwise looks like a fast run.

    Returns whether it printed a warning, so the caller can skip printing the
    filtered-out warning (which is redundant if there were no notes at all).
    """
    if not stats.available:
        _print_warning(
            "No notes were found to process.\n"
            " Check the note folder and the resource types it contains."
        )
        return True
    if not stats.had_text:
        plural = "" if stats.available == 1 else "s"
        _print_warning(
            f"{stats.available:,} note{plural} found, but none had any text.\n"
            " Check that notes include attachments in a supported content type."
        )
        return True
    return False


def _print_filtered_out_warning(stats: run_stats.NlpStats, *, names: list[str]) -> None:
    """Calls out tasks whose filters matched nothing, with where the other notes went."""
    no_text = stats.available - stats.had_text
    for idx, name in enumerate(names):
        if stats.considered[idx] or stats.already_done[idx]:
            continue
        label = f" for '{name}'" if name else ""
        _print_warning(
            f"No notes matched the filters{label}.\n"
            f" Of {stats.available:,} notes, {no_text:,} had no text and "
            f"{stats.filtered_out[idx]:,} were rejected by the select/reject filters."
        )


def _print_failed_warning(stats: run_stats.NlpStats, *, names: list[str]) -> None:
    """Calls out tasks with notes that failed, which otherwise only show up as log lines.

    The count includes throttled and stuck notes, which get their own, more specific
    warnings below.
    """
    for idx, name in enumerate(names):
        if not (failed := stats.failed[idx]):
            continue
        label = f" for '{name}'" if name else ""
        plural = "" if failed == 1 else "s"
        _print_warning(
            f"{failed:,} note{plural} failed{label}, and are missing from the results.\n"
            " See the 'Failed to process note' messages above for details. "
            "Re-run to retry them (cached notes are free)."
        )


def _print_throttle_warning(stats: run_stats.NlpStats) -> None:
    """Calls out notes we abandoned to rate limiting, which otherwise leave a silent gap.

    A throttled run still produces a table, just an incomplete one, so this needs to be
    hard to miss. Re-running is cheap because every note that did succeed is cached.
    """
    if not stats.throttle_dropped:
        return
    plural = "" if stats.throttle_dropped == 1 else "s"
    _print_warning(
        f"{stats.throttle_dropped:,} note{plural} dropped after "
        "repeated rate limiting, and are missing from the results.\n"
        " Re-run to pick them up (cached notes are free), and consider lowering "
        "--nlp-concurrency or adding another --azure-deployment."
    )


def _print_stuck_warning(stats: run_stats.NlpStats) -> None:
    """Calls out notes abandoned because their worker stopped responding."""
    if not stats.stuck_dropped:
        return
    plural = "" if stats.stuck_dropped == 1 else "s"
    _print_warning(
        f"{stats.stuck_dropped:,} note{plural} abandoned after "
        "the request stopped responding, and are missing from the results.\n"
        " This usually means a dropped connection rather than a busy endpoint."
    )
