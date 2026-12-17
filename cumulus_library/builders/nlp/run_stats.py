"""
Counters for a single NLP run, shared by the driver, the printed summary, and tracking.
"""

from cumulus_library.builders.nlp.models import TokenPrices
from cumulus_library.builders.nlp.providers import TokenStats


class NlpStats:
    def __init__(self, size: int):
        self.available = 0
        self.had_text = 0
        self.considered = [0] * size
        # Notes with text that a task's select/reject filters turned away, per task.
        self.filtered_out = [0] * size
        # Notes with text that a task skipped because a previous run already uploaded them.
        self.already_done = [0] * size
        self.got_response = [0] * size
        # Of those responses, how many cost a model call this run versus came back from the
        # on-disk cache for free. These always sum to got_response.
        self.from_model = [0] * size
        self.from_cache = [0] * size
        # Notes whose NLP call or result handling raised, so they are missing from the results.
        # Includes the throttled and stuck notes counted below, since those fail the same way.
        self.failed = [0] * size
        # Notes we abandoned because we kept getting rate limited. Tracked separately from
        # other failures so a run that was merely going too fast says so out loud.
        self.throttle_dropped = 0
        # Notes we abandoned because their worker stopped responding.
        self.stuck_dropped = 0
        self.token_stats = TokenStats()
        # Same numbers as token_stats, but split by table. The pooled total is what we print;
        # this is what lets experiment tracking say which table spent what.
        self.token_stats_by_table: dict[str, TokenStats] = {}
        self.token_prices: TokenPrices | None = None
