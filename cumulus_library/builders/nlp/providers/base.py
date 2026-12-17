"""
Shared pieces of every NLP provider: the request and response types, token accounting, the
Provider base class, and error helpers the dispatcher uses to decide what to retry.
"""

import abc
import dataclasses
import threading
from collections.abc import Iterable
from typing import Self

import cumulus_fhir_support as cfs
import openai
import rich
from pydantic import BaseModel

from cumulus_library import errors, note_utils
from cumulus_library.builders.nlp.models import ProviderModel

# How many times a client library will transparently retry a request before giving up
MAX_RETRIES = 5


class UnreachableModel(errors.CumulusLibraryError):
    """Raised when a server can't be contacted"""


def print_error(msg: str) -> None:
    """
    Convenience method to avoid adding highlights to error messages.

    They can be mildly misleading (numbers tend to appear in odd places) and also,
    they interfere with tests checking stdout output.
    """
    rich.get_console().print(msg, highlight=False)


@dataclasses.dataclass(kw_only=True)
class Prompt:
    """
    The request to an NLP model.
    """

    system: str
    user: str
    schema: type[BaseModel]
    cache_dir: cfs.FsPath
    cache_namespace: str
    cache_checksum: str


@dataclasses.dataclass(kw_only=True)
class TokenStats:
    """
    How many tokens were spent on a 1...* model call(s)
    """

    new_input_tokens: int = 0
    cache_read_input_tokens: int = 0
    cache_written_input_tokens: int = 0
    output_tokens: int = 0

    def __add__(self, other: "TokenStats") -> "TokenStats":
        return TokenStats(
            new_input_tokens=self.new_input_tokens + other.new_input_tokens,
            cache_read_input_tokens=self.cache_read_input_tokens + other.cache_read_input_tokens,
            cache_written_input_tokens=(
                self.cache_written_input_tokens + other.cache_written_input_tokens
            ),
            output_tokens=self.output_tokens + other.output_tokens,
        )

    def __sub__(self, other: "TokenStats") -> "TokenStats":
        return TokenStats(
            new_input_tokens=self.new_input_tokens - other.new_input_tokens,
            cache_read_input_tokens=self.cache_read_input_tokens - other.cache_read_input_tokens,
            cache_written_input_tokens=(
                self.cache_written_input_tokens - other.cache_written_input_tokens
            ),
            output_tokens=self.output_tokens - other.output_tokens,
        )


@dataclasses.dataclass
class PromptResponse:
    """
    The response from an NLP model.

    Be cautious if removing or renaming fields, as it will likely break serialization.
    """

    answer: BaseModel
    fingerprint: str | None = None
    # Tokens spent on this one call, so usage can be attributed to the table that asked for it
    # (the provider totals are pooled across every table sharing the endpoint).
    # Deliberately left out of the cache format: a cache hit spends nothing, so a response
    # replayed from cache correctly reports no usage at all.
    usage: TokenStats | None = None
    # Whether this came back from the on-disk cache rather than a fresh model call. Like usage,
    # it describes *this run*, so it is deliberately not serialized - a response replayed later
    # is a cache hit then, whatever it was when first fetched.
    from_cache: bool = False

    def to_dict(self) -> dict:
        serialized = dataclasses.asdict(self)
        serialized["answer"] = self.answer.model_dump(
            round_trip=True, exclude_unset=True, by_alias=True, mode="json"
        )
        # Both describe this run rather than the answer - see the notes on the fields.
        serialized.pop("usage", None)
        serialized.pop("from_cache", None)
        return serialized

    @classmethod
    def from_dict(cls, serialized: dict, schema: type[BaseModel]) -> Self:
        answer = schema.model_validate(serialized.pop("answer"))
        return PromptResponse(answer, **serialized)


def sum_token_stats(all_stats: Iterable[TokenStats]) -> TokenStats:
    """Combines the token stats of several models (e.g. one per endpoint) into one."""
    total = TokenStats()
    for stats in all_stats:
        total = total + stats
    return total


def is_rate_limit_error(exc: BaseException) -> bool:
    """
    Rate limiting is expected when running with concurrency, and is worth retrying against a
    cooled-down endpoint. Other errors mean the note itself (or our config) is the problem, and
    retrying would just waste money.
    """
    # Openai gives us a RateLimitError for throttling
    if isinstance(exc, openai.RateLimitError):
        return True

    # Bedrock signals throttling with a ClientError carrying one of these error codes.
    error = getattr(exc, "response", None)
    if isinstance(error, dict):
        code = error.get("Error", {}).get("Code")
        if code in {"ThrottlingException", "TooManyRequestsException"}:
            return True

    # Otherwise we're not sure
    return False


def retry_after_seconds(exc: BaseException) -> float | None:
    """
    Pulls a server-suggested wait out of a rate-limit error, if it offered one.
    """
    headers = getattr(getattr(exc, "response", None), "headers", None)
    if not headers:
        return None
    if (value := headers.get("retry-after")) is not None:
        try:
            return float(value)
        except ValueError:  # could be an HTTP-date, which we don't bother parsing
            pass
    return None


class Provider(abc.ABC):
    @classmethod
    def from_model(
        cls, model: ProviderModel, config: note_utils.NlpConfig, *, deployment: str | None
    ) -> Self:
        """Builds this provider for one model, checking any provider-specific configuration.

        Each concrete provider fills this in, taking its own ProviderModel subclass (from the
        models package).
        """
        raise NotImplementedError  # pragma: no cover

    def __init__(self):
        self.stats = TokenStats()
        self.supports_batches = False
        # Several worker threads can share one provider, and "+=" on an int attribute is a
        # read-modify-write that can silently lose updates. Guard every stats mutation with this.
        self._stats_lock = threading.Lock()

    def record_usage(
        self,
        *,
        new_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        cache_written_input_tokens: int = 0,
        output_tokens: int = 0,
    ) -> TokenStats:
        """Adds a call's tokens to the running totals, and hands back that call's own share.

        The returned value rides along on the PromptResponse so the driver can attribute spend
        to the table that asked for it - self.stats is pooled across everything this endpoint
        served, so it can't answer that question after the fact.
        """
        usage = TokenStats(
            new_input_tokens=new_input_tokens,
            cache_read_input_tokens=cache_read_input_tokens,
            cache_written_input_tokens=cache_written_input_tokens,
            output_tokens=output_tokens,
        )
        with self._stats_lock:
            self.stats.new_input_tokens += new_input_tokens
            self.stats.cache_read_input_tokens += cache_read_input_tokens
            self.stats.cache_written_input_tokens += cache_written_input_tokens
            self.stats.output_tokens += output_tokens
        return usage

    def post_init_check(self) -> None:
        pass  # pragma: no cover

    # Called once, before any prompt, with every response schema the run will use - so a
    # provider can do any per-schema setup up front, rather than racing to do it mid-run
    def prepare(self, schemas: Iterable[type[BaseModel]]) -> None:
        pass

    @abc.abstractmethod
    def prompt(self, system: str, user: str, schema: type[BaseModel]) -> PromptResponse:
        pass  # pragma: no cover

    # Called when all reads are done - provider can finish up any in-progress batches, etc
    def finish(self) -> None:
        pass  # pragma: no cover
