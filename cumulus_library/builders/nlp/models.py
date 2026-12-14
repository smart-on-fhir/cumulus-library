"""
Abstraction layer for inference APIs and their common features
(e.g. prompting, caching, usage tracking, etc).
"""

import abc
import dataclasses
import datetime
import json
import os
import pathlib
import tempfile
import threading
import time
import uuid
from collections.abc import Iterable
from typing import NoReturn, Self

import boto3
import botocore.config
import botocore.errorfactory
import cumulus_fhir_support as cfs
import openai
import rich
from openai.types.chat import ParsedChatCompletion
from pydantic import BaseModel

from cumulus_library import errors, note_utils
from cumulus_library.builders.nlp import caching

# How many times a client library will transparently retry a request before giving up
MAX_RETRIES = 5


class UnreachableModel(errors.CumulusLibraryError):
    """Raised when a server can't be contacted"""


def print_error(msg: str) -> None:
    """Convenience method to avoid adding highlights to error messages.

    They can be mildly misleading (numbers tend to appear in odd places) and also,
    they interfere with tests checking stdout output.
    """
    rich.get_console().print(msg, highlight=False)


@dataclasses.dataclass(kw_only=True)
class Prompt:
    system: str
    user: str
    schema: type[BaseModel]
    cache_dir: cfs.FsPath
    cache_namespace: str
    cache_checksum: str


@dataclasses.dataclass(kw_only=True)
class TokenStats:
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


@dataclasses.dataclass(kw_only=True)
class TokenPrices:
    date: datetime.date  # when these prices were last updated
    # These values are in dollars per 1,000-tokens (e.g. $0.0165/1000-tokens)
    new_input_tokens: float
    cache_read_input_tokens: float = 0
    cache_written_input_tokens: float = 0
    output_tokens: float
    multiplier: float = 1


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


class Provider(abc.ABC):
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

    @abc.abstractmethod
    def prompt(self, system: str, user: str, schema: type[BaseModel]) -> PromptResponse:
        pass  # pragma: no cover

    # Called when all reads are done - provider can finish up any in-progress batches, etc
    def finish(self) -> None:
        pass  # pragma: no cover


@dataclasses.dataclass(kw_only=True)
class _PendingBedrockBatch:
    """A Bedrock batch input file that is still being filled, for a single cache namespace."""

    filename: str
    cache_dir: cfs.FsPath
    rows: int = 0
    size: int = 0


class BedrockProvider(Provider):
    # These defaults cover most models, but each model class has the real max records
    BEDROCK_MIN_BATCH_COUNT = 100  # Minimum number of records per batch inference job
    BEDROCK_MAX_BATCH_COUNT = 50_000  # Records per batch inference job
    BEDROCK_MAX_BATCH_BYTES = 1_000_000_000  # 1 GB input file size

    BATCH_PENDING_STATUSES = frozenset(
        {"Submitted", "Validating", "Scheduled", "InProgress", "Stopping"}
    )

    BATCH_POLL_TIME = 60 * 5  # 5 minutes

    def __init__(
        self,
        model_name: str,
        *,
        concurrency: int | None = None,
        supports_cache: bool = True,
        supports_schema: bool = True,
        supports_temperature: bool = True,
        max_batch_count: int | None = None,
        batch_s3_uri: str | None = None,
        batch_role_arn: str | None = None,
    ):
        super().__init__()
        self.model_name = model_name
        self.supports_cache = supports_cache
        self.supports_schema = supports_schema
        self.supports_temperature = supports_temperature
        # Adaptive mode adds client-side rate limiting on top of retries, so a throttled
        # endpoint slows us down instead of us hammering it harder.
        base_config = {"retries": {"max_attempts": MAX_RETRIES, "mode": "adaptive"}}
        if concurrency:
            base_config["max_pool_connections"] = concurrency
        config = botocore.config.Config(**base_config)
        self.client = boto3.client(
            "bedrock-runtime",
            config=config,
        )
        # Uses a different API than non-batch calls
        self.batch_client = boto3.client("bedrock", config=config)

        self.supports_batches = max_batch_count is not None
        self.max_batch_count = self.BEDROCK_MAX_BATCH_COUNT
        if self.supports_batches:
            self.max_batch_count = min(self.max_batch_count, max_batch_count)
        self.batch_s3_uri = batch_s3_uri.rstrip("/") if batch_s3_uri else None
        self.batch_role_arn = batch_role_arn
        self._pending_batches: dict[str, _PendingBedrockBatch] = {}
        self._batched_checksums: dict[str, set[str]] = {}

    def _converse_args(
        self, system: str, user: str, schema: type[BaseModel], *, use_cache: bool
    ) -> dict:
        """Builds a Converse request body (minus the modelId).

        This is shared by live requests and batch records, which use the same Converse format.
        """
        # Bedrock does not make it easy to define a JSON schema.
        # See https://builder.aws.com/content/2hWA16FSt2bIzKs0Z1fgJBwu589/ for how to do it.
        # Basically, you have to define a JSON-conversion tool and ask for it to be used.
        #
        # But even then, it's only sometimes used, based on the model (e.g. gpt-oss-120b is like
        # a 50/50 shot).
        # So we handle both response types below during parsing, regardless of schema support.
        #
        # Also, some models *don't* support this approach at all, and will error out if you provide
        # the toolChoice field. So let's skip those here.
        args = {
            "system": [{"text": system}],
            "messages": [{"role": "user", "content": [{"text": user}]}],
        }
        if use_cache:
            args["system"].append({"cachePoint": {"type": "default"}})

        if self.supports_schema:
            args["toolConfig"] = {
                "tools": [
                    {
                        "toolSpec": {
                            "name": "to_json",
                            "description": "convert to JSON",
                            "inputSchema": {"json": schema.model_json_schema()},
                        },
                    },
                ],
                "toolChoice": {"tool": {"name": "to_json"}},
            }
            if use_cache:
                args["toolConfig"]["tools"].append({"cachePoint": {"type": "default"}})

        # Newer reasoning models (e.g. Claude Opus 4.7 and up) have dropped the sampling knobs
        # entirely, and hard-error with "`temperature` is deprecated for this model"
        if self.supports_temperature:
            args["inferenceConfig"] = {"temperature": 0}

        return args

    def prompt(self, system: str, user: str, schema: type[BaseModel]) -> PromptResponse:
        args = self._converse_args(system, user, schema, use_cache=self.supports_cache)
        try:
            response = self.client.converse(modelId=self.model_name, **args)
        except self.client.exceptions.ClientError as e:
            if is_rate_limit_error(e):
                raise  # leave throttling as-is, so the dispatcher can cool down and retry it
            raise errors.CumulusLibraryError(
                f"{e.response['Error']['Code']} Exception raised when handling {user}:\n\n"
                f"{e.response['Error']['Message']}"
            ) from e
        return self._process_converse_response(response, schema)

    def _process_converse_response(self, response: dict, schema: type[BaseModel]) -> PromptResponse:
        """Parses a Converse response body - from a live call, or a batch output record."""
        usage = response.get("usage", {})
        call_usage = self.record_usage(
            cache_read_input_tokens=usage.get("cacheReadInputTokens", 0),
            cache_written_input_tokens=usage.get("cacheWriteInputTokens", 0),
            new_input_tokens=usage.get("inputTokens", 0),
            output_tokens=usage.get("outputTokens", 0),
        )

        stop_reason = response.get("stopReason")
        if stop_reason not in {"end_turn", "tool_use"}:
            raise ValueError(f"did not complete, with stop reason: {stop_reason}")

        # There could be multiple content blocks returned (e.g. gpt-oss gives a reasoning block)
        for content in response["output"]["message"]["content"]:
            if "toolUse" in content:
                raw_json = content["toolUse"]["input"]
                # Sometimes (e.g. with claude sonnet 4.5) we get a wrapper field of "parameter"
                # or "$PARAMETER_NAME" :shrug: - for now, just look for those names in particular.
                # If we see a wider variety, we can try to skip any single wrapper field, but I
                # want to keep the option of studies that have only one top level field for now.
                top_keys = set(raw_json)
                if len(top_keys) == 1 and {"parameter", "$PARAMETER_NAME"} & top_keys:
                    raw_json = raw_json.popitem()[1]
                answer = schema.model_validate(raw_json)
                break
            if "text" in content:
                # Do a little work to find the JSON in the middle of a text response.
                # Usually, it is formatted with some markdown (at least in llama4 and gpt-oss).
                text = content["text"]
                pieces = text.split("```")
                if len(pieces) == 3:
                    text = pieces[1].removeprefix("json")
                # This might raise a validation error, but that's caught in upper layers.
                answer = schema.model_validate_json(text)
                break
        else:
            raise ValueError("no response content found")

        return PromptResponse(answer, usage=call_usage)

    # Flow: add_to_batch() appends Converse-format records to a local JSONL file per table.
    # Sending a batch uploads that file to S3 and starts a CreateModelInvocationJob, which writes
    # its results back to S3. wait_for_batch() polls the job, copies results into the NLP cache,
    # then deletes the S3 copies (they hold note text). The regular note pass afterward is then
    # served from that cache - and any note the batch didn't answer is just sent live, as usual.
    #
    # Docs: https://docs.aws.amazon.com/bedrock/latest/userguide/batch-inference.html
    #
    # Note: It MUST be JSONL format, not NDJSON: https://docs.aws.amazon.com/bedrock/latest/userguide/batch-inference-data.html

    def add_to_batch(self, prompt: Prompt, tmp_dir: str) -> str | None:
        """Queues a prompt for batching. Returns a job ARN if a full batch had to be sent."""
        namespace = prompt.cache_namespace

        # Skip notes we already have an answer for, or that are already queued
        if caching.cache_read(prompt.cache_dir, namespace, prompt.cache_checksum) is not None:
            return None
        queued = self._batched_checksums.setdefault(namespace, set())
        if prompt.cache_checksum in queued:
            return None
        queued.add(prompt.cache_checksum)

        model_input = self._converse_args(
            prompt.system, prompt.user, prompt.schema, use_cache=False
        )
        row = json.dumps({"recordId": prompt.cache_checksum, "modelInput": model_input}) + "\n"
        row_size = len(row.encode("utf8"))

        # Send off the current batch first if it's at size or record count limits
        batch_id = None
        pending = self._pending_batches.get(namespace)
        if pending and (
            pending.rows + 1 > self.max_batch_count
            or pending.size + row_size > self.BEDROCK_MAX_BATCH_BYTES
        ):
            batch_id = self._send_batch(namespace)
            pending = None

        # Start a new batch
        if pending is None:
            with tempfile.NamedTemporaryFile(
                "wt", dir=tmp_dir, delete=False, suffix=".jsonl", encoding="utf8"
            ) as tmp_file:
                pending = _PendingBedrockBatch(filename=tmp_file.name, cache_dir=prompt.cache_dir)
            self._pending_batches[namespace] = pending

        with open(pending.filename, "a", encoding="utf8") as f:
            f.write(row)
        pending.rows += 1
        pending.size += row_size

        return batch_id

    def finish_batch(self, cache_dir: cfs.FsPath, cache_namespace: str) -> str | None:
        if cache_namespace in self._pending_batches:
            return self._send_batch(cache_namespace)
        return None

    def _send_batch(self, cache_namespace: str) -> str | None:
        pending = self._pending_batches.pop(cache_namespace)
        try:
            if pending.rows < self.BEDROCK_MIN_BATCH_COUNT:
                # Leave notes under the minimum batch size uncached so they get sent individually
                print_error(
                    f"Only {pending.rows:,} note(s) left to batch, which is under Bedrock's "
                    f"minimum of {self.BEDROCK_MIN_BATCH_COUNT:,} per batch job. "
                    "They will be sent individually instead."
                )
                return None

            stamp = datetime.datetime.now(datetime.UTC).strftime("%Y%m%d%H%M%S")
            job_name = f"cumulus-nlp-{stamp}-{uuid.uuid4().hex[:8]}"
            folder_uri = f"{self.batch_s3_uri}/{job_name}"
            input_uri = f"{folder_uri}/input.jsonl"
            output_uri = f"{folder_uri}/output/"

            with caching.FS_WRITE_LOCK:
                cfs.FsPath(pending.filename).copy(cfs.FsPath(input_uri))

            try:
                job = self.batch_client.create_model_invocation_job(
                    jobName=job_name,
                    roleArn=self.batch_role_arn,
                    modelId=self.model_name,
                    modelInvocationType="Converse",
                    inputDataConfig={
                        "s3InputDataConfig": {"s3Uri": input_uri, "s3InputFormat": "JSONL"},
                    },
                    outputDataConfig={"s3OutputDataConfig": {"s3Uri": output_uri}},
                )
            except Exception:
                # Don't strand a copy of the notes in S3 for a job that never started
                self._remove_batch_files(input_uri)
                raise
        finally:
            os.unlink(pending.filename)

        job_arn = job["jobArn"]

        # Save this job ARN for resuming later
        metadata = caching.cache_metadata_read(pending.cache_dir, cache_namespace)
        metadata["batches-bedrock"] = [*metadata.get("batches-bedrock", []), job_arn]
        caching.cache_metadata_write(pending.cache_dir, cache_namespace, metadata)

        return job_arn

    def wait_for_batch(
        self, batch_id: str, *, schema: type[BaseModel], cache_dir: cfs.FsPath, cache_namespace: str
    ) -> tuple[TokenStats, int]:
        """Waits for a batch job, then copies its results into the cache.

        Returns the tokens this batch spent and how many responses it wrote (see the matching
        OpenAIProvider method for why both are returned).
        """
        batch_usage = TokenStats()
        written = 0

        job = self.batch_client.get_model_invocation_job(jobIdentifier=batch_id)
        while job["status"] in self.BATCH_PENDING_STATUSES:
            time.sleep(self.BATCH_POLL_TIME)
            job = self.batch_client.get_model_invocation_job(jobIdentifier=batch_id)

        if job["status"] != "Completed":
            message = f" ({job['message']})" if job.get("message") else ""
            print_error(f"Batch did not complete, got status: '{job['status']}'{message}")
            # Keep going - a PartiallyCompleted (or even Failed) job can still have output for us

        input_uri = job["inputDataConfig"]["s3InputDataConfig"]["s3Uri"]
        output_uri = job["outputDataConfig"]["s3OutputDataConfig"]["s3Uri"]

        # Bedrock writes one "{input-name}.out" file per input file (in a subfolder named after
        # the job ID), plus a "manifest.json.out" summary that we don't need.
        output_files = cfs.FsPath(output_uri).ls(include_dirs=False, recursive=True)
        for output_file in sorted(output_files):
            if not output_file.name.endswith(".jsonl.out"):
                continue
            with output_file.open() as f:
                for line in f:
                    if not line.strip():
                        continue  # pragma: no cover
                    # Be careful what we print here - each record echoes back its full prompt.
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError:
                        print_error("Could not parse a batch output record from NLP")
                        continue
                    if error := record.get("error"):
                        print_error(f"Error from NLP: {error.get('errorMessage', error)}")
                        continue
                    checksum = record.get("recordId")
                    output = record.get("modelOutput")
                    if not checksum or not output:
                        print_error("Unexpected response from NLP: missing data")
                        continue

                    try:
                        response = self._process_converse_response(output, schema)
                    except Exception as exc:
                        # One bad answer shouldn't sink the rest of the batch. The note just
                        # stays uncached, so the regular note pass will retry it live.
                        print_error(f"Failed to process batch response from NLP: {exc}")
                        continue

                    if response.usage:
                        batch_usage = batch_usage + response.usage
                    written += 1
                    caching.cache_write(
                        cache_dir, cache_namespace, checksum, json.dumps(response.to_dict())
                    )

        # S3 copies hold note text, so remove since they're in cache now
        self._remove_batch_files(input_uri, output_uri)

        # Drop this job from the resume list
        metadata = caching.cache_metadata_read(cache_dir, cache_namespace)
        batch_ids = metadata.get("batches-bedrock", [])
        if batch_id in batch_ids:
            batch_ids.remove(batch_id)
        metadata["batches-bedrock"] = batch_ids
        caching.cache_metadata_write(cache_dir, cache_namespace, metadata)

        return batch_usage, written

    @staticmethod
    def _remove_batch_files(*uris: str) -> None:
        for uri in uris:
            path = cfs.FsPath(uri)
            try:
                if path.exists():
                    path.rm()
            except Exception as exc:  # pragma: no cover
                print_error(
                    f"Could not delete batch files at '{uri}': {exc}\n"
                    "They contain clinical note text, so please delete them yourself."
                )


class OpenAIProvider(Provider):
    # From https://platform.openai.com/docs/api-reference/batch/create
    AZURE_MAX_BATCH_COUNT = 50_000
    AZURE_MAX_BATCH_BYTES = 200_000_000  # 200 MB

    def __init__(
        self,
        provider_name: str,
        model_name: str,
        client: openai.OpenAI,
        *,
        max_batch_count: int | None,
        supports_schema: bool,
        supports_temperature: bool = True,
        deployment: str | None = None,
    ):
        super().__init__()
        self.provider_name = provider_name
        self.model_name = model_name
        self.client = client
        self.supports_batches = max_batch_count is not None
        self.max_batch_count = self.AZURE_MAX_BATCH_COUNT
        if self.supports_batches:
            self.max_batch_count = min(self.max_batch_count, max_batch_count)
        self.supports_schema = supports_schema
        self.supports_temperature = supports_temperature
        self.deployment = deployment or model_name
        self.batch_filename = None
        self.batch_rows = 0

    def post_init_check(self) -> None:
        try:
            models = self.client.models.list()
            names = {model.id for model in models}
        except openai.APIError as exc:
            raise UnreachableModel(f"NLP server is unreachable: {exc}") from exc

        if self.model_name not in names:
            # Instead of failing, let's do a request to check if the deployment works.
            # (This is a workaround for Azure, which uses deployment names instead of model names.)
            try:
                self.client.chat.completions.create(
                    model=self.deployment,
                    messages=[{"role": "system", "content": "Hello"}],
                )
            except openai.APIError as exc:
                raise errors.CumulusLibraryError(
                    f"NLP server does not have model ID '{self.model_name}: {exc}'."
                )

    @staticmethod
    def pydantic_to_response_format(schema: type[BaseModel]):
        # Same thing that the openai library does, but done manually here, because the batching
        # code uses this too, and needs to do it manually like this.

        # OpenAI has some extra formatting requirements on schemas, that would be difficult
        # to reproduce, but they don't expose those very cleanly. (We want its internal helper
        # method `to_strict_json_schema()`, but best I see exposed is `pydantic_function_tool`,
        # which has what we want inside it.)
        formatted_schema = openai.pydantic_function_tool(schema)["function"]["parameters"]

        return {
            "type": "json_schema",
            "json_schema": {
                "schema": formatted_schema,
                "name": schema.__name__,
                "strict": True,
            },
        }

    def _prompt_args(self, system: str, user: str, schema: type[BaseModel]) -> dict:
        if self.supports_schema:
            response_format = self.pydantic_to_response_format(schema)
        else:
            response_format = {"type": "json_object"}

        args = {
            "model": self.deployment,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "seed": 12345,  # arbitrary, just specifying it for reproducibility
            "timeout": 120,  # in seconds
            "response_format": response_format,
        }

        # The reasoning models (the GPT-5 family and up) reject any temperature but their
        # default of 1, with "Unsupported value: 'temperature' does not support 0 with this model."
        if self.supports_temperature:
            args["temperature"] = 0  # minimize temp, also for reproducibility

        return args

    def _process_completion_result(
        self, response: ParsedChatCompletion, schema: type[BaseModel], batched: bool = False
    ) -> PromptResponse:
        call_usage = None
        if response.usage:
            cached_tokens = 0
            if response.usage.prompt_tokens_details:
                cached_tokens = response.usage.prompt_tokens_details.cached_tokens or 0
            call_usage = self.record_usage(
                cache_read_input_tokens=cached_tokens,
                new_input_tokens=response.usage.prompt_tokens - cached_tokens,
                output_tokens=response.usage.completion_tokens,
            )

        choice = response.choices[0]
        parsed = schema.model_validate_json(choice.message.content)

        if choice.finish_reason != "stop":
            raise ValueError(f"did not complete, with finish reason: {choice.finish_reason}")

        return PromptResponse(
            answer=parsed,
            fingerprint=response.system_fingerprint,
            usage=call_usage,
        )

    def prompt(self, system: str, user: str, schema: type[BaseModel]) -> PromptResponse:
        prompt_args = self._prompt_args(system, user, schema)
        try:
            response = self.client.chat.completions.parse(**prompt_args)
        except openai.BadRequestError as exc:
            raise errors.CumulusLibraryError(
                f"Exception raised calling note:\n{user}\n\nError code: {exc.code} - {exc.message}"
            )

        return self._process_completion_result(response, schema)

    def add_to_batch(self, prompt: Prompt, tmp_dir: str) -> str | None:
        batch_id = None

        # Check if we can early exit, because it's in cache already
        cached = caching.cache_read(prompt.cache_dir, prompt.cache_namespace, prompt.cache_checksum)
        if cached is not None:
            return None

        # Format new row
        row = {
            "custom_id": prompt.cache_checksum,
            "method": "POST",
            "url": "/v1/chat/completions",
            "body": self._prompt_args(prompt.system, prompt.user, prompt.schema),
        }
        row = json.dumps(row) + "\n"

        # Confirm we won't go past the size limit if we add this new row; send current batch if so
        if self.batch_filename:
            new_size = os.path.getsize(self.batch_filename) + len(row)
            new_lines = self.batch_rows + 1
            if new_size > self.AZURE_MAX_BATCH_BYTES or new_lines > self.AZURE_MAX_BATCH_COUNT:
                # New row wouldn't fit, send old one first
                batch_id = self._send_batch(prompt.cache_dir, prompt.cache_namespace)

        # Are we continuing a WIP file, or do we need to create a new one?
        if self.batch_filename:
            tmp_file = open(self.batch_filename, "a", encoding="utf8")
        else:
            tmp_file = tempfile.NamedTemporaryFile("wt", dir=tmp_dir, delete=False, suffix=".jsonl")
            self.batch_filename = tmp_file.name

        # Add our new row
        with tmp_file:
            tmp_file.write(row)
            self.batch_rows += 1

        return batch_id

    def _send_batch(self, cache_dir: cfs.FsPath, cache_namespace: str) -> str:
        prompt_file = self.client.files.create(
            file=pathlib.Path(self.batch_filename),
            purpose="batch",
        )

        batch = self.client.batches.create(
            completion_window="24h",
            endpoint="/v1/chat/completions",
            input_file_id=prompt_file.id,
        )

        os.unlink(self.batch_filename)
        self.batch_filename = None
        self.batch_rows = 0

        # Save this batch ID for resuming later
        metadata = caching.cache_metadata_read(cache_dir, cache_namespace)
        batch_key = f"batches-{self.provider_name}"
        metadata[batch_key] = [*metadata.get(batch_key, []), batch.id]
        caching.cache_metadata_write(cache_dir, cache_namespace, metadata)

        return batch.id

    def finish_batch(self, cache_dir: cfs.FsPath, cache_namespace: str) -> str | None:
        if self.batch_filename:
            return self._send_batch(cache_dir, cache_namespace)
        return None

    def wait_for_batch(
        self, batch_id: str, *, schema: type[BaseModel], cache_dir: cfs.FsPath, cache_namespace: str
    ) -> tuple[TokenStats, int]:
        """Fetches a finished batch into the cache.

        Returns the tokens this batch spent and how many responses it wrote. The caller knows
        which table the batch belongs to; we don't, and the responses are about to be replayed
        from cache (where usage is intentionally not stored), so this is the only chance to
        attribute the spend.
        """
        batch_usage = TokenStats()
        written = 0

        # Poll the batches until completion
        batch = self.client.batches.retrieve(batch_id=batch_id)
        # You can see the list of valid statuses here:
        # https://platform.openai.com/docs/guides/batch/2-uploading-your-batch-input-file
        while batch.status in {"validating", "in_progress", "finalizing"}:
            time.sleep(60 * 5)  # check every five minutes
            batch = self.client.batches.retrieve(batch_id=batch_id)

        if batch.status != "completed":
            print_error(f"Batch did not complete, got status: '{batch.status}'")
            # Don't exit function - process the errors and output that we do have, and remove the
            # batch from our metadata cache like normal

        # Check for errors
        if batch.error_file_id:
            error_file = self.client.files.content(file_id=batch.error_file_id)
            for line in error_file.iter_lines():
                try:
                    line = json.loads(line)
                    # Yes, error.message.error.message is really where this is kept.
                    msg = line.get("error", {}).get("message", {}).get("error", {}).get("message")
                    if msg:
                        print_error(f"Error from NLP: {msg}")
                except json.JSONDecodeError:
                    print_error(f"Could not process error message: '{line}'")

        # Get the results!
        if batch.output_file_id:
            contents = self.client.files.content(file_id=batch.output_file_id)

            for line in contents.iter_lines():
                line = json.loads(line)
                # If an error happens, it seems to come in via the error_file_id above.
                # But just for safety, we'll also check here.
                if line.get("error") and (error := line["error"].get("message")):
                    print_error(f"Error from NLP: {error}")
                    continue
                status = line.get("response", {}).get("status_code", 200)
                if status >= 300:
                    print_error(f"Unexpected status code from NLP: {status}")
                    continue
                checksum = line.get("custom_id")
                body = line.get("response", {}).get("body")
                if not body or not checksum:
                    print_error("Unexpected response from NLP: missing data")
                    continue

                # Write each valid response to cache
                result = ParsedChatCompletion.model_validate(body)
                response = self._process_completion_result(result, schema)
                if response.usage:
                    batch_usage = batch_usage + response.usage
                written += 1
                caching.cache_write(
                    cache_dir, cache_namespace, checksum, json.dumps(response.to_dict())
                )

        # We could clean up files here, but the batch, input file, and output file are cleaned
        # automatically after 30 days, so let's not bother deleting them ourselves, in case we
        # need to do some manual recovery.

        # Drop this batch ID from resume list
        metadata = caching.cache_metadata_read(cache_dir, cache_namespace)
        batch_key = f"batches-{self.provider_name}"
        batch_ids = metadata.get(batch_key, [])
        if batch.id in batch_ids:
            batch_ids.remove(batch.id)
        metadata[batch_key] = batch_ids
        caching.cache_metadata_write(cache_dir, cache_namespace, metadata)

        return batch_usage, written


class AzureProvider(OpenAIProvider):
    def __init__(self, model_name: str, **kwargs):
        super().__init__(
            "azure",
            model_name,
            openai.AzureOpenAI(api_version="2024-10-21", max_retries=MAX_RETRIES),
            **kwargs,
        )


class VllmProvider(OpenAIProvider):
    def __init__(self, compose_id, model_name: str, env_stem: str, port: int):
        url = os.environ.get(f"CUMULUS_{env_stem}_URL")  # set by compose-nlp.yaml
        url = url or f"http://localhost:{port}/v1"  # offer non-docker fallback
        super().__init__(
            "local",
            model_name,
            openai.OpenAI(base_url=url, api_key="EMPTY", max_retries=MAX_RETRIES),
            supports_schema=True,
            max_batch_count=None,
        )
        self.compose_id = compose_id

    def post_init_check(self) -> None:
        try:
            super().post_init_check()
        except UnreachableModel as exc:
            raise UnreachableModel(  # add a little suggestion
                f"Try running 'docker compose up {self.compose_id} --wait'.\n"
                "Or pass --nlp-provider to specify a cloud NLP provider."
            ) from exc


class Model:
    ##################################
    # Fields for subclasses to fill in
    ##################################

    MODEL_ID = None  # official model name in NLP config files

    AZURE_ID = None  # model name in MS Azure
    AZURE_PRICES: TokenPrices | None = None
    AZURE_BATCHES = True  # turns on batch support
    AZURE_SCHEMA = True  # turns on JSON schema support
    AZURE_TEMPERATURE = True  # False for models that reject the temperature parameter

    BEDROCK_ID = None  # model name in AWS Bedrock
    BEDROCK_PRICES: TokenPrices | None = None
    BEDROCK_BATCHES = True  # turns on batch support (if Bedrock offers batch inference for it)
    BEDROCK_CACHE = True  # turns on caching
    BEDROCK_SCHEMA = True  # turns on JSON schema support
    BEDROCK_TEMPERATURE = True  # False for models that reject the temperature parameter

    COMPOSE_ID = None  # docker service name in compose-nlp.yaml
    VLLM_INFO = None  # tuple of vLLM model name, env var stem use for URL, plus default port

    #########################################
    # End of fields for subclasses to fill in
    #########################################

    AZURE_ENV = ("AZURE_OPENAI_API_KEY", "AZURE_OPENAI_ENDPOINT")

    @staticmethod
    def _env_defined(env_keys: Iterable[str]) -> bool:
        return all(os.environ.get(key) for key in env_keys)

    @classmethod
    def raise_unsupported_error(cls, provider: str) -> NoReturn:
        raise errors.CumulusLibraryError(
            f"{cls.__name__} does not support the '{provider}' provider."
        )

    @classmethod
    def check_provider(cls, provider: str | None) -> None:
        """Raises if this model can't run on a provider (anything not azure/bedrock is local).

        A classmethod, so that cost estimation can refuse the same runs that a real run would,
        without building a model (which checks credentials and makes a live request).
        """
        if provider == "azure":
            model_id = cls.AZURE_ID
        elif provider == "bedrock":
            model_id = cls.BEDROCK_ID
        else:
            model_id = cls.COMPOSE_ID
        if not model_id:
            cls.raise_unsupported_error(provider)

    def __init__(self, config: note_utils.NlpConfig, *, deployment: str | None = None):
        self.max_batch_count = config.chunksize
        # Which endpoint this instance talks to. The worker pool builds one Model per
        # deployment and passes it in explicitly; direct callers get the first configured one.
        self.deployment = deployment or next(iter(config.azure_deployments or []), None)

        self.check_provider(config.provider)
        if config.provider == "azure":
            if not self._env_defined(self.AZURE_ENV):
                raise errors.CumulusLibraryError(
                    "Missing Azure environment variables. "
                    "Set both AZURE_OPENAI_API_KEY & AZURE_OPENAI_ENDPOINT."
                )
            self.provider = AzureProvider(
                self.AZURE_ID,
                max_batch_count=self.max_batch_count if self.AZURE_BATCHES else None,
                supports_schema=self.AZURE_SCHEMA,
                supports_temperature=self.AZURE_TEMPERATURE,
                deployment=self.deployment,
            )

        elif config.provider == "bedrock":
            if config.use_batching and self.BEDROCK_BATCHES:
                self._check_bedrock_batch_config(config)
            self.provider = BedrockProvider(
                self.BEDROCK_ID,
                # Noting that we want to get the user provided value, rather than the
                # coerced one, so we can allow default boto values if it was not provided.
                concurrency=config.cli_concurrency,
                supports_cache=self.BEDROCK_CACHE,
                supports_schema=self.BEDROCK_SCHEMA,
                supports_temperature=self.BEDROCK_TEMPERATURE,
                max_batch_count=self.max_batch_count if self.BEDROCK_BATCHES else None,
                batch_s3_uri=config.bedrock_batch_s3_uri,
                batch_role_arn=config.bedrock_batch_role,
            )

        else:
            self.provider = VllmProvider(
                self.COMPOSE_ID,
                self.VLLM_INFO[0],
                self.VLLM_INFO[1],
                self.VLLM_INFO[2],
            )

        self.prices = self.prices_for(config.provider, use_batching=config.use_batching)

    @classmethod
    def prices_for(cls, provider: str | None, *, use_batching: bool = False) -> TokenPrices | None:
        """The prices this model is billed at on a provider, or None if we don't know them.

        A classmethod, so that cost estimation can look prices up without building a model
        (which checks credentials and makes a live request).
        """
        if provider == "azure":
            prices = cls.AZURE_PRICES
        elif provider == "bedrock":
            prices = cls.BEDROCK_PRICES
        else:
            return None  # local models cost nothing per-token

        if prices and use_batching and cls.batches_on(provider):
            # Currently, both Azure and Bedrock charge 50% for batch mode.
            # (Copy rather than edit in place - the prices object is shared at the class level.)
            prices = dataclasses.replace(prices, multiplier=0.5)
        return prices

    @classmethod
    def batches_on(cls, provider: str | None) -> bool:
        """Whether this model supports batch mode on a provider (local never does)."""
        if provider == "azure":
            return cls.AZURE_BATCHES
        if provider == "bedrock":
            return cls.BEDROCK_BATCHES
        return False

    @staticmethod
    def _check_bedrock_batch_config(config: note_utils.NlpConfig) -> None:
        if not config.bedrock_batch_s3_uri or not config.bedrock_batch_role:
            raise errors.CumulusLibraryError(
                "Bedrock batch mode needs an S3 folder to stage batches in and an IAM role for "
                "Bedrock to access it with. "
                "Pass both --bedrock-batch-s3-uri and --bedrock-batch-role."
            )
        if not config.bedrock_batch_s3_uri.startswith("s3://"):
            raise errors.CumulusLibraryError(
                f"--bedrock-batch-s3-uri must be an s3:// URL, got '{config.bedrock_batch_s3_uri}'."
            )

    @property
    def stats(self) -> TokenStats:
        return self.provider.stats

    # override to add your own checks
    def post_init_check(self) -> None:
        self.provider.post_init_check()

    def prompt(self, prompt: Prompt) -> PromptResponse:
        response, from_cache = caching.cache_wrapper(
            prompt.cache_dir,
            prompt.cache_namespace,
            prompt.cache_checksum,
            lambda x: PromptResponse.from_dict(json.loads(x), prompt.schema),  # from file
            lambda x: json.dumps(x.to_dict()),  # to file
            self.provider.prompt,
            prompt.system,
            prompt.user,
            prompt.schema,
        )
        response.from_cache = from_cache
        return response


class Gpt35Model(Model):
    MODEL_ID = "gpt35"
    AZURE_ID = "gpt-35-turbo-0125"
    AZURE_PRICES = TokenPrices(
        # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
        # "gpt-35-turbo-0125"
        date=datetime.date(2025, 10, 15),
        new_input_tokens=0.00055,
        output_tokens=0.00165,
    )
    AZURE_BATCHES = False
    AZURE_SCHEMA = False


class Gpt4Model(Model):
    MODEL_ID = "gpt4"
    AZURE_ID = "gpt-4"
    AZURE_PRICES = TokenPrices(
        # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
        # "GPT-4" with 32K context
        date=datetime.date(2025, 10, 15),
        new_input_tokens=0.06,
        output_tokens=0.12,
    )
    AZURE_BATCHES = False


class Gpt4oModel(Model):
    MODEL_ID = "gpt4o"
    AZURE_ID = "gpt-4o"
    AZURE_PRICES = TokenPrices(
        # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
        # "GPT-4o-2024-1120 Global"
        date=datetime.date(2025, 10, 15),
        new_input_tokens=0.0025,
        cache_read_input_tokens=0.00125,
        output_tokens=0.01,
    )


class Gpt5Model(Model):
    MODEL_ID = "gpt5"
    AZURE_ID = "gpt-5"
    AZURE_PRICES = TokenPrices(
        # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
        # "GPT-5 2025-08-07 Global"
        date=datetime.date(2025, 10, 15),
        new_input_tokens=0.00125,
        cache_read_input_tokens=0.00013,
        output_tokens=0.01,
    )
    AZURE_BATCHES = False
    AZURE_TEMPERATURE = False  # reasoning models only accept their default temperature


class Gpt54Model(Model):
    MODEL_ID = "gpt54"
    AZURE_ID = "gpt-5.4"
    AZURE_PRICES = TokenPrices(
        # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
        # "GPT-5.4 (>272k context length) Global" as an upper bound
        # (assumes no batching since that's only available at <272k length)
        date=datetime.date(2026, 6, 16),
        new_input_tokens=0.0050,
        cache_read_input_tokens=0.0005,
        output_tokens=0.02250,
    )
    AZURE_BATCHES = False
    AZURE_TEMPERATURE = False  # reasoning models only accept their default temperature


class Gpt54MiniModel(Model):
    MODEL_ID = "gpt54-mini"
    AZURE_ID = "gpt-5.4-mini"
    AZURE_PRICES = TokenPrices(
        # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
        # "GPT-5.4 mini Global"
        date=datetime.date(2026, 6, 16),
        new_input_tokens=0.00075,
        cache_read_input_tokens=0.00008,
        output_tokens=0.00450,
    )
    AZURE_BATCHES = False
    AZURE_TEMPERATURE = False  # reasoning models only accept their default temperature


class Gpt54NanoModel(Model):
    MODEL_ID = "gpt54-nano"
    AZURE_ID = "gpt-5.4-nano"
    AZURE_PRICES = TokenPrices(
        # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
        # "GPT-5.4 nano Global"
        date=datetime.date(2026, 6, 16),
        new_input_tokens=0.00020,
        cache_read_input_tokens=0.00002,
        output_tokens=0.00125,
    )
    AZURE_BATCHES = False
    AZURE_TEMPERATURE = False  # reasoning models only accept their default temperature


class GptOss120bModel(Model):
    MODEL_ID = "gpt-oss-120b"
    AZURE_ID = "gpt-oss-120b"
    AZURE_BATCHES = False
    AZURE_PRICES = TokenPrices(
        # https://azure.microsoft.com/en-us/pricing/details/cognitive-services/openai-service/
        # "gpt-oss-120b"
        date=datetime.date(2026, 6, 16),
        new_input_tokens=0.00015,
        output_tokens=0.00060,
    )
    BEDROCK_ID = "openai.gpt-oss-120b-1:0"
    BEDROCK_CACHE = False
    BEDROCK_PRICES = TokenPrices(
        # https://aws.amazon.com/bedrock/pricing/ for us-east-1
        date=datetime.date(2025, 10, 15),
        new_input_tokens=0.00015,
        output_tokens=0.0006,
    )
    COMPOSE_ID = "gpt-oss-120b"
    VLLM_INFO = ("openai/gpt-oss-120b", "GPT_OSS_120B", 8086)


class Llama4ScoutModel(Model):
    MODEL_ID = "llama4-scout"
    AZURE_ID = "Llama-4-Scout-17B-16E-Instruct"
    AZURE_BATCHES = False
    # AZURE_PRICES = TokenPrices(...)  # TODO: find online
    BEDROCK_ID = "us.meta.llama4-scout-17b-instruct-v1:0"
    BEDROCK_CACHE = False
    BEDROCK_SCHEMA = False
    BEDROCK_PRICES = TokenPrices(
        # https://aws.amazon.com/bedrock/pricing/ for us-east-1
        date=datetime.date(2025, 10, 15),
        new_input_tokens=0.00017,
        output_tokens=0.00066,
    )
    COMPOSE_ID = "llama4-scout"
    VLLM_INFO = ("nvidia/Llama-4-Scout-17B-16E-Instruct-FP4", "LLAMA4_SCOUT", 8087)


class ClaudeSonnet45Model(Model):
    MODEL_ID = "claude-sonnet45"
    BEDROCK_ID = "us.anthropic.claude-sonnet-4-5-20250929-v1:0"
    BEDROCK_PRICES = TokenPrices(
        # https://aws.amazon.com/bedrock/pricing/ for us-east-1
        date=datetime.date(2025, 10, 15),
        new_input_tokens=0.0033,
        cache_read_input_tokens=0.00033,
        cache_written_input_tokens=0.004125,
        output_tokens=0.0165,
    )


class ClaudeSonnet46Model(Model):
    MODEL_ID = "claude-sonnet46"
    BEDROCK_ID = "us.anthropic.claude-sonnet-4-6"
    BEDROCK_PRICES = TokenPrices(
        # https://aws.amazon.com/bedrock/pricing/ for us-east-1
        date=datetime.date(2025, 10, 15),
        new_input_tokens=0.0033,
        cache_read_input_tokens=0.00033,
        cache_written_input_tokens=0.004125,
        output_tokens=0.0165,
    )


class ClaudeSonnet55Model(Model):
    MODEL_ID = "claude-sonnet55"
    BEDROCK_ID = "us.anthropic.claude-sonnet-5-5"
    # Batch inference isn't offered for this model. See the supported list at
    # https://docs.aws.amazon.com/bedrock/latest/userguide/batch-inference-supported.html
    BEDROCK_BATCHES = False
    BEDROCK_PRICES = TokenPrices(
        date=datetime.date(2026, 10, 27),
        new_input_tokens=0.0022,
        cache_read_input_tokens=0.00011,
        cache_written_input_tokens=0.0044,
        output_tokens=0.011,
    )


class ClaudeOpus48Model(Model):
    MODEL_ID = "claude-opus48"
    BEDROCK_ID = "us.anthropic.claude-opus-4-8"
    # Opus 4.7 and later dropped temperature/top_p entirely - sending one is a hard error
    BEDROCK_TEMPERATURE = False
    # Batch inference isn't offered for this model. See the supported list at
    # https://docs.aws.amazon.com/bedrock/latest/userguide/batch-inference-supported.html
    BEDROCK_BATCHES = False
    BEDROCK_PRICES = TokenPrices(
        # https://aws.amazon.com/bedrock/pricing/ for us-east-1
        date=datetime.date(2026, 9, 2),
        new_input_tokens=0.005,
        cache_read_input_tokens=0.0005,
        cache_written_input_tokens=0.00625,
        output_tokens=0.025,
    )


class ClaudeOpus55Model(Model):
    MODEL_ID = "claude-opus55"
    BEDROCK_ID = "us.anthropic.claude-opus-5-5"
    BEDROCK_TEMPERATURE = False
    # Batch inference isn't offered for this model. See the supported list at
    # https://docs.aws.amazon.com/bedrock/latest/userguide/batch-inference-supported.html
    BEDROCK_BATCHES = False
    BEDROCK_PRICES = TokenPrices(
        date=datetime.date(2026, 9, 2),
        new_input_tokens=0.0044,
        cache_read_input_tokens=0.00022,
        cache_written_input_tokens=0.0088,
        output_tokens=0.022,
    )


class ClaudeHaiku55Model(Model):
    MODEL_ID = "claude-haiku55"
    BEDROCK_ID = "us.anthropic.claude-haiku-5-5"
    BEDROCK_TEMPERATURE = False
    # Batch inference isn't offered for this model. See the supported list at
    # https://docs.aws.amazon.com/bedrock/latest/userguide/batch-inference-supported.html
    BEDROCK_BATCHES = False
    BEDROCK_PRICES = TokenPrices(
        date=datetime.date(2026, 9, 2),
        new_input_tokens=0.00011,
        cache_read_input_tokens=0.0000011,
        cache_written_input_tokens=0.00022,
        output_tokens=0.00055,
    )


# This list is used for simplifying testing parameters
# and creating models based on cli-params
_MODELS = [
    ClaudeHaiku55Model,
    ClaudeSonnet45Model,
    ClaudeSonnet46Model,
    ClaudeSonnet55Model,
    ClaudeOpus48Model,
    ClaudeOpus55Model,
    Gpt35Model,
    Gpt4Model,
    Gpt4oModel,
    Gpt5Model,
    Gpt54Model,
    Gpt54MiniModel,
    Gpt54NanoModel,
    GptOss120bModel,
    Llama4ScoutModel,
]


def create_model(config: note_utils.NlpConfig, *, deployment: str | None = None) -> Model:
    """Builds a model bound to a single endpoint, validating it with a live request.

    :keyword deployment: which Azure deployment to talk to (defaults to the first configured)
    """
    instance = get_model_class(config.model)(config, deployment=deployment)
    instance.post_init_check()
    return instance


def get_model_class(model_id: str | None) -> type[Model]:
    """Looks up a model class by its CLI ID, without instantiating (or contacting) it."""
    if not model_id:
        raise errors.CumulusLibraryError("An NLP model ID must be provided (using --nlp-model).")

    for model in _MODELS:
        if model_id == model.MODEL_ID:
            return model

    raise errors.CumulusLibraryError(f"Unknown NLP model ID '{model_id}'")
