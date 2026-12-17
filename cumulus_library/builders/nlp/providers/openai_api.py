"""
Providers that speak the OpenAI API: Azure OpenAI, and local vLLM servers (which are
OpenAI-compatible).
"""

import json
import os
import pathlib
import tempfile
import time
from typing import Self

import cumulus_fhir_support as cfs
import openai
from openai.types.chat import ParsedChatCompletion
from pydantic import BaseModel

from cumulus_library import errors, note_utils
from cumulus_library.builders.nlp import caching
from cumulus_library.builders.nlp.models import AzureModel, LocalModel
from cumulus_library.builders.nlp.providers.base import (
    MAX_RETRIES,
    Prompt,
    PromptResponse,
    Provider,
    TokenStats,
    UnreachableModel,
    print_error,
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
    ENV_VARS = ("AZURE_OPENAI_API_KEY", "AZURE_OPENAI_ENDPOINT")

    def __init__(self, model_name: str, **kwargs):
        super().__init__(
            "azure",
            model_name,
            openai.AzureOpenAI(api_version="2024-10-21", max_retries=MAX_RETRIES),
            **kwargs,
        )

    @classmethod
    def from_model(
        cls, model: AzureModel, config: note_utils.NlpConfig, *, deployment: str | None
    ) -> Self:
        # Check before building the client, which would fail with a less helpful message
        if not all(os.environ.get(key) for key in cls.ENV_VARS):
            raise errors.CumulusLibraryError(
                "Missing Azure environment variables. "
                "Set both AZURE_OPENAI_API_KEY & AZURE_OPENAI_ENDPOINT."
            )
        return cls(
            model.azure_id,
            max_batch_count=config.chunksize if model.batches else None,
            supports_schema=model.schema,
            supports_temperature=model.temperature,
            deployment=deployment,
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

    @classmethod
    def from_model(
        cls, model: LocalModel, config: note_utils.NlpConfig, *, deployment: str | None
    ) -> Self:
        return cls(model.compose_id, model.vllm_name, model.env_stem, model.port)

    def post_init_check(self) -> None:
        try:
            super().post_init_check()
        except UnreachableModel as exc:
            raise UnreachableModel(  # add a little suggestion
                f"Try running 'docker compose up {self.compose_id} --wait'.\n"
                "Or pass --nlp-provider to specify a cloud NLP provider."
            ) from exc
