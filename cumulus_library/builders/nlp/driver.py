"""
NLP driver: the main entrypoint for running NLP on a set of notes.
"""

import datetime
import enum
import json
import re
import string
import tempfile
import types
import typing
import urllib.parse

import cumulus_fhir_support as cfs
import pyarrow
import pydantic
import rich

from cumulus_library import base_utils, databases, errors, note_utils
from cumulus_library.builders.nlp import (
    caching,
    dispatch,
    models,
    providers,
    pydantic_primitives,
    run_stats,
    summary,
    workflow,
)

ESCAPED_WHITESPACE = re.compile(r"(\\\s)+")
PARQUET_PATTERN = re.compile(r"nlp\.([0-9]+)\.parquet")


def run_nlp(
    notes: note_utils.NoteSource,
    *,
    nlp_config: note_utils.NlpConfig,
    tables: dict[str, workflow.NlpTask],
    filters: list[cfs.NoteFilter],
    db: databases.DatabaseBackend,
) -> run_stats.NlpStats:
    """Iterates through the notes, filtering as it goes, and passes notes to NLP

    :param notes: a NoteSource pointing to the location of notes on disk/in S3
    :keyword nlp_config: An NlpConfig, populated from the CLI
    :keyword tables: The contents of the tables key inside of an NLP workflow config
    :keyword filters: A list of NoteFilters, derived from the CLI and/or the workflow config,
        describing the inclusion/exclusion criteria for notes
    :keyword db: A database backend to use for filtering notes

    :returns: an NlpStats object for rendering the result of the run to the CLI
    """
    stats = run_stats.NlpStats(len(tables))

    # If asked to clean, do it
    if nlp_config.clean:
        for task_name, task in tables.items():
            # We wanna clean out all previous uploads for this table.
            # Do this before making the pool because that looks at the files in the folder to
            # get the first batch number to use.
            root = get_output_path_for_task(nlp_config, task_name, task, db).parent
            table_suffix = _get_task_table_suffix(task_name, nlp_config)
            table_with_version = re.compile(rf"/{re.escape(table_suffix)}_v[0-9]+(\.ids)?$")
            for folder in root.ls():
                if table_with_version.search(str(folder)):
                    folder.rm()

    # Read ID refs for any already-uploaded notes
    prev_upload_refs = [
        _read_upload_refs_for_task(nlp_config, task_name, task, db)
        for task_name, task in tables.items()
    ]

    # Loop through every note and add to the note pool for NLP processing
    pool = NlpNotePool(nlp_config, db=db, tables=tables)

    pool.prepare(notes, filters)
    for note_res in notes.progress_iter("Running NLP..."):
        stats.available += 1

        note_ref = f"{note_res['resourceType']}/{note_res['id']}"
        anon_note_ref = pool._convert_to_anon_ids([note_ref])[0]
        try:
            text = cfs.get_text_from_note_res(note_res)
        except Exception:  # noqa: S112
            continue
        stats.had_text += 1

        for idx, task_name in enumerate(tables):
            if anon_note_ref in prev_upload_refs[idx]:
                stats.already_done[idx] += 1
                continue
            if not filters[idx](note_res, text=text):
                stats.filtered_out[idx] += 1
                continue
            stats.considered[idx] += 1

            try:
                pool.add_note(task_name, note_res, text)
            except Exception as exc:
                rich.print("Failed to process note:", exc)

    # Finalize each task (in case a batch is waiting to be sent)
    try:
        pool.finalize()
    except Exception as exc:
        rich.print("Failed to finalize notes:", exc)

    # Responses arrive on worker threads, so the per-task tallies live on the pool and get
    # copied over once everything has drained.
    for idx, task_name in enumerate(tables):
        stats.got_response[idx] = pool.got_response.get(task_name, 0)
        stats.failed[idx] = pool.failed.get(task_name, 0)
        # Cap at got_response: a batch can fetch a note that later fails to parse, and a run
        # that reports more fresh calls than responses would just be confusing.
        fresh = min(pool.fresh_calls.get(task_name, 0), stats.got_response[idx])
        stats.from_model[idx] = fresh
        stats.from_cache[idx] = stats.got_response[idx] - fresh
    stats.throttle_dropped = pool.throttle_dropped
    stats.stuck_dropped = pool.stuck_dropped
    stats.token_stats = pool.token_stats
    # Give every table an entry, zeroed if it never spent anything, so consumers don't each
    # have to invent a fallback for "this table was entirely served from cache".
    stats.token_stats_by_table = {
        task_name: pool.token_stats_by_table.get(task_name, providers.TokenStats())
        for task_name in tables
    }
    stats.token_prices = pool.token_prices

    return stats


_ABSOLUTE_URL = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://")


def _to_relative_ref(ref: str) -> str | None:
    """
    Reduces an absolute-URL reference to its relative form: Type/id

    For example, https://example.org/fhir/Patient/1/_history/2 becomes Patient/1.
    Other references are returned as they are.
    Returns None if an absolute URL has no Type/id in it, since there is nothing we can anonymize.
    """
    if not _ABSOLUTE_URL.match(ref):
        return ref

    parts = [part for part in urllib.parse.urlsplit(ref).path.split("/") if part]
    if "_history" in parts:
        parts = parts[: parts.index("_history")]
    if len(parts) < 2:
        return None
    return "/".join(parts[-2:])


def _get_model_name_sql_safe(nlp_config: note_utils.NlpConfig) -> str:
    """Converts an NLP model ID into a safe string for SQL names and file paths"""
    if not nlp_config.model:
        # Same message that models.get_model() gives, but we need a model name earlier than
        # that (when naming the tables we're going to create).
        raise errors.CumulusLibraryError("An NLP model ID must be provided (using --nlp-model).")
    return nlp_config.model.replace("-", "_")


def _get_task_table_suffix(task_name: str, nlp_config: note_utils.NlpConfig) -> str:
    """Returns the study-relative name for a task, like 'nlp_age_gpt_oss_120b'"""
    return f"nlp_{task_name}_{_get_model_name_sql_safe(nlp_config)}"


def get_table_name_for_task(task_name: str, nlp_config: note_utils.NlpConfig) -> str:
    """Returns the full database table name for a task, like 'my_study__nlp_age_gpt_oss_120b'"""
    return f"{nlp_config.target}__{_get_task_table_suffix(task_name, nlp_config)}"


def _get_upload_name_for_task(
    task_name: str, task: workflow.NlpTask, nlp_config: note_utils.NlpConfig
) -> str:
    """Returns the upload folder name for a task, like 'nlp_age_gpt_oss_120b_v1'

    Unlike the table name, the upload folder is version-specific, so that results from
    different task versions don't get mixed together.
    """
    return f"{_get_task_table_suffix(task_name, nlp_config)}_v{task.version}"


def get_schema_for_task(task: workflow.NlpTask) -> pyarrow.Schema:
    """Converts the schema from a pydantic model in an NLP task to a pyarrow schema"""
    result_schema = convert_pydantic_fields_to_pyarrow(task.response_schema.model_fields)
    return pyarrow.schema(
        [
            pyarrow.field("note_ref", pyarrow.string()),
            pyarrow.field("encounter_ref", pyarrow.string()),
            pyarrow.field("subject_ref", pyarrow.string()),
            pyarrow.field("generated_on", pyarrow.string()),
            pyarrow.field("task_version", pyarrow.int32()),
            pyarrow.field("model", pyarrow.string()),
            pyarrow.field("system_fingerprint", pyarrow.string()),
            pyarrow.field("result", result_schema),
        ]
    )


def get_output_path_for_task(
    nlp_config: note_utils.NlpConfig,
    task_name: str,
    task: workflow.NlpTask,
    db: databases.DatabaseBackend,
) -> cfs.FsPath:
    """Returns the path to write outputs for a specific NLP task"""
    prefix = nlp_config.target
    upload_name = _get_upload_name_for_task(task_name, task, nlp_config)
    if base_path := db.get_remote_upload_path(prefix, upload_name):
        return cfs.FsPath(base_path)

    # OK, database backend doesn't support remote files, let's write it locally to our cache
    # Note: this is the same location for all duckdb files... file_upload has same issue.
    cache_root = base_utils.get_user_cache_dir()
    return cfs.FsPath(cache_root, "nlp", prefix, upload_name)


def render_prompt(task: workflow.NlpTask, text: str) -> tuple[str, str]:
    """
    Fills a task's prompt templates in for one note, returning (system, user) prompts.

    Shared by the real run and the cost estimate, so the estimate counts exactly what we send.
    """
    schema = task.response_schema.model_json_schema()
    system = task.system_prompt or ""
    system = system.replace("%JSON-SCHEMA%", json.dumps(schema))

    user = task.user_prompt or "%CLINICAL-NOTE%"
    user = user.replace("%CLINICAL-NOTE%", text)

    return system, user


### Internal driver API to help manage the process


class NlpNotePool:
    """
    NLP has a couple different batch limits going on. This class pools the notes until one is hit.

    First, you have the general memory batch limit - we don't want to hold too many notes at once
    or we'll hit out-of-memory errors.

    Second (if we're doing batch-processing of NLP), there's the provider's batch limits, either
    in byte size and/or number-of-notes.

    But consumers of this class don't have to care about all that. It will just accept notes and
    either send them out to NLP or not depending on where the limits are.
    """

    def __init__(
        self,
        nlp_config: note_utils.NlpConfig,
        *,
        db: databases.DatabaseBackend,
        tables: dict[str, workflow.NlpTask],
    ):
        self._config = nlp_config
        self._db = db
        self._tables = tables

        self._notes: dict[str, list[dict]] = {}  # task_name -> list of output rows
        self.got_response: dict[str, int] = {}  # task_name -> count of successful responses
        self.failed: dict[str, int] = {}  # task_name -> count of notes that failed
        # task_name -> tokens spent serving that table. Accumulated here on the main thread,
        # from the per-call usage each response carries back.
        self.token_stats_by_table: dict[str, providers.TokenStats] = {}
        # task_name -> notes that cost a model call during THIS run. Fed by the streaming path
        # (a cache miss) and by the batch path (responses the batch fetched), so it is accurate
        # either way. Cached notes are whatever is left over from got_response.
        self.fresh_calls: dict[str, int] = {}
        # task_name -> token_stats_by_table[task_name] as of that table's last parquet write, so
        # each "Wrote" line can report what was spent since the one before it.
        self._spent_at_last_write: dict[str, providers.TokenStats] = {}

        if nlp_config.use_batching and len(nlp_config.azure_deployments) > 1:
            # Batch IDs are cached under a single per-provider key, so several deployments
            # would overwrite each other's resume state. Batching is already the cheap path;
            # spreading it across deployments buys nothing worth that risk.
            raise errors.CumulusLibraryError(
                "Batch mode (--batch-nlp) does not support multiple --azure-deployment values. "
                "Use a single deployment, or drop --batch-nlp to run concurrently."
            )

        self._dispatcher = dispatch.PromptDispatcher(nlp_config)
        # A representative model, for the fields that are identical across endpoints (model ID,
        # batching support). Actual prompting always goes through the pool.
        self._model_client = self._dispatcher.endpoints[0].model_client
        self._provider = self._model_client.provider

        try:
            if self._config.use_batching and not self._provider.supports_batches:
                raise errors.CumulusLibraryError(
                    f"Model {self._provider.model_name} does not support batching."
                )
            if not self._config.phi_dir:
                raise errors.CumulusLibraryError(
                    "NLP requires the --etl-phi-dir argument. "
                    "Please provide a PHI dir and try again."
                )
        except Exception:
            # The pool has live worker threads by now, so don't strand them on the way out.
            self._dispatcher.finish()
            raise

    @property
    def token_stats(self) -> providers.TokenStats:
        return self._dispatcher.token_stats

    @property
    def token_prices(self) -> models.TokenPrices | None:
        return self._dispatcher.token_prices

    @property
    def throttle_dropped(self) -> int:
        return self._dispatcher.throttle_dropped

    @property
    def stuck_dropped(self) -> int:
        return self._dispatcher.stuck_dropped

    def _convert_to_anon_ids(self, refs: list[str]) -> list[str]:
        for i, ref in enumerate(refs):
            if ref is not None:
                # FHIR allows absolute references (https://example.org/fhir/Patient/1), but
                # anon_ref only understands the relative form (Patient/1)
                ref = refs[i] = _to_relative_ref(ref)
            if ref is not None:
                id_to_check = ref.split("/")[1] if "/" in ref else ""
                # Ids are expected to be 64 char hex values
                if len(id_to_check) != 64 or not all(x in string.hexdigits for x in id_to_check):
                    refs[i] = cfs.anon_ref(ref, self._config.salt)
        return refs

    def prepare(self, notes: note_utils.NoteSource, filters: list[cfs.NoteFilter]) -> None:
        """
        Runs the batch phase, if batching.
        filters holds one NoteFilter per table, in order.
        """
        # In batching mode, we need to do some preparations.
        # Namely, we (a) have to resume any previous batches.
        # And (b) we need to send our own (new) batches off.
        # Then when we do the normal loop of adding notes later, we'll get the cached results of
        # both (a) and (b) above.
        # We want to get it from the cache, because when we send batches off, we don't include
        # enough metadata to generate a proper PromptResult (like the references and span
        # conversion, etc).
        # So we need to crawl through the input notes and match it up with the cached NLP results.

        if self._config.use_batching:
            self._resume_existing_batches()
            self._create_new_batches(notes, filters)

    def add_note(self, task_name: str, note_res: dict, text: str) -> None:
        """Queues a note for NLP.

        The request happens on a worker thread, so results are handled later - whenever this
        note's turn comes up in the drain order. Blocks once enough work is outstanding.
        """
        task = self._tables[task_name]

        prompt = self._make_prompt(task_name, task, text)
        self._handle_results(self._dispatcher.submit(prompt, (task_name, note_res, text)))

    def _handle_results(self, results: list[dispatch.Result]) -> None:
        """Folds finished responses into our pending output, on the main thread.

        Workers only make the network call. Everything with side effects - span fixing, row
        accumulation, parquet writes, upload refs - happens here, single-threaded, so
        concurrency can't reorder or interleave any of it.
        """
        for result in results:
            task_name, note_res, text = result.context
            try:
                if result.error is not None:
                    raise result.error
                # Attribute this call's spend to the table that asked for it.
                # Cache hits carry no usage, which is right - they cost nothing.
                # Do this before _add_response: the tokens are spent even if handling the answer
                # fails, and if this note completes a chunk, its cost belongs in that chunk's
                # "Wrote" line rather than the next one.
                if usage := result.response.usage:
                    previous = self.token_stats_by_table.get(task_name, providers.TokenStats())
                    self.token_stats_by_table[task_name] = previous + usage
                task = self._tables[task_name]
                self._add_response(task_name, task, note_res, text, result.response)
                if not result.response.from_cache:
                    self.fresh_calls[task_name] = self.fresh_calls.get(task_name, 0) + 1
            except Exception as exc:
                # Covers both a failed request and a failed write of the chunk this note
                # happened to complete. One bad note never stops the rest of the run.
                rich.print("Failed to process note:", exc)
                self.failed[task_name] = self.failed.get(task_name, 0) + 1
                continue
            self.got_response[task_name] = self.got_response.get(task_name, 0) + 1

    def finalize(self) -> None:
        """Waits for every outstanding note, then writes out whatever we have."""
        try:
            self._handle_results(self._dispatcher.finish())
            self._write_notes_to_output()
        finally:
            # If any of our tasks wrote no rows, let's write out a zero-row parquet so that we can
            # still create a table based off it for duckdb (which requires parquets).
            for task_name, task in self._tables.items():
                if self._get_next_parquet_path(task_name, task).name == "nlp.0.parquet":
                    self._write_single_parquet(task_name, task, [])

    def _cache_dir(self) -> cfs.FsPath:
        return cfs.FsPath(self._config.phi_dir)

    def _cache_namespace(self, task_name: str, task: workflow.NlpTask) -> str:
        # Note that this intentionally does not use get_table_name_for_task(). This namespace names
        # a folder of cached NLP responses in the user's PHI dir - if we renamed it, every
        # existing cached response would be orphaned (and re-running would cost real money).
        return f"{self._config.target}__{task_name}_v{task.version}_{self._model_client.model_id}"

    def _make_prompt(self, task_name: str, task: workflow.NlpTask, text: str) -> providers.Prompt:
        system, user = render_prompt(task, text)
        return providers.Prompt(
            system=system,
            user=user,
            schema=task.response_schema,
            cache_dir=self._cache_dir(),
            cache_namespace=self._cache_namespace(task_name, task),
            cache_checksum=caching.cache_checksum(text),
        )

    def _add_response(
        self,
        task_name: str,
        task: workflow.NlpTask,
        note_res: dict,
        text: str,
        response: providers.PromptResponse,
    ) -> None:
        # Track some basic note metadata (ref, subject, encounter)
        note_ref = f"{note_res.get('resourceType')}/{note_res.get('id')}"
        subject_ref = note_res.get("subject", {}).get("reference")

        encounters = note_res.get("context", {}).get("encounter", [])
        if encounters:
            encounter_ref = encounters[0].get("reference")
        else:  # check for dxreport encounter field
            encounter_ref = note_res.get("encounter", {}).get("reference")

        # Convert pydantic model to JSON and fix up spans to be ints instead of strings.
        # Pass serialize_as_any=True so we don't get warnings about finding strings when it
        # expected an Enum (all our enums are strings and default values are often strings)
        parsed = response.answer.model_dump(mode="json", serialize_as_any=True)
        self._fix_spans(note_ref, text, parsed)

        # Did we get non-anonymized IDs? If so, let's hash our results

        note_ref, subject_ref, encounter_ref = self._convert_to_anon_ids(
            [note_ref, subject_ref, encounter_ref]
        )

        # If you change these, change the schema definition in get_schema_for_task() as well as the
        # nlp.md documentation.
        new_row = {
            "note_ref": note_ref,
            "encounter_ref": encounter_ref,
            "subject_ref": subject_ref,
            # Since this date is stored as a string, use UTC time for easy comparisons
            "generated_on": datetime.datetime.now(datetime.UTC).isoformat(),
            "task_version": task.version,
            "model": self._model_client.model_id,
            "system_fingerprint": response.fingerprint,
            "result": parsed,
        }

        # Add new row to pending notes
        self._notes.setdefault(task_name, []).append(new_row)

        # Do we have enough to write out?
        pending_notes = sum(len(x) for x in self._notes.values())
        if pending_notes >= self._config.chunksize:
            self._write_notes_to_output()

    def _resume_existing_batches(self) -> None:
        # Maybe we got interrupted and need to resume.
        # Check all tables for any existing batch file.
        for task_name, task in self._tables.items():
            cache_namespace = self._cache_namespace(task_name, task)
            metadata = caching.cache_metadata_read(self._cache_dir(), cache_namespace)
            batch_ids = metadata.get(f"batches-{self._config.provider}")
            if batch_ids:
                rich.print(f" Resuming previously created batches for '{task_name}'.")
                self._record_batch_spend(
                    task_name,
                    *self._wait_for_batches(
                        batch_ids,
                        schema=task.response_schema,
                        cache_namespace=cache_namespace,
                    ),
                )

    def _create_new_batches(
        self, notes: note_utils.NoteSource, filters: list[cfs.NoteFilter]
    ) -> None:
        table_batches = {}  # task_name -> set[batch_id]
        cache_dir = self._cache_dir()

        # Feed every note that passes a table's filters into the provider. This must apply the
        # same filters as the note loop in run_nlp(): every batched prompt is billed, but that
        # loop only reads back the notes that pass, so anything else would be paid for unused.
        with tempfile.TemporaryDirectory() as tmp_dir:
            for note_res in notes.progress_iter("Creating batches..."):
                try:
                    text = cfs.get_text_from_note_res(note_res)
                except Exception:  # noqa: S112
                    continue

                for (task_name, task), note_filter in zip(
                    self._tables.items(), filters, strict=True
                ):
                    if not note_filter(note_res, text=text):
                        continue
                    prompt = self._make_prompt(task_name, task, text)
                    batch_ids = table_batches.setdefault(task_name, set())
                    batch_ids.add(self._provider.add_to_batch(prompt, tmp_dir))

            for table_slug, task in self._tables.items():
                cache_namespace = self._cache_namespace(table_slug, task)
                batch_ids = table_batches.setdefault(table_slug, set())
                batch_ids.add(self._provider.finish_batch(cache_dir, cache_namespace))
                batch_ids.discard(None)  # drop any None's from calls that didn't create a batch

        # Now wait for all the results
        for task_name, task in self._tables.items():
            if batch_ids := table_batches.get(task_name):
                rich.print(
                    f" Waiting for batches for '{task_name}' to finish "
                    "(can be resumed if interrupted)."
                )
                self._record_batch_spend(
                    task_name,
                    *self._wait_for_batches(
                        batch_ids,
                        cache_namespace=self._cache_namespace(task_name, task),
                        schema=task.response_schema,
                    ),
                )

    def _record_batch_spend(
        self, task_name: str, usage: providers.TokenStats, written: int
    ) -> None:
        """Books a batch's tokens against the table that ordered it.

        The batch phase writes its responses to the cache and the note pass then replays them,
        so by the time a note reaches _handle_results it looks like a cache hit. Without this,
        a batch run would report the right pooled total and zero for every individual table.
        """
        previous = self.token_stats_by_table.get(task_name, providers.TokenStats())
        self.token_stats_by_table[task_name] = previous + usage
        self.fresh_calls[task_name] = self.fresh_calls.get(task_name, 0) + written

    def _wait_for_batches(
        self,
        batch_ids: set[str],
        *,
        schema: type[pydantic.BaseModel],
        cache_namespace: str,
    ) -> tuple[providers.TokenStats, int]:
        """Waits out a table's batches, returning what they spent and how many they wrote."""
        status_box = rich.text.Text()
        count = len(batch_ids)
        cache_dir = self._cache_dir()
        batch_usage = providers.TokenStats()
        batch_written = 0

        with rich.get_console().status(status_box):
            for batch_id in batch_ids:
                plural = "" if count == 1 else "es"
                status_box.plain = (
                    f"Waiting for {count} batch{plural} to finish… (may take up to a day)"
                )

                usage, written = self._provider.wait_for_batch(
                    batch_id,
                    schema=schema,
                    cache_dir=cache_dir,
                    cache_namespace=cache_namespace,
                )
                batch_usage = batch_usage + usage
                batch_written += written

                count -= 1

        count = len(batch_ids)
        batch_plural = "" if count == 1 else "es"
        rich.print(f" Waited for {count} batch{batch_plural}.")

        return batch_usage, batch_written

    def _fix_spans(self, note_ref: str, text: str, parsed: dict) -> bool:
        """Converts string spans into integer spans."""
        all_found = True

        for key, value in parsed.items():
            if key != pydantic_primitives.SPANS_FIELD:
                # descend as needed
                if isinstance(value, dict):
                    all_found &= self._fix_spans(note_ref, text, value)
                if isinstance(value, list) and value and isinstance(value[0], dict):
                    all_found &= all([self._fix_spans(note_ref, text, v) for v in value])
                continue

            old_spans = value or []
            new_spans = []
            for span in old_spans:
                # Now we need to find this span in the original text.
                # However, LLMs like to mess with us, and the span is not always accurate to the
                # original text (e.g. whitespace, case, punctuation differences).
                # So be a little fuzzy.
                orig_span = span
                span = span.strip(string.punctuation + string.whitespace)
                if not span:
                    # A span the model returns as empty, or as nothing but punctuation and
                    # whitespace, strips down to "". Treat it as unmatched to avoid tons of matches
                    all_found = False
                    rich.print(
                        f"Could not match span received from NLP server for {note_ref}: {orig_span}"
                    )
                    continue
                span = re.escape(span)
                # Replace sequences of whitespace with a whitespace regex, to allow the span
                # returned by the LLM to match regardless of what the LLM does with whitespace and
                # to ignore how we trim trailing whitespace from the original note.
                span = ESCAPED_WHITESPACE.sub(r"\\s+", span)

                found = False
                for match in re.finditer(span, text, re.IGNORECASE):
                    found = True
                    new_spans.append(match.span())
                if not found:
                    all_found = False
                    rich.print(
                        f"Could not match span received from NLP server for {note_ref}: {orig_span}"
                    )

            parsed[key] = new_spans

        return all_found

    def _write_notes_to_output(self) -> None:
        notes = self._notes
        self._notes = {}

        for task_name, task in self._tables.items():
            if task_name in notes:
                rows = notes[task_name]
                self._write_single_parquet(task_name, task, rows)
                _add_upload_refs_for_task(self._config, task_name, task, self._db, rows)
                rich.print(
                    f"Wrote {len(rows)} to table {task_name}: {base_utils.get_utc_datetime()}"
                    f"{self._cost_since_last_write(task_name)}"
                )

    def _cost_since_last_write(self, task_name: str) -> str:
        """
        A suffix for a "Wrote" line: what this table spent since its previous write, if priced.

        In batch mode, the first write for a table includes the whole batch's spend, since the
        batch is paid for before any of its notes are written.
        """
        spent = self.token_stats_by_table.get(task_name, providers.TokenStats())
        since = spent - self._spent_at_last_write.get(task_name, providers.TokenStats())
        self._spent_at_last_write[task_name] = spent
        if not (prices := self.token_prices):
            return "(no cost estimate available)"  # local models, or prices we don't know
        return f" (~${summary.calculate_cost(since, prices):,.2f} since last write)"

    def _get_next_parquet_path(self, task_name: str, task: workflow.NlpShared) -> cfs.FsPath:
        folder = get_output_path_for_task(self._config, task_name, task, self._db)

        # First, determine what the next upload number should be
        basenames = [path.name for path in folder.ls()]
        matches = [PARQUET_PATTERN.match(basename) for basename in basenames]
        numbers = [int(match.group(1)) for match in matches if match]
        next_index = max(numbers, default=-1) + 1

        return folder.joinpath(f"nlp.{next_index}.parquet")

    def _write_single_parquet(
        self, task_name: str, task: workflow.NlpTask, rows: list[dict]
    ) -> int:
        # Same story as _add_upload_refs_for_task: main thread, but concurrent with worker
        # cache writes through the same shared fsspec filesystem.
        with caching.FS_WRITE_LOCK:
            path = self._get_next_parquet_path(task_name, task)
            path.parent.makedirs()

            # Build the pyarrow table (with schema) and write it out
            table = pyarrow.Table.from_pylist(rows, schema=get_schema_for_task(task))
            pyarrow.parquet.write_table(table, str(path), compression="snappy", filesystem=path.fs)


def _upload_refs_path(
    nlp_config: note_utils.NlpConfig,
    task_name: str,
    task: workflow.NlpTask,
    db: databases.DatabaseBackend,
) -> cfs.FsPath:
    path = get_output_path_for_task(nlp_config, task_name, task, db)
    return cfs.FsPath(str(path) + ".ids")


def _read_upload_refs_for_task(
    nlp_config: note_utils.NlpConfig,
    task_name: str,
    task: workflow.NlpTask,
    db: databases.DatabaseBackend,
) -> set[str]:
    path = _upload_refs_path(nlp_config, task_name, task, db)
    refs = path.read_text(default="")
    return set(refs.splitlines())


def _add_upload_refs_for_task(
    nlp_config: note_utils.NlpConfig,
    task_name: str,
    task: workflow.NlpTask,
    db: databases.DatabaseBackend,
    rows: list[dict],
) -> set[str]:
    refs = sorted(f"{row['note_ref']}" for row in rows)  # sort for tests
    path = _upload_refs_path(nlp_config, task_name, task, db)
    # Runs on the main thread, but NLP workers may be writing cache entries at the same time,
    # and fsspec's write transactions are shared per-filesystem. See caching.FS_WRITE_LOCK.
    with caching.FS_WRITE_LOCK:
        path.parent.makedirs()
        mode = "a" if path.exists() else "w"  # work around memory:// fs having bad "a" semantics
        with path.open(mode) as f:
            for ref in refs:
                f.write(ref)
                f.write("\n")


def convert_pydantic_fields_to_pyarrow(
    fields: dict[str, pydantic.fields.FieldInfo],
) -> pyarrow.StructType:
    return pyarrow.struct(
        [
            pyarrow.field(name, pyarrow.list_(pyarrow.list_(pyarrow.int32(), 2)), nullable=True)
            if name == "spans"
            else pyarrow.field(name, _convert_type_to_pyarrow(info.annotation), nullable=True)
            for name, info in fields.items()
        ]
    )


def _convert_type_to_pyarrow(annotation) -> pyarrow.DataType:
    # Since we only need to handle a small amount of possible types, we just do this ourselves
    # rather than relying on an external library.
    if origin := typing.get_origin(annotation):  # e.g. "Annotated", "UnionType", "list"
        sub_type = typing.get_args(annotation)[0]
        if origin is typing.Union or origin is types.UnionType:
            # This is gonna be something like "str | None" so just grab first arg.
            # We mark all our fields are nullable at the pyarrow layer.
            return _convert_type_to_pyarrow(sub_type)
        elif origin is typing.Annotated:
            annotation = sub_type
        elif issubclass(origin, list):
            return pyarrow.list_(_convert_type_to_pyarrow(sub_type))
        else:
            raise ValueError(f"Unsupported type {annotation}")  # pragma: no cover

    if issubclass(annotation, str):
        return pyarrow.string()
    elif issubclass(annotation, bool):
        return pyarrow.bool_()
    elif issubclass(annotation, int):
        return pyarrow.int32()
    elif issubclass(annotation, float):
        return pyarrow.float32()
    elif issubclass(annotation, enum.Enum):
        return pyarrow.string()  # for now, assume all enums are strings
    elif issubclass(annotation, pydantic.BaseModel):
        return convert_pydantic_fields_to_pyarrow(annotation.model_fields)

    raise ValueError(f"Unsupported type {annotation}")  # pragma: no cover
