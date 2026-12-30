"""Class for generating NLP results"""

import json
import pathlib
import sys

import cumulus_fhir_support as cfs
import jambo
import msgspec
import rich

import cumulus_library
from cumulus_library import base_utils, errors, note_utils
from cumulus_library.builders.nlp import driver, estimate, models, summary, tracking, workflow
from cumulus_library.template_sql import base_templates

# NLP is driven by a workflow config. See docs/workflows/nlp.md for more details
# on syntax and expectations.


class NlpBuilder(cumulus_library.BaseTableBuilder):
    def __init__(
        self,
        *args,
        toml_config_path: pathlib.Path,
        notes: note_utils.NoteSource,
        nlp_config: note_utils.NlpConfig | None = None,
        **kwargs,
    ):
        super().__init__()
        self.stats = None
        toml_config_path = pathlib.Path(toml_config_path)
        self._nlp_config = nlp_config or note_utils.NlpConfig()

        try:
            with open(toml_config_path, "rb") as file:
                file_bytes = file.read()
                self._workflow_config = msgspec.toml.decode(file_bytes, type=workflow.NlpWorkflow)
                if self._nlp_config.select_by_table is not None:
                    for key, task in self._workflow_config.tables.items():
                        task.select_by_table = self._nlp_config.select_by_table

        except Exception as e:
            sys.exit(f"The NLP workflow at {toml_config_path!s} is invalid: \n{e}")

        self._select_subtasks()
        self._flatten_config(toml_config_path.parent)

        self._notes = notes
        if not self._notes:
            sys.exit(
                "Finishing the build early because an NLP workflow was encountered.\n"
                "If you want to run this study's NLP tasks, pass --note-dir to "
                "provide a folder with FHIR resources like DiagnosticReport "
                "or DocumentReference with inlined clinical notes."
            )

    def _select_subtasks(self) -> None:
        """Optionally restrict the build to a subset of the workflow's subtasks.

        Driven by the --nlp-subtask CLI argument, this lets a study's NLP subtasks be built in
        isolation without editing the workflow toml. We run this before _flatten_config so that
        a table we aren't building can't block the build (for example, if it has a broken schema).
        """
        requested = self._nlp_config.subtasks

        # If no tables were requested, we build all of them.
        if not requested:
            self._tables_to_build = self._workflow_config.tables
            return
        # Otherwise, we want to filter to the tables requested.
        # Start with a blank slate, and we'll fill it with the tables we want to build.
        self._tables_to_build = dict()
        available = self._workflow_config.tables

        # If any requested tables are missing, we exit with an error.
        if missing := [name for name in requested if name not in available]:
            sys.exit(
                "These --nlp-table values were not found in the workflow: "
                f"{', '.join(missing)}\n"
                f"Available tables: {', '.join(available)}"
            )
        # Add the tables that were requested from the available list
        for name in list(available):
            if name in requested:
                self._tables_to_build[name] = available[name]

    def _flatten_config(self, config_dir: pathlib.Path) -> None:
        """Takes any non-specified task values from the [shared] table"""
        fields = [x.name for x in msgspec.inspect.type_info(workflow.NlpShared).fields]
        for task_name, task in self._tables_to_build.items():
            # Grab values from [shared] if not specified
            for field in fields:
                if getattr(task, field) is None:
                    shared_val = getattr(self._workflow_config.shared, field)
                    setattr(task, field, shared_val)

            # Validate task a little
            if not task.response_schema:
                raise ValueError(f"A response schema must be provided for table '{task_name}'")

            # Load and parse the response JSON schema into a pydantic model, but check first to
            # ensure we don't already have an inline JSON definition (useful in tests).
            if task.response_schema.lstrip().startswith("{"):
                task.response_schema = json.loads(task.response_schema)
            else:
                schema_path = config_dir.joinpath(task.response_schema)
                with open(schema_path, "rb") as f:
                    task.response_schema = json.load(f)

            # We are currently using the Python project `jambo`, but it's a new project, less than
            # a year old. If it becomes obsolete, we can reimplement the parts we care about by
            # maybe adapting the StackOverflow answers below and augmenting it with (at least)
            # $defs/$ref support. It wouldn't be pretty, but...
            # https://stackoverflow.com/questions/73841072/
            task.response_schema = jambo.SchemaConverter.build(task.response_schema)

    def _make_note_filter(
        self, table_refs: dict[str, cfs.RefSet], task: workflow.NlpTask
    ) -> cfs.NoteFilter:
        extra = {}
        if refs := table_refs.get(task.select_by_table):
            extra["select_by_ref"] = refs
        return cfs.make_note_filter(
            reject_by_regex=task.reject_by_regex,
            reject_by_word=task.reject_by_word,
            salt=self._nlp_config.salt,
            select_by_regex=task.select_by_regex,
            select_by_word=task.select_by_word,
            **extra,
        )

    def _make_note_filters(self, config: cumulus_library.StudyConfig) -> list[cfs.NoteFilter]:
        """
        Builds one note filter per table, reading any select_by_table tables from the db.
        """
        select_by_tables = {
            task.select_by_table for task in self._tables_to_build.values() if task.select_by_table
        }

        # In order to compare anonymized IDs (as a database without PHI holds), we need the salt.
        if not config.db.can_hold_original_ids() and select_by_tables and not self._nlp_config.salt:
            raise RuntimeError(
                "Cannot calculate anonymized resource IDs without a PHI dir defined. "
                "Pass --etl-phi-dir and try again."
            )

        cursor = config.db.cursor()
        table_refs = {table: note_utils.get_table_refs(cursor, table) for table in select_by_tables}
        return [self._make_note_filter(table_refs, task) for task in self._tables_to_build.values()]

    def estimate_cost(self, config: cumulus_library.StudyConfig) -> estimate.NlpEstimate:
        """Prints a worst-case cost for running this workflow, without running it (--nlp-estimate).

        Unlike _run_nlp, this skips the study allowlist check: no note text goes to a model or
        lands in the database, so there's nothing for the allowlist to guard.
        """
        self._warn_if_model_deprecated()
        result = estimate.estimate_nlp(
            self._notes,
            tables=self._tables_to_build,
            filters=self._make_note_filters(config),
            nlp_config=self._nlp_config,
        )
        estimate.print_estimate(result, nlp_config=self._nlp_config)
        return result

    def _warn_if_model_deprecated(self) -> None:
        notice = models.deprecation_notice(self._nlp_config.model, self._nlp_config.provider)
        if notice:
            rich.print(f"[yellow]NLP model deprecation notice[/yellow]: {notice}")

    def _run_nlp(self, config: cumulus_library.StudyConfig) -> None:
        # Every NLP workflow in a run shares one config, so only the first needs to print it
        if not self._nlp_config.printed:
            summary.print_config(self._nlp_config)
            self._nlp_config.printed = True
        summary.print_tasks(self._tables_to_build)
        self._warn_if_model_deprecated()

        # Add some extra checks if we are writing to a database like Athena that does not hold PHI
        if not config.db.can_hold_original_ids():
            # Only let approved studies run NLP, just because NLP can easily allow PHI through,
            # if you're careless with your prompts. Like having NLP quote directly from the note
            # into a field that isn't named "spans" (we automatically convert "spans" at least).
            study_allowlist = base_utils.get_study_allowlist()
            if self._nlp_config.target not in study_allowlist:
                raise RuntimeError(
                    f"The '{self._nlp_config.target}' study is not authorized to run NLP against "
                    "this database. Consider using a local duckdb database instead, or contact "
                    "the Cumulus Library project to allow this study to use unrestricted NLP."
                )

        note_filters = self._make_note_filters(config)

        # Set up experiment tracking before any notes are processed, tests connection early
        tracker = self._make_tracker()
        if tracker:
            tracker.start()

        # Go through notes one by one and run NLP on them (save it to class, so we can examine them
        # in tests)
        try:
            self.stats = driver.run_nlp(
                self._notes,
                tables=self._tables_to_build,
                filters=note_filters,
                nlp_config=self._nlp_config,
                db=config.db,
            )
        except Exception:
            if tracker:
                tracker.fail()
            raise

        if tracker:
            tracker.finish(self.stats)

        # Print stat block, because that's interesting feedback
        if self._nlp_config.show_stats:
            summary.print_summary(self.stats, names=list(self._tables_to_build))

    def _make_tracker(self) -> tracking.MlflowTracker | None:
        """Builds an MLflow tracker, if this run asked for one."""
        if not self._nlp_config.mlflow:
            return None
        if not self._nlp_config.mlflow_uri:
            raise errors.MlflowExecutionError(
                "--mlflow needs a tracking server. Pass --mlflow-uri, or set the "
                "MLFLOW_TRACKING_URI environment variable."
            )
        return tracking.MlflowTracker(
            self._nlp_config,
            tables=self._tables_to_build,
            model_id=self._nlp_config.model,
        )

    def _subtask_clean(self, config: cumulus_library.StudyConfig, viewtable: tuple[str, str]):
        """Subtask cleaner

        When we get a subtask, we skip the cleaning phase entirely. So out of due
        diligence, for a table that is created during a subtask run, we'll drop
        any extant tables/views just to prevent lingering artifacts.
        """
        if self._nlp_config.subtasks:
            drop_query = base_templates.get_drop_view_table(
                name=viewtable[0], view_or_table=viewtable[1]
            )
            config.db.cursor().execute(drop_query)

    def _is_nlp_viewlike(self, study_config: cumulus_library.StudyConfig) -> bool:
        # When we create a table from parquet with duckdb, we are injecting the data and it
        # needs to already exist on disk. So we must run the NLP beforehand.
        # But in Athena, the table is dynamic and we can create the table first, so that even if
        # cumulus-library gets interrupted during NLP, the user can still see data in there.
        # Thus, we indicate here whether the database table we're gonna make will act like a view
        # or a materialized table.
        return study_config.db.db_type == "athena"

    def prepare_queries(self, *args, config: cumulus_library.StudyConfig, **kwargs):
        if not self._is_nlp_viewlike(config):
            self._run_nlp(config)

        for task_name, task in self._tables_to_build.items():
            table_schema = driver.get_schema_for_task(task)
            location = str(
                driver.get_output_path_for_task(self._nlp_config, task_name, task, config.db)
            )
            table_name = driver.get_table_name_for_task(task_name, self._nlp_config)
            remote_types = config.db.col_parquet_types_from_pyarrow(table_schema)
            self.queries.append(
                base_templates.get_ctas_from_parquet_query(
                    schema_name=config.schema,
                    table_name=table_name,
                    local_location=location,
                    remote_location=location,
                    table_cols=table_schema.names,
                    remote_table_cols_types=remote_types,
                )
            )
        tables = base_utils.get_viewtable_names_from_create_queries(config, self.queries)
        for table in tables:
            self._subtask_clean(config, table)

    def post_execution(
        self,
        config: cumulus_library.StudyConfig,
        *args,
        **kwargs,
    ):
        if self._is_nlp_viewlike(config):
            self._run_nlp(config)
