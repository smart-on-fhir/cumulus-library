"""Shared machinery for the builders that flatten NLP result tables (wide and highlight).

Both builders do the same things around a different core: load a TOML of ``[tables.<name>]``
entries, find the NLP result tables that feed each one, then render one table per entry (or an
empty one with the right columns, if no result tables exist yet). Only the config shape, the
template, and the empty-table columns differ, so those are what subclasses provide.
"""

import abc
import pathlib
import sys
from collections.abc import Iterable
from typing import ClassVar

import msgspec

from cumulus_library import BaseTableBuilder, base_utils, databases, errors, study_manifest
from cumulus_library.template_sql import base_templates, sql_utils


class BaseFlattenBuilder(BaseTableBuilder, abc.ABC):
    """Base for builders that turn NLP result tables into wide/highlight tables"""

    # What the config_type of a TOML for this builder is, and what to call its tables
    config_type: ClassVar[str]
    table_suffix: ClassVar[str]
    # The msgspec struct describing the whole TOML file
    workflow_type: ClassVar[type[msgspec.Struct]]

    def __init__(self, *args, toml_config_path: pathlib.Path, **kwargs):
        super().__init__(*args, **kwargs)
        toml_config_path = pathlib.Path(toml_config_path)
        try:
            with open(toml_config_path, "rb") as file:
                self._workflow_config = msgspec.toml.decode(file.read(), type=self.workflow_type)
        except Exception as e:
            sys.exit(f"The {self.config_type} workflow at {toml_config_path!s} is invalid: \n{e}")
        if self._workflow_config.config_type != self.config_type:
            sys.exit(
                f"The workflow at {toml_config_path!s} has config_type "
                f"'{self._workflow_config.config_type}', not '{self.config_type}'."
            )
        if not self._workflow_config.tables:
            sys.exit(f"The {self.config_type} workflow at {toml_config_path!s} has no tables.")

        # Normalize everything up front, so that a bad config fails when it is loaded rather
        # than partway through a build.
        self._normalized = {
            name: self._normalize_table_config(name, table)
            for name, table in self._workflow_config.tables.items()
        }

    ###########################################################################
    # What subclasses provide
    ###########################################################################
    @abc.abstractmethod
    def _normalize_table_config(self, name: str, table: msgspec.Struct) -> dict:
        """
        Validates a table's config and resolves its defaults, when the config is loaded

        :param name: the table's key in the TOML, used in error messages
        :param table: the table's config, as decoded from the TOML
        :returns: the config-specific keyword arguments for the table's template
        """

    @abc.abstractmethod
    def _render_populated_query(
        self,
        *,
        dest_table: str,
        table_names: list[str],
        task_versions: list[int],
        normalized: dict,
    ) -> str:
        """
        Renders the query that creates the table from its source tables

        Only called when there is at least one source table. See _get_empty_table_schema for
        what happens otherwise.
        """

    @abc.abstractmethod
    def _get_empty_table_schema(self, normalized: dict) -> tuple[list[str], list[str]]:
        """
        Returns (column names, column types) for the table when it has no source tables

        These should match what _render_populated_query would create, so that downstream SQL
        works the same whether or not NLP has run.
        """

    def _localize_sql_types(self, name: str, normalized: dict) -> dict:
        """
        Transforms a config's declared SQL types for the current database, if it has any.
        noop by default.

        Note: this is separate from _normalize_table_config because the database isn't known
        when a config loads. It runs before the populated and empty paths split,
        so both see the same types.
        """
        return normalized

    ###########################################################################
    # Shared behavior
    ###########################################################################
    @staticmethod
    def dest_table_name(prefix: str, name: str, suffix: str) -> str:
        """Returns the destination table for a table entry, like 'my_study__llm_age_wide'"""
        return f"{prefix}__llm_{name.lower()}_{suffix}"

    def _get_source_task_name(self, name: str) -> str:
        """Returns the NLP task that feeds a table: its `source_task`, or else its own name"""
        return (self._workflow_config.tables[name].source_task or name).lower()

    def _find_source_tables(
        self, config: base_utils.StudyConfig, prefix: str, name: str
    ) -> list[str]:
        """
        Returns the NLP result tables that feed a table, one per model, sorted by name

        These are the tables for the config's `source_models`, or else every model's table for
        the task. Tables without a `result` column are skipped.
        """
        task = self._get_source_task_name(name)
        table = self._workflow_config.tables[name]
        stem = f"{prefix}__nlp_{task}_"

        if table.source_models:
            candidates = [f"{stem}{model}" for model in table.source_models]
        else:
            candidates = self._find_tables_with_prefix(config, stem)
            # If this study has another task whose name extends ours (say 'lab' and
            # 'lab_panel_cbc'), its tables also start with our stem. Those are not ours.
            longer = {
                f"{prefix}__nlp_{self._get_source_task_name(other)}_"
                for other in self._workflow_config.tables
                if self._get_source_task_name(other) != task
                and self._get_source_task_name(other).startswith(task)
            }
            candidates = [c for c in candidates if not any(c.startswith(x) for x in longer)]

        valid = []
        with base_utils.get_progress_bar() as progress:
            progress_task = progress.add_task(
                f"Discovering NLP tables for {name}...", total=len(candidates)
            )
            for candidate in candidates:
                if self._has_result_column(config.db, candidate):
                    valid.append(candidate)
                progress.advance(progress_task)
        return sorted(valid)

    @staticmethod
    def _find_tables_with_prefix(config: base_utils.StudyConfig, stem: str) -> list[str]:
        """Returns every table in the study's schema whose name starts with (and extends) stem"""
        query = base_templates.get_select_from_single_query(
            schema="information_schema",
            table_name="tables",
            columns=["table_name"],
            where_clauses=[
                [f"table_schema = '{config.schema}'", f"REGEXP_LIKE(table_name, '^{stem}.+$')"]
            ],
        )
        return [row[0] for row in config.db.cursor().execute(query).fetchall()]

    @staticmethod
    def _has_result_column(database: databases.DatabaseBackend, table_name: str) -> bool:
        """Whether a table exists and has a `result` column to flatten"""
        return sql_utils.is_field_present(
            database=database,
            source_table=table_name,
            source_col="result",
            expected={},
        )

    def _make_table_query(
        self,
        config: base_utils.StudyConfig,
        prefix: str,
        name: str,
        task_versions: Iterable[int],
    ) -> str:
        """Returns the query that creates one table, populated if it has source tables or empty"""
        dest_table = self.dest_table_name(prefix, name, self.table_suffix)
        normalized = self._localize_sql_types(name, self._normalized[name])
        if table_names := self._find_source_tables(config, prefix, name):
            return self._render_populated_query(
                dest_table=dest_table,
                table_names=table_names,
                task_versions=list(task_versions),
                normalized=normalized,
            )
        # Nothing to flatten yet, but create the table anyway so that downstream SQL that
        # reads it still works, and with the same columns it would have had.
        cols, types = self._get_empty_table_schema(normalized)
        return base_templates.get_ctas_empty_query(
            schema_name=config.schema,
            table_name=dest_table,
            table_cols=cols,
            table_cols_types=types,
        )

    def prepare_queries(
        self,
        *args,
        config: base_utils.StudyConfig,
        manifest: study_manifest.StudyManifest,
        **kwargs,
    ):
        """Queues one query for each `[tables.<name>]` entry in the config"""
        prefix = manifest.get_study_prefix()
        if not prefix:
            raise errors.NlpTableConfigError(
                f"{self.config_type} workflows need a study_prefix in the study's manifest"
            )
        for name, table in self._workflow_config.tables.items():
            self.queries.append(self._make_table_query(config, prefix, name, table.task_versions))
