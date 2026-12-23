"""Builds wide tables from NLP results: one row per note (or mention), one column per field"""

from cumulus_library.builders import base_flatten_builder
from cumulus_library.builders.nlp import base_flatten_utils
from cumulus_library.template_sql import base_templates


class NlpWideBuilder(base_flatten_builder.BaseFlattenBuilder):
    """Flattens NLP result tables into wide tables, as declared by a ``nlp_wide`` TOML config.

    Each ``[tables.<name>]`` entry creates ``<study>__llm_<name>_wide`` from the
    ``<study>__nlp_<task>_<model>`` tables for that task, one SELECT per model, UNION ALLed.
    See docs/workflows/nlp-tables.md for the config syntax.
    """

    display_text = "Flattening NLP results into wide tables..."
    config_type = "nlp_wide"
    table_suffix = "wide"
    workflow_type = base_flatten_utils.WideWorkflow

    def _normalize_table_config(self, name: str, table: base_flatten_utils.WideTable) -> dict:
        unnests, columns = base_flatten_utils.normalize_wide_table(
            table.unnest_paths, table.columns, owner=name
        )
        # `output_columns`, not `columns`: the sqlfluff lint config already uses `columns` as a
        # sample variable (a list of strings) for other templates, so reusing it here would collide.
        return {"unnest_paths": unnests, "output_columns": columns}

    def _localize_sql_types(self, name: str, normalized: dict) -> dict:
        columns = base_flatten_utils.localize_sql_types(normalized["output_columns"], owner=name)
        return {**normalized, "output_columns": columns}

    def _render_populated_query(self, *, dest_table, table_names, task_versions, normalized) -> str:
        return base_templates.get_template(
            "nlp_wide",
            dest_table=dest_table,
            table_names=table_names,
            task_versions=task_versions,
            **normalized,
        )

    def _get_empty_table_schema(self, normalized: dict) -> tuple[list[str], list[str]]:
        """
        The empty table has exactly the columns the populated one would
        """
        columns = normalized["output_columns"]
        metadata = base_flatten_utils.METADATA_COLUMN_TYPES
        return (
            # The metadata column names, then the aliases of the data columns
            list(metadata) + [c["alias"] for c in columns],
            # The types the NLP driver writes the metadata with, then the declared column types
            list(metadata.values()) + [c["sql_type"] for c in columns],
        )
