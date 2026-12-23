"""Tests for the wide and highlight builders that flatten NLP result tables"""

import pathlib
import textwrap
from types import SimpleNamespace

import duckdb
import pyarrow
import pytest
import sqlglot

from cumulus_library import cli, errors
from cumulus_library.builders import nlp_highlight_builder, nlp_wide_builder
from cumulus_library.builders.nlp import base_flatten_utils, driver
from tests.conftest import duckdb_args
from tests.test_data.nlp_artifacts_ibd.models import treatment

PREFIX = "flat"
MANIFEST = SimpleNamespace(get_study_prefix=lambda: PREFIX)

WIDE_TOML = """
config_type = "nlp_wide"

[tables.thing]
task_versions = [2]
unnest_paths = ["mentions"]
columns = ["thing", { path = "kind", transform = "UPPER", alias = "kind_upper" }]
"""

HIGHLIGHT_TOML = """
config_type = "nlp_highlight"

[tables.thing]
task_versions = [2]

[[tables.thing.mentions]]
ls_variable_name = "Thing"
ls_subvalue_name = "Thing"
path = "thing"
span_path = "spans"
within = ["mentions"]
"""


def write(tmp_path: pathlib.Path, text: str, name: str = "config.toml") -> pathlib.Path:
    path = tmp_path / name
    path.write_text(textwrap.dedent(text))
    return path


DEFAULT_RESULT = (
    "{'mentions': ["
    "{'thing': 'a', 'kind': 'x', 'spans': [[0, 3], [5, 9]], 'other_spans': [[20, 25]]},"
    "{'thing': 'b', 'kind': 'y', 'spans': [[10, 12]], 'other_spans': [[20, 25]]}"
    "]}"
)


def make_nlp_table(
    db,
    task: str,
    model: str = "gpt_oss_120b",
    *,
    with_result: bool = True,
    result: str = DEFAULT_RESULT,
):
    """Creates a minimal NLP result table, shaped like the ones NlpBuilder writes"""
    result = result if with_result else "'no result column here'"
    col = "result" if with_result else "other"
    db.cursor().execute(
        f"CREATE TABLE {PREFIX}__nlp_{task}_{model} AS SELECT "
        "'DocumentReference/1' AS note_ref, 'Encounter/1' AS encounter_ref, "
        "'Patient/1' AS subject_ref, '2026-01-01' AS generated_on, 2 AS task_version, "
        f"'fp' AS system_fingerprint, {result} AS {col}"
    )


def run(builder, config):
    """Builds and executes a builder's tables, returning its queries"""
    builder.prepare_queries(config=config, manifest=MANIFEST)
    for query in builder.queries:
        config.db.cursor().execute(query)
    return builder.queries


def rows(config, sql):
    return config.db.cursor().execute(sql).fetchall()


###############################################################################
# Loading the config
###############################################################################
def test_wide_config_loads(tmp_path):
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, WIDE_TOML))

    normalized = builder._normalized["thing"]
    assert [c["alias"] for c in normalized["output_columns"]] == ["thing", "kind_upper"]
    assert normalized["output_columns"][1]["transform"] == "UPPER"
    assert normalized["unnest_paths"][0]["alias"] == "mentions"


@pytest.mark.parametrize(
    ("builder_cls", "toml", "message"),
    [
        (nlp_wide_builder.NlpWideBuilder, 'config_type = "nlp_wide"\n', "tables"),
        (
            nlp_wide_builder.NlpWideBuilder,
            'config_type = "nlp_wide"\n[tables.a]\ncolumns = ["x"]\nbogus = 1',
            "bogus",
        ),
        (
            nlp_wide_builder.NlpWideBuilder,
            WIDE_TOML.replace("nlp_wide", "nlp_highlight"),
            "not 'nlp_wide'",
        ),
        (
            nlp_highlight_builder.NlpHighlightBuilder,
            HIGHLIGHT_TOML.replace('path = "thing"', 'path = "thing"\nrequire = "typo"'),
            "typo",
        ),
        (nlp_wide_builder.NlpWideBuilder, 'config_type = "nlp_wide"\n[tables]', "no tables"),
    ],
)
def test_invalid_config_exits_with_a_message(tmp_path, builder_cls, toml, message):
    with pytest.raises(SystemExit, match=message):
        builder_cls(toml_config_path=write(tmp_path, toml))


def test_config_semantic_errors_fail_at_load_not_at_build(tmp_path):
    toml = 'config_type = "nlp_wide"\n[tables.a]\ncolumns = ["x.note_ref"]'
    with pytest.raises(errors.NlpTableConfigError, match="note_ref"):
        nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, toml))


def test_prefix_is_required(tmp_path, mock_db_config):
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, WIDE_TOML))
    with pytest.raises(errors.NlpTableConfigError, match="study_prefix"):
        builder.prepare_queries(
            config=mock_db_config, manifest=SimpleNamespace(get_study_prefix=lambda: None)
        )


###############################################################################
# Running against a real (DuckDB) database
###############################################################################
def test_wide_table_builds_and_has_expected_rows(tmp_path, mock_db_config):
    make_nlp_table(mock_db_config.db, "thing")
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, WIDE_TOML))

    [query] = run(builder, mock_db_config)

    assert sqlglot.parse_one(query) is not None
    assert rows(
        mock_db_config,
        f"SELECT note_ref, origin, task_version, thing, kind_upper FROM {PREFIX}__llm_thing_wide"
        " ORDER BY thing",
    ) == [
        ("DocumentReference/1", f"{PREFIX}__nlp_thing_gpt_oss_120b", 2, "a", "X"),
        ("DocumentReference/1", f"{PREFIX}__nlp_thing_gpt_oss_120b", 2, "b", "Y"),
    ]


def test_wide_table_filters_task_versions(tmp_path, mock_db_config):
    make_nlp_table(mock_db_config.db, "thing")
    toml = WIDE_TOML.replace("[2]", "[3]")
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, toml))

    run(builder, mock_db_config)

    assert rows(mock_db_config, f"SELECT * FROM {PREFIX}__llm_thing_wide") == []


# Two identical courses of one drug, and a third whose event list is empty
ORDINALITY_RESULT = (
    "{'meds': ["
    "{'drug': 'x', 'events': [{'event': 'rash'}]},"
    "{'drug': 'x', 'events': [{'event': 'rash'}]},"
    "{'drug': 'y', 'events': []}"
    "]}"
)


def ordinality_toml(med_ordinality: str = "", event_ordinality: str = "") -> str:
    """A meds -> events wide table, with optional ordinality on either unnest"""
    med = f', ordinality = "{med_ordinality}"' if med_ordinality else ""
    event = f', ordinality = "{event_ordinality}"' if event_ordinality else ""
    ordinal_columns = "".join(
        f', {{ expr = "{name}", alias = "{name}", sql_type = "bigint" }}'
        for name in (med_ordinality, event_ordinality)
        if name
    )
    return f"""
        config_type = "nlp_wide"
        [tables.thing]
        unnest_paths = [
            {{ path = "meds", alias = "med"{med} }},
            {{ path = "events", alias = "event", root = "med", join = "left"{event} }},
        ]
        columns = [{{ path = "drug", root = "med" }}, "event"{ordinal_columns}]
    """


@pytest.mark.parametrize("with_ordinality", [False, True])
def test_wide_ordinality_keeps_identical_elements_apart(tmp_path, mock_db_config, with_ordinality):
    """
    SELECT DISTINCT merges two identical list elements into one row, unless each one's
    position in the list is selected alongside it
    """
    make_nlp_table(mock_db_config.db, "thing", result=ORDINALITY_RESULT)
    toml = ordinality_toml("med_ordinal" if with_ordinality else "")
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, toml))

    [query] = run(builder, mock_db_config)

    table = f"{PREFIX}__llm_thing_wide"
    if with_ordinality:
        assert "UNNEST(nlp.result.meds) WITH ORDINALITY AS t_med (med, med_ordinal)" in " ".join(
            query.split()
        )
        assert rows(
            mock_db_config, f"SELECT med_ordinal, drug, event FROM {table} ORDER BY med_ordinal"
        ) == [(1, "x", "rash"), (2, "x", "rash"), (3, "y", None)]
    else:
        assert "ORDINALITY" not in query
        assert rows(mock_db_config, f"SELECT drug, event FROM {table} ORDER BY drug") == [
            ("x", "rash"),
            ("y", None),
        ]


def test_wide_ordinality_on_a_left_join_keeps_empty_lists(tmp_path, mock_db_config):
    """An empty list still yields its one row through a LEFT join, with a NULL position"""
    make_nlp_table(mock_db_config.db, "thing", result=ORDINALITY_RESULT)
    toml = ordinality_toml("med_ordinal", "event_ordinal")
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, toml))

    [query] = run(builder, mock_db_config)

    assert (
        "LEFT JOIN UNNEST(med.events) WITH ORDINALITY AS t_event (event, event_ordinal) ON TRUE"
        in " ".join(query.split())
    )
    assert rows(
        mock_db_config,
        f"SELECT med_ordinal, event_ordinal, drug, event FROM {PREFIX}__llm_thing_wide"
        " ORDER BY med_ordinal",
    ) == [(1, 1, "x", "rash"), (2, 1, "x", "rash"), (3, None, "y", None)]


def test_highlight_table_builds_one_row_per_span(tmp_path, mock_db_config):
    make_nlp_table(mock_db_config.db, "thing")
    builder = nlp_highlight_builder.NlpHighlightBuilder(
        toml_config_path=write(tmp_path, HIGHLIGHT_TOML)
    )

    run(builder, mock_db_config)

    assert rows(
        mock_db_config,
        "SELECT label, span, sublabel_name, sublabel_value"
        f" FROM {PREFIX}__llm_thing_highlights ORDER BY span",
    ) == [
        ("Thing", "0:3", "Thing", "a"),
        ("Thing", "10:12", "Thing", "b"),
        ("Thing", "5:9", "Thing", "a"),
    ]


def test_highlight_merges_a_list_of_span_paths_into_one_span(tmp_path, mock_db_config):
    """A list span_path gives one row per mention, from the earliest start to the latest end.

    This branch of the template builds its SQL out of several Jinja pieces, so running it (not
    just parsing it) is what catches whitespace trimming gluing two tokens together.
    """
    make_nlp_table(mock_db_config.db, "thing")
    toml = HIGHLIGHT_TOML.replace(
        'span_path = "spans"',
        'span_path = ["spans", "other_spans"]\nrequire = "not_null"',
    )
    builder = nlp_highlight_builder.NlpHighlightBuilder(toml_config_path=write(tmp_path, toml))

    run(builder, mock_db_config)

    assert rows(
        mock_db_config,
        f"SELECT sublabel_value, span FROM {PREFIX}__llm_thing_highlights ORDER BY 1",
    ) == [("a", "0:25"), ("b", "10:25")]


def test_one_table_per_entry_and_source_task_override(tmp_path, mock_db_config):
    """One task can feed several tables, when each names the task it reads from"""
    make_nlp_table(mock_db_config.db, "genetics")
    toml = """
        config_type = "nlp_wide"
        [tables.genetics_a]
        source_task = "genetics"
        unnest_paths = ["mentions"]
        columns = ["thing"]
        [tables.genetics_b]
        source_task = "genetics"
        unnest_paths = ["mentions"]
        columns = ["kind"]
    """
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, toml))

    run(builder, mock_db_config)

    assert rows(mock_db_config, f"SELECT thing FROM {PREFIX}__llm_genetics_a_wide ORDER BY 1") == [
        ("a",),
        ("b",),
    ]
    assert rows(mock_db_config, f"SELECT kind FROM {PREFIX}__llm_genetics_b_wide ORDER BY 1") == [
        ("x",),
        ("y",),
    ]


###############################################################################
# Finding source tables
###############################################################################
def test_all_models_are_unioned_and_ordered(tmp_path, mock_db_config):
    for model in ("gpt_oss_120b", "claude_sonnet45"):
        make_nlp_table(mock_db_config.db, "thing", model)
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, WIDE_TOML))

    [query] = run(builder, mock_db_config)

    assert query.index("claude_sonnet45") < query.index("gpt_oss_120b")
    assert query.count("UNION ALL") == 1
    assert {r[0] for r in rows(mock_db_config, f"SELECT origin FROM {PREFIX}__llm_thing_wide")} == {
        f"{PREFIX}__nlp_thing_claude_sonnet45",
        f"{PREFIX}__nlp_thing_gpt_oss_120b",
    }


def test_source_models_restricts_the_tables_used(tmp_path, mock_db_config):
    for model in ("gpt_oss_120b", "claude_sonnet45"):
        make_nlp_table(mock_db_config.db, "thing", model)
    toml = WIDE_TOML.replace("task_versions", 'source_models = ["gpt_oss_120b"]\ntask_versions')
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, toml))

    [query] = run(builder, mock_db_config)

    assert "claude_sonnet45" not in query


def test_source_models_that_do_not_exist_are_skipped(tmp_path, mock_db_config):
    make_nlp_table(mock_db_config.db, "thing")
    toml = WIDE_TOML.replace(
        "task_versions", 'source_models = ["gpt_oss_120b", "nope"]\ntask_versions'
    )
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, toml))

    [query] = run(builder, mock_db_config)

    assert "nope" not in query


def test_tables_without_a_result_column_are_ignored(tmp_path, mock_db_config):
    make_nlp_table(mock_db_config.db, "thing", "good")
    make_nlp_table(mock_db_config.db, "thing", "bad", with_result=False)
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, WIDE_TOML))

    [query] = run(builder, mock_db_config)

    assert "nlp_thing_good" in query
    assert "nlp_thing_bad" not in query


def test_a_task_does_not_claim_the_tables_of_a_longer_task_name(tmp_path, mock_db_config):
    """'lab' and 'lab_panel' share a stem, but 'lab_panel_*' tables are not 'lab' tables"""
    make_nlp_table(mock_db_config.db, "lab")
    make_nlp_table(mock_db_config.db, "lab_panel")
    toml = """
        config_type = "nlp_wide"
        [tables.lab]
        unnest_paths = ["mentions"]
        columns = ["thing"]
        [tables.lab_panel]
        unnest_paths = ["mentions"]
        columns = ["thing"]
    """
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, toml))

    lab_query, panel_query = run(builder, mock_db_config)

    assert f"{PREFIX}__nlp_lab_gpt_oss_120b" in lab_query
    assert "lab_panel" not in lab_query.split("CREATE TABLE")[1].split("FROM")[1]
    assert f"{PREFIX}__nlp_lab_panel_gpt_oss_120b" in panel_query
    assert f"{PREFIX}__nlp_lab_gpt_oss_120b" not in panel_query


###############################################################################
# Declared column types
###############################################################################
TYPED_WIDE_TOML = """
    config_type = "nlp_wide"
    [tables.thing]
    unnest_paths = ["mentions"]
    columns = [
        "thing",
        { path = "count", sql_type = "integer" },
        { path = "padded", transform = "TRIM", sql_type = "integer" },
        { expr = "mentions.flag = 'yes'", alias = "flag", sql_type = "boolean" },
        { path = "thing", alias = "shouted", sql_type = "VARCHAR" },
    ]
"""


@pytest.mark.parametrize("populated", [False, True], ids=["empty", "populated"])
def test_wide_columns_have_their_declared_types(tmp_path, mock_db_config, populated):
    """
    Whether or not source tables exist, the table has the same schema: the NLP driver's types
    for the metadata, and sql_type for the data columns. The source stores `count` as a
    string, so the populated path can only get INTEGER from the CAST.
    """
    if populated:
        make_nlp_table(
            mock_db_config.db,
            "thing",
            result="{'mentions': [{'thing': 'a', 'count': '3', 'padded': ' 4 ', 'flag': 'yes'}]}",
        )
    builder = nlp_wide_builder.NlpWideBuilder(toml_config_path=write(tmp_path, TYPED_WIDE_TOML))

    [query] = run(builder, mock_db_config)

    cols = rows(mock_db_config, f"DESCRIBE {PREFIX}__llm_thing_wide")
    data_cols = cols[len(base_flatten_utils.METADATA_COLUMNS) :]
    assert [(c[0], c[1]) for c in cols] == [
        ("note_ref", "VARCHAR"),
        ("encounter_ref", "VARCHAR"),
        ("subject_ref", "VARCHAR"),
        ("origin", "VARCHAR"),
        ("generated_on", "VARCHAR"),
        ("task_version", "INTEGER"),
        ("system_fingerprint", "VARCHAR"),
        ("thing", "VARCHAR"),
        ("count", "INTEGER"),
        ("padded", "INTEGER"),
        ("flag", "BOOLEAN"),
        ("shouted", "VARCHAR"),
    ]
    data = rows(
        mock_db_config,
        f"SELECT {', '.join(c[0] for c in data_cols)} FROM {PREFIX}__llm_thing_wide",
    )
    if populated:
        # Only the declared non-varchar columns are wrapped, and the transform sits inside
        # (and `integer` is spelled DuckDB's way)
        assert "CAST(TRIM(mentions.padded) AS INT) AS padded" in query
        # 'VARCHAR' is canonicalized, so it doesn't get a needless CAST
        assert "mentions.thing AS shouted" in query
        assert data == [("a", 3, 4, True, "a")]
    else:
        assert data == []


TREATMENT_TOML = (
    pathlib.Path(__file__).parents[2] / "test_data/nlp_flatten_ibd/treatment_wide.toml"
).read_text()


def mismatched_types(tmp_path, config, toml: str) -> dict[str, tuple[str, str]]:
    """
    Builds a treatment table empty, then populated, and returns the columns whose type differs,
    as {name: (empty type, populated type)}.

    The source table gets its types from the NLP driver's own schema conversion, so a column's
    populated type is what a real NLP run would produce. It holds a row, so CASTs really run.
    """

    def build() -> dict[str, str]:
        path = write(tmp_path, toml)
        run(nlp_wide_builder.NlpWideBuilder(toml_config_path=path), config)
        return {c[0]: c[1] for c in rows(config, f"DESCRIBE {PREFIX}__llm_treatment_wide")}

    empty = build()
    config.db.cursor().execute(f"DROP TABLE {PREFIX}__llm_treatment_wide")

    task = SimpleNamespace(response_schema=treatment.IbdTreatmentAnnotations)
    schema = driver.get_schema_for_task(task)
    course = {
        "rx_class": {"rx_class": "ANTI_TNF", "spans": [[0, 10]]},
        "rx_course_event": {"rx_course_ended_bool": True},
    }
    row = {"task_version": 8, "result": {"rx_annotations": [course]}}
    config.db.cursor().register("nlp_rows", pyarrow.Table.from_pylist([row], schema=schema))
    config.db.cursor().execute(
        f"CREATE TABLE {PREFIX}__nlp_treatment_gpt_oss_120b AS SELECT * FROM nlp_rows"
    )
    populated = build()
    assert rows(config, f"SELECT count(*) FROM {PREFIX}__llm_treatment_wide") == [(1,)]

    assert list(empty) == list(populated)
    return {c: (empty[c], populated[c]) for c in empty if empty[c] != populated[c]}


def test_wide_types_match_the_response_schema(tmp_path, mock_db_config):
    """
    A config that declares its types, nested arrays included, gives one schema before and
    after NLP has run
    """
    assert mismatched_types(tmp_path, mock_db_config, TREATMENT_TOML) == {}


def test_wide_undeclared_type_is_a_mismatch(tmp_path, mock_db_config):
    """
    A non-string field without a sql_type is varchar only while the table is empty. This also
    guards the test above against passing vacuously.
    """
    declared = 'root = "med", sql_type = "boolean"'
    assert declared in TREATMENT_TOML
    toml = TREATMENT_TOML.replace(declared, 'root = "med"')

    assert mismatched_types(tmp_path, mock_db_config, toml) == {
        "rx_course_ended_bool": ("VARCHAR", "BOOLEAN")
    }


@pytest.mark.parametrize("populated", [False, True], ids=["empty", "populated"])
def test_highlight_table_has_the_standard_columns_and_types(tmp_path, mock_db_config, populated):
    """Whether or not source tables exist, every highlight table has the same schema"""
    if populated:
        make_nlp_table(mock_db_config.db, "thing")
    builder = nlp_highlight_builder.NlpHighlightBuilder(
        toml_config_path=write(tmp_path, HIGHLIGHT_TOML)
    )

    run(builder, mock_db_config)

    cols = rows(mock_db_config, f"DESCRIBE {PREFIX}__llm_thing_highlights")
    assert [(c[0], c[1]) for c in cols] == [
        ("note_ref", "VARCHAR"),
        ("subject_ref", "VARCHAR"),
        ("generated_on", "VARCHAR"),
        ("task_version", "INTEGER"),
        ("system_fingerprint", "VARCHAR"),
        ("origin", "VARCHAR"),
        ("label", "VARCHAR"),
        ("span", "VARCHAR"),
        ("sublabel_name", "VARCHAR"),
        ("sublabel_value", "VARCHAR"),
    ]
    assert bool(rows(mock_db_config, f"SELECT * FROM {PREFIX}__llm_thing_highlights")) == populated


###############################################################################
# Through the CLI (manifest parsing, dispatch, execution)
###############################################################################
def test_full_build_through_the_cli(tmp_path):
    study = tmp_path / "studies" / PREFIX
    study.mkdir(parents=True)
    (study / "manifest.toml").write_text(
        textwrap.dedent(
            f"""
            study_prefix = "{PREFIX}"

            [[stages.flatten]]
            files = ["wide.toml", "highlights.toml"]
            """
        )
    )
    (study / "wide.toml").write_text(textwrap.dedent(WIDE_TOML))
    (study / "highlights.toml").write_text(textwrap.dedent(HIGHLIGHT_TOML))

    # NLP result tables are made by an earlier NLP run, so stand one in
    db = duckdb.connect(f"{tmp_path}/duck.db")
    db.execute(
        f"CREATE TABLE {PREFIX}__nlp_thing_gpt_oss_120b AS SELECT "
        "'DocumentReference/1' AS note_ref, 'Encounter/1' AS encounter_ref, "
        "'Patient/1' AS subject_ref, '2026-01-01' AS generated_on, 2 AS task_version, "
        "'fp' AS system_fingerprint, "
        "{'mentions': [{'thing': 'a', 'kind': 'x', 'spans': [[0, 3]]}]} AS result"
    )
    db.close()

    cli.main(
        cli_args=duckdb_args(
            ["build", "-t", PREFIX, "-s", str(tmp_path / "studies")],
            tmp_path,
        )
    )

    db = duckdb.connect(f"{tmp_path}/duck.db")
    assert db.execute(f"SELECT thing FROM {PREFIX}__llm_thing_wide").fetchall() == [("a",)]
    assert db.execute(f"SELECT span FROM {PREFIX}__llm_thing_highlights").fetchall() == [("0:3",)]
