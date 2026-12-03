"""Tests for example_nlp"""

from unittest import mock

import duckdb
import pytest

from cumulus_library import cli
from cumulus_library.builders import nlp
from cumulus_library.studies.example_nlp import generate_schemas
from tests import nlp_utils
from tests.conftest import duckdb_args


def test_schemas_are_current():
    """The checked-in JSON schemas match the models in generate_schemas.py"""
    assert nlp.stale_artifacts(schema_map=generate_schemas.SCHEMA_MAP) == []


@pytest.mark.xdist_group(name="nlp_builder")
@mock.patch("openai.OpenAI")
def test_full_build(mock_client, tmp_path, mock_cache_dir):
    with open(f"{tmp_path}/dxr.ndjson", "w", encoding="utf8") as f:
        nlp_utils.add_dxr("1", "Three year old white female", f)

    model = nlp_utils.MockModel(mock_client, make_codebook=False)
    model.mock_openai_response(
        [
            {"has_mention": True, "spans": ["three"], "age": 3},
            {"has_mention": True, "spans": ["white"], "race": "white"},
        ]
    )

    # Build core first
    build_args = duckdb_args(
        [
            "build",
            "-t",
            "core",
            str(tmp_path),
        ],
        tmp_path,
        ndjson_dir=str(tmp_path),
    )
    cli.main(cli_args=build_args)

    # Then build example_nlp
    build_args = duckdb_args(
        [
            "build",
            "-t",
            "example_nlp",
            str(tmp_path),
            "--note-dir",
            str(tmp_path),
            *model.cli_args(),
        ],
        tmp_path,
    )
    cli.main(cli_args=build_args)

    db = duckdb.connect(f"{tmp_path}/duck.db")
    # NLP result tables are named after the nlp prefix, the task, and the model used
    age_rows = (
        db.cursor().execute("select result from example_nlp__nlp_age_gpt_oss_120b").fetchall()
    )
    race_rows = (
        db.cursor().execute("select result from example_nlp__nlp_race_gpt_oss_120b").fetchall()
    )
    label_rows = db.cursor().execute("select label from example_nlp__range_labels").fetchall()

    assert age_rows[0][0] == {"age": 3, "has_mention": True, "spans": [[0, 5]]}
    assert race_rows[0][0] == {"race": "white", "has_mention": True, "spans": [[15, 20]]}
    assert label_rows[0][0] == "child (2-12)"
