import contextlib
import datetime
import io
import pathlib
import shutil
import zipfile
from contextlib import nullcontext as does_not_raise
from unittest import mock

import pytest
import time_machine

from cumulus_library import base_utils, enums, errors, study_manifest
from cumulus_library.actions import builder, cleaner
from cumulus_library.template_sql import base_templates, sql_utils
from tests import testbed_utils


@pytest.mark.parametrize(
    "study_path",
    [
        ("./tests/test_data/study_valid/"),
    ],
)
def test_run_protected_table_builder(mock_db_config, study_path):
    manifest = study_manifest.StudyManifest(study_path)
    builder.run_protected_table_builder(config=mock_db_config, manifest=manifest)
    tables = (
        mock_db_config.db.cursor()
        .execute("SELECT distinct(table_name) FROM information_schema.tables ")
        .fetchall()
    )
    assert (f"{manifest.get_study_prefix()}__{enums.ProtectedTables.TRANSACTIONS.value}",) in tables
    assert (f"{manifest.get_study_prefix()}__{enums.ProtectedTables.BUILD_SOURCE.value}",) in tables
    assert (f"{manifest.get_study_prefix()}__{enums.ProtectedTables.TRANSACTIONS.value}",) in tables


@pytest.mark.parametrize(
    "study_path,expects,raises",
    [
        (
            "./tests/test_data/study_python_valid/",
            ("study_python_valid__table",),
            does_not_raise(),
        ),
        (
            "./tests/test_data/study_python_valid_parallel/",
            ("study_python_valid_parallel__table",),
            does_not_raise(),
        ),
        (
            "./tests/test_data/study_python_no_subclass/",
            (),
            pytest.raises(errors.StudyManifestParsingError),
        ),
        (
            "./tests/test_data/study_python_local_template/",
            ("study_python_local_template__table_duckdb_foo",),
            does_not_raise(),
        ),
    ],
)
def test_table_builder(mock_db_config, study_path, expects, raises):
    with raises:
        manifest = study_manifest.StudyManifest(pathlib.Path(study_path))
        builder.run_protected_table_builder(mock_db_config, manifest)
        builder.build_study(config=mock_db_config, manifest=manifest, data_path=None, prepare=False)
        tables = (
            mock_db_config.db.cursor()
            .execute("SELECT distinct(table_name) FROM information_schema.tables ")
            .fetchall()
        )
        assert expects in tables


@pytest.mark.parametrize(
    "study_path,expects,raises",
    [
        (
            "./tests/test_data/study_valid/",
            ("study_valid__table",),
            does_not_raise(),
        ),
        (
            "./tests/test_data/study_valid_parallel/",
            ("study_valid_parallel__table",),
            does_not_raise(),
        ),
        (
            "./tests/test_data/study_invalid_bad_query/",
            ("study_valid__table",),
            pytest.raises(SystemExit),
        ),
        (
            "./tests/test_data/study_wrong_prefix/",
            [],
            pytest.raises(SystemExit),
        ),
        (
            "./tests/test_data/study_invalid_no_dunder/",
            (),
            pytest.raises(SystemExit),
        ),
        (
            "./tests/test_data/study_invalid_two_dunder/",
            (),
            pytest.raises(SystemExit),
        ),
        (
            "./tests/test_data/study_invalid_reserved_word/",
            (),
            pytest.raises(SystemExit),
        ),
    ],
)
def test_build_study(mock_db_config, study_path, expects, raises):
    with raises:
        manifest = study_manifest.StudyManifest(study_path)
        table = sql_utils.TransactionsTable()
        query = base_templates.get_ctas_empty_query(
            schema_name="main",
            table_name=f"{manifest.get_study_prefix()}__lib_transactions",
            table_cols=table.columns,
            table_cols_types=table.column_types,
        )
        mock_db_config.db.cursor().execute(query)
        builder.run_protected_table_builder(mock_db_config, manifest)
        builder.build_study(config=mock_db_config, manifest=manifest, data_path=None, prepare=False)
        tables = (
            mock_db_config.db.cursor()
            .execute("SELECT distinct(table_name) FROM information_schema.tables ")
            .fetchall()
        )
        assert expects in tables


@mock.patch("cumulus_library.builders.valueset_builder.ValuesetBuilder")
def test_invoke_valueset_builder(mock_builder, mock_db_config, tmp_path):
    manifest = study_manifest.StudyManifest(
        pathlib.Path(__file__).parents[1] / "test_data/valueset", data_path=tmp_path
    )
    builder.run_protected_table_builder(
        config=mock_db_config,
        manifest=manifest,
    )
    config = base_utils.StudyConfig(db=mock_db_config.db, schema=mock_db_config.schema)
    builder.build_study(config=config, manifest=manifest, prepare=False, data_path=None)
    assert mock_builder.execute_queries.is_called()


def test_builder_init_error(mock_db_config):
    manifest = study_manifest.StudyManifest(
        pathlib.Path(__file__).parents[1] / "test_data/study_valid"
    )
    builder.run_protected_table_builder(config=mock_db_config, manifest=manifest)
    console_output = io.StringIO()
    with pytest.raises(SystemExit):
        with contextlib.redirect_stdout(console_output):
            builder._query_error(
                mock_db_config, manifest, "mock query", "mock_file.txt", "Catalog Error"
            )
    assert "https://docs.smarthealthit.org/" in console_output.getvalue()


def test_invalid_stage(mock_db_config, tmp_path):
    manifest = study_manifest.StudyManifest(
        pathlib.Path(__file__).parents[1] / "test_data/study_valid", data_path=tmp_path
    )
    mock_db_config.stage = "definetely_not_a_stage"
    with pytest.raises(errors.StudyManifestParsingError):
        builder.build_study(mock_db_config, manifest)


def test_ref_summary(tmp_path):
    # TODO: Update after ref rework
    return
    manifest = study_manifest.StudyManifest(
        pathlib.Path(pathlib.Path(__file__).parents[2] / "cumulus_library/studies/core")
    )
    manifest._study_config["stages"] = {
        "all": [
            {
                "type": "build:parallel",
                "label": "FHIR nested resource flattening",
                "files": [
                    "builder_patient_prereq.py",
                ],
            },
            {"type": "build:serial", "label": "Patient", "files": ["builder_patient.py"]},
        ]
    }
    testbed = testbed_utils.LocalTestbed(tmp_path)
    for i in range(5):
        testbed.add_patient(str(i))
    db = testbed.create_backend()
    config = base_utils.StudyConfig(schema="main", db=db)
    builder.run_protected_table_builder(config, manifest)

    # On first run, delta should be None
    with time_machine.travel("2024-01-01T00:00:00Z", tick=False):
        builder.build_study(config=config, manifest=manifest)
    res = config.db.cursor().execute("SELECT * FROM core__lib_ref_summary").fetchall()
    assert len(res) == 1
    assert res[0] == ("core__patient", "subject_ref", 6, None, datetime.datetime(2024, 1, 1, 0, 0))

    # On subsequent run with no changes, delta should be zero
    cleaner.clean_study(config=config, manifest=manifest)
    with time_machine.travel("2024-01-02T00:00:00Z", tick=False):
        builder.build_study(config=config, manifest=manifest)
    res = (
        config.db.cursor()
        .execute("SELECT * FROM core__lib_ref_summary ORDER BY event_time DESC")
        .fetchall()
    )
    assert len(res) == 2
    assert res[0] == ("core__patient", "subject_ref", 6, 0.0, datetime.datetime(2024, 1, 2, 0, 0))

    # On subsequent run with changes, delta should be non-zero
    config.db.close()
    testbed.add_patient(str(6))
    db = testbed.create_backend()
    config.db = db
    cleaner.clean_study(config=config, manifest=manifest)
    with time_machine.travel("2024-01-03T00:00:00Z", tick=False):
        builder.build_study(config=config, manifest=manifest)
    res = (
        config.db.cursor()
        .execute("SELECT * FROM core__lib_ref_summary ORDER BY event_time DESC")
        .fetchall()
    )
    assert len(res) == 3
    assert res[0] == (
        "core__patient",
        "subject_ref",
        7,
        16.667,
        datetime.datetime(2024, 1, 3, 0, 0),
    )

    # Changes should only show up once
    cleaner.clean_study(config=config, manifest=manifest)
    with time_machine.travel("2024-01-04T00:00:00Z", tick=False):
        builder.build_study(config=config, manifest=manifest)
    res = (
        config.db.cursor()
        .execute("SELECT * FROM core__lib_ref_summary ORDER BY event_time DESC")
        .fetchall()
    )
    assert len(res) == 4
    assert res[0] == ("core__patient", "subject_ref", 7, 0.0, datetime.datetime(2024, 1, 4, 0, 0))


@pytest.mark.parametrize(
    "study_name,expects,raises",
    [
        (
            "study_valid",
            [
                "default.test.00.study_valid__table.sql",
                "default.test2.00.study_valid__table2.sql",
            ],
            does_not_raise(),
        ),
        (
            "study_python_valid",
            [
                "default.module1.00.study_python_valid__table.sql",
                "default.module2.00.study_python_valid__count_table.sql",
            ],
            does_not_raise(),
        ),
        (
            "file_upload",
            ["default.workflow.00.config.toml"],
            does_not_raise(),
        ),
    ],
)
def test_prepare_output(tmp_path, mock_db_config, study_name, expects, raises):
    with raises:
        shutil.copytree(f"./tests/test_data/{study_name}", tmp_path / study_name)
        manifest = study_manifest.StudyManifest(tmp_path / study_name)
        builder.run_protected_table_builder(mock_db_config, manifest)
        builder.build_study(
            config=mock_db_config,
            manifest=manifest,
            data_path=pathlib.Path(tmp_path / study_name),
            prepare=True,
        )
        tables = (
            mock_db_config.db.cursor()
            .execute("SELECT distinct(table_name) FROM information_schema.tables ")
            .fetchall()
        )
        assert all(manifest.get_study_prefix() not in x for x in tables)
        with zipfile.ZipFile(tmp_path / study_name / f"{study_name}.zip") as archive:
            assert sorted([x for x in archive.namelist()]) == expects
