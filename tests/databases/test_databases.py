"""Low level database tests

This is intended to exercise edge cases not covered via more integrated testing"""

import datetime
import io
import os
import pathlib
from contextlib import nullcontext as does_not_raise
from unittest import mock

import botocore
import duckdb
import pandas
import pyarrow
import pyathena
import pytest
import requests

from cumulus_library import databases, errors
from cumulus_library.template_sql import sql_utils

ATHENA_KWARGS = {
    "region": "test",
    "work_group": "test",
    "profile": "test",
    "schema_name": "test",
}
DUCKDB_KWARGS = {
    "db_file": ":memory:",
}


@pytest.mark.parametrize(
    "db,schema,expected,raises",
    [
        (
            databases.AthenaDatabaseBackend(**ATHENA_KWARGS),
            pyarrow.schema(
                [
                    pyarrow.field("str", pyarrow.string()),
                    pyarrow.field("int", pyarrow.int32()),
                    pyarrow.field("float", pyarrow.float32()),
                    pyarrow.field("bool", pyarrow.bool_()),
                    pyarrow.field("datetime", pyarrow.timestamp("s")),
                    pyarrow.field("list", pyarrow.list_(pyarrow.float32())),
                    pyarrow.field("fixed_list", pyarrow.list_(pyarrow.int8(), 2)),
                    pyarrow.field("struct", pyarrow.struct([("str", pyarrow.string())])),
                ]
            ),
            [
                "STRING",
                "INT",
                "DOUBLE",
                "BOOLEAN",
                "TIMESTAMP",
                "ARRAY<DOUBLE>",
                "ARRAY<INT>",
                "STRUCT<str: STRING>",
            ],
            does_not_raise(),
        ),
        (
            databases.DuckDatabaseBackend(**DUCKDB_KWARGS),
            pyarrow.schema(
                [
                    pyarrow.field("str", pyarrow.string()),
                    pyarrow.field("int", pyarrow.int32()),
                    pyarrow.field("float", pyarrow.float32()),
                    pyarrow.field("bool", pyarrow.bool_()),
                    pyarrow.field("datetime", pyarrow.timestamp("s")),
                    pyarrow.field("list", pyarrow.list_(pyarrow.float32())),
                    pyarrow.field("fixed_list", pyarrow.list_(pyarrow.int8(), 2)),
                    pyarrow.field("struct", pyarrow.struct([("str", pyarrow.string())])),
                ]
            ),
            [],
            does_not_raise(),
        ),
        (
            databases.AthenaDatabaseBackend(**ATHENA_KWARGS),
            pyarrow.schema([pyarrow.field("cat", pyarrow.duration("s"))]),
            [],
            pytest.raises(errors.CumulusLibraryError),
        ),
        (
            databases.AthenaDatabaseBackend(**ATHENA_KWARGS),
            pyarrow.schema(
                [pyarrow.field("struct", pyarrow.struct([("a>, b", pyarrow.string())]))]
            ),
            [],
            pytest.raises(errors.CumulusLibraryError),
        ),
    ],
)
def test_col_types_from_pyarrow(db, schema, expected, raises):
    with raises:
        vals = db.col_parquet_types_from_pyarrow(schema)
        assert set(expected) == set(vals)


@pytest.mark.parametrize(
    "args,expected_type, raises",
    [
        (
            {**{"db_type": "duckdb", "database": ":memory:"}, **DUCKDB_KWARGS},
            databases.DuckDatabaseBackend,
            does_not_raise(),
        ),
        (
            {**{"db_type": "athena", "prepare": False}, **ATHENA_KWARGS},
            databases.AthenaDatabaseBackend,
            does_not_raise(),
        ),
        (
            {**{"db_type": "athena", "database": "test", "prepare": False}, **ATHENA_KWARGS},
            databases.AthenaDatabaseBackend,
            does_not_raise(),
        ),
        (
            {**{"db_type": "athena", "database": "testtwo", "prepare": False}, **ATHENA_KWARGS},
            databases.AthenaDatabaseBackend,
            pytest.raises(SystemExit),
        ),
        (
            {
                **{"db_type": "athena", "load_ndjson_dir": "file.json", "prepare": False},
                **ATHENA_KWARGS,
            },
            databases.AthenaDatabaseBackend,
            pytest.raises(SystemExit),
        ),
        (
            # https://en.wikipedia.org/wiki/Cornerstone_(software)
            {**{"db_type": "cornerstone", "schema_name": "test"}},
            None,
            pytest.raises(errors.CumulusLibraryError),
        ),
    ],
)
def test_create_db_backend(args, expected_type, raises):
    with raises:
        db, schema = databases.create_db_backend(args)
        db.connect()
        assert isinstance(db, expected_type)
        if args.get("schema_name"):
            assert args["schema_name"] == schema


### Database-specific edge case testing


@pytest.mark.parametrize(
    "args,sse,keycount,expected,raises",
    [
        (
            {
                "file": pathlib.Path(__file__).resolve(),
                "study": "study",
                "topic": "table",
                "remote_filename": None,
                "force_upload": False,
            },
            "SSE_KMS",
            1,
            "s3://test_bucket/test_location/cumulus_user_uploads/test/study/table",
            does_not_raise(),
        ),
        (
            {
                "file": pathlib.Path(__file__).resolve(),
                "study": "study",
                "topic": "table",
                "remote_filename": None,
                "force_upload": False,
            },
            "SSE_KMS",
            0,
            "s3://test_bucket/test_location/cumulus_user_uploads/test/study/table",
            does_not_raise(),
        ),
        (
            {
                "file": pathlib.Path(__file__).resolve(),
                "study": "study",
                "topic": "table",
                "remote_filename": None,
                "force_upload": False,
            },
            "SSE-S3",
            0,
            "s3://test_bucket/test_location/cumulus_user_uploads/test/study/table",
            does_not_raise(),
        ),
        (
            {
                "file": pathlib.Path(__file__).resolve(),
                "study": "study",
                "topic": "table",
                "remote_filename": None,
                "force_upload": False,
            },
            None,
            0,
            "s3://test_bucket/test_location/cumulus_user_uploads/test/study/table",
            pytest.raises(errors.AWSError),
        ),
        (
            {
                "file": pathlib.Path(__file__).resolve(),
                "study": "study",
                "topic": "table",
                "remote_filename": None,
                "force_upload": True,
            },
            "SSE_KMS",
            1,
            "s3://test_bucket/test_location/cumulus_user_uploads/test/study/table",
            does_not_raise(),
        ),
        (
            {
                "file": pathlib.Path(__file__).resolve(),
                "study": "study",
                "topic": "table",
                "remote_filename": "custom.name",
                "force_upload": False,
            },
            "SSE_KMS",
            0,
            "s3://test_bucket/test_location/cumulus_user_uploads/test/study/table",
            does_not_raise(),
        ),
    ],
)
@mock.patch("botocore.client")
def test_upload_file_athena(mock_botocore, args, sse, keycount, expected, raises):
    mock_data = {
        "WorkGroup": {
            "Configuration": {
                "ResultConfiguration": {
                    "OutputLocation": "s3://test_bucket/test_location/",
                    "EncryptionConfiguration": {"EncryptionOption": sse},
                }
            }
        }
    }
    mock_clientobj = mock_botocore.ClientCreator.return_value.create_client.return_value
    mock_clientobj.get_work_group.return_value = mock_data
    mock_clientobj.list_objects_v2.return_value = {"KeyCount": keycount}
    if keycount > 0:
        mock_clientobj.get_object.return_value = {"Body": io.BytesIO(args["file"].read_bytes())}
    db = databases.AthenaDatabaseBackend(**ATHENA_KWARGS)
    db.connect()
    with raises:
        location = db.upload_file(**args)
        assert location == expected
        if keycount == 0 or args["force_upload"]:
            assert mock_clientobj.put_object.called
            kwargs = mock_clientobj.put_object.call_args_list[0][1]
            if args["remote_filename"]:
                assert kwargs["Key"].endswith(args["remote_filename"])
            else:
                assert kwargs["Key"].endswith(args["file"].name)


@mock.patch("pyathena.connect")
def test_athena_pandas_cursor(mock_pyathena):
    mock_as_pandas = mock.MagicMock()
    mock_as_pandas.as_pandas.side_effect = [
        pandas.DataFrame(
            [
                [
                    1,
                    2,
                ],
                [3, 4],
                [5, 6],
            ]
        )
    ]
    mock_execute = mock_pyathena.return_value.cursor.return_value.execute
    mock_execute.side_effect = [
        mock_as_pandas,
    ]
    mock_execute.description = (
        (None, "A", None, None, None),
        (None, "B", None, None, None),
    )
    db = databases.AthenaDatabaseBackend(**ATHENA_KWARGS)
    db.connect()
    res, _desc = db.execute_as_pandas("ignored query")
    assert res.equals(
        pandas.DataFrame(
            [
                [1, 2],
                [3, 4],
                [5, 6],
            ]
        )
    )


@mock.patch("pyathena.connect")
def test_athena_parser(mock_pyathena):
    db = databases.AthenaDatabaseBackend(**ATHENA_KWARGS)
    db.connect()
    parser = db.parser()
    assert isinstance(parser, databases.AthenaParser)


# Since this test creates an environment variable, create a dedicated
# mock for it
@mock.patch.dict(
    os.environ,
    {"AWS_ACCESS_KEY_ID": "secret", "AWS_SECRET_ACCESS_KEY": "secret_value"},
    clear=True,
)
@mock.patch(
    "botocore.credentials.SharedCredentialProvider.load",
    return_value=botocore.credentials.Credentials("profile_key", "profile_secret"),
)
@mock.patch("pyathena.connect")
@mock.patch("requests.put", side_effect=requests.exceptions.ConnectionError)
def test_athena_env_var_priority(mock_put, mock_pyathena, mock_profile_load):
    db = databases.AthenaDatabaseBackend(**ATHENA_KWARGS)
    db.connect()
    session = mock_pyathena.call_args[1]["session"]
    assert session.get_credentials().access_key == "secret"


def test_upload_file_duckdb():
    db = databases.DuckDatabaseBackend(**DUCKDB_KWARGS)
    location = db.upload_file(
        file=pathlib.Path(__file__).resolve(),
        study="test",
        topic="table",
    )
    assert location is None


def test_duckdb_pandas(mock_db):
    # pandas_cursor is treated as equivalent to a regular cursor in duckdb
    assert mock_db.cursor() == mock_db.pandas_cursor()
    # for execute_as_pandas, we are specifically checking that duckdb ignores the
    # chunksize param, but does return an iterable object for compatibility
    query = "SELECT * FROM condition"
    df, all_cols = mock_db.execute_as_pandas(query, chunksize=None)
    assert len(df.index) == 20
    df_iter, chunk_cols = mock_db.execute_as_pandas(query, chunksize=10)
    assert len(next(df_iter).index) == 20
    assert all_cols == chunk_cols


### duckdb user defined functions


@pytest.mark.parametrize(
    "array,expected",
    [
        ("[1, 2, 3]", 3),
        ("[]::INTEGER[]", 0),
        ("[1, NULL]", 2),
        ("NULL::INTEGER[]", None),
    ],
)
def test_duckdb_cardinality(mock_db, array, expected):
    result = mock_db.cursor().execute(f"SELECT cardinality({array})").fetchone()
    assert result == (expected,)


def test_duckdb_to_utf8(mock_db):
    cursor = mock_db.cursor()
    hash_val = cursor.execute(
        "SELECT md5(to_utf8(table_name)) FROM information_schema.tables"
    ).fetchone()
    assert hash_val == ("12957e64ed45cccf71b4c31d07a7a8bb",)


@pytest.mark.parametrize(
    "data,field_type,raises",
    [
        ("2000-01-01", "VARCHAR", does_not_raise()),
        ("2000-01-01", "DATE", does_not_raise()),
        ("2000-01-01", "DATETIME", does_not_raise()),
        ("True", "BOOLEAN", pytest.raises(duckdb.ConversionException)),
    ],
)
def test_duckdb_date(mock_db, data, field_type, raises):
    with raises:
        cursor = mock_db.cursor()
        field = cursor.execute(f"SELECT date(CAST('{data}' AS {field_type})) AS field").fetchall()
        assert field == [(datetime.date(2000, 1, 1),)]


@pytest.mark.parametrize(
    "pattern,expects",
    [
        ("foo", True),
        ("bar", False),
    ],
)
def test_duckdb_regexp_like(mock_db, pattern, expects):
    cursor = mock_db.cursor()
    field = cursor.execute(f"SELECT regexp_like('foo', '{pattern}')").fetchall()
    assert field == [(expects,)]


@pytest.mark.parametrize(
    "array,delim,expects",
    [
        (["foo", "bar"], ",", "foo,bar"),
        (["foo", "bar"], None, "foobar"),
        (["foo", "bar"], "None", "foobar"),
        ([], ",", "None"),
    ],
)
def test_duckdb_array_join(mock_db, array, delim, expects):
    cursor = mock_db.cursor()
    if not array:
        query = f"SELECT array_join(['None'], '{delim}')"
    else:
        query = (
            f"WITH dataset AS (SELECT ARRAY {array} AS data) "
            f"SELECT array_join(data, '{delim}') FROM dataset"
        )
    joined = cursor.execute(query).fetchall()
    assert joined == [(expects,)]


### End of duckdb user defined functions


@mock.patch("cumulus_library.databases.duckdb.DuckDatabaseBackend.cursor")
@pytest.mark.parametrize(
    "error,raises",
    [
        (duckdb.OperationalError, pytest.raises(ValueError)),
        (duckdb.BinderException, pytest.raises(ValueError)),
        (errors.CumulusLibraryError, pytest.raises(errors.CumulusLibraryError)),
    ],
)
def test_duckdb_operational_errors(mock_cursor, mock_db, error, raises):
    mock_cursor.return_value.execute.return_value.fetchall.side_effect = error
    with raises:
        sql_utils.validate_schema(mock_db, {"table": {"foo": "bar"}})


@mock.patch("cumulus_library.databases.athena.AthenaDatabaseBackend.cursor")
@mock.patch("botocore.client")
@pytest.mark.parametrize(
    "error,raises",
    [
        (pyathena.OperationalError, pytest.raises(ValueError)),
        (errors.CumulusLibraryError, pytest.raises(errors.CumulusLibraryError)),
    ],
)
def test_athena_operational_errors(mock_botocore, mock_cursor, error, raises):
    db = databases.AthenaDatabaseBackend(**ATHENA_KWARGS)
    mock_cursor.return_value.execute.return_value.fetchall.side_effect = error
    with raises:
        sql_utils.validate_schema(db, {"table": {"foo": "bar"}})


@mock.patch("cumulus_library.databases.duckdb.DuckDatabaseBackend._write_thread")
def test_parallel_errors_duckdb(mock_thread, mock_db):
    mock_thread.side_effect = pytest.raises(Exception)
    with pytest.raises(SystemExit, match=(r"One or more queries failed to execute:")):
        mock_db.parallel_write(
            queries=["select * from foo"],
            verbose=False,
            progress_bar=mock.MagicMock(),
            task=mock.MagicMock(),
        )


@mock.patch("cumulus_library.databases.athena.AthenaDatabaseBackend.async_cursor")
@mock.patch("botocore.client")
@mock.patch("pyathena.result_set.AthenaResultSet")
def test_parallel_errors_athena(mock_result_set, mock_botocore, mock_cursor):
    # faking out our mock to have a class level property
    mock_state = mock.PropertyMock(return_value="FAILED")
    type(mock_result_set).state = mock_state

    mock_future = mock.MagicMock()
    mock_future.result.return_value = mock_result_set
    mock_cursor.return_value.execute.return_value = (0, mock_future)
    db = databases.AthenaDatabaseBackend(**ATHENA_KWARGS)
    with pytest.raises(SystemExit, match=(r"One or more queries failed to execute:")):
        db.parallel_write(
            queries=["select * from foo"],
            verbose=False,
            progress_bar=mock.MagicMock(),
            task=mock.MagicMock(),
        )
