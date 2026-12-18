"""pytest mocks and testing utility classes/methods"""

import copy
import datetime
import io
import json
import os
import pathlib
import time
from collections.abc import Iterator
from unittest import mock

import aiobotocore.awsrequest
import aiobotocore.endpoint
import boto3
import cumulus_fhir_support as cfs
import duckdb
import moto
import msgspec
import numpy
import pandas
import pytest
import rich
import s3fs

from cumulus_library import base_utils, cli, databases, study_manifest
from cumulus_library.actions import builder
from cumulus_library.template_sql import base_templates

# Useful constants

TESTS_ROOT = pathlib.Path(__file__).parent
LIBRARY_ROOT = TESTS_ROOT.parent / "cumulus_library"
MOCK_DATA_DIR = f"{TESTS_ROOT}/test_data/duckdb_data"
ID_PATHS = {
    "condition": [["id"], ["encounter", "reference"], ["subject", "reference"]],
    "documentreference": [
        ["id"],
        ["subject", "reference"],
        ["context", "encounter", "reference"],
    ],
    "encounter": [["id"], ["subject", "reference"]],
    "medicationdispense": [
        ["id"],
        ["context", "reference"],
        ["subject", "reference"],
        ["authorizingPrescription", "reference"],
    ],
    "medicationrequest": [
        ["id"],
        ["encounter", "reference"],
        ["subject", "reference"],
        ["reasonReference", "reference"],
    ],
    "observation": [["id"], ["encounter", "reference"]],
    "patient": [["id"]],
}
MOCKED_AWS_ENV = {
    "AWS_ACCESS_KEY_ID": "test-key-id",
    "AWS_SECRET_ACCESS_KEY": "test-access-key",
    "AWS_SECURITY_TOKEN": "test-security-token",
    "AWS_SESSION_TOKEN": "test-session-token",
    "AWS_DEFAULT_REGION": "us-east-1",
}
# Created fresh for each test that uses the mock_s3 fixture
MOCK_S3_BUCKET = "test-bucket"


# Pre-test actions
def pytest_cmdline_main(config):
    # We're going to regen the pyarrow cache from the raw data
    data_path = pathlib.Path(__file__).parent / "test_data/duckdb_data"
    db, _ = databases.create_db_backend(
        {
            "db_type": "duckdb",
            "database": ":memory:",
            "load_ndjson_dir": data_path,
        }
    )
    while True:
        try:
            db.connection.execute(
                f"COPY pyarrow_cache TO '{data_path}/pyarrow_cache.parquet' (FORMAT parquet)"
            )
            break
        # Only in the case of running multiple threads with pytest-xdist, we can run into
        # file lock issues trying to access the write location, since this gets called before
        # each session - so we'll just do a light backoff/retry until they get sorted out.
        except duckdb.IOException:
            time.sleep(0.1)


# Utility functions


def get_sorted_table_data(cursor, table):
    num_cols = cursor.execute(
        f"SELECT count(*) FROM information_schema.columns WHERE table_name='{table}'"
    ).fetchone()[0]
    if num_cols == 0:
        return [], []
    data = cursor.execute(
        f"SELECT * FROM '{table}' ORDER BY {','.join(map(str, range(1, num_cols + 1)))}"
    ).fetchall()
    return data, cursor.description


def duckdb_args(args: list, tmp_path, stats=False, ndjson_dir=None):
    """Convenience function for adding duckdb args to a CLI mock"""
    if ndjson_dir:
        target = ndjson_dir
    elif stats:
        ndjson_data_generator(pathlib.Path(MOCK_DATA_DIR), pathlib.Path(f"{tmp_path}/stats_db"), 20)
        target = f"{tmp_path}/stats_db"
    else:
        target = f"{MOCK_DATA_DIR}"

    if args[0] == "build":
        return [
            *args,
            "--db-type",
            "duckdb",
            "--load-ndjson-dir",
            target,
            "--database",
            f"{tmp_path}/duck.db",
        ]
    elif args[0] == "export":
        return [
            *args,
            "--db-type",
            "duckdb",
            "--database",
            f"{tmp_path}/duck.db",
            f"{tmp_path}/export",
        ]
    return [*args, "--db-type", "duckdb", "--database", f"{tmp_path}/duck.db"]


def write_toml(path, toml_dict, filename="manifest.toml") -> pathlib.Path:
    manifest_str = msgspec.toml.encode(toml_dict)
    with open(path / filename, "wb") as f:
        f.write(manifest_str)
    return path / filename


def mock_files(path, toml_dict) -> None:
    """Mocks tables specified in a manifest

    This in intended for cases where you don't actually care about the
    format of the queries
    """
    for stage in toml_dict["stages"].values():
        for action in stage:
            for file in action.get("files", []):
                with open(path / file, "w") as f:
                    f.write("\n")


def date_to_epoch(year: int, month: int, day: int) -> int:
    """Convert a date to a seconds-since-epoch count.

    The round trip from duckdb to pandas seems to do a timestamp conversion and when
    comparing against values pulled from duckdb/pandas, you can use this to get the right
    number of seconds.
    """
    return int(datetime.datetime(year, month, day, tzinfo=datetime.UTC).timestamp())


def timestamp_to_epoch(
    year: int, month: int, day: int, hour: int, minute: int, sec: int, offset: int
) -> int:
    """Convert a date to a seconds-since-epoch count.

    The round trip from duckdb to pandas seems to do a timestamp conversion and when
    comparing against values pulled from duckdb/pandas, you can use this to get the right
    number of seconds.
    """
    ts = datetime.datetime(
        year,
        month,
        day,
        hour,
        minute,
        sec,
        tzinfo=datetime.timezone(datetime.timedelta(seconds=3600 * offset)),
    ).timestamp()
    return int(ts)


def ndjson_data_generator(source_dir: pathlib.Path, target_dir: pathlib.Path, iterations: int):
    """Uses the test data as a template to create large datasets

    Rather than a complex find/replace operation, we're just appending ints cast
    as strings to any FHIR resource ID we find. If you're doing something that
    relies on exact length of resource IDs, consider a different approach."""

    def update_nested_obj(id_path, obj, i):
        """Recursively update an object val, a thing that should be a pandas feature"""
        if len(id_path) == 1:
            # if we get a float it's a NumPy nan, so we should just let it go
            if isinstance(obj, float):
                pass
            elif isinstance(obj, list):
                obj[0][id_path[0]] = obj[0][id_path[0]] + str(i)
            else:
                obj[id_path[0]] = obj[id_path[0]] + str(i)
        else:
            if isinstance(obj, list):
                obj[0][id_path[0]] = update_nested_obj(id_path[1:], obj[0][id_path[0]], i)
            else:
                obj[id_path[0]] = update_nested_obj(id_path[1:], obj[id_path[0]], i)

        return obj

    for key in ID_PATHS:
        for filepath in [f for f in pathlib.Path(source_dir / key).iterdir()]:
            ref_df = pandas.read_json(filepath, lines=True)
            output_df = pandas.DataFrame()
            for i in range(0, iterations):
                df = ref_df.copy(deep=True)
                for id_path in ID_PATHS[key]:
                    if len(id_path) == 1:
                        if id_path[0] in df.columns:
                            df[id_path[0]] = df[id_path[0]] + str(i)
                    else:
                        if id_path[0] in df.columns:
                            # panda's deep copy is not recursive, so we have to do it
                            # again for nested objects
                            df[id_path[0]] = df[id_path[0]].map(
                                lambda x, i=i, id_path=id_path: update_nested_obj(
                                    id_path[1:], copy.deepcopy(x), i
                                )
                            )
                output_df = pandas.concat([output_df, df])
            # workaround for pandas/null/boolean casting issues
            for null_bool_col in ["multipleBirthBoolean"]:
                if null_bool_col in output_df.columns:
                    output_df[null_bool_col] = output_df[null_bool_col].replace({0.0: False})
            # workaround for arrow int/float casting issues
            for int_col in ["multipleBirthInteger"]:
                if int_col in output_df.columns:
                    output_df[int_col] = output_df[int_col].round().astype("Int64")
            output_df = output_df.replace({numpy.nan: None})

            write_path = pathlib.Path(str(target_dir) + f"/{key}/{filepath.name}")
            write_path.parent.mkdir(parents=True, exist_ok=True)
            # pandas.to_json() fails due to the datamodel complexity, so we'll manually
            # coerce to ndjson
            out_dict = output_df.to_dict(orient="records")
            with open(write_path, "w", encoding="UTF-8") as f:
                for row in out_dict:
                    f.write(json.dumps(row, default=str) + "\n")


def create_protected_tables(
    db_path: pathlib.Path, manifest_path: pathlib.Path, schema: str = "main"
):
    if db_path.suffix != ".db":
        db_path = db_path / "duck.db"
    if manifest_path.suffix != ".toml":
        manifest_path = manifest_path / "manifest.toml"
    # Mock a build log table from a prior run
    db = databases.DuckDatabaseBackend(db_path)
    db.connect()
    config = base_utils.StudyConfig(schema=schema, db=db)
    builder.run_protected_table_builder(
        config=config, manifest=study_manifest.StudyManifest(study_path=manifest_path)
    )
    db.close()


# Debugging aids


def debug_table_schema(cursor, table):
    table_schema = cursor.execute(
        f"select column_name, data_type from information_schema.columns where table_name='{table}'"
    ).fetchall()
    for line in table_schema:
        rich.print(line)


def debug_table_head(cursor, table, rows=3, cols="*"):
    if isinstance(cols, list):
        cols = ",".join(cols)
    table_schema = cursor.execute(f"select {cols} from {table} limit {rows}").fetchall()
    col_names = []
    for field in cursor.description:
        col_names.append(field[0])
    for line in table_schema:
        rich.print(line)
    rich.print()


def debug_diff_tables(cols, found, ref, pos=0):
    cols = cols if len(cols) > 0 else []
    found = found[pos] if len(found) > pos else []
    ref = ref[pos] if len(ref) > pos else []
    max_size = max(len(found), len(ref))
    diff_table = rich.table.Table(title=f"Row {pos} delta")
    diff_table.add_column("DB Column")
    diff_table.add_column("Found in DB")
    diff_table.add_column("Reference")
    for i in range(0, max_size):
        diff_table.add_row(
            cols[i][0] if cols and i < len(cols) else "**None**",
            str(found[i]) if i < len(found) else "**None**",
            str(ref[i]) if i < len(ref) else "**None**",
        )
    output = rich.get_console()
    output.print(diff_table)


# Database fixtures


@pytest.fixture(scope="session", autouse=True)
def mock_env():
    with mock.patch.dict(os.environ, MOCKED_AWS_ENV, clear=True):
        yield


@pytest.fixture(autouse=True)
def reset_jinja_envs():
    base_templates.jinja_envs = {}


@pytest.fixture
def mock_cache_dir(tmp_path):
    """Redirects the on-disk user cache (NLP upload folders & .ids dedupe files) to tmp_path."""
    with mock.patch("cumulus_library.base_utils.get_user_cache_dir", return_value=tmp_path):
        yield tmp_path


@pytest.fixture
def mock_db(tmp_path):
    """Provides a DuckDatabaseBackend for local testing"""
    db, _ = databases.create_db_backend(
        {
            "db_type": "duckdb",
            "database": f"{tmp_path}/duck.db",
            "load_ndjson_dir": MOCK_DATA_DIR,
        },
        pyarrow_cache_path=f"{MOCK_DATA_DIR}/pyarrow_cache.parquet",
    )
    yield db


@pytest.fixture
def mock_db_config(mock_db):
    """Provides a DuckDatabaseBackend for local testing inside a StudyConfig"""
    config = base_utils.StudyConfig(db=mock_db, schema="main")
    yield config


@pytest.fixture
def mock_db_core(tmp_path, mock_db):  # pylint: disable=redefined-outer-name
    """Provides a DuckDatabaseBackend with the core study ran for local testing"""
    config = base_utils.StudyConfig(
        db=mock_db,
        schema="main",
    )
    builder = cli.StudyRunner(config, data_path=f"{tmp_path}/data_path")
    builder.clean_and_build_study(
        pathlib.Path(__file__).parent.parent / "cumulus_library/studies/core",
        options={},
    )
    yield mock_db


@pytest.fixture
def mock_db_core_config(mock_db_core):
    """Provides a DuckDatabaseBackend with core study inside a StudyConfig"""
    config = base_utils.StudyConfig(db=mock_db_core, schema="main")
    yield config


@pytest.fixture
def mock_db_stats(tmp_path):
    """Provides a DuckDatabaseBackend with a larger dataset for sampling stats"""
    ndjson_data_generator(pathlib.Path(MOCK_DATA_DIR), f"{tmp_path}/mock_data", 20)
    db, _schema = databases.create_db_backend(
        {
            "db_type": "duckdb",
            "database": f"{tmp_path}/stats.db",
            "load_ndjson_dir": f"{tmp_path}/mock_data",
        }
    )
    config = base_utils.StudyConfig(
        db=db,
        schema="main",
    )
    builder = cli.StudyRunner(config, data_path=f"{tmp_path}/data_path")
    builder.clean_and_build_study(
        pathlib.Path(__file__).parent.parent / "cumulus_library/studies/core",
        options={},
    )
    yield db


@pytest.fixture
def mock_db_stats_config(mock_db_stats):
    """Provides a DuckDatabaseBackend with core study inside a StudyConfig"""
    config = base_utils.StudyConfig(db=mock_db_stats, schema="main")
    yield config


@pytest.fixture
def mock_db_config_rxnorm(mock_db):
    config = base_utils.StudyConfig(db=mock_db, schema="main")
    config.options = {"steward": "acep"}
    cursor = config.db.cursor()
    mock_rxnorm_data = list((pathlib.Path(__file__).parent / "test_data/valueset").glob("*.csv"))
    mock_umls_data = list(
        (pathlib.Path(__file__).parent / "test_data/valueset/umls_iteration").glob("*.csv")
    )
    cursor = config.db.cursor()
    cursor.execute("CREATE SCHEMA rxnorm")
    cursor.execute("CREATE SCHEMA umls")
    for mock_table in mock_rxnorm_data:
        cursor.execute(
            f"CREATE TABLE rxnorm.{mock_table.stem} AS SELECT * FROM read_csv('{mock_table}')"
        )
    for mock_table in mock_umls_data:
        cursor.execute(
            f"CREATE TABLE umls.{mock_table.stem} AS SELECT * FROM read_csv('{mock_table}')"
        )
    yield config


# S3 fixtures


class _MotoBody:
    """Makes moto's in-memory response body look like the async aiohttp one aiobotocore reads"""

    def __init__(self, raw: io.BytesIO):
        self._raw = raw
        self.content = self  # aiobotocore streams via raw.content.read()
        self.url = None  # only used in aiobotocore's timeout error messages

    async def read(self, amt: int | None = -1) -> bytes:
        return self._raw.read(amt)

    def at_eof(self) -> bool:
        return self._raw.tell() >= len(self._raw.getbuffer())

    def close(self) -> None:
        self._raw.close()


_convert_to_response_dict = aiobotocore.endpoint.convert_to_response_dict


async def _convert_moto_response(http_response, operation_model):
    # moto answers aiobotocore with a plain (sync) botocore response, which aiobotocore can't
    # await. Wrap it in the async flavor first. Real responses are already async, so pass through.
    if not isinstance(http_response, aiobotocore.awsrequest.AioAWSResponse):
        http_response = aiobotocore.awsrequest.AioAWSResponse(
            http_response.url,
            http_response.status_code,
            http_response.headers,
            _MotoBody(http_response.raw),
        )
    return await _convert_to_response_dict(http_response, operation_model)


@pytest.fixture
def mock_s3() -> Iterator[s3fs.S3FileSystem]:
    """Mocks out S3 with moto, with an empty MOCK_S3_BUCKET ready to use.

    FsPath reaches S3 through s3fs, which uses aiobotocore, and moto only supports botocore.
    So we shim aiobotocore to accept moto's responses, and turn off the optional checksums
    (aiobotocore computes them with an async request body that moto can't read).

    Everything is wiped when the test ends.
    """
    with (
        moto.mock_aws(),
        mock.patch("aiobotocore.endpoint.convert_to_response_dict", _convert_moto_response),
    ):
        boto3.client("s3", region_name=MOCKED_AWS_ENV["AWS_DEFAULT_REGION"]).create_bucket(
            Bucket=MOCK_S3_BUCKET
        )
        fs = s3fs.S3FileSystem(
            config_kwargs={
                "request_checksum_calculation": "when_required",
                "response_checksum_validation": "when_required",
            },
            skip_instance_cache=True,  # don't reuse a client made outside of moto
            use_listings_cache=False,  # always see the current bucket contents
        )
        with mock.patch.dict(cfs.FsPath._fsspecs, {"s3": fs}):
            yield fs
