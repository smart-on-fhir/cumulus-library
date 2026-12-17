"""Edge case testing for Athena database support"""

import base64
import hashlib
import io
import json
import os
import pathlib
import time
from concurrent import futures
from unittest import mock

import awswrangler
import botocore
import pandas
import pyathena
import pytest
import responses

from cumulus_library import base_utils, databases, db_config, errors, study_manifest
from cumulus_library.builders import protected_table_builder
from cumulus_library.databases import athena
from tests import conftest


def test_schema_parsing():
    # A sample response for table `observation`, column `component`.
    # (The original did not have any spaces.)
    schema = {
        "simple_field": "varchar",
        "simple_row": "row(id varchar, end varchar, start varchar)",
        "simple_array": "array(varchar)",
        "complex": """array(row(
            coding array(row(code varchar, display row(text varchar),
                             system varchar, userselected boolean, id varchar,
                             version varchar)),
            text varchar,
            id varchar
        ))""",
    }
    expected = {
        "simple_field": {},
        "simple_row": {"id": {}, "end": {}, "start": {}},
        "simple_array": {},
        "complex": {
            "coding": {
                "code": {},
                "display": {"text": {}},
                "system": {},
                "userselected": {},
                "id": {},
                "version": {},
            },
            "text": {},
            "id": {},
        },
    }
    parser = databases.AthenaParser()
    assert expected == parser.parse_found_schema(schema)


@mock.patch("botocore.session.Session")
def test_upload_parquet_response_handling(mock_session):
    path = pathlib.Path(__file__).resolve().parents[1]
    db = databases.AthenaDatabaseBackend(
        region="us-east-1",
        work_group="work_group",
        profile="profile",
        schema_name="db_schema",
    )
    db.connect()
    client = mock.MagicMock()
    with open(path / "test_data/aws/boto3.client.athena.get_work_group.json") as f:
        client.get_work_group.return_value = json.load(f)
    db.connection._client = client
    s3_client = mock.MagicMock()
    with open(path / "test_data/aws/boto3.client.s3.list_objects_v2.json") as f:
        s3_client.list_objects_v2.return_value = json.load(f)

    with open(path / "test_data/upload/upload__count_synthea_patient.cube.parquet", "rb") as f:
        s3_client.get_object.return_value = {"Body": io.BytesIO(f.read())}

    mock_session.return_value.create_client.return_value = s3_client
    resp = db.upload_file(
        file=path / "test_data/upload/upload__count_synthea_patient.cube.parquet",
        study="test_study",
        topic="count_patient",
        remote_filename="count_synthea_patient.cube.parquet",
    )
    assert resp == (
        "s3://cumulus-athena-123456789012-us-east-1/results/cumulus_user_uploads/db_schema/test_study/count_patient"
    )


@mock.patch("botocore.session.Session")
def test_upload_file_does_not_exist(mock_session):
    path = pathlib.Path(__file__).resolve().parents[1]
    db = databases.AthenaDatabaseBackend(
        region="us-east-1",
        work_group="work_group",
        profile="profile",
        schema_name="db_schema",
    )
    db.connect()
    client = mock.MagicMock()
    with open(path / "test_data/aws/boto3.client.athena.get_work_group.json") as f:
        client.get_work_group.return_value = json.load(f)
    db.connection._client = client
    s3_client = mock.MagicMock()

    mock_session.return_value.create_client.return_value = s3_client
    with pytest.raises(errors.FileUploadError):
        db.upload_file(
            file=path / "test_data/upload/missing_file.parquet",
            study="test_study",
            topic="missing_file",
            remote_filename="missing_file.cube.parquet",
        )


@pytest.mark.parametrize(
    (
        "force_upload",
        "list_objects_result",
        "remote_bytes",
        "local_bytes",
        "expected_head_object_call_count",
        "expected_put_object_call_count",
    ),
    [
        pytest.param(
            False,
            {"KeyCount": 1},
            b"same-content",
            b"same-content",
            1,
            0,
            id="checksums-match-does-not-call-put-object",
        ),
        pytest.param(
            False,
            {"KeyCount": 1},
            b"new-content",
            b"old-content",
            1,
            1,
            id="checksums-do-not-match-calls-put-object",
        ),
        pytest.param(
            False,
            {"KeyCount": 1},
            "",
            b"new-content",
            1,
            1,
            id="remote-checksum-missing-calls-put-object",
        ),
        pytest.param(
            True,
            {"KeyCount": 1},
            b"same-content",
            b"same-content",
            0,
            1,
            id="force-upload-does-not-call-head-object",
        ),
    ],
)
@mock.patch("botocore.session.Session")
def test_upload_file_behavior(
    mock_session,
    tmp_path,
    force_upload,
    list_objects_result,
    remote_bytes,
    local_bytes,
    expected_head_object_call_count,
    expected_put_object_call_count,
):
    path = pathlib.Path(__file__).resolve().parents[1]
    local_file = tmp_path / "upload_file_behavior.csv"
    local_file.write_bytes(local_bytes)

    db = databases.AthenaDatabaseBackend(
        region="us-east-1",
        work_group="work_group",
        profile="profile",
        schema_name="db_schema",
    )
    db.connect()

    client = mock.MagicMock()
    with open(path / "test_data/aws/boto3.client.athena.get_work_group.json") as f:
        client.get_work_group.return_value = json.load(f)
    db.connection._client = client

    s3_client = mock.MagicMock()
    s3_client.list_objects_v2.return_value = list_objects_result

    if remote_bytes:
        s3_client.head_object.return_value = {
            "ChecksumSHA256": base64.b64encode(
                hashlib.sha256(remote_bytes, usedforsecurity=False).digest()
            ).decode("utf-8")
        }
    else:
        s3_client.head_object.return_value = {}

    mock_session.return_value.create_client.return_value = s3_client

    resp = db.upload_file(
        file=local_file,
        study="test_study",
        topic="upload_file_behavior",
        remote_filename="upload_file_behavior.csv",
        force_upload=force_upload,
    )

    assert resp == (
        "s3://cumulus-athena-123456789012-us-east-1/results/"
        "cumulus_user_uploads/db_schema/test_study/upload_file_behavior"
    )

    s3_client.head_object.call_count = expected_head_object_call_count
    s3_client.put_object.call_count = expected_put_object_call_count


@mock.patch("botocore.client")
def test_create_schema(mock_client):
    mock_clientobj = mock_client.ClientCreator.return_value.create_client.return_value
    mock_clientobj.get_database.side_effect = [
        None,
        botocore.exceptions.ClientError({}, {}),
    ]
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )
    db.create_schema("test_exists")
    assert mock_clientobj.get_database.called
    assert not mock_clientobj.create_database.called

    db.create_schema("test_new")
    assert mock_clientobj.create_database.called


def test_dedicated_schema_namespacing(tmp_path):
    manifest_dict = {
        "study_prefix": "foo",
        "stages": {
            "stage_1": [
                {
                    "type": "build:serial",
                    "description": "action 1",
                    "files": ["foo.sql", "bar.sql"],
                },
            ],
        },
        "advanced_options": {"dedicated_schema": "foo"},
    }
    conftest.write_toml(tmp_path, manifest_dict)
    conftest.mock_files(tmp_path, manifest_dict)
    manifest = study_manifest.StudyManifest(tmp_path)
    query = "CREATE TABLE foo__bar"
    result = base_utils.update_query_if_schema_specified(query, manifest)
    assert result == "CREATE TABLE foo.bar"
    query = "CREATE EXTERNAL TABLE foo.foo__bar"
    result = base_utils.update_query_if_schema_specified(query, manifest)
    assert result == "CREATE EXTERNAL TABLE foo.bar"


@mock.patch("botocore.client")
@mock.patch("awswrangler.s3")
def test_export_table(mock_wrangler, mock_client, tmp_path):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )
    db.connection = mock.MagicMock()
    bucket_info = {
        "WorkGroup": {
            "Configuration": {"ResultConfiguration": {"OutputLocation": "s3://testbucket/athena"}}
        }
    }
    db.connection._client.get_work_group.side_effect = [bucket_info, bucket_info]
    mock_clientobj = mock_client.ClientCreator.return_value.create_client.return_value
    mock_clientobj.list_objects_v2.side_effect = [
        # first pass: delete found file and then cleanup
        {"Contents": [{"Key": "export/file_to_delete"}]},
        {"Contents": [{"Key": "export/table.flat.parquet"}]},
        # second pass: skip deletion
        {},
    ]
    # file found
    mock_wrangler.read_parquet.return_value = pandas.DataFrame({"A": [1, 2], "B": ["x", "y"]})
    res = db.export_table_as_parquet("table", "flat", tmp_path)
    assert res is True
    assert mock_clientobj.delete_object.call_args[1]["Key"] == "export/table.flat.parquet"

    # file not found
    mock_wrangler.read_parquet.side_effect = awswrangler.exceptions.NoFilesFound
    res = db.export_table_as_parquet("table", "flat", tmp_path)
    assert res is False


@mock.patch("botocore.client")
@mock.patch("awswrangler.s3")
def test_export_table_uses_staging_dir(mock_wrangler, mock_client, tmp_path):
    # With a staging dir set, the export bucket should be derived from it rather
    # than the workgroup's OutputLocation.
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
        s3_staging_dir="s3://override-bucket/staging",
    )
    db.connection = mock.MagicMock()
    bucket_info = {
        "WorkGroup": {
            "Configuration": {"ResultConfiguration": {"OutputLocation": "s3://testbucket/athena"}}
        }
    }
    db.connection._client.get_work_group.side_effect = [bucket_info, bucket_info]
    mock_clientobj = mock_client.ClientCreator.return_value.create_client.return_value
    mock_clientobj.list_objects_v2.side_effect = [
        # pre-UNLOAD cleanup, then post-UNLOAD cleanup
        {"Contents": [{"Key": "export/table.flat.parquet"}]},
        {"Contents": [{"Key": "export/table.flat.parquet"}]},
    ]
    mock_wrangler.read_parquet.return_value = pandas.DataFrame({"A": [1, 2], "B": ["x", "y"]})
    res = db.export_table_as_parquet("table", "flat", tmp_path)
    assert res is True
    # The export bucket should be derived from the override, not the workgroup bucket.
    assert mock_clientobj.list_objects_v2.call_args.kwargs["Bucket"] == "override-bucket"


@mock.patch("cumulus_library.databases.base.ParallelResult")
@mock.patch("cumulus_library.databases.athena.AthenaDatabaseBackend.async_cursor")
def test_parallel_execute(mock_cursor_getter, mock_result):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )
    mock_cursor = mock.MagicMock()
    mock_cursor_getter.return_value = mock_cursor
    queries = []
    future_mock = mock.MagicMock()
    cursor_returns = [(None, future_mock), (None, future_mock), (None, future_mock)]

    def mock_query_run():
        time.sleep(0.25)

    with futures.ThreadPoolExecutor(max_workers=5) as executor:
        for i in range(0, 3):
            queries.append(f"select {i} from foo")
            cursor_returns.append((i, executor.submit(mock_query_run)))
            mock_cursor.execute.side_effect = cursor_returns
        with base_utils.get_progress_bar() as progress_bar:
            task = progress_bar.add_task(
                "test queries",
                total=len(queries),
                visible=True,
            )
            db.parallel_write(queries, False, progress_bar, task)
    assert len(mock_result.call_args_list) == 3
    assert mock_result.call_args_list[0][1]["query"] == "select 0 from foo"
    assert mock_result.call_args_list[2][1]["query"] == "select 2 from foo"
    assert len(mock_cursor.execute.call_args_list) == 3
    assert mock_cursor.execute.call_args_list[0][0][0] == "select 0 from foo"
    assert mock_cursor.execute.call_args_list[2][0][0] == "select 2 from foo"


@mock.patch("botocore.client")
def test_get_async_cursor(mock_client):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )
    db.connect()
    cursor = db.async_cursor()
    assert isinstance(cursor.cursor, pyathena.async_cursor.AsyncCursor)


@pytest.mark.parametrize(
    "s3_staging_dir,expected,expect_get_workgroup_called",
    [
        # With no staging dir, the path comes from the workgroup's result configuration.
        (None, "s3://testbucket/athena", True),
        # With an explicit staging dir, we return it directly and never inspect the workgroup.
        ("s3://override-bucket/staging", "s3://override-bucket/staging", False),
    ],
)
@mock.patch("botocore.client")
def test_get_remote_path(mock_client, s3_staging_dir, expected, expect_get_workgroup_called):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
        s3_staging_dir=s3_staging_dir,
    )
    db.connection = mock.MagicMock()
    bucket_info = {
        "WorkGroup": {
            "Configuration": {"ResultConfiguration": {"OutputLocation": "s3://testbucket/athena"}}
        }
    }
    db.connection._client.get_work_group.side_effect = [bucket_info, bucket_info]
    assert db.get_remote_path() == expected
    assert db.connection._client.get_work_group.called == expect_get_workgroup_called


@pytest.mark.parametrize(
    "s3_staging_dir,env_val,expected",
    [
        # explicit value wins over the pyathena env var
        ("s3://explicit/dir", "s3://env/dir", "s3://explicit/dir"),
        # fall back to the pyathena env var when no explicit value is given
        (None, "s3://env/dir", "s3://env/dir"),
        # empty string when neither is set (workgroup config is used instead)
        (None, None, ""),
    ],
)
def test_get_s3_staging_dir(s3_staging_dir, env_val, expected):
    env = {athena.PYATHENA_AWS_ATHENA_S3_STAGING_DIR: env_val} if env_val else {}
    with mock.patch.dict(os.environ, env, clear=True):
        db = databases.AthenaDatabaseBackend(
            region="test",
            work_group="test",
            profile="test",
            schema_name="test",
            s3_staging_dir=s3_staging_dir,
        )
    assert db.s3_staging_dir == expected


@mock.patch.dict(
    os.environ,
    clear=True,
)
@mock.patch("botocore.session")
@mock.patch("pyathena.cursor.Cursor")
def test_refetch_creds_with_expired_token(mock_cursor, mock_session):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
        max_concurrent=5,
    )

    db.connection = mock.MagicMock()
    initial_cursor = mock.MagicMock(spec=athena.AthenaAsyncCursor)
    db.connection.cursor.return_value = initial_cursor
    refreshed_db_connection = mock.MagicMock()
    refreshed_cursor = refreshed_db_connection.cursor.return_value

    def db_refresh():
        db.connection = refreshed_db_connection

    with mock.patch.object(db, "_refresh_credentials", side_effect=db_refresh) as mock_refresh:
        mock_cause_error = botocore.exceptions.ClientError(
            {
                "Error": {
                    "Code": "ExpiredTokenException",
                    "Message": "The security token included in the request is expired",
                }
            },
            "StartQueryExecution",
        )
        database_error = pyathena.error.DatabaseError(*mock_cause_error.args)
        database_error.__cause__ = mock_cause_error
        initial_cursor.execute.side_effect = [database_error]
        refreshed_cursor.execute.return_value = "foo"

        assert db.cursor().execute("SELECT 1") == "foo"
        initial_cursor.execute.assert_called_once()
        refreshed_cursor.execute.assert_called_once()
        assert mock_refresh.call_count == 1


@mock.patch.dict(
    os.environ,
    clear=True,
)
@mock.patch("botocore.session")
@mock.patch("pyathena.cursor.Cursor")
def test_refetch_creds_without_expired_token(mock_cursor, mock_session):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )

    db.connection = mock.MagicMock()
    mock_cursor = db.connection.cursor.return_value

    with mock.patch.object(db, "_refresh_credentials"):
        mock_cause_error = botocore.exceptions.ClientError(
            {
                "Error": {
                    "Code": "TestException",
                    "Message": "This is a test exception",
                }
            },
            "StartQueryExecution",
        )
        database_error = pyathena.error.DatabaseError(*mock_cause_error.args)
        database_error.__cause__ = mock_cause_error
        mock_cursor.execute.side_effect = [database_error, "foo"]
        with pytest.raises(pyathena.error.DatabaseError):
            db.cursor().execute("SELECT 1")


@mock.patch("boto3.Session.get_credentials", return_value=None)
def test_connect_without_credentials(mock_get_creds):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )

    db.connection = mock.MagicMock()

    with pytest.raises(errors.AWSError):
        db.connect()


@mock.patch("pyathena.cursor.Cursor")
def test_refetch_creds_without_exception(mock_cursor):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )

    db.connection = mock.MagicMock()
    mock_cursor = db.connection.cursor.return_value

    with mock.patch.object(db, "_refresh_credentials"):
        mock_cursor.execute.side_effect = [None]
        assert db.cursor().execute("SELECT 1") is None


@mock.patch("pyathena.cursor.Cursor")
def test_refetch_creds_with_unrelated_exception(mock_cursor):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )

    db.connection = mock.MagicMock()
    mock_cursor = db.connection.cursor.return_value

    with mock.patch.object(db, "_refresh_credentials") as mock_refresh:
        mock_cause_error = botocore.exceptions.NoRegionError()
        database_error = pyathena.error.DatabaseError(str(mock_cause_error))
        database_error.__cause__ = mock_cause_error
        mock_cursor.execute.side_effect = [database_error, "foo"]
        with pytest.raises(pyathena.error.DatabaseError):
            db.cursor().execute("SELECT 1")

    mock_refresh.assert_not_called()


@mock.patch("pyathena.cursor.Cursor")
def test_refetch_creds_with_bare_database_error(mock_cursor):
    db = databases.AthenaDatabaseBackend(
        region="test",
        work_group="test",
        profile="test",
        schema_name="test",
    )

    db.connection = mock.MagicMock()
    mock_cursor = db.connection.cursor.return_value

    with mock.patch.object(db, "_refresh_credentials") as mock_refresh:
        mock_cursor.execute.side_effect = [pyathena.error.DatabaseError("Table Not Found"), "foo"]
        with pytest.raises(pyathena.error.DatabaseError):
            db.cursor().execute("SELECT 1")

    mock_refresh.assert_not_called()


@mock.patch.dict(
    os.environ,
    {"AWS_CONFIG_FILE": "/no/creds", "AWS_SHARED_CREDENTIALS_FILE": "no/shared/creds"},
    clear=True,
)
@mock.patch("botocore.credentials.InstanceMetadataFetcher.retrieve_iam_role_credentials")
@responses.activate
def test_ec2_refresh_creds_with_instance_role(mock_metadata_fetcher):
    mock_metadata_fetcher.side_effect = []


@mock.patch.dict(
    os.environ,
    clear=True,
)
@pytest.mark.parametrize("status,expected", [(200, "us-west-1"), (404, None)])
@mock.patch("botocore.session")
@responses.activate
def test_iid_lookup(mock_session, status, expected):
    responses.add(
        responses.PUT,
        f"{athena.IID_BASE_URL}/api/token",
        body="token",
        match=[responses.matchers.header_matcher({"X-aws-ec2-metadata-token-ttl-seconds": "60"})],
        status=status,
    )
    responses.add(
        responses.GET,
        f"{athena.IID_BASE_URL}/dynamic/instance-identity/document",
        json={
            "accountId": "123456789012",
            "architecture": "arm64",
            "availabilityZone": "us-west-1b",
            "billingProducts": ["ab-12345678"],
            "devpayProductCodes": None,
            "marketplaceProductCodes": None,
            "imageId": "ami-12345667890abcdef",
            "instanceId": "i-12345667890abcdef",
            "instanceType": "t4g.micro",
            "kernelId": None,
            "pendingTime": "2026-01-01T00:00:00Z",
            "privateIp": "1.1.1.1",
            "ramdiskId": None,
            "region": "us-west-1",
            "version": "2017-09-30",
        },
        match=[responses.matchers.header_matcher({"X-aws-ec2-metadata-token": "token"})],
        status=200,
    )
    db = databases.AthenaDatabaseBackend(
        region=None,
        work_group="test",
        profile="test",
        schema_name="test",
    )
    db.connect()
    assert db.region == expected


@mock.patch("cumulus_library.databases.athena.AthenaDatabaseBackend.AthenaCursorWrapper.execute")
@mock.patch("botocore.session")
def test_iceberg_location(mock_session, mock_execute, tmp_path):
    db_config.db_type = "athena"
    manifest_dict = {
        "study_prefix": "study",
        "stages": {
            "stage_1": [
                {
                    "type": "build:serial",
                    "label": "action 1",
                    "files": ["foo.sql", "bar.sql"],
                },
            ]
        },
    }
    conftest.write_toml(tmp_path, manifest_dict)
    for file in ("foo.sql", "bar.sql"):
        with open(tmp_path / file, "w") as f:
            f.write("SELECT * FROM foo")
    manifest = study_manifest.StudyManifest(tmp_path)
    with mock.patch.dict(os.environ, {}, clear=True):
        db = databases.AthenaDatabaseBackend(
            region="test", work_group="test", profile="test", schema_name="test"
        )
    db.connect()
    db.get_remote_path = mock.MagicMock()
    db.get_remote_path.return_value = "s3://bucket/"
    config = base_utils.StudyConfig(schema="schema", db=db)
    ptb = protected_table_builder.ProtectedTableBuilder()
    ptb.execute_queries(config, manifest)
    assert mock_execute.call_args_list[-1][0][0] == (
        """CREATE TABLE IF NOT EXISTS `schema`.`study__lib_build_source` (
    `stage` string,
    `name` string,
    `type` string
)
LOCATION 's3://bucket/iceberg/schema/study/build_source'
TBLPROPERTIES ('table_type' = 'ICEBERG');"""
    )
