from contextlib import nullcontext as does_not_raise
from datetime import datetime

import pytest
import time_machine

from cumulus_library import (
    __version__,
    base_utils,
    enums,
    errors,
    log_utils,
    study_manifest,
)
from cumulus_library.template_sql import base_templates, sql_utils


@time_machine.travel("2024-01-01T00:00:00Z")
@pytest.mark.parametrize(
    "schema,study,status,message,expects,raises",
    [
        (
            "main",
            "study_valid",
            enums.LogStatuses.STARTED,
            None,
            ("study_valid", __version__, "started", datetime(2024, 1, 1, 0, 0), None),
            does_not_raise(),
        ),
        (
            "main",
            "study_valid",
            "info",
            "status",
            ("study_valid", __version__, "info", datetime(2024, 1, 1, 0, 0), "status"),
            does_not_raise(),
        ),
        (
            "main",
            "study_dedicated_schema",
            "error",
            None,
            (
                "study_dedicated_schema",
                __version__,
                "error",
                datetime(2024, 1, 1, 0, 0),
                None,
            ),
            does_not_raise(),
        ),
        (
            "main",
            "study_valid",
            "invalid_type",
            None,
            None,
            pytest.raises(errors.CumulusLibraryError),
        ),
    ],
)
def test_transactions(mock_db, schema, study, status, message, expects, raises):
    with raises:
        cursor = mock_db.cursor()
        table = sql_utils.TransactionsTable()
        config = base_utils.StudyConfig(db=mock_db, schema="main")
        manifest = study_manifest.StudyManifest(f"./tests/test_data/{study}/")
        if manifest.get_dedicated_schema():
            schema = manifest.get_dedicated_schema()
            table_name = table.name
            cursor.execute(f"create schema {schema}")
        else:
            table_name = f"{manifest.get_study_prefix()}__{table.name}"
        query = base_templates.get_ctas_empty_query(
            schema_name=schema,
            table_name=table_name,
            table_cols=table.columns,
            table_cols_types=table.column_types,
        )
        cursor.execute(query)
        log_utils.log_transaction(
            config=config,
            manifest=manifest,
            status=status,
            message=message,
        )
        log = cursor.execute(f"select * from {schema}.{table_name}").fetchone()
        assert log == expects
