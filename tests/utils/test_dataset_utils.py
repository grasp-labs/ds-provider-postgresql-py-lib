"""
**File:** ``test_dataset_utils.py``
**Region:** ``tests/utils/test_dataset_utils``

Dataset utility helper tests.

Covers:
- Identity column validation helpers.
- Duplicate identity detection.
- Row conversion and output ordering helpers.
- Pandas dtype to SQLAlchemy mapping fallback.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pytest
from ds_resource_plugin_py_lib.common.resource.errors import ValidationError
from sqlalchemy import Column, Integer, MetaData, String, Table

from ds_provider_postgresql_py_lib.utils.dataset_identity import (
    validate_duplicate_identity_rows,
    validate_identity_columns,
)
from ds_provider_postgresql_py_lib.utils.dataset_rows import execute_returning_rows, output_from_rows
from ds_provider_postgresql_py_lib.utils.dataset_types import pandas_dtype_to_sqlalchemy


def test_validate_identity_columns_raises_when_missing_in_input() -> None:
    """It raises ValidationError when identity columns are absent from input."""
    table = Table(
        "test_table",
        MetaData(),
        Column("id", Integer),
        Column("name", String),
    )
    content = pd.DataFrame([{"name": "A"}])

    with pytest.raises(ValidationError) as exc_info:
        validate_identity_columns(table=table, identity_columns=["id"], content=content)

    assert "missing identity columns in input" in exc_info.value.message.lower()
    assert exc_info.value.details["missing_columns"] == ["id"]


def test_validate_identity_columns_raises_when_missing_in_table() -> None:
    """It raises ValidationError when identity columns are absent from table."""
    table = Table(
        "test_table",
        MetaData(),
        Column("id", Integer),
        Column("name", String),
    )
    content = pd.DataFrame([{"id": 1, "name": "A", "missing": "x"}])

    with pytest.raises(ValidationError) as exc_info:
        validate_identity_columns(table=table, identity_columns=["missing"], content=content)

    assert "do not exist in target table" in exc_info.value.message.lower()
    assert exc_info.value.details["missing_columns"] == ["missing"]


def test_validate_duplicate_identity_rows_raises_with_duplicate_count() -> None:
    """It raises ValidationError and reports duplicate row count."""
    content = pd.DataFrame([{"id": 1, "name": "A"}, {"id": 1, "name": "B"}])

    with pytest.raises(ValidationError) as exc_info:
        validate_duplicate_identity_rows(content=content, identity_columns=["id"])

    assert "duplicate identity rows found" in exc_info.value.message.lower()
    assert exc_info.value.details["identity_columns"] == ["id"]
    assert exc_info.value.details["duplicate_count"] == 2


def test_execute_returning_rows_returns_dict_rows() -> None:
    """It converts mapping rows returned by SQLAlchemy into dictionaries."""
    conn = MagicMock()
    stmt = MagicMock()
    conn.execute.return_value.mappings.return_value.all.return_value = [{"id": 1, "name": "A"}]

    rows = execute_returning_rows(conn=conn, stmt=stmt)

    conn.execute.assert_called_once_with(stmt)
    assert rows == [{"id": 1, "name": "A"}]


def test_output_from_rows_respects_table_column_order() -> None:
    """It returns a dataframe aligned to reflected table column order."""
    table = Table(
        "test_table",
        MetaData(),
        Column("id", Integer),
        Column("name", String),
    )
    rows = [{"name": "A", "id": 1}]

    output = output_from_rows(table=table, rows=rows)

    assert list(output.columns) == ["id", "name"]
    assert output.to_dict("records") == [{"id": 1, "name": "A"}]


def test_pandas_dtype_to_sqlalchemy_falls_back_to_string() -> None:
    """It maps unknown pandas dtypes to SQLAlchemy String."""
    dtypes = pd.Series({"payload": object})

    mapping = pandas_dtype_to_sqlalchemy(dtypes)

    assert str(mapping["payload"]) == "VARCHAR(255)"
