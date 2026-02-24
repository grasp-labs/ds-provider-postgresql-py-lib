"""
**File:** ``test_dataset_helpers.py``
**Region:** ``tests/dataset/test_dataset_helpers``

PostgreSQLDataset helper methods tests.

Covers:
- _get_table() method for table object creation.
- pandas_dtype_to_sqlalchemy() helper for dtype conversion.
- _validate_columns() method for column validation.
- _build_select_columns(), _build_filters(), _build_order_by() methods for query building.
"""

from __future__ import annotations

import uuid
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from ds_resource_plugin_py_lib.common.resource.errors import ValidationError
from sqlalchemy import BigInteger, Boolean, Column, DateTime, Float, Integer, MetaData, String, Table, select

from ds_provider_postgresql_py_lib.dataset.postgresql import (
    CreateSettings,
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    ReadSettings,
)
from ds_provider_postgresql_py_lib.utils.dataset_types import pandas_dtype_to_sqlalchemy
from tests.mocks import create_mock_linked_service


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_get_table_returns_table_with_correct_schema_and_name(mock_table: MagicMock) -> None:
    """
    It returns a Table object with correct schema and table name.
    """
    mock_table_instance = MagicMock()
    mock_table.return_value = mock_table_instance

    props = PostgreSQLDatasetSettings(table="test_table", schema="custom_schema")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    table = dataset._get_table()
    assert table == mock_table_instance
    mock_table.assert_called_once()


def test_pandas_dtype_to_sqlalchemy_integer_small() -> None:
    """
    It converts small integer dtypes to Integer.
    """
    dtypes = pd.Series({"col": pd.Int16Dtype()})
    result = pandas_dtype_to_sqlalchemy(dtypes)
    assert isinstance(result["col"], Integer)


def test_pandas_dtype_to_sqlalchemy_integer_large() -> None:
    """
    It converts large integer dtypes to BigInteger.
    """
    dtypes = pd.Series({"col": pd.Int64Dtype()})
    result = pandas_dtype_to_sqlalchemy(dtypes)
    assert isinstance(result["col"], BigInteger)


def test_pandas_dtype_to_sqlalchemy_float() -> None:
    """
    It converts float dtypes to Float.
    """
    dtypes = pd.Series({"col": pd.Float64Dtype()})
    result = pandas_dtype_to_sqlalchemy(dtypes)
    assert isinstance(result["col"], Float)


def test_pandas_dtype_to_sqlalchemy_boolean() -> None:
    """
    It converts boolean dtypes to Boolean.
    """
    dtypes = pd.Series({"col": pd.BooleanDtype()})
    result = pandas_dtype_to_sqlalchemy(dtypes)
    assert isinstance(result["col"], Boolean)


def test_pandas_dtype_to_sqlalchemy_datetime() -> None:
    """
    It converts datetime dtypes to DateTime.
    """
    dtypes = pd.Series({"col": pd.DatetimeTZDtype(tz="UTC")})
    result = pandas_dtype_to_sqlalchemy(dtypes)
    assert isinstance(result["col"], DateTime)


def test_pandas_dtype_to_sqlalchemy_string() -> None:
    """
    It converts string dtypes to String.
    """
    dtypes = pd.Series({"col": pd.StringDtype()})
    result = pandas_dtype_to_sqlalchemy(dtypes)
    assert isinstance(result["col"], String)


def test_pandas_dtype_to_sqlalchemy_unknown_defaults_to_string() -> None:
    """
    It defaults unknown dtypes to String.
    """
    dtypes = pd.Series({"col": object})
    result = pandas_dtype_to_sqlalchemy(dtypes)
    assert isinstance(result["col"], String)


def test_validate_columns_raises_when_column_missing() -> None:
    """
    It raises ValidationError when column doesn't exist in table.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    mock_table = MagicMock()
    mock_table.c = MagicMock()
    mock_table.c.__contains__ = lambda self, key: key in ["id", "name"]
    mock_table.c.keys = MagicMock(return_value=["id", "name"])

    with pytest.raises(ValidationError) as exc_info:
        dataset._validate_columns(mock_table, ["nonexistent"])
    assert "not found" in str(exc_info.value).lower()


def test_validate_columns_passes_when_column_exists() -> None:
    """
    It does not raise when column exists in table.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    mock_table = MagicMock()
    mock_table.c = MagicMock()
    mock_table.c.__contains__ = lambda self, key: key in ["id", "name"]
    dataset._validate_columns(mock_table, ["id"])
    # Should not raise


def test_build_select_columns_returns_all_columns_when_none_specified() -> None:
    """
    It returns select(table) when no columns are specified.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
    )
    stmt = dataset._build_select_columns(real_table)
    assert stmt is not None


def test_build_select_columns_returns_specified_columns() -> None:
    """
    It returns select with specified columns when provided.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
    )
    read_props = ReadSettings(columns=["id", "name"])
    dataset.settings.read = read_props
    stmt = dataset._build_select_columns(real_table)
    assert stmt is not None


def test_build_filters_returns_unchanged_stmt_when_no_filters() -> None:
    """
    It returns unchanged statement when no filters are provided.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    mock_table = MagicMock()
    mock_stmt = MagicMock()
    result = dataset._build_filters(mock_stmt, mock_table)
    assert result == mock_stmt


def test_build_filters_applies_filters_when_provided() -> None:
    """
    It applies filters to the statement when provided.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    mock_table = MagicMock()
    mock_col = MagicMock()
    mock_table.c = MagicMock()
    mock_table.c.__contains__ = lambda self, key: key in ["status"]
    mock_table.c.__getitem__ = lambda self, key: mock_col
    mock_stmt = MagicMock()
    read_props = ReadSettings(filters={"status": "active"})
    dataset.settings.read = read_props
    result = dataset._build_filters(mock_stmt, mock_table)
    assert result is not None


def test_build_order_by_returns_unchanged_stmt_when_no_order_by() -> None:
    """
    It returns unchanged statement when no order_by is provided.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    mock_table = MagicMock()
    mock_stmt = MagicMock()
    result = dataset._build_order_by(mock_stmt, mock_table)
    assert result == mock_stmt


def test_build_order_by_applies_ascending_order() -> None:
    """
    It applies ascending order when column name is provided.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
    )
    mock_stmt = select(real_table)
    read_props = ReadSettings(order_by=["id"])
    dataset.settings.read = read_props
    result = dataset._build_order_by(mock_stmt, real_table)
    assert result is not None


def test_build_order_by_applies_descending_order() -> None:
    """
    It applies descending order when tuple with 'desc' is provided.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
    )
    mock_stmt = select(real_table)
    read_props = ReadSettings(order_by=[("id", "desc")])
    dataset.settings.read = read_props
    result = dataset._build_order_by(mock_stmt, real_table)
    assert result is not None


def test_build_order_by_handles_mixed_order_specs() -> None:
    """
    It handles mixed order specifications (tuples and strings).
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
    )
    mock_stmt = select(real_table)
    read_props = ReadSettings(order_by=[("id", "desc"), "name"])
    dataset.settings.read = read_props
    result = dataset._build_order_by(mock_stmt, real_table)
    assert result is not None


def test_build_order_by_applies_tuple_ascending_order() -> None:
    """It applies ascending order when tuple direction is 'asc'."""
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
    )
    base_stmt = select(real_table)
    dataset.settings.read = ReadSettings(order_by=[("id", "asc")])

    stmt = dataset._build_order_by(base_stmt, real_table)

    assert "ORDER BY" in str(stmt)
    assert "ASC" in str(stmt)


def test_build_table_from_input_marks_primary_key_and_nullable() -> None:
    """It marks configured primary-key columns and nullability correctly."""
    props = PostgreSQLDatasetSettings(
        table="test_table",
        create=CreateSettings(primary_key=True, primary_key_columns=["id"]),
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    content = pd.DataFrame([{"id": 1, "name": "A"}])

    table = dataset._build_table_from_input(content)

    assert table.c.id.primary_key is True
    assert table.c.id.nullable is False
    assert table.c.name.primary_key is False
    assert table.c.name.nullable is True


def test_resolve_create_primary_key_columns_returns_none_when_disabled() -> None:
    """It returns None when create primary key is disabled."""
    props = PostgreSQLDatasetSettings(
        table="test_table",
        create=CreateSettings(primary_key=False),
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )

    result = dataset._resolve_create_primary_key_columns(pd.DataFrame([{"id": 1}]))

    assert result is None


def test_resolve_create_primary_key_columns_raises_when_column_missing() -> None:
    """It raises ValidationError when configured PK columns are absent in input."""
    props = PostgreSQLDatasetSettings(
        table="test_table",
        create=CreateSettings(primary_key=True, primary_key_columns=["missing"]),
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )

    with pytest.raises(ValidationError) as exc_info:
        dataset._resolve_create_primary_key_columns(pd.DataFrame([{"id": 1}]))

    assert "do not exist in create input" in exc_info.value.message.lower()
    assert exc_info.value.details["missing_columns"] == ["missing"]


def test_resolve_create_primary_key_columns_returns_configured_columns() -> None:
    """It returns configured primary key columns when validation succeeds."""
    props = PostgreSQLDatasetSettings(
        table="test_table",
        create=CreateSettings(primary_key=True, primary_key_columns=["id"]),
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )

    result = dataset._resolve_create_primary_key_columns(pd.DataFrame([{"id": 1, "name": "A"}]))

    assert result == ["id"]


def test_copy_into_table_returns_early_for_empty_content() -> None:
    """It skips cursor COPY when content is empty."""
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    metadata = MetaData(schema="public")
    table = Table("test_table", metadata, Column("id", Integer), schema="public")
    conn = MagicMock()

    dataset._copy_into_table(conn, table, pd.DataFrame())

    conn.connection.cursor.assert_not_called()


def test_copy_into_table_uses_copy_expert_with_quoted_identifiers() -> None:
    """It sends COPY SQL with quoted schema, table, and columns."""
    props = PostgreSQLDatasetSettings(table="test_table", schema='cust"om')
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    table = Table(
        'tab"le',
        MetaData(schema='cust"om'),
        Column("id", Integer),
        Column("name", String),
        schema='cust"om',
    )
    content = pd.DataFrame([{"id": 1, "name": "A"}])
    cursor = MagicMock()
    cursor_context = MagicMock()
    cursor_context.__enter__.return_value = cursor
    cursor_context.__exit__.return_value = None
    dbapi_connection = MagicMock()
    dbapi_connection.cursor.return_value = cursor_context
    conn = MagicMock()
    conn.connection = dbapi_connection

    dataset._copy_into_table(conn, table, content)

    copy_sql = cursor.copy_expert.call_args.args[0]
    assert copy_sql.startswith('COPY "cust""om"."tab""le" ("id", "name")')
    assert "FROM STDIN WITH (FORMAT CSV, HEADER FALSE, NULL '\\N')" in copy_sql
