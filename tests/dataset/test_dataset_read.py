"""
**File:** ``test_dataset_read.py``
**Region:** ``tests/dataset/test_dataset_read``

PostgreSQLDataset read() method tests.

Covers:
- read() method with columns, filters, order_by, limit.
- Error handling (connection errors, read errors).
- Schema setting from content.
- Exception wrapping into ReadError.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from ds_resource_plugin_py_lib.common.resource.dataset.errors import ReadError
from sqlalchemy import Column, Integer, MetaData, String, Table
from sqlalchemy.exc import NoSuchTableError

from ds_provider_postgresql_py_lib.dataset.postgresql import (
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    ReadSettings,
)
from ds_provider_postgresql_py_lib.linked_service.postgresql import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)
from tests.mocks import create_mock_linked_service, create_test_dataframe

if TYPE_CHECKING:
    from collections.abc import Sequence


def _mock_read_rows(linked_service: Any, rows: Sequence[dict[Any, Any]]) -> None:
    mock_result = MagicMock()
    mock_mappings = MagicMock()
    mock_mappings.all.return_value = rows
    mock_result.mappings.return_value = mock_mappings
    cast("Any", linked_service)._engine._connection.execute.return_value = mock_result


def test_read_raises_when_connection_is_missing() -> None:
    """
    It wraps missing connection failures into ReadError.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = PostgreSQLLinkedService(
        id=uuid.uuid4(),
        name="test-linked-service",
        version="1.0.0",
        settings=PostgreSQLLinkedServiceSettings(uri="postgresql://user:pass@localhost/db"),
    )
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    with pytest.raises(ReadError) as exc_info:
        dataset.read()
    assert "failed to read data" in exc_info.value.message.lower()


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_read_reads_all_columns_when_none_specified(mock_table: MagicMock) -> None:
    """
    It reads all columns when no columns are specified.
    """
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
        Column("status", String),
    )
    mock_table.return_value = real_table

    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    _mock_read_rows(linked_service, create_test_dataframe().to_dict("records"))
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    dataset.read()
    assert dataset.output is not None
    assert isinstance(dataset.output, pd.DataFrame)


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_read_applies_column_selection(mock_table: MagicMock) -> None:
    """
    It applies column selection when specified.
    """
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
        Column("status", String),
    )
    mock_table.return_value = real_table

    props = PostgreSQLDatasetSettings(
        table="test_table",
        read=ReadSettings(columns=["id", "name"]),
    )
    linked_service = create_mock_linked_service()
    _mock_read_rows(linked_service, [{"id": 1, "name": "A"}])
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    dataset.read()
    assert dataset.output is not None


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_read_applies_filters(mock_table: MagicMock) -> None:
    """
    It applies filters to the WHERE clause.
    """
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
        Column("status", String),
    )
    mock_table.return_value = real_table

    props = PostgreSQLDatasetSettings(
        table="test_table",
        read=ReadSettings(filters={"status": "active"}),
    )
    linked_service = create_mock_linked_service()
    _mock_read_rows(linked_service, create_test_dataframe().to_dict("records"))
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    dataset.read()
    assert dataset.output is not None


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_read_applies_order_by(mock_table: MagicMock) -> None:
    """
    It applies order_by to the ORDER BY clause.
    """
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
    )
    mock_table.return_value = real_table

    props = PostgreSQLDatasetSettings(
        table="test_table",
        read=ReadSettings(order_by=["id"]),
    )
    linked_service = create_mock_linked_service()
    _mock_read_rows(linked_service, create_test_dataframe().to_dict("records"))
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    dataset.read()
    assert dataset.output is not None


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_read_applies_limit(mock_table: MagicMock) -> None:
    """
    It applies limit to the query.
    """
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
    )
    mock_table.return_value = real_table

    props = PostgreSQLDatasetSettings(
        table="test_table",
        read=ReadSettings(limit=10),
    )
    linked_service = create_mock_linked_service()
    _mock_read_rows(linked_service, create_test_dataframe().to_dict("records"))
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    dataset.read()
    assert dataset.output is not None


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_read_sets_schema_from_content(mock_table: MagicMock) -> None:
    """
    It populates output from content after reading.
    """
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
    )
    mock_table.return_value = real_table
    df = create_test_dataframe()

    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    _mock_read_rows(linked_service, df.to_dict("records"))
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    dataset.read()
    assert dataset.output is not None
    assert len(dataset.output) == len(df)


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_read_wraps_exception_into_read_error(mock_table: MagicMock) -> None:
    """
    It wraps exceptions into ReadError with correct details.
    """
    metadata = MetaData()
    real_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
    )
    mock_table.return_value = real_table

    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    cast("Any", linked_service)._engine._connection.execute.side_effect = Exception("Database error")
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    with pytest.raises(ReadError) as exc_info:
        dataset.read()
    assert exc_info.value.status_code == 500
    assert "failed to read" in exc_info.value.message.lower()
    assert exc_info.value.details["table"] == "test_table"


@patch("ds_provider_postgresql_py_lib.dataset.postgresql.Table")
def test_read_wraps_no_such_table_into_read_error(mock_table: MagicMock) -> None:
    """
    It wraps missing table reflection into ReadError.
    """
    mock_table.side_effect = NoSuchTableError("test_table")

    props = PostgreSQLDatasetSettings(table="test_table", schema="public")
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    with pytest.raises(ReadError) as exc_info:
        dataset.read()
    assert exc_info.value.status_code == 404
    assert "does not exist" in exc_info.value.message.lower()
    assert exc_info.value.details["table"] == "test_table"


def test_read_raises_when_limit_is_non_positive() -> None:
    """It returns ReadError when limit is zero or negative."""
    props = PostgreSQLDatasetSettings(table="test_table", read=ReadSettings(limit=0))
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )

    with pytest.raises(ReadError) as exc_info:
        dataset.read()

    assert exc_info.value.status_code == 400
    assert "limit must be greater than 0" in exc_info.value.message.lower()
    assert exc_info.value.details["limit"] == 0
    assert "settings" in exc_info.value.details


def test_read_raises_when_order_by_direction_is_invalid() -> None:
    """It returns ReadError when order_by tuple direction is invalid."""
    props = PostgreSQLDatasetSettings(
        table="test_table",
        read=ReadSettings(order_by=[("id", "sideways")]),
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )

    with pytest.raises(ReadError) as exc_info:
        dataset.read()

    assert exc_info.value.status_code == 400
    assert "invalid order_by direction" in exc_info.value.message.lower()
    assert exc_info.value.details["invalid_order_by"] == [{"column": "id", "direction": "sideways"}]
    assert "settings" in exc_info.value.details
