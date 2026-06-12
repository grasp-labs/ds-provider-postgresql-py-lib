"""
**File:** ``test_dataset_create.py``
**Region:** ``tests/dataset/test_dataset_create``

PostgreSQLDataset create() method tests.

Covers:
- create() method with additive insert behavior.
- Error handling (connection errors, empty content).
- Schema and table creation behavior.
- Exception wrapping into WriteError.
"""

from __future__ import annotations

import uuid
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from ds_resource_plugin_py_lib.common.resource.dataset.errors import CreateError

from ds_provider_postgresql_py_lib.dataset.postgresql import (
    CreateSettings,
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
)
from ds_provider_postgresql_py_lib.linked_service.postgresql import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)
from tests.mocks import create_mock_linked_service, create_test_dataframe


def test_create_raises_when_connection_is_missing() -> None:
    """
    It wraps missing connection failures in CreateError.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = PostgreSQLLinkedService(
        id=uuid.uuid4(),
        name="test-linked-service",
        version="1.0.0",
        settings=PostgreSQLLinkedServiceSettings(
            uri="postgresql://user:pass@localhost/db",
        ),
    )
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    dataset.input = create_test_dataframe()
    with pytest.raises(CreateError) as exc_info:
        dataset.create()
    assert "connection has not been established" in exc_info.value.message.lower()


def test_create_noop_when_input_is_empty() -> None:
    """
    It no-ops when input is empty.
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
    dataset.input = pd.DataFrame()
    dataset.create()
    assert dataset.output is not None
    assert dataset.output.empty


def test_create_noop_when_input_is_none() -> None:
    """
    It no-ops when input is None.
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
    dataset.input = cast("Any", None)
    dataset.create()
    assert dataset.output is not None
    assert dataset.output.empty


def test_create_writes_data_when_table_exists() -> None:
    """
    It inserts data into an existing table.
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
    df = create_test_dataframe()
    dataset.input = df
    mock_table = MagicMock()
    dataset._get_table = MagicMock(return_value=mock_table)  # type: ignore[method-assign]
    dataset._copy_into_table = MagicMock()  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = True

    with patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector):
        dataset.create()
    dataset._copy_into_table.assert_called_once()  # type: ignore[attr-defined]
    call_args = dataset._copy_into_table.call_args[0]  # type: ignore[attr-defined]
    assert call_args[0] == cast("Any", linked_service)._engine._connection
    assert call_args[1] == mock_table
    assert cast("pd.DataFrame", call_args[2]).equals(df)


def test_create_inserts_when_table_exists_with_default_settings() -> None:
    """
    It inserts data when table exists using default settings.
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
    df = create_test_dataframe()
    dataset.input = df
    mock_table = MagicMock()
    dataset._get_table = MagicMock(return_value=mock_table)  # type: ignore[method-assign]
    dataset._copy_into_table = MagicMock()  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = True
    with patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector):
        dataset.create()
    dataset._copy_into_table.assert_called_once()  # type: ignore[attr-defined]
    call_args = dataset._copy_into_table.call_args[0]  # type: ignore[attr-defined]
    assert call_args[0] == cast("Any", linked_service)._engine._connection
    assert call_args[1] == mock_table
    assert cast("pd.DataFrame", call_args[2]).equals(df)


def test_create_creates_table_when_missing() -> None:
    """
    It builds and creates a table when target table is missing.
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
    df = create_test_dataframe()
    dataset.input = df
    mock_table = MagicMock()
    dataset._build_table_from_input = MagicMock(return_value=mock_table)  # type: ignore[method-assign]
    dataset._copy_into_table = MagicMock()  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = False

    with patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector):
        dataset.create()
    dataset._build_table_from_input.assert_called_once()  # type: ignore[attr-defined]
    build_call_args = dataset._build_table_from_input.call_args[0]  # type: ignore[attr-defined]
    assert cast("pd.DataFrame", build_call_args[0]).equals(df)
    mock_table.create.assert_called_once_with(bind=cast("Any", linked_service)._engine._connection)
    dataset._copy_into_table.assert_called_once()  # type: ignore[attr-defined]
    copy_call_args = dataset._copy_into_table.call_args[0]  # type: ignore[attr-defined]
    assert copy_call_args[0] == cast("Any", linked_service)._engine._connection
    assert copy_call_args[1] == mock_table
    assert cast("pd.DataFrame", copy_call_args[2]).equals(df)


def test_create_uses_custom_schema() -> None:
    """
    It checks table existence against the configured custom schema.
    """
    props = PostgreSQLDatasetSettings(
        table="test_table",
        schema="custom_schema",
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    df = create_test_dataframe()
    dataset.input = df
    dataset._build_table_from_input = MagicMock()  # type: ignore[method-assign]
    dataset._copy_into_table = MagicMock()  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = False

    with patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector):
        dataset.create()

    mock_inspector.has_table.assert_called_once_with("test_table", schema="custom_schema")
    dataset._build_table_from_input.assert_called_once()  # type: ignore[attr-defined]
    dataset._copy_into_table.assert_called_once()  # type: ignore[attr-defined]


def test_create_raises_when_primary_key_columns_missing() -> None:
    """
    It raises CreateError when primary_key is enabled without columns.
    """
    props = PostgreSQLDatasetSettings(
        table="test_table",
        create=CreateSettings(primary_key=True),
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )
    dataset.input = create_test_dataframe()
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = False

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector),
        pytest.raises(CreateError) as exc_info,
    ):
        dataset.create()
    assert exc_info.value.status_code == 400
    assert "primary key columns" in exc_info.value.message.lower()


def test_create_builds_table_when_primary_key_enabled() -> None:
    """
    It builds a table when primary_key is enabled.
    """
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
    df = create_test_dataframe()
    dataset.input = df
    mock_table = MagicMock()
    dataset._build_table_from_input = MagicMock(return_value=mock_table)  # type: ignore[method-assign]
    dataset._copy_into_table = MagicMock()  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = False

    with patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector):
        dataset.create()

    dataset._build_table_from_input.assert_called_once()  # type: ignore[attr-defined]
    call_args = dataset._build_table_from_input.call_args  # type: ignore[attr-defined]
    built_input = cast("Any", call_args.args[0])
    assert built_input.to_dict("records") == df.to_dict("records")
    assert call_args.kwargs == {}


def test_create_wraps_exception_into_write_error() -> None:
    """
    It wraps backend write failures into CreateError with details.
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
    df = create_test_dataframe()
    dataset.input = df
    mock_table = MagicMock()
    dataset._get_table = MagicMock(return_value=mock_table)  # type: ignore[method-assign]
    dataset._copy_into_table = MagicMock(side_effect=Exception("Database error"))  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = True

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector),
        pytest.raises(CreateError) as exc_info,
    ):
        dataset.create()
    assert exc_info.value.status_code == 500
    assert "failed to write" in exc_info.value.message.lower()
    assert exc_info.value.details["table"] == "test_table"


def test_create_error_truncates_large_sqlalchemy_exception_text() -> None:
    """
    It avoids copying unbounded SQL/parameter payloads into errors and logs.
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
    dataset.input = pd.DataFrame({"id": [1], "description": ["x" * 10]})
    long_exception_text = "INSERT INTO table VALUES " + ("x" * 5000)
    dataset._get_table = MagicMock(return_value=MagicMock())  # type: ignore[method-assign]
    dataset._copy_into_table = MagicMock(side_effect=RuntimeError(long_exception_text))  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = True

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector),
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.logger") as mock_logger,
        pytest.raises(CreateError) as exc_info,
    ):
        dataset.create()

    assert len(exc_info.value.message) < 900
    assert "truncated" in exc_info.value.message
    assert "x" * 3000 not in exc_info.value.message
    logged_message = mock_logger.error.call_args_list[-1].args[1]
    assert len(logged_message) <= 800
    assert "x" * 3000 not in logged_message


def test_create_error_removes_sqlalchemy_sql_payload() -> None:
    """
    It strips SQLAlchemy's rendered SQL/parameter section from CreateError.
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
    dataset.input = pd.DataFrame({"id": [1], "description": ["x" * 10]})
    exception_text = "driver failed before SQL [SQL: INSERT INTO table VALUES ('secret')] [parameters: ('secret',)]"
    dataset._get_table = MagicMock(return_value=MagicMock())  # type: ignore[method-assign]
    dataset._copy_into_table = MagicMock(side_effect=RuntimeError(exception_text))  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = True

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector),
        pytest.raises(CreateError) as exc_info,
    ):
        dataset.create()

    assert "driver failed before SQL" in exc_info.value.message
    assert "INSERT INTO" not in exc_info.value.message
    assert "parameters" not in exc_info.value.message
