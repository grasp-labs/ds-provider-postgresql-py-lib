"""
PostgreSQLDataset purge() method tests.

Covers:
- content-only purge via DELETE.
- optional table drop with and without CASCADE.
- error wrapping into PurgeError.
"""

from __future__ import annotations

import uuid
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest
from ds_resource_plugin_py_lib.common.resource.dataset.errors import PurgeError
from sqlalchemy import Column, Integer, MetaData, String, Table

from ds_provider_postgresql_py_lib.dataset.postgresql import (
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    PurgeSettings,
)
from tests.mocks import create_mock_linked_service


def test_purge_deletes_content_by_default() -> None:
    """
    It deletes table content when drop_table is not enabled.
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
    mock_table = Table(
        "test_table",
        metadata,
        Column("id", Integer),
        Column("name", String),
    )
    dataset._get_table = MagicMock(return_value=mock_table)  # type: ignore[method-assign]

    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = True

    with patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector):
        dataset.purge()

    execute_calls = cast("Any", linked_service)._engine._connection.execute.call_args_list
    assert len(execute_calls) == 1
    stmt = execute_calls[0][0][0]
    assert "DELETE FROM" in str(stmt)
    mock_inspector.has_table.assert_called_once_with("test_table", schema="public")


def test_purge_noops_when_table_is_missing_and_drop_table_is_false() -> None:
    """
    It no-ops when purging content and table does not exist.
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
    dataset._get_table = MagicMock(side_effect=AssertionError("_get_table should not be called"))  # type: ignore[method-assign]
    mock_inspector = MagicMock()
    mock_inspector.has_table.return_value = False

    with patch("ds_provider_postgresql_py_lib.dataset.postgresql.inspect", return_value=mock_inspector):
        dataset.purge()

    cast("Any", linked_service)._engine._connection.execute.assert_not_called()
    mock_inspector.has_table.assert_called_once_with("test_table", schema="public")


def test_purge_drops_table_when_configured() -> None:
    """
    It drops the table when drop_table is enabled.
    """
    props = PostgreSQLDatasetSettings(
        table="test_table",
        purge=PurgeSettings(drop_table=True),
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )

    dataset.purge()

    execute_calls = cast("Any", linked_service)._engine._connection.execute.call_args_list
    assert len(execute_calls) == 1
    stmt = execute_calls[0][0][0]
    sql_text = str(stmt)
    assert "DROP TABLE IF EXISTS" in sql_text
    assert '"public"."test_table"' in sql_text
    assert "CASCADE" not in sql_text


def test_purge_drops_table_with_cascade_when_configured() -> None:
    """
    It appends CASCADE when cascade is enabled for table drop.
    """
    props = PostgreSQLDatasetSettings(
        table="test_table",
        purge=PurgeSettings(drop_table=True, cascade=True),
    )
    linked_service = create_mock_linked_service()
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )

    dataset.purge()

    execute_calls = cast("Any", linked_service)._engine._connection.execute.call_args_list
    assert len(execute_calls) == 1
    stmt = execute_calls[0][0][0]
    assert "CASCADE" in str(stmt)


def test_purge_wraps_backend_errors() -> None:
    """
    It wraps backend exceptions into PurgeError.
    """
    props = PostgreSQLDatasetSettings(table="test_table")
    linked_service = create_mock_linked_service()
    cast("Any", linked_service)._engine._connection.execute.side_effect = Exception("boom")
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=props,
    )

    with pytest.raises(PurgeError) as exc_info:
        dataset.purge()
    assert "failed to purge table" in exc_info.value.message.lower()
