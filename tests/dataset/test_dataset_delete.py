"""
PostgreSQLDataset delete() operation tests.
"""

from __future__ import annotations

import uuid
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from ds_resource_plugin_py_lib.common.resource.dataset.errors import DeleteError
from ds_resource_plugin_py_lib.common.resource.errors import ValidationError
from sqlalchemy import Column, Integer, MetaData, String, Table

from ds_provider_postgresql_py_lib.dataset.postgresql import (
    DeleteSettings,
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
)
from tests.mocks import create_mock_linked_service


def _build_dataset(delete_settings: DeleteSettings | None = None) -> PostgreSQLDataset:
    """Build a dataset configured for delete() tests."""
    settings = PostgreSQLDatasetSettings(table="test_table", delete=delete_settings)
    linked_service = create_mock_linked_service()
    return PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=settings,
    )


def _build_table() -> Table:
    """Build a real SQLAlchemy table for statement generation."""
    return Table(
        "test_table",
        MetaData(schema="public"),
        Column("id", Integer),
        Column("name", String),
        schema="public",
    )


def test_delete_noop_when_input_is_empty() -> None:
    """It no-ops when input is empty and preserves schema."""
    dataset = _build_dataset(DeleteSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame(columns=["id", "name"])

    dataset.delete()

    assert dataset.output is not None
    assert dataset.output.empty
    assert list(dataset.output.columns) == ["id", "name"]


def test_delete_raises_when_settings_missing() -> None:
    """It raises DeleteError when delete settings are not configured."""
    dataset = _build_dataset(delete_settings=None)
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])

    with pytest.raises(DeleteError) as exc_info:
        dataset.delete()

    assert exc_info.value.status_code == 400
    assert "missing delete settings" in exc_info.value.message.lower()


def test_delete_wraps_validation_error_when_identity_is_invalid() -> None:
    """It wraps validation failures into DeleteError."""
    dataset = _build_dataset(DeleteSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])
    dataset._get_table = MagicMock(return_value=_build_table())  # type: ignore[method-assign]

    with (
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns",
            side_effect=ValidationError(message="bad identity"),
        ),
        pytest.raises(DeleteError) as exc_info,
    ):
        dataset.delete()

    assert exc_info.value.status_code == 500
    assert "failed to delete rows from table" in exc_info.value.message.lower()


def test_delete_wraps_duplicate_identity_rows_error() -> None:
    """It wraps duplicate identity validation failures into DeleteError."""
    dataset = _build_dataset(DeleteSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])
    dataset._get_table = MagicMock(return_value=_build_table())  # type: ignore[method-assign]

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns"),
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.validate_duplicate_identity_rows",
            side_effect=ValidationError(message="duplicates"),
        ),
        pytest.raises(DeleteError) as exc_info,
    ):
        dataset.delete()

    assert exc_info.value.status_code == 500
    assert "failed to delete rows from table" in exc_info.value.message.lower()


def test_delete_deletes_rows_and_sets_output() -> None:
    """It deletes rows and writes returned records to output."""
    dataset = _build_dataset(DeleteSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}, {"id": 2, "name": "B"}])
    table = _build_table()
    dataset._get_table = MagicMock(return_value=table)  # type: ignore[method-assign]
    expected_rows = [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}]
    expected_output = pd.DataFrame(expected_rows, columns=["id", "name"])

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns"),
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_duplicate_identity_rows"),
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.execute_returning_rows",
            side_effect=[[expected_rows[0]], [expected_rows[1]]],
        ) as execute_rows_mock,
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.output_from_rows",
            return_value=expected_output,
        ) as output_from_rows_mock,
    ):
        dataset.delete()

    assert execute_rows_mock.call_count == 2
    output_from_rows_mock.assert_called_once_with(table, expected_rows)
    assert dataset.output is not None
    assert dataset.output.to_dict("records") == expected_rows


def test_delete_wraps_backend_exception() -> None:
    """It wraps backend failures into DeleteError with operation context."""
    dataset = _build_dataset(DeleteSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])
    table = _build_table()
    dataset._get_table = MagicMock(return_value=table)  # type: ignore[method-assign]

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns"),
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_duplicate_identity_rows"),
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.execute_returning_rows",
            side_effect=Exception("db down"),
        ),
        pytest.raises(DeleteError) as exc_info,
    ):
        dataset.delete()

    assert exc_info.value.status_code == 500
    assert "failed to delete rows from table" in exc_info.value.message.lower()
    assert exc_info.value.details["identity_columns"] == ["id"]
