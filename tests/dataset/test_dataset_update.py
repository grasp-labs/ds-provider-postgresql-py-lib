"""
PostgreSQLDataset update() operation tests.
"""

from __future__ import annotations

import uuid
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from ds_resource_plugin_py_lib.common.resource.dataset.errors import UpdateError
from ds_resource_plugin_py_lib.common.resource.errors import ValidationError
from sqlalchemy import Column, Integer, MetaData, String, Table

from ds_provider_postgresql_py_lib.dataset.postgresql import (
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    UpdateSettings,
)
from tests.mocks import create_mock_linked_service


def _build_dataset(update_settings: UpdateSettings | None = None) -> PostgreSQLDataset:
    """Build a dataset configured for update() tests."""
    settings = PostgreSQLDatasetSettings(table="test_table", update=update_settings)
    linked_service = create_mock_linked_service()
    return PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=settings,
    )


def _build_table() -> Table:
    """Build a real SQLAlchemy table for update statement generation."""
    return Table(
        "test_table",
        MetaData(schema="public"),
        Column("id", Integer),
        Column("name", String),
        schema="public",
    )


def test_update_noop_when_input_is_empty() -> None:
    """It no-ops when input is empty and preserves schema."""
    dataset = _build_dataset(UpdateSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame(columns=["id", "name"])

    dataset.update()

    assert dataset.output is not None
    assert dataset.output.empty
    assert list(dataset.output.columns) == ["id", "name"]


def test_update_raises_when_settings_missing() -> None:
    """It raises UpdateError when update settings are missing."""
    dataset = _build_dataset(update_settings=None)
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])

    with pytest.raises(UpdateError) as exc_info:
        dataset.update()

    assert exc_info.value.status_code == 400
    assert "missing update settings" in exc_info.value.message.lower()


def test_update_wraps_validation_error_when_identity_is_invalid() -> None:
    """It wraps identity validation failures into UpdateError."""
    dataset = _build_dataset(UpdateSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])
    dataset._get_table = MagicMock(return_value=_build_table())  # type: ignore[method-assign]

    with (
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns",
            side_effect=ValidationError(message="bad identity"),
        ),
        pytest.raises(UpdateError) as exc_info,
    ):
        dataset.update()

    assert exc_info.value.status_code == 500
    assert "failed to update rows in table" in exc_info.value.message.lower()


def test_update_wraps_duplicate_identity_rows_error() -> None:
    """It wraps duplicate identity validation failures into UpdateError."""
    dataset = _build_dataset(UpdateSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])
    dataset._get_table = MagicMock(return_value=_build_table())  # type: ignore[method-assign]

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns"),
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.validate_duplicate_identity_rows",
            side_effect=ValidationError(message="duplicates"),
        ),
        pytest.raises(UpdateError) as exc_info,
    ):
        dataset.update()

    assert exc_info.value.status_code == 500
    assert "failed to update rows in table" in exc_info.value.message.lower()


def test_update_raises_when_no_non_identity_columns_are_present() -> None:
    """It raises UpdateError when only identity columns are provided."""
    dataset = _build_dataset(UpdateSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1}])
    dataset._get_table = MagicMock(return_value=_build_table())  # type: ignore[method-assign]

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns"),
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_duplicate_identity_rows"),
        pytest.raises(UpdateError) as exc_info,
    ):
        dataset.update()

    assert exc_info.value.status_code == 500
    assert "failed to update rows in table" in exc_info.value.message.lower()


def test_update_updates_rows_and_sets_output() -> None:
    """It updates rows and writes returned records to output."""
    dataset = _build_dataset(UpdateSettings(identity_columns=["id"]))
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
        dataset.update()

    assert execute_rows_mock.call_count == 2
    output_from_rows_mock.assert_called_once_with(table, expected_rows)
    assert dataset.output is not None
    assert dataset.output.to_dict("records") == expected_rows


def test_update_wraps_backend_exception() -> None:
    """It wraps backend failures into UpdateError with operation context."""
    dataset = _build_dataset(UpdateSettings(identity_columns=["id"]))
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
        pytest.raises(UpdateError) as exc_info,
    ):
        dataset.update()

    assert exc_info.value.status_code == 500
    assert "failed to update rows in table" in exc_info.value.message.lower()
    assert exc_info.value.details["identity_columns"] == ["id"]
