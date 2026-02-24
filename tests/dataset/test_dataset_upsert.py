"""
PostgreSQLDataset upsert() operation tests.
"""

from __future__ import annotations

import uuid
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from ds_resource_plugin_py_lib.common.resource.dataset.errors import UpsertError
from ds_resource_plugin_py_lib.common.resource.errors import ValidationError
from sqlalchemy import Column, Integer, MetaData, String, Table

from ds_provider_postgresql_py_lib.dataset.postgresql import (
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    UpsertSettings,
)
from tests.mocks import create_mock_linked_service


def _build_dataset(upsert_settings: UpsertSettings | None = None) -> PostgreSQLDataset:
    """Build a dataset configured for upsert() tests."""
    settings = PostgreSQLDatasetSettings(table="test_table", upsert=upsert_settings)
    linked_service = create_mock_linked_service()
    return PostgreSQLDataset(
        id=uuid.uuid4(),
        name="test-dataset",
        version="1.0.0",
        linked_service=cast("Any", linked_service),
        settings=settings,
    )


def _build_table() -> Table:
    """Build a real SQLAlchemy table for upsert statement generation."""
    return Table(
        "test_table",
        MetaData(schema="public"),
        Column("id", Integer, primary_key=True),
        Column("name", String),
        schema="public",
    )


def test_upsert_noop_when_input_is_empty() -> None:
    """It no-ops when input is empty and preserves schema."""
    dataset = _build_dataset(UpsertSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame(columns=["id", "name"])

    dataset.upsert()

    assert dataset.output is not None
    assert dataset.output.empty
    assert list(dataset.output.columns) == ["id", "name"]


def test_upsert_raises_when_settings_missing() -> None:
    """It raises UpsertError when upsert settings are missing."""
    dataset = _build_dataset(upsert_settings=None)
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])

    with pytest.raises(UpsertError) as exc_info:
        dataset.upsert()

    assert exc_info.value.status_code == 400
    assert "missing upsert settings" in exc_info.value.message.lower()


def test_upsert_wraps_validation_error_when_identity_is_invalid() -> None:
    """It wraps identity validation failures into UpsertError."""
    dataset = _build_dataset(UpsertSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])
    dataset._get_table = MagicMock(return_value=_build_table())  # type: ignore[method-assign]

    with (
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns",
            side_effect=ValidationError(message="bad identity"),
        ),
        pytest.raises(UpsertError) as exc_info,
    ):
        dataset.upsert()

    assert exc_info.value.status_code == 500
    assert "failed to upsert rows in table" in exc_info.value.message.lower()


def test_upsert_wraps_duplicate_identity_rows_error() -> None:
    """It wraps duplicate identity validation failures into UpsertError."""
    dataset = _build_dataset(UpsertSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])
    dataset._get_table = MagicMock(return_value=_build_table())  # type: ignore[method-assign]

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns"),
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.validate_duplicate_identity_rows",
            side_effect=ValidationError(message="duplicates"),
        ),
        pytest.raises(UpsertError) as exc_info,
    ):
        dataset.upsert()

    assert exc_info.value.status_code == 500
    assert "failed to upsert rows in table" in exc_info.value.message.lower()


def test_upsert_uses_conflict_update_when_non_identity_columns_exist() -> None:
    """It calls on_conflict_do_update when updateable columns are present."""
    dataset = _build_dataset(UpsertSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1, "name": "A"}])
    table = _build_table()
    dataset._get_table = MagicMock(return_value=table)  # type: ignore[method-assign]
    expected_rows = [{"id": 1, "name": "A"}]
    expected_output = pd.DataFrame(expected_rows, columns=["id", "name"])

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns"),
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_duplicate_identity_rows"),
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.execute_returning_rows",
            return_value=expected_rows,
        ) as execute_rows_mock,
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.output_from_rows",
            return_value=expected_output,
        ) as output_from_rows_mock,
    ):
        dataset.upsert()

    execute_rows_mock.assert_called_once()
    output_from_rows_mock.assert_called_once_with(table, expected_rows)
    assert dataset.output is not None
    assert dataset.output.to_dict("records") == expected_rows


def test_upsert_uses_conflict_do_nothing_when_only_identity_columns_exist() -> None:
    """It calls on_conflict_do_nothing when there are no non-identity columns."""
    dataset = _build_dataset(UpsertSettings(identity_columns=["id"]))
    dataset.input = pd.DataFrame([{"id": 1}])
    table = Table(
        "test_table",
        MetaData(schema="public"),
        Column("id", Integer, primary_key=True),
        schema="public",
    )
    dataset._get_table = MagicMock(return_value=table)  # type: ignore[method-assign]
    expected_rows = [{"id": 1}]
    expected_output = pd.DataFrame(expected_rows, columns=["id"])

    with (
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_identity_columns"),
        patch("ds_provider_postgresql_py_lib.dataset.postgresql.validate_duplicate_identity_rows"),
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.execute_returning_rows",
            return_value=expected_rows,
        ) as execute_rows_mock,
        patch(
            "ds_provider_postgresql_py_lib.dataset.postgresql.output_from_rows",
            return_value=expected_output,
        ),
    ):
        dataset.upsert()
        stmt = execute_rows_mock.call_args.args[1]

    assert "DO NOTHING" in str(stmt)
    assert dataset.output is not None
    assert dataset.output.to_dict("records") == expected_rows


def test_upsert_wraps_backend_exception() -> None:
    """It wraps backend failures into UpsertError with operation context."""
    dataset = _build_dataset(UpsertSettings(identity_columns=["id"]))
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
        pytest.raises(UpsertError) as exc_info,
    ):
        dataset.upsert()

    assert exc_info.value.status_code == 500
    assert "failed to upsert rows in table" in exc_info.value.message.lower()
    assert exc_info.value.details["identity_columns"] == ["id"]
