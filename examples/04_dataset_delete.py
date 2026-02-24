"""
**File:** ``04_dataset_delete.py``
**Region:** ``examples/04_dataset_delete``

Example 04: Delete rows from a PostgreSQL table by identity.
"""

from __future__ import annotations

import logging
import os
import uuid

import pandas as pd
from ds_common_logger_py_lib import Logger
from ds_provider_postgresql_py_lib.dataset.postgresql import (
    DeleteSettings,
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
)
from ds_provider_postgresql_py_lib.linked_service.postgresql import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)

Logger.configure(level=logging.DEBUG)
logger = Logger.get_logger(__name__)


def main() -> None:
    """Delete rows identified by id from a table."""
    rows_to_delete = pd.DataFrame([{"id": 1}, {"id": 2}])

    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="example-dataset-delete",
        version="1.0.0",
        linked_service=PostgreSQLLinkedService(
            id=uuid.uuid4(),
            name="example-linked-service",
            version="1.0.0",
            settings=PostgreSQLLinkedServiceSettings(
                uri=os.getenv("DATABASE_URI", ""),
            ),
        ),
        settings=PostgreSQLDatasetSettings(
            schema="public",
            table="test",
            delete=DeleteSettings(
                identity_columns=["id"],
            ),
        ),
    )

    dataset.input = rows_to_delete
    dataset.linked_service.connect()
    dataset.delete()
    logger.info("Deleted row ids:\n%s", rows_to_delete)
    logger.info("Output:\n%s", dataset.output)


if __name__ == "__main__":
    main()
