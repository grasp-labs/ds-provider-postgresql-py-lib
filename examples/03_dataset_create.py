"""
**File:** ``03_dataset_create.py``
**Region:** ``examples/03_dataset_create``

Example 03: Create (insert) rows into a PostgreSQL table.
"""

from __future__ import annotations

import logging
import os
import uuid

import pandas as pd
from ds_common_logger_py_lib import Logger
from ds_provider_postgresql_py_lib.dataset.postgresql import (
    CreateSettings,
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
    """Insert a small dummy dataframe into a table."""
    data = pd.DataFrame(
        [
            {"id": 1, "name": "Alice"},
            {"id": 2, "name": "Bob"},
        ]
    )

    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="example-dataset-create",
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
            create=CreateSettings(
                index=False,
                primary_key=True,
                primary_key_columns=["id"],
            ),
        ),
    )

    dataset.input = data
    dataset.linked_service.connect()
    dataset.create()
    logger.info("Inserted %d row(s) into %s.%s", len(data), dataset.settings.schema, dataset.settings.table)
    logger.info("Output:\n%s", dataset.output)


if __name__ == "__main__":
    main()
