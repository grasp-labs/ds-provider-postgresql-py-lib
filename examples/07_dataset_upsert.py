"""
**File:** ``07_dataset_upsert.py``
**Region:** ``examples/07_dataset_upsert``

Example 07: Upsert rows in a PostgreSQL table.
"""

from __future__ import annotations

import logging
import os
import uuid

import pandas as pd
from ds_common_logger_py_lib import Logger
from ds_provider_postgresql_py_lib.dataset.postgresql import (
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    UpsertSettings,
)
from ds_provider_postgresql_py_lib.linked_service.postgresql import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)

Logger.configure(level=logging.DEBUG)
logger = Logger.get_logger(__name__)


def main() -> None:
    """Upsert a tiny dummy dataframe into a table."""
    rows_to_upsert = pd.DataFrame(
        [
            {"id": 1, "name": "Alice Upsert"},
            {"id": 3, "name": "Charlie Upsert"},
        ]
    )

    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="example-dataset-upsert",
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
            upsert=UpsertSettings(
                identity_columns=["id"],
            ),
        ),
    )

    dataset.input = rows_to_upsert
    dataset.linked_service.connect()
    dataset.upsert()
    logger.info("Upserted rows:\n%s", rows_to_upsert)
    logger.info("Output:\n%s", dataset.output)


if __name__ == "__main__":
    main()
