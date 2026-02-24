"""
**File:** ``06_dataset_update.py``
**Region:** ``examples/06_dataset_update``

Example 06: Update rows in a PostgreSQL table by identity.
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
    UpdateSettings,
)
from ds_provider_postgresql_py_lib.linked_service.postgresql import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)

Logger.configure(level=logging.DEBUG)
logger = Logger.get_logger(__name__)


def main() -> None:
    """Update two rows by id using a dummy dataframe."""
    rows_to_update = pd.DataFrame(
        [
            {"id": 1, "name": "Alice Updated"},
            {"id": 2, "name": "Bob Updated"},
        ]
    )

    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="example-dataset-update",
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
            update=UpdateSettings(
                identity_columns=["id"],
            ),
        ),
    )

    dataset.input = rows_to_update
    dataset.linked_service.connect()
    dataset.update()
    logger.info("Updated rows:\n%s", rows_to_update)
    logger.info("Output:\n%s", dataset.output)


if __name__ == "__main__":
    main()
