"""
**File:** ``02_dataset_read.py``
**Region:** ``examples/02_dataset_read``

Example 02: Read rows from a PostgreSQL table.
"""

from __future__ import annotations

import logging
import os
import uuid

from ds_common_logger_py_lib import Logger
from ds_provider_postgresql_py_lib.dataset.postgresql import (
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    ReadSettings,
)
from ds_provider_postgresql_py_lib.linked_service.postgresql import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)

Logger.configure(level=logging.INFO)
logger = Logger.get_logger(__name__)


def main() -> None:
    """Read rows from a table and log the output."""
    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="example-dataset-read",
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
            read=ReadSettings(
                limit=10,
            ),
        ),
    )

    dataset.linked_service.connect()
    dataset.read()
    logger.info("Read %d row(s) from %s.%s", len(dataset.output), dataset.settings.schema, dataset.settings.table)
    logger.info("Output:\n%s", dataset.output)


if __name__ == "__main__":
    main()
