"""
**File:** ``05_dataset_purge.py``
**Region:** ``examples/05_dataset_purge``

Example 05: Purge (delete all rows or drop table) in PostgreSQL.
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
    PurgeSettings,
)
from ds_provider_postgresql_py_lib.linked_service.postgresql import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)

Logger.configure(level=logging.DEBUG)
logger = Logger.get_logger(__name__)


def main() -> None:
    """Seed a small dataframe and then purge the table."""
    drop_table = os.getenv("DATASET_PURGE_DROP_TABLE", "false").lower() == "true"
    seed_rows = pd.DataFrame(
        [
            {"id": 1, "name": "Alice"},
            {"id": 2, "name": "Bob"},
        ]
    )

    dataset = PostgreSQLDataset(
        id=uuid.uuid4(),
        name="example-dataset-purge",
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
            purge=PurgeSettings(
                drop_table=drop_table,
                cascade=False,
            ),
        ),
    )

    dataset.linked_service.connect()
    dataset.input = seed_rows
    dataset.create()
    logger.info("Seeded %d row(s) into %s.%s", len(seed_rows), dataset.settings.schema, dataset.settings.table)
    dataset.purge()
    logger.info("Purge completed (drop_table=%s)", drop_table)


if __name__ == "__main__":
    main()
