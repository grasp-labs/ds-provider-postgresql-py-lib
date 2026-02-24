"""
**File:** ``01_linked_service_connect.py``
**Region:** ``examples/01_linked_service_connect``

Example 01: Connect to PostgreSQL using PostgreSQLLinkedService.
"""

from __future__ import annotations

import logging
import os
import uuid

from ds_common_logger_py_lib import Logger
from ds_provider_postgresql_py_lib.linked_service.postgresql import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)

Logger.configure(level=logging.INFO)
logger = Logger.get_logger(__name__)


def main() -> None:
    """Create a linked service and test the database connection."""
    linked_service = PostgreSQLLinkedService(
        id=uuid.uuid4(),
        name="example-linked-service",
        version="1.0.0",
        settings=PostgreSQLLinkedServiceSettings(
            uri=os.getenv("DATABASE_URI", ""),
        ),
    )

    linked_service.connect()
    ok, message = linked_service.test_connection()
    logger.info("Connection test result: ok=%s message=%s", ok, message)


if __name__ == "__main__":
    main()
