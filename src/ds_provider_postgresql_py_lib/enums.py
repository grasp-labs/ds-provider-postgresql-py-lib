"""
**File:** ``enums.py``
**Region:** ``ds_provider_postgresql_py_lib/enums``

Constants for PostgreSQL provider.

Example:
    >>> ResourceType.LINKED_SERVICE
    'ds.resource.linked_service.postgresql'
    >>> ResourceType.DATASET
    'ds.resource.dataset.postgresql'
"""

from enum import StrEnum


class ResourceType(StrEnum):
    """
    Constants for PostgreSQL provider.
    """

    LINKED_SERVICE = "ds.resource.linked-service.postgresql"
    DATASET = "ds.resource.dataset.postgresql"
