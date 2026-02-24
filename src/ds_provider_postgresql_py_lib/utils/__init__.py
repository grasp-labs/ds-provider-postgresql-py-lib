"""
**File:** ``__init__.py``
**Region:** ``ds_provider_postgresql_py_lib/utils``

Utils Package

This package exports shared helper functions used across provider modules.
"""

from .dataset_identity import validate_duplicate_identity_rows, validate_identity_columns
from .dataset_rows import execute_returning_rows, output_from_rows
from .dataset_types import pandas_dtype_to_sqlalchemy
from .sql import quote_identifier

__all__ = [
    "execute_returning_rows",
    "output_from_rows",
    "pandas_dtype_to_sqlalchemy",
    "quote_identifier",
    "validate_duplicate_identity_rows",
    "validate_identity_columns",
]
