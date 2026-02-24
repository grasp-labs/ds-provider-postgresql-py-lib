"""
**File:** ``dataset_types.py``
**Region:** ``ds_provider_postgresql_py_lib/utils/dataset_types``

Dataset Type Helpers

This module contains dataframe-to-SQLAlchemy dtype mapping helpers.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
from sqlalchemy import BigInteger, Boolean, DateTime, Float, Integer, String


def pandas_dtype_to_sqlalchemy(dtypes: pd.Series) -> dict[str, Any]:
    """
    Convert pandas dtypes Series to a dict mapping column names to SQLAlchemy types.

    Args:
        dtypes: Pandas dtype series keyed by column name.

    Returns:
        dict[str, Any]: SQLAlchemy column types keyed by column name.
    """
    dtype_map: dict[str, Any] = {}

    for col_name, dtype in dtypes.items():
        col_name_str = str(col_name)

        if pd.api.types.is_integer_dtype(dtype):
            if hasattr(dtype, "itemsize") and dtype.itemsize <= 2:
                dtype_map[col_name_str] = Integer()
            else:
                dtype_map[col_name_str] = BigInteger()
        elif pd.api.types.is_float_dtype(dtype):
            dtype_map[col_name_str] = Float()
        elif pd.api.types.is_bool_dtype(dtype):
            dtype_map[col_name_str] = Boolean()
        elif pd.api.types.is_datetime64_any_dtype(dtype):
            dtype_map[col_name_str] = DateTime()
        elif pd.api.types.is_string_dtype(dtype) or isinstance(dtype, pd.CategoricalDtype):
            dtype_map[col_name_str] = String(length=255)
        else:
            dtype_map[col_name_str] = String(length=255)

    return dtype_map
