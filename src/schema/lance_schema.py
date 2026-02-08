"""
Lance-format schema builder for Paimon tables.

Constructs PyArrow schemas and wraps them with Paimon Schema objects
configured to use the Lance columnar file format.
"""

import logging
from typing import Any, Dict, List, Optional

import pyarrow as pa
from pypaimon import Schema
from pypaimon.common.options.core_options import CoreOptions

logger = logging.getLogger(__name__)

# Mapping from string type names to PyArrow types
_PYARROW_TYPE_MAP: Dict[str, pa.DataType] = {
    "int8": pa.int8(),
    "int16": pa.int16(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "uint8": pa.uint8(),
    "uint16": pa.uint16(),
    "uint32": pa.uint32(),
    "uint64": pa.uint64(),
    "float16": pa.float16(),
    "float32": pa.float32(),
    "float64": pa.float64(),
    "string": pa.string(),
    "utf8": pa.string(),
    "bool": pa.bool_(),
    "boolean": pa.bool_(),
    "binary": pa.binary(),
    "large_binary": pa.large_binary(),
    "large_string": pa.large_string(),
    "date32": pa.date32(),
    "timestamp": pa.timestamp("us"),
}


def pyarrow_type_from_string(type_name: str) -> pa.DataType:
    """Convert a type name string to a PyArrow DataType.

    Args:
        type_name: Name of the type (e.g. "int64", "string", "float64").

    Returns:
        Corresponding PyArrow DataType.

    Raises:
        ValueError: If the type name is not recognized.
    """
    pa_type = _PYARROW_TYPE_MAP.get(type_name.lower())
    if pa_type is None:
        raise ValueError(
            f"Unknown type '{type_name}'. Supported: {sorted(_PYARROW_TYPE_MAP.keys())}"
        )
    return pa_type


def build_lance_schema(
    columns: List[Dict[str, str]],
    primary_keys: Optional[List[str]] = None,
    partition_keys: Optional[List[str]] = None,
    bucket_count: Optional[int] = None,
    extra_options: Optional[Dict[str, str]] = None,
) -> Schema:
    """Build a Paimon Schema configured with the Lance file format.

    Args:
        columns: List of column definitions, each a dict with "name" and "type" keys.
            Example: [{"name": "id", "type": "int64"}, {"name": "value", "type": "float64"}]
        primary_keys: Optional list of primary key column names for merge-on-read.
        partition_keys: Optional list of partition column names.
        bucket_count: Optional number of write buckets. Controls Lance file parallelism.
        extra_options: Additional table options to merge into the schema.

    Returns:
        Paimon Schema with Lance file format enabled.

    Example:
        >>> schema = build_lance_schema(
        ...     columns=[{"name": "id", "type": "int64"}, {"name": "val", "type": "float64"}],
        ...     primary_keys=["id"],
        ...     bucket_count=2,
        ... )
    """
    fields = []
    for col in columns:
        pa_type = pyarrow_type_from_string(col["type"])
        fields.append(pa.field(col["name"], pa_type))

    pa_schema = pa.schema(fields)
    logger.info(
        "Built PyArrow schema with %d columns: %s",
        len(fields),
        [f.name for f in fields],
    )

    options: Dict[str, str] = {
        CoreOptions.FILE_FORMAT.key(): CoreOptions.FILE_FORMAT_LANCE,
    }
    if bucket_count is not None:
        options["bucket"] = str(bucket_count)
    if extra_options:
        options.update(extra_options)

    schema = Schema.from_pyarrow_schema(
        pa_schema=pa_schema,
        primary_keys=primary_keys,
        partition_keys=partition_keys,
        options=options,
    )
    logger.info("Created Paimon schema with Lance format (options: %s)", options)
    return schema
