"""
Table reader with predicate pushdown and column projection for Lance-format tables.

Provides a unified interface for reading Paimon Lance tables into Pandas DataFrames,
PyArrow Tables, or Ray Datasets, with optional filtering and column selection pushed
down to the Lance file reader.
"""

import logging
from typing import Any, Dict, List, Optional, Union

import pandas as pd
import pyarrow as pa

logger = logging.getLogger(__name__)


class LanceTableReader:
    """Read Lance-format Paimon tables with pushdown optimizations.

    Wraps the Paimon ReadBuilder to provide convenient methods for filtered
    and projected reads in multiple output formats.

    Usage:
        >>> reader = LanceTableReader(table)
        >>> df = reader.to_pandas()  # read all
        >>> df = reader.to_pandas(filter_field="value", filter_op="greater_than", filter_value=30.0)
        >>> df = reader.to_pandas(projection=["id", "name"])
    """

    def __init__(self, table: Any) -> None:
        """Initialize from a Paimon table reference.

        Args:
            table: Paimon FileStoreTable returned by catalog.get_table().
        """
        self._table = table
        logger.info("Initialized reader for table: %s", table.table_path)

    def _build_reader(
        self,
        filter_field: Optional[str] = None,
        filter_op: Optional[str] = None,
        filter_value: Optional[Any] = None,
        projection: Optional[List[str]] = None,
    ) -> tuple:
        """Configure a ReadBuilder with optional filter and projection.

        Returns:
            Tuple of (table_read, splits) ready for data retrieval.
        """
        read_builder = self._table.new_read_builder()

        if filter_field and filter_op and filter_value is not None:
            predicate_builder = read_builder.new_predicate_builder()
            predicate_fn = getattr(predicate_builder, filter_op, None)
            if predicate_fn is None:
                raise ValueError(
                    f"Unknown filter operator: '{filter_op}'. "
                    f"Supported: equal, not_equal, greater_than, less_than, "
                    f"greater_or_equal, less_or_equal, is_null, is_not_null"
                )
            predicate = predicate_fn(filter_field, filter_value)
            read_builder = read_builder.with_filter(predicate)
            logger.info("Applied filter: %s %s %s", filter_field, filter_op, filter_value)

        if projection:
            read_builder = read_builder.with_projection(projection)
            logger.info("Applied projection: %s", projection)

        table_scan = read_builder.new_scan()
        table_read = read_builder.new_read()
        plan = table_scan.plan()
        splits = plan.splits()
        logger.info("Scan produced %d split(s)", len(splits))
        return table_read, splits

    def to_pandas(
        self,
        filter_field: Optional[str] = None,
        filter_op: Optional[str] = None,
        filter_value: Optional[Any] = None,
        projection: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        """Read the table into a Pandas DataFrame.

        Args:
            filter_field: Column name to filter on.
            filter_op: Predicate operator name (e.g. "greater_than").
            filter_value: Comparison value for the filter.
            projection: List of column names to select.

        Returns:
            Pandas DataFrame with query results.
        """
        table_read, splits = self._build_reader(
            filter_field, filter_op, filter_value, projection
        )
        result = table_read.to_pandas(splits)
        logger.info("Read %d rows into Pandas DataFrame", len(result))
        return result

    def to_arrow(
        self,
        filter_field: Optional[str] = None,
        filter_op: Optional[str] = None,
        filter_value: Optional[Any] = None,
        projection: Optional[List[str]] = None,
    ) -> Optional[pa.Table]:
        """Read the table into a PyArrow Table.

        Args:
            filter_field: Column name to filter on.
            filter_op: Predicate operator name.
            filter_value: Comparison value for the filter.
            projection: List of column names to select.

        Returns:
            PyArrow Table with query results, or None if no data matches.
        """
        table_read, splits = self._build_reader(
            filter_field, filter_op, filter_value, projection
        )
        result = table_read.to_arrow(splits)
        if result is not None:
            logger.info("Read %d rows into Arrow Table", result.num_rows)
        else:
            logger.info("No rows matched the query")
        return result

    def to_ray(
        self,
        filter_field: Optional[str] = None,
        filter_op: Optional[str] = None,
        filter_value: Optional[Any] = None,
        projection: Optional[List[str]] = None,
        override_num_blocks: Optional[int] = None,
    ) -> Any:
        """Read the table into a Ray Dataset for distributed processing.

        Args:
            filter_field: Column name to filter on.
            filter_op: Predicate operator name.
            filter_value: Comparison value for the filter.
            projection: List of column names to select.
            override_num_blocks: Number of Ray Dataset blocks (controls parallelism).

        Returns:
            ray.data.Dataset for distributed operations.
        """
        table_read, splits = self._build_reader(
            filter_field, filter_op, filter_value, projection
        )
        kwargs: Dict[str, Any] = {}
        if override_num_blocks is not None:
            kwargs["override_num_blocks"] = override_num_blocks

        result = table_read.to_ray(splits, **kwargs)
        logger.info("Created Ray Dataset from %d split(s)", len(splits))
        return result

    def get_splits(
        self,
        filter_field: Optional[str] = None,
        filter_op: Optional[str] = None,
        filter_value: Optional[Any] = None,
        projection: Optional[List[str]] = None,
    ) -> tuple:
        """Return the raw (table_read, splits) for advanced use cases.

        Returns:
            Tuple of (TableRead, List[Split]).
        """
        return self._build_reader(filter_field, filter_op, filter_value, projection)
