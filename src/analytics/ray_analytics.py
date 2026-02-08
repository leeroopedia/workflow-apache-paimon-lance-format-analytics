"""
Distributed analytics using Ray Datasets on Lance-format Paimon tables.

Provides high-level methods for common analytical operations — filtering,
mapping, groupby aggregation — on data read from Lance tables via Ray.
"""

import logging
from typing import Any, Callable, Dict, List, Optional

import pandas as pd

logger = logging.getLogger(__name__)


class RayAnalytics:
    """Run distributed analytical operations on a Ray Dataset.

    Wraps a Ray Dataset with convenience methods for filtering, mapping,
    groupby aggregation, and result collection.

    Usage:
        >>> analytics = RayAnalytics(ray_dataset)
        >>> filtered = analytics.filter_rows(lambda row: row["value"] > 30)
        >>> grouped = analytics.groupby_aggregate("category", "value", "sum")
        >>> result_df = analytics.to_pandas()
    """

    def __init__(self, dataset: Any) -> None:
        """Initialize with a Ray Dataset.

        Args:
            dataset: ray.data.Dataset to operate on.
        """
        self._dataset = dataset
        logger.info("RayAnalytics initialized with dataset: %s", dataset)

    @property
    def dataset(self) -> Any:
        """Access the underlying Ray Dataset."""
        return self._dataset

    def count(self) -> int:
        """Return the total number of rows."""
        n = self._dataset.count()
        logger.info("Row count: %d", n)
        return n

    def take(self, n: int) -> List[Dict[str, Any]]:
        """Take the first n rows as a list of dicts.

        Args:
            n: Number of rows to retrieve.

        Returns:
            List of row dictionaries.
        """
        return self._dataset.take(n)

    def filter_rows(self, fn: Callable[[Dict[str, Any]], bool]) -> "RayAnalytics":
        """Filter rows using a callable predicate.

        Args:
            fn: Function that takes a row dict and returns True to keep the row.

        Returns:
            New RayAnalytics wrapping the filtered dataset.
        """
        filtered = self._dataset.filter(fn)
        logger.info("Applied filter; new dataset: %s", filtered)
        return RayAnalytics(filtered)

    def map_rows(self, fn: Callable[[Dict[str, Any]], Dict[str, Any]]) -> "RayAnalytics":
        """Apply a transformation function to each row.

        Args:
            fn: Function that takes a row dict and returns a transformed row dict.

        Returns:
            New RayAnalytics wrapping the mapped dataset.
        """
        mapped = self._dataset.map(fn)
        logger.info("Applied map; new dataset: %s", mapped)
        return RayAnalytics(mapped)

    def groupby_aggregate(
        self,
        groupby_column: str,
        agg_column: str,
        agg_function: str = "sum",
    ) -> "RayAnalytics":
        """Group by a column and apply an aggregation.

        Args:
            groupby_column: Column name to group by.
            agg_column: Column name to aggregate.
            agg_function: Aggregation function name — one of
                "sum", "mean", "min", "max", "count".

        Returns:
            New RayAnalytics wrapping the aggregated dataset.

        Raises:
            ValueError: If agg_function is not recognized.
        """
        group = self._dataset.groupby(groupby_column)
        agg_fn = getattr(group, agg_function, None)
        if agg_fn is None:
            raise ValueError(
                f"Unknown aggregation '{agg_function}'. "
                f"Supported: sum, mean, min, max, count"
            )
        aggregated = agg_fn(agg_column)
        logger.info(
            "GroupBy %s.%s(%s) completed",
            groupby_column,
            agg_function,
            agg_column,
        )
        return RayAnalytics(aggregated)

    def to_pandas(self) -> pd.DataFrame:
        """Collect the dataset into a Pandas DataFrame on the driver.

        Returns:
            Pandas DataFrame with all rows.
        """
        df = self._dataset.to_pandas()
        logger.info("Collected %d rows to Pandas DataFrame", len(df))
        return df
