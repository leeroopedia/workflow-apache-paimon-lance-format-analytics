"""
Batch data writer for Lance-format Paimon tables.

Supports writing multiple batches of data (Pandas DataFrames or PyArrow Tables)
within a single write session, then atomically committing all data.
"""

import logging
from typing import Any, List, Optional, Union

import pandas as pd
import pyarrow as pa

logger = logging.getLogger(__name__)


class LanceBatchWriter:
    """Write data in batches to a Lance-format Paimon table with atomic commits.

    Usage:
        >>> writer = LanceBatchWriter(table)
        >>> writer.write_pandas(df1)
        >>> writer.write_pandas(df2)
        >>> writer.commit()
        >>> writer.close()

    Or as a context manager:
        >>> with LanceBatchWriter(table) as writer:
        ...     writer.write_pandas(df1)
        ...     writer.write_pandas(df2)
        ...     writer.commit()
    """

    def __init__(self, table: Any) -> None:
        """Initialize writer from a Paimon table reference.

        Args:
            table: Paimon FileStoreTable returned by catalog.get_table().
        """
        self._table = table
        self._write_builder = table.new_batch_write_builder()
        self._table_write = self._write_builder.new_write()
        self._table_commit = self._write_builder.new_commit()
        self._batch_count = 0
        self._committed = False
        logger.info("Initialized batch writer for table: %s", table.table_path)

    def write_pandas(self, dataframe: pd.DataFrame) -> None:
        """Write a Pandas DataFrame as a batch.

        Args:
            dataframe: Data to write. Columns must match the table schema.
        """
        if dataframe.empty:
            logger.warning("Skipping empty DataFrame")
            return
        self._table_write.write_pandas(dataframe)
        self._batch_count += 1
        logger.info("Wrote batch %d (%d rows)", self._batch_count, len(dataframe))

    def write_arrow(self, table: pa.Table) -> None:
        """Write a PyArrow Table as a batch.

        Args:
            table: PyArrow Table to write. Schema must match the Paimon table.
        """
        if table.num_rows == 0:
            logger.warning("Skipping empty Arrow table")
            return
        self._table_write.write_arrow(table)
        self._batch_count += 1
        logger.info("Wrote batch %d (%d rows)", self._batch_count, table.num_rows)

    def write_dataframes(self, dataframes: List[pd.DataFrame]) -> None:
        """Write multiple DataFrames in sequence.

        Args:
            dataframes: List of Pandas DataFrames to write.
        """
        for df in dataframes:
            self.write_pandas(df)

    def commit(self) -> None:
        """Atomically commit all written batches.

        After commit, all data becomes visible to readers via a new snapshot.

        Raises:
            RuntimeError: If commit is called without writing any data.
        """
        if self._batch_count == 0:
            raise RuntimeError("No data written — nothing to commit")
        if self._committed:
            logger.warning("Already committed; skipping duplicate commit")
            return

        commit_messages = self._table_write.prepare_commit()
        self._table_commit.commit(commit_messages)
        self._committed = True
        logger.info("Committed %d batch(es) to table", self._batch_count)

    def close(self) -> None:
        """Release writer and commit resources."""
        self._table_write.close()
        self._table_commit.close()
        logger.debug("Writer resources released")

    def __enter__(self) -> "LanceBatchWriter":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()
