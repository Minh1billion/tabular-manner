"""Port: contract for writers that send a LazyFrame to an external target."""

from abc import ABC, abstractmethod
from collections.abc import Iterator
from typing import Any

import polars as pl

from ..io.defaults import CHUNK_ROWS, PROGRESS_THRESHOLD_ROWS


class WriterAdapter(ABC):
    """Base class of all writers (file, database, S3)."""

    @abstractmethod
    def execute(self, lf: pl.LazyFrame) -> None:
        """Write all data to the target.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """

    def execute_streaming(
        self,
        lf: pl.LazyFrame,
        chunk_size: int = CHUNK_ROWS,
        progress_threshold_rows: int | None = PROGRESS_THRESHOLD_ROWS,
        total: int | None = None,
        estimate_total: bool = True,
    ) -> Iterator[dict[str, Any]] | None:
        """Write in batches while reporting progress, if the writer supports it.

        Args:
            lf (pl.LazyFrame): data to write
            chunk_size (int): rows per batch
            progress_threshold_rows (int | None): at or below this size the data is written in one go
            total (int | None): known row count
            estimate_total (bool): count the rows first when total is unknown

        Returns:
            Iterator[dict[str, Any]] | None: progress items with 'processed' and 'total', or None when streaming is
                not supported.
        """
        return None
