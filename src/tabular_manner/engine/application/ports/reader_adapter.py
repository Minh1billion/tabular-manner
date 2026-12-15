"""Port: contract for readers that turn an external source into a LazyFrame."""

from abc import ABC, abstractmethod

import polars as pl


class ReaderAdapter(ABC):
    """Base class of all readers (file, database, S3)."""

    @abstractmethod
    def execute(self) -> pl.LazyFrame:
        """Open the source lazily.

        Returns:
            pl.LazyFrame: lazy data of the source.
        """

    def sample_schema(self) -> pl.Schema:
        """Get the column names and types.

        Returns:
            pl.Schema: schema of the source; subclasses may override it with a cheaper probe.
        """
        return self.execute().collect_schema()
