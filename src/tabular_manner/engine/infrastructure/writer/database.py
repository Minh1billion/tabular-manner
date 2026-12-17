"""Writer that saves data into a SQL database table."""

import polars as pl

from ...application.ports.writer_adapter import WriterAdapter


class DatabaseWriterAdapter(WriterAdapter):
    """Writes all rows to a table through a connection string."""

    _VALID_MODES = ("append", "replace", "fail")

    def __init__(
        self,
        dsn: str,
        table: str,
        if_table_exists: str = "append",
    ):
        """Keep the target details.

        Args:
            dsn (str): database connection string
            table (str): target table
            if_table_exists (str): 'append', 'replace' or 'fail' when the table already exists

        Returns:
            None: nothing; raises ValueError for an unknown mode.
        """
        if if_table_exists not in self._VALID_MODES:
            raise ValueError(f"Unsupported if_table_exists '{if_table_exists}'. Expected one of {self._VALID_MODES}.")

        self.dsn = dsn
        self.table = table
        self.if_table_exists = if_table_exists

    def execute(self, lf: pl.LazyFrame) -> None:
        """Write all rows to the table.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """
        # The database writer needs an in-memory DataFrame, so the data is collected first.
        df = lf.collect(engine="streaming")
        df.write_database(
            table_name=self.table,
            connection=self.dsn,
            if_table_exists=self.if_table_exists,
        )
