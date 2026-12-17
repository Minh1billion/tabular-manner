"""Reader that loads data from a SQL database."""

import polars as pl

from ...application.ports.reader_adapter import ReaderAdapter


class DatabaseReaderAdapter(ReaderAdapter):
    """Reads a table or a query through a connection string."""

    def __init__(
        self,
        dsn: str,
        table: str | None = None,
        query: str | None = None,
        partition_on: str | None = None,
        partition_num: int | None = None,
    ):
        """Keep the connection details.

        Args:
            dsn (str): database connection string
            table (str | None): table to read
            query (str | None): SQL that replaces `table`
            partition_on (str | None): numeric column used to split the read
            partition_num (int | None): number of partitions

        Returns:
            None: nothing; raises ValueError when neither table nor query is given.
        """
        if not table and not query:
            raise ValueError("Either 'table' or 'query' must be provided.")

        self.dsn = dsn
        self.table = table
        self.query = query
        self.partition_on = partition_on
        self.partition_num = partition_num

    def execute(self) -> pl.LazyFrame:
        """Run the query and wrap the result as lazy data.

        Returns:
            pl.LazyFrame: query result.
        """
        query = self.query or f"SELECT * FROM {self.table}"

        kwargs = {}
        if self.partition_on:
            kwargs["partition_on"] = self.partition_on
        if self.partition_num:
            kwargs["partition_num"] = self.partition_num

        # The database is read eagerly; only the result is made lazy afterwards.
        df = pl.read_database_uri(query=query, uri=self.dsn, **kwargs)
        return df.lazy()

    def sample_schema(self) -> pl.Schema:
        """Get the schema by fetching a single row.

        Returns:
            pl.Schema: column names and types.
        """
        base = self.query or f"SELECT * FROM {self.table}"
        # A subquery with LIMIT 1 learns the column types without transferring the full result.
        probe_query = f"SELECT * FROM ({base}) AS __schema_probe__ LIMIT 1"
        df = pl.read_database_uri(query=probe_query, uri=self.dsn)
        return df.lazy().collect_schema()
