"""Reader for CSV, Parquet, Arrow and NDJSON data stored in a local file."""

import polars as pl

from ...application.io.defaults import FILE_FORMATS
from ...application.ports.reader_adapter import ReaderAdapter


class FileReaderAdapter(ReaderAdapter):
    """Lazily reads a local file in one of the supported formats."""

    _SUPPORTED_FORMATS = FILE_FORMATS

    def __init__(
        self,
        path: str,
        format: str = "csv",
        separator: str = ",",
        has_header: bool = True,
        encoding: str = "utf8",
        columns: list[str] | None = None,
        n_rows: int | None = None,
    ):
        """Keep the read settings.

        Args:
            path (str): file path
            format (str): 'csv', 'parquet', 'arrow' or 'json' (newline-delimited)
            separator (str): CSV delimiter
            has_header (bool): CSV has a header row
            encoding (str): CSV text encoding
            columns (list[str] | None): columns to keep
            n_rows (int | None): row limit

        Returns:
            None: nothing; raises ValueError for an unsupported format.
        """
        if format not in self._SUPPORTED_FORMATS:
            raise ValueError(f"Unsupported file format '{format}'. Expected one of {self._SUPPORTED_FORMATS}.")

        self.path = path
        self.format = format
        self.separator = separator
        self.has_header = has_header
        self.encoding = encoding
        self.columns = columns
        self.n_rows = n_rows

    def execute(self) -> pl.LazyFrame:
        """Open the data with the scanner of its format.

        Returns:
            pl.LazyFrame: lazy data, limited to `columns` and `n_rows` when set.
        """
        if self.format == "csv":
            lf = pl.scan_csv(
                self.path,
                separator=self.separator,
                has_header=self.has_header,
                encoding=self.encoding,
                n_rows=self.n_rows,
            )
        elif self.format == "parquet":
            lf = pl.scan_parquet(self.path, n_rows=self.n_rows)
        elif self.format == "arrow":
            lf = pl.scan_ipc(self.path, n_rows=self.n_rows)
        elif self.format == "json":
            lf = pl.scan_ndjson(self.path, n_rows=self.n_rows)
        else:  # pragma: no cover - guarded in __init__
            raise ValueError(f"Unsupported file format '{self.format}'.")

        if self.columns:
            lf = lf.select(self.columns)

        return lf
