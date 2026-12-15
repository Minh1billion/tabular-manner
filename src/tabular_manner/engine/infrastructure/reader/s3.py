"""Reader for CSV, Parquet, Arrow and NDJSON data stored in an S3 object."""

import polars as pl

from ...application.io.defaults import FILE_FORMATS
from ...application.ports.reader_adapter import ReaderAdapter
from ..s3.config import build_storage_options


class S3ReaderAdapter(ReaderAdapter):
    """Lazily reads an S3 object in one of the supported formats."""

    _SUPPORTED_FORMATS = FILE_FORMATS

    def __init__(
        self,
        bucket_name: str,
        key: str,
        format: str = "csv",
        separator: str = ",",
        has_header: bool = True,
        encoding: str = "utf8",
        columns: list[str] | None = None,
        n_rows: int | None = None,
        region: str = "us-east-1",
        endpoint_url: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        allow_http: bool = False,
        path_style: bool = True,
    ):
        """Keep the read settings.

        Args:
            bucket_name (str): S3 bucket
            key (str): object key
            format (str): 'csv', 'parquet', 'arrow' or 'json' (newline-delimited)
            separator (str): CSV delimiter
            has_header (bool): CSV has a header row
            encoding (str): CSV text encoding
            columns (list[str] | None): columns to keep
            n_rows (int | None): row limit
            region (str): S3 region
            endpoint_url (str | None): custom endpoint
            access_key_id (str | None): access key
            secret_access_key (str | None): secret key
            allow_http (bool): allow plain-HTTP endpoints
            path_style (bool): use path-style URLs

        Returns:
            None: nothing; raises ValueError for an unsupported format.
        """
        if format not in self._SUPPORTED_FORMATS:
            raise ValueError(f"Unsupported file format '{format}'. Expected one of {self._SUPPORTED_FORMATS}.")

        self.path = f"s3://{bucket_name}/{key}"
        self.format = format
        self.separator = separator
        self.has_header = has_header
        self.encoding = encoding
        self.columns = columns
        self.n_rows = n_rows
        self.storage_options = build_storage_options(
            region=region,
            endpoint_url=endpoint_url,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            allow_http=allow_http,
            path_style=path_style,
        )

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
                storage_options=self.storage_options,
            )
        elif self.format == "parquet":
            lf = pl.scan_parquet(self.path, n_rows=self.n_rows, storage_options=self.storage_options)
        elif self.format == "arrow":
            lf = pl.scan_ipc(self.path, n_rows=self.n_rows, storage_options=self.storage_options)
        # The format was checked in __init__, so the last case is 'json' (newline-delimited).
        else:
            lf = pl.scan_ndjson(self.path, n_rows=self.n_rows, storage_options=self.storage_options)

        if self.columns:
            lf = lf.select(self.columns)

        return lf
