"""Writer that saves data to an S3 object."""

import polars as pl

from ...application.io.defaults import FILE_FORMATS
from ...application.ports.writer_adapter import WriterAdapter
from ..s3.config import build_storage_options


class S3WriterAdapter(WriterAdapter):
    """Writes a LazyFrame to S3 in one of the supported formats."""

    _SUPPORTED_FORMATS = FILE_FORMATS

    def __init__(
        self,
        bucket_name: str,
        key: str,
        format: str = "csv",
        separator: str = ",",
        include_header: bool = True,
        region: str = "us-east-1",
        endpoint_url: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        allow_http: bool = False,
        path_style: bool = True,
    ):
        """Keep the write settings.

        Args:
            bucket_name (str): S3 bucket
            key (str): object key
            format (str): 'csv', 'parquet', 'arrow' or 'json'
            separator (str): CSV delimiter
            include_header (bool): write a CSV header row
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
        self.include_header = include_header
        self.storage_options = build_storage_options(
            region=region,
            endpoint_url=endpoint_url,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            allow_http=allow_http,
            path_style=path_style,
        )

    def execute(self, lf: pl.LazyFrame) -> None:
        """Write all data to the S3 object.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """
        if self.format == "csv":
            lf.sink_csv(
                self.path,
                separator=self.separator,
                include_header=self.include_header,
                storage_options=self.storage_options,
            )
        elif self.format == "parquet":
            lf.sink_parquet(self.path, storage_options=self.storage_options)
        elif self.format == "arrow":
            lf.sink_ipc(self.path, storage_options=self.storage_options)
        # The format was checked in __init__, so the last case is 'json' (newline-delimited).
        else:
            lf.sink_ndjson(self.path, storage_options=self.storage_options)
