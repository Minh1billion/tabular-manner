"""Public API for stored data resources: import, export, list, read and delete."""

from collections.abc import Iterator
from typing import Any

import polars as pl

from ..application.io.reader_factory import ReaderFactory
from ..application.io.resource_storage import ResourceStorage
from ..application.io.writer_factory import WriterFactory
from .events import build_event, build_failure


class DataResource:
    """Manage named datasets saved in resource storage; every method is a generator of progress events."""

    def __init__(self, resource_storage: ResourceStorage, reader_factory: ReaderFactory, writer_factory: WriterFactory):
        """Keep the collaborators used by every operation.

        Args:
            resource_storage (ResourceStorage): where datasets are saved
            reader_factory (ReaderFactory): creates readers for import sources
            writer_factory (WriterFactory): creates writers for exports

        Returns:
            None: nothing.
        """
        self._resource_storage = resource_storage
        self._reader_factory = reader_factory
        self._writer_factory = writer_factory

    def import_source(
        self,
        key: str,
        source_kind: str,
        source_params: dict[str, Any],
        bucket: str | None = None,
        overwrite: bool = False,
    ) -> Iterator[dict[str, Any]]:
        """Read an external source and save it as a stored resource.

        Args:
            key (str): name to save under
            source_kind (str): reader kind such as 'file', 'database' or 's3'
            source_params (dict[str, Any]): arguments for that reader
            bucket (str | None): target bucket, None for the default
            overwrite (bool): allow replacing an existing resource

        Yields:
            dict[str, Any]: progress events; 'completed' carries key, bucket, columns and row_count, 'failed' carries
                the error.
        """
        try:
            yield build_event("validating", key=key)
            if not key or not key.strip():
                raise ValueError("'key' must not be empty")

            yield build_event("checking_existing", key=key, bucket=bucket)
            if self.exists(key, bucket=bucket) and not overwrite:
                raise ValueError(
                    f"Resource '{key}' already exists in bucket '{bucket}'. Pass overwrite=True to replace it."
                )

            yield build_event("reading_source", source_kind=source_kind)
            lf = self._reader_factory.read(source_kind, **source_params)
            schema = lf.collect_schema()
            if not schema.names():
                raise ValueError(f"Source '{source_kind}' produced no columns; nothing to import")
            yield build_event("source_read", columns=schema.names())

            yield build_event("saving", key=key, bucket=bucket)
            self._resource_storage.save(key, lf, bucket=bucket)
            yield build_event("saved", key=key)

            yield build_event("counting_rows", key=key)
            row_count = self._resource_storage.load(key, bucket=bucket).select(pl.len()).collect().item()

            yield build_event(
                "completed", data={"key": key, "bucket": bucket, "columns": schema.names(), "row_count": row_count}
            )
        except Exception as exc:
            yield build_failure(exc)

    def export(
        self, key: str, writer_kind: str, writer_params: dict[str, Any], format: str = "csv", bucket: str | None = None
    ) -> Iterator[dict[str, Any]]:
        """Write a stored resource to an external target.

        Args:
            key (str): resource to export
            writer_kind (str): writer kind such as 'file', 'database' or 's3'
            writer_params (dict[str, Any]): arguments for that writer
            format (str): output file format
            bucket (str | None): bucket holding the resource

        Yields:
            dict[str, Any]: progress events; 'completed' carries key, bucket, writer_kind and format.
        """
        try:
            yield build_event("loading", key=key, bucket=bucket)
            if not self.exists(key, bucket=bucket):
                raise ValueError(f"Resource '{key}' not found in bucket '{bucket}'")

            lf = self._resource_storage.load(key, bucket=bucket)

            yield build_event("writing", writer_kind=writer_kind, format=format)
            self._writer_factory.write(writer_kind, lf, format=format, **writer_params)

            yield build_event(
                "completed", data={"key": key, "bucket": bucket, "writer_kind": writer_kind, "format": format}
            )
        except Exception as exc:
            yield build_failure(exc)

    def list(
        self, bucket: str | None = None, prefix: str | None = None, limit: int | None = None, offset: int = 0
    ) -> Iterator[dict[str, Any]]:
        """List the resource keys of a bucket.

        Args:
            bucket (str | None): bucket to list
            prefix (str | None): keep only keys starting with this text
            limit (int | None): maximum number of keys
            offset (int): number of keys to skip first

        Yields:
            dict[str, Any]: progress events; 'completed' carries bucket and keys.
        """
        try:
            yield build_event("listing", bucket=bucket)
            keys = self._resource_storage.list(bucket=bucket)
            if prefix:
                keys = [key for key in keys if key.startswith(prefix)]
            keys = keys[offset:]
            if limit is not None:
                keys = keys[:limit]
            yield build_event("completed", data={"bucket": bucket, "keys": keys})
        except Exception as exc:
            yield build_failure(exc)

    def get(self, key: str, bucket: str | None = None, limit: int = 100, offset: int = 0) -> Iterator[dict[str, Any]]:
        """Read one page of rows from a resource.

        Args:
            key (str): resource name
            bucket (str | None): bucket holding it
            limit (int): rows per page, must be above 0
            offset (int): rows to skip, must not be negative

        Yields:
            dict[str, Any]: progress events; 'completed' carries key, bucket, row_count (all rows), returned_rows,
                offset and rows (list of dicts).
        """
        try:
            yield build_event("loading", key=key, bucket=bucket)
            if not self.exists(key, bucket=bucket):
                raise ValueError(f"Resource '{key}' not found in bucket '{bucket}'")
            if limit < 1 or offset < 0:
                raise ValueError("'limit' must be > 0 and 'offset' must be >= 0")

            lf = self._resource_storage.load(key, bucket=bucket)
            schema = lf.collect_schema()
            yield build_event("schema_loaded", schema={name: str(dtype) for name, dtype in schema.items()})

            yield build_event("counting_rows")
            total_row_count = lf.select(pl.len()).collect().item()

            yield build_event("fetching_rows", offset=offset, limit=limit)
            # Only the requested page is collected; the total row count comes from a separate count above.
            page = lf.slice(offset, limit).collect(engine="streaming")

            yield build_event(
                "completed",
                data={
                    "key": key,
                    "bucket": bucket,
                    "row_count": total_row_count,
                    "returned_rows": page.height,
                    "offset": offset,
                    "rows": page.to_dicts(),
                },
            )
        except Exception as exc:
            yield build_failure(exc)

    def exists(self, key: str, bucket: str | None = None) -> bool:
        """Check whether a resource is stored.

        Args:
            key (str): resource name
            bucket (str | None): bucket to look in

        Returns:
            bool: True if the key exists.
        """
        return key in self._resource_storage.list(bucket=bucket)

    def delete(self, key: str, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        """Remove a stored resource.

        Args:
            key (str): resource name
            bucket (str | None): bucket holding it

        Yields:
            dict[str, Any]: progress events; 'completed' carries key and bucket.
        """
        try:
            yield build_event("validating", key=key)
            if not key or not key.strip():
                raise ValueError("'key' must not be empty")

            yield build_event("checking_existing", key=key, bucket=bucket)
            if not self.exists(key, bucket=bucket):
                raise ValueError(f"Resource '{key}' not found in bucket '{bucket}'")

            yield build_event("deleting", key=key, bucket=bucket)
            self._resource_storage.delete(key, bucket=bucket)

            yield build_event("completed", data={"key": key, "bucket": bucket})
        except Exception as exc:
            yield build_failure(exc)
