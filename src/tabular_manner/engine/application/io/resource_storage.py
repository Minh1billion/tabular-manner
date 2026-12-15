"""Saves and loads named datasets as Parquet files through a storage repository."""

from collections.abc import Iterator
from typing import Any

import polars as pl

from ..ports.resource_storage_repository import ResourceStorageRepository
from .defaults import CHUNK_ROWS, PROGRESS_THRESHOLD_ROWS


class ResourceStorage:
    """Stores each resource as `<key>.parquet` in a bucket; a default bucket is used when none is given."""

    def __init__(self, repository: ResourceStorageRepository, bucket: str | None = None):
        """Keep the backend and the default bucket.

        Args:
            repository (ResourceStorageRepository): storage backend
            bucket (str | None): default bucket

        Returns:
            None: nothing.
        """
        self._repository = repository
        self._bucket = bucket

    def save(self, key: str, lf: pl.LazyFrame, bucket: str | None = None) -> None:
        """Write a LazyFrame as `<key>.parquet`.

        Args:
            key (str): resource name
            lf (pl.LazyFrame): data to save
            bucket (str | None): target bucket

        Returns:
            None: nothing.
        """
        with self._repository.write_target(key=f"{key}.parquet", bucket=bucket or self._bucket) as path:
            lf.sink_parquet(path, mkdir=True, storage_options=self._repository.storage_options)

    def save_streaming(
        self,
        key: str,
        lf: pl.LazyFrame,
        bucket: str | None = None,
        chunk_size: int = CHUNK_ROWS,
        estimate_total: bool = True,
        progress_threshold_rows: int | None = PROGRESS_THRESHOLD_ROWS,
        total: int | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Save with progress events when the backend and the data size allow it.

        Args:
            key (str): resource name
            lf (pl.LazyFrame): data to save
            bucket (str | None): target bucket
            chunk_size (int): rows per batch
            estimate_total (bool): count rows first when total is unknown
            progress_threshold_rows (int | None): at or below this size no progress is reported
            total (int | None): known row count

        Yields:
            dict[str, Any]: {'processed', 'total'} items; nothing for small writes.
        """
        # Rows are counted only when progress needs a total; if counting fails, progress is reported without one.
        if total is None and (estimate_total or not getattr(self._repository, "supports_streaming_write", False)):
            try:
                total = lf.select(pl.len()).collect(engine="streaming").item()
            except Exception:
                total = None

        # Backends without batch writing save in one go, wrapped by a 0 and a final progress item.
        if not getattr(self._repository, "supports_streaming_write", False):
            if total is not None:
                yield {"processed": 0, "total": total}
            self.save(key, lf, bucket=bucket)
            if total is not None:
                yield {"processed": total, "total": total}
            return

        if total is not None and progress_threshold_rows is not None and total <= progress_threshold_rows:
            self.save(key, lf, bucket=bucket)
            return

        yield from self._repository.save_streaming(
            key=f"{key}.parquet",
            lf=lf,
            total=total,
            chunk_size=chunk_size,
            bucket=bucket or self._bucket,
        )

    def load(self, key: str, bucket: str | None = None) -> pl.LazyFrame:
        """Open a resource lazily.

        Args:
            key (str): resource name
            bucket (str | None): bucket holding it

        Returns:
            pl.LazyFrame: lazy scan of the Parquet file.
        """
        ref = self._repository.get_object(key=f"{key}.parquet", bucket=bucket or self._bucket)
        return pl.scan_parquet(ref, storage_options=self._repository.storage_options)

    def list(self, bucket: str | None = None) -> list[str]:
        """List stored resources.

        Args:
            bucket (str | None): bucket to list

        Returns:
            list[str]: resource names without the '.parquet' suffix, sorted.
        """
        entries = self._repository.list(bucket=bucket or self._bucket)
        return sorted(name[: -len(".parquet")] for name in entries if name.endswith(".parquet"))

    def delete(self, key: str, bucket: str | None = None) -> None:
        """Remove a resource.

        Args:
            key (str): resource name
            bucket (str | None): bucket holding it

        Returns:
            None: nothing.
        """
        self._repository.delete(key=f"{key}.parquet", bucket=bucket or self._bucket)
