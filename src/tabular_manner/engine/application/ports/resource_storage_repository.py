"""Port: storage contract for resources saved as files."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any, Protocol

import polars as pl


class ResourceStorageRepository(Protocol):
    """Contract for backends that store resources as files; keys are file names inside a bucket."""

    supports_streaming_write: bool = False

    @property
    def storage_options(self) -> dict[str, str] | None:
        """Extra options Polars needs to reach the storage, such as S3 credentials.

        Returns:
            dict[str, str] | None: options, or None for local files.
        """

    def resolve_write_path(self, key: str, bucket: str | None = None) -> str:
        """Get the full path or URI where a key would be written.

        Args:
            key (str): file name
            bucket (str | None): target bucket

        Returns:
            str: path or URI.
        """

    @contextmanager
    def write_target(self, key: str, bucket: str | None = None) -> Iterator[str]:
        """Provide a path to write to; backends may make the write atomic.

        Args:
            key (str): file name
            bucket (str | None): target bucket

        Yields:
            str: path or URI to write to.
        """
        yield self.resolve_write_path(key, bucket)

    def save_streaming(
        self,
        key: str,
        lf: pl.LazyFrame,
        total: int | None,
        chunk_size: int,
        bucket: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Write a LazyFrame batch by batch while reporting progress.

        Args:
            key (str): file name
            lf (pl.LazyFrame): data to write
            total (int | None): expected rows
            chunk_size (int): rows per batch
            bucket (str | None): target bucket

        Yields:
            dict[str, Any]: {'processed', 'total'} after each batch.
        """

    def get_object(self, key: str, bucket: str | None = None) -> str:
        """Locate a stored file.

        Args:
            key (str): file name
            bucket (str | None): bucket holding it

        Returns:
            str: path or URI to read; raises KeyError if missing.
        """

    def list(self, bucket: str | None = None) -> list[str]:
        """List the stored files of a bucket.

        Args:
            bucket (str | None): bucket to list

        Returns:
            list[str]: file names, sorted.
        """

    def delete(self, key: str, bucket: str | None = None) -> None:
        """Remove a stored file.

        Args:
            key (str): file name
            bucket (str | None): bucket holding it

        Returns:
            None: nothing; raises KeyError if missing.
        """

    def cleanup_stale(self, older_than: timedelta) -> int:
        """Remove leftovers of interrupted writes.

        Args:
            older_than (timedelta): only leftovers older than this are removed

        Returns:
            int: number of items removed.
        """
