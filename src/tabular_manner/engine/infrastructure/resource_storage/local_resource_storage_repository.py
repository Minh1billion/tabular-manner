"""Local-folder storage of resources as files."""

import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow.parquet as pq

from ...application.ports.resource_storage_repository import ResourceStorageRepository
from ...domain.bucket import check_bucket_name
from ..atomic import atomic_path, commit_file, discard_tmp, new_tmp_path
from ..tmp_journal import TMP_SUFFIX, TmpJournal


class LocalResourceStorageRepository(ResourceStorageRepository):
    """Stores resources under `<root>/<bucket>/<namespace>/<key>`."""

    supports_streaming_write = True

    def __init__(self, root: str = ".tm", namespace: str = "", journal: TmpJournal | None = None):
        """Prepare the root folder.

        Args:
            root (str): base folder, created if missing
            namespace (str): sub-folder name inside each bucket
            journal (TmpJournal | None): records temporary files so a crash can be cleaned up

        Returns:
            None: nothing.
        """
        self._journal = journal
        self._root = Path(root).resolve()
        self._namespace = namespace.strip("/")
        self._root.mkdir(parents=True, exist_ok=True)

    @property
    def storage_options(self) -> dict[str, str] | None:
        """Polars needs no extra options for local files.

        Returns:
            None: always None.
        """
        return None

    def resolve_write_path(self, key: str, bucket: str | None = None) -> str:
        """Get the file path of a key and create its parent folders.

        Args:
            key (str): file name
            bucket (str | None): target bucket

        Returns:
            str: absolute path; raises ValueError for an empty or escaping key.
        """
        path = self._resolve_object_path(key, bucket)
        path.parent.mkdir(parents=True, exist_ok=True)
        return str(path)

    @contextmanager
    def write_target(self, key: str, bucket: str | None = None) -> Iterator[str]:
        """Provide a temporary path that is published as the real file when the write succeeds.

        Args:
            key (str): file name
            bucket (str | None): target bucket

        Yields:
            str: temporary path to write to.
        """
        with atomic_path(self.resolve_write_path(key, bucket), self._journal) as path:
            yield path

    def save_streaming(
        self,
        key: str,
        lf: pl.LazyFrame,
        total: int | None,
        chunk_size: int,
        bucket: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Write Parquet batch by batch and report progress.

        Args:
            key (str): file name
            lf (pl.LazyFrame): data to write
            total (int | None): expected rows
            chunk_size (int): rows per batch
            bucket (str | None): target bucket

        Yields:
            dict[str, Any]: {'processed', 'total'} after each batch.
        """
        path = Path(self.resolve_write_path(key, bucket))
        # Batches go to a temporary file, so a failure never leaves a partial file at the target.
        tmp_path = Path(new_tmp_path(str(path), self._journal))

        processed = 0
        writer: pq.ParquetWriter | None = None
        wrote_any_batch = False
        try:
            for batch in lf.collect_batches(chunk_size=chunk_size):
                wrote_any_batch = True
                table = batch.to_arrow()
                if writer is None:
                    writer = pq.ParquetWriter(str(tmp_path), table.schema)
                writer.write_table(table)
                processed += batch.height
                yield {"processed": processed, "total": total}
        # BaseException also covers cancellation (GeneratorExit), so the writer is closed and the temporary file
        # removed.
        except BaseException:
            if writer is not None:
                writer.close()
            discard_tmp(str(tmp_path), self._journal)
            raise
        else:
            if writer is not None:
                writer.close()
            # No batches means the data is empty, so a normal sink writes the empty file instead.
            if not wrote_any_batch:
                discard_tmp(str(tmp_path), self._journal)
                with atomic_path(str(path), self._journal) as target:
                    lf.sink_parquet(target, mkdir=True)
            else:
                # Renames now or, inside a run, when the run commits, so a cancelled run publishes nothing.
                commit_file(str(tmp_path), str(path), self._journal)

    def get_object(self, key: str, bucket: str | None = None) -> str:
        """Locate a stored file.

        Args:
            key (str): file name
            bucket (str | None): bucket holding it

        Returns:
            str: absolute path; raises KeyError if missing.
        """
        path = self._resolve_object_path(key, bucket)
        if not path.exists():
            raise KeyError(f"No resource found under key '{key}'")
        return str(path)

    def list(self, bucket: str | None = None) -> list[str]:
        """List the files of a bucket, including sub-folders.

        Args:
            bucket (str | None): bucket to list

        Returns:
            list[str]: relative POSIX paths, sorted.
        """
        target_dir = self._resolve_bucket_dir(bucket)
        if not target_dir.exists():
            return []
        return sorted(p.relative_to(target_dir).as_posix() for p in target_dir.rglob("*") if p.is_file())

    def delete(self, key: str, bucket: str | None = None) -> None:
        """Delete a stored file.

        Args:
            key (str): file name
            bucket (str | None): bucket holding it

        Returns:
            None: nothing; raises KeyError if missing.
        """
        path = self._resolve_object_path(key, bucket)
        if not path.exists():
            raise KeyError(f"No resource found under key '{key}'")
        path.unlink()

    def cleanup_stale(self, older_than: timedelta) -> int:
        """Delete leftover temporary files under the root that are older than a given age.

        Args:
            older_than (timedelta): minimum age of what is removed

        Returns:
            int: number of files removed.
        """
        cutoff = time.time() - older_than.total_seconds()
        removed = 0
        for dirpath, _, filenames in os.walk(self._root):
            for name in filenames:
                if not TMP_SUFFIX.search(name):
                    continue
                path = os.path.join(dirpath, name)
                try:
                    if os.stat(path).st_mtime < cutoff:
                        os.remove(path)
                        removed += 1
                except FileNotFoundError:
                    continue
        return removed

    def _resolve_bucket_dir(self, bucket: str | None = None) -> Path:
        """Get the folder of a bucket and check it stays inside the root.

        Args:
            bucket (str | None): bucket name, None means 'default'

        Returns:
            Path: resolved folder; raises ValueError if it would leave the root.
        """
        bucket_name = check_bucket_name(bucket) or "default"
        parts = [bucket_name]
        if self._namespace:
            parts.append(self._namespace)
        candidate = self._root.joinpath(*parts).resolve()
        if candidate != self._root and self._root not in candidate.parents:
            raise ValueError(f"Invalid bucket name '{bucket}'")
        return candidate

    def _resolve_object_path(self, key: str, bucket: str | None = None) -> Path:
        """Get the path of a key and check it stays inside the bucket folder.

        Args:
            key (str): file name
            bucket (str | None): bucket name

        Returns:
            Path: resolved path; raises ValueError for an empty or escaping key.
        """
        if not key or not key.strip():
            raise ValueError("'key' must not be empty")

        bucket_dir = self._resolve_bucket_dir(bucket)
        candidate = (bucket_dir / key).resolve()
        # Rejects keys like '../x' that would resolve outside the bucket folder.
        if bucket_dir not in candidate.parents:
            raise ValueError(f"Invalid key '{key}'")
        return candidate
