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
    supports_streaming_write = True

    def __init__(self, root: str = ".tm", namespace: str = "", journal: TmpJournal | None = None):
        self._journal = journal
        self._root = Path(root).resolve()
        self._namespace = namespace.strip("/")
        self._root.mkdir(parents=True, exist_ok=True)

    @property
    def storage_options(self) -> dict[str, str] | None:
        return None

    def _resolve_bucket_dir(self, bucket: str | None = None) -> Path:
        bucket_name = check_bucket_name(bucket) or "default"
        parts = [bucket_name]
        if self._namespace:
            parts.append(self._namespace)
        candidate = self._root.joinpath(*parts).resolve()
        if candidate != self._root and self._root not in candidate.parents:
            raise ValueError(f"Invalid bucket name '{bucket}'")
        return candidate

    def _resolve_object_path(self, key: str, bucket: str | None = None) -> Path:
        if not key or not key.strip():
            raise ValueError("'key' must not be empty")

        bucket_dir = self._resolve_bucket_dir(bucket)
        candidate = (bucket_dir / key).resolve()
        if bucket_dir not in candidate.parents:
            raise ValueError(f"Invalid key '{key}'")
        return candidate

    def resolve_write_path(self, key: str, bucket: str | None = None) -> str:
        path = self._resolve_object_path(key, bucket)
        path.parent.mkdir(parents=True, exist_ok=True)
        return str(path)

    @contextmanager
    def write_target(self, key: str, bucket: str | None = None) -> Iterator[str]:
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
        path = Path(self.resolve_write_path(key, bucket))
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
        except BaseException:
            if writer is not None:
                writer.close()
            discard_tmp(str(tmp_path), self._journal)
            raise
        else:
            if writer is not None:
                writer.close()
            if not wrote_any_batch:
                discard_tmp(str(tmp_path), self._journal)
                with atomic_path(str(path), self._journal) as target:
                    lf.sink_parquet(target, mkdir=True)
            else:
                commit_file(str(tmp_path), str(path), self._journal)

    def get_object(self, key: str, bucket: str | None = None) -> str:
        path = self._resolve_object_path(key, bucket)
        if not path.exists():
            raise KeyError(f"No resource found under key '{key}'")
        return str(path)

    def list(self, bucket: str | None = None) -> list[str]:
        target_dir = self._resolve_bucket_dir(bucket)
        if not target_dir.exists():
            return []
        return sorted(p.relative_to(target_dir).as_posix() for p in target_dir.rglob("*") if p.is_file())

    def delete(self, key: str, bucket: str | None = None) -> None:
        path = self._resolve_object_path(key, bucket)
        if not path.exists():
            raise KeyError(f"No resource found under key '{key}'")
        path.unlink()

    def cleanup_stale(self, older_than: timedelta) -> int:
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
