from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any, Protocol

import polars as pl


class ResourceStorageRepository(Protocol):
    supports_streaming_write: bool = False

    @property
    def storage_options(self) -> dict[str, str] | None: ...

    def resolve_write_path(self, key: str, bucket: str | None = None) -> str: ...

    @contextmanager
    def write_target(self, key: str, bucket: str | None = None) -> Iterator[str]:
        yield self.resolve_write_path(key, bucket)

    def save_streaming(
        self,
        key: str,
        lf: pl.LazyFrame,
        total: int | None,
        chunk_size: int,
        bucket: str | None = None,
    ) -> Iterator[dict[str, Any]]: ...

    def get_object(self, key: str, bucket: str | None = None) -> str: ...

    def list(self, bucket: str | None = None) -> list[str]: ...

    def delete(self, key: str, bucket: str | None = None) -> None: ...

    def cleanup_stale(self, older_than: timedelta) -> int: ...
