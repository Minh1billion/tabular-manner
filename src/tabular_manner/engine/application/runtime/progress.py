import threading
from collections.abc import Iterable, Iterator
from contextlib import contextmanager

import polars as pl

TRACKER_META_KEY = "progress_tracker"
LINEAGE_META_KEY = "lineage"
SOURCE_ROWS_KEY = "source_rows"


class ProgressTracker:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rows: dict[str, int] = {}
        self._aliases: dict[str, str] = {}
        self._paused = 0

    def tap(self, lf: pl.LazyFrame, node_id: str) -> pl.LazyFrame:
        with self._lock:
            self._rows.setdefault(node_id, 0)

        def count(df: pl.DataFrame) -> pl.DataFrame:
            with self._lock:
                if not self._paused:
                    self._rows[node_id] += df.height
            return df

        return lf.map_batches(count, streamable=True)

    def alias(self, node_id: str, target_id: str) -> None:
        with self._lock:
            self._aliases[node_id] = self._aliases.get(target_id, target_id)

    @contextmanager
    def paused(self) -> Iterator[None]:
        with self._lock:
            self._paused += 1
        try:
            yield
        finally:
            with self._lock:
                self._paused -= 1

    def reset(self, node_ids: Iterable[str]) -> None:
        with self._lock:
            for node_id in node_ids:
                if node_id in self._rows:
                    self._rows[node_id] = 0

    def snapshot(self, node_ids: Iterable[str] | None = None) -> dict[str, int]:
        with self._lock:
            if node_ids is None:
                node_ids = [*self._rows.keys(), *self._aliases.keys()]
            result: dict[str, int] = {}
            for key in node_ids:
                source = self._aliases.get(key, key)
                if source in self._rows:
                    result[key] = self._rows[source]
            return result
