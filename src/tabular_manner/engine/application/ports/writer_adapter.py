from abc import ABC, abstractmethod
from collections.abc import Iterator
from typing import Any

import polars as pl

from ..io.defaults import CHUNK_ROWS, PROGRESS_THRESHOLD_ROWS


class WriterAdapter(ABC):
    @abstractmethod
    def execute(self, lf: pl.LazyFrame) -> None: ...

    def execute_streaming(
        self,
        lf: pl.LazyFrame,
        chunk_size: int = CHUNK_ROWS,
        progress_threshold_rows: int | None = PROGRESS_THRESHOLD_ROWS,
        total: int | None = None,
        estimate_total: bool = True,
    ) -> Iterator[dict[str, Any]] | None:
        return None
