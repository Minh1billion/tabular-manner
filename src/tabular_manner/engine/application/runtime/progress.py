"""Thread-safe row counters used to report progress of lazy pipelines."""

import threading
from collections.abc import Iterable, Iterator
from contextlib import contextmanager

import polars as pl

# Keys under which the tracker, the node lineage and the source row counter travel inside Plan.meta.
TRACKER_META_KEY = "progress_tracker"
LINEAGE_META_KEY = "lineage"
SOURCE_ROWS_KEY = "source_rows"


class ProgressTracker:
    """Counts the rows flowing through nodes while Polars streams the data."""

    def __init__(self) -> None:
        """Create empty counters.

        Returns:
            None: nothing.
        """
        self._lock = threading.Lock()
        self._rows: dict[str, int] = {}
        self._aliases: dict[str, str] = {}
        self._paused = 0

    def tap(self, lf: pl.LazyFrame, node_id: str) -> pl.LazyFrame:
        """Wrap a frame so its rows are counted when it is computed.

        Args:
            lf (pl.LazyFrame): data produced by a node
            node_id (str): node whose rows are counted

        Returns:
            pl.LazyFrame: same data with a counting step added.
        """
        with self._lock:
            self._rows.setdefault(node_id, 0)

        def count(df: pl.DataFrame) -> pl.DataFrame:
            """Add the batch's row count to the node's counter.

            Args:
                df (pl.DataFrame): one batch of data

            Returns:
                pl.DataFrame: the same batch, unchanged.
            """
            with self._lock:
                if not self._paused:
                    self._rows[node_id] += df.height
            return df

        # map_batches runs per chunk during streaming; streamable=True keeps the query streamable so counting does not
        # force a full load.
        return lf.map_batches(count, streamable=True)

    def alias(self, node_id: str, target_id: str) -> None:
        """Make a node share another node's counter.

        Args:
            node_id (str): node that reuses the count
            target_id (str): node that is really counted

        Returns:
            None: nothing; used by nodes that keep the row count unchanged.
        """
        with self._lock:
            # Follows an existing alias so chains point straight at the node that is actually counted.
            self._aliases[node_id] = self._aliases.get(target_id, target_id)

    @contextmanager
    def paused(self) -> Iterator[None]:
        """Stop counting temporarily, for example during a row-count query.

        Yields:
            None: counting resumes when the block ends.
        """
        with self._lock:
            self._paused += 1
        try:
            yield
        finally:
            with self._lock:
                self._paused -= 1

    def reset(self, node_ids: Iterable[str]) -> None:
        """Set the counters of some nodes back to zero.

        Args:
            node_ids (Iterable[str]): nodes to reset

        Returns:
            None: nothing.
        """
        with self._lock:
            for node_id in node_ids:
                if node_id in self._rows:
                    self._rows[node_id] = 0

    def snapshot(self, node_ids: Iterable[str] | None = None) -> dict[str, int]:
        """Read the current counts.

        Args:
            node_ids (Iterable[str] | None): nodes to read, None means all

        Returns:
            dict[str, int]: rows counted per node id; an alias shows its target's count.
        """
        with self._lock:
            if node_ids is None:
                node_ids = [*self._rows.keys(), *self._aliases.keys()]
            result: dict[str, int] = {}
            for key in node_ids:
                source = self._aliases.get(key, key)
                if source in self._rows:
                    result[key] = self._rows[source]
            return result
