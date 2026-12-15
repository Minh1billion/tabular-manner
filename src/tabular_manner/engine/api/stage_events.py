"""Turns node start, progress and finish into per-node events along the chain feeding a sink."""

from collections.abc import Iterable, Iterator
from typing import Any

from ..application.runtime.progress import ProgressTracker
from .events import build_event


class StageReporter:
    """Reports per-node stage events; data is lazy, so upstream progress is inferred from the tracker's row counts."""

    def __init__(self, node_ids: Iterable[str], tracker: ProgressTracker | None):
        """Prepare empty bookkeeping.

        Args:
            node_ids (Iterable[str]): every node id of the graph, sets the 'total' of finished nodes
            tracker (ProgressTracker | None): row counter, None when progress tracking is off

        Returns:
            None: nothing.
        """
        self._order = list(node_ids)
        self._tracker = tracker
        self._started: set[str] = set()
        self._completed: set[str] = set()
        self._rows: dict[str, int] = {}
        self._lineage: tuple[str, ...] = ()

    @property
    def completed(self) -> int:
        """Number of nodes already reported as completed.

        Returns:
            int: completed node count.
        """
        return len(self._completed)

    def begin(self, sink_id: str, lineage: tuple[str, ...]) -> Iterator[dict[str, Any]]:
        """Start reporting for a sink and reset the counts of its upstream chain.

        Args:
            sink_id (str): sink node that starts
            lineage (tuple[str, ...]): node ids feeding the sink, in order

        Yields:
            dict[str, Any]: 'node_started' event for the sink.
        """
        self._lineage = lineage
        if self._tracker is not None:
            self._tracker.reset(lineage)
        yield from self._start(sink_id)

    def tick(self, sink_id: str, processed: int | None, total: int | None) -> Iterator[dict[str, Any]]:
        """Report progress after the sink has written more rows.

        Args:
            sink_id (str): sink node
            processed (int | None): rows written so far
            total (int | None): expected rows

        Yields:
            dict[str, Any]: 'node_started' and 'node_progress' events for upstream nodes and the sink.
        """
        for node_id, rows in self._upstream().items():
            yield from self._advance(node_id, rows)
        yield from self._advance(sink_id, processed, total)

    def end(self, sink_id: str) -> Iterator[dict[str, Any]]:
        """Close the sink and every node upstream of it.

        Args:
            sink_id (str): sink node that finished

        Yields:
            dict[str, Any]: final 'node_progress' and 'node_completed' events.
        """
        upstream = self._upstream()
        for node_id, rows in upstream.items():
            yield from self._advance(node_id, rows)
        for node_id in self._lineage:
            yield from self._finish(node_id)
        # A sink that never reported progress (small write) inherits the row count of the last upstream node.
        if sink_id not in self._rows and self._lineage:
            rows = upstream.get(self._lineage[-1])
            yield from self._advance(sink_id, rows, rows)
        yield from self._finish(sink_id)

    def finish_all(self) -> Iterator[dict[str, Any]]:
        """Complete every node that has not been reported yet.

        Yields:
            dict[str, Any]: 'node_completed' events.
        """
        for node_id in self._order:
            yield from self._finish(node_id)

    def _upstream(self) -> dict[str, int]:
        """Read the current row counts of the sink's chain.

        Returns:
            dict[str, int]: rows seen per node id, empty when tracking is off.
        """
        if self._tracker is None:
            return {}
        return self._tracker.snapshot(self._lineage)

    def _start(self, node_id: str) -> Iterator[dict[str, Any]]:
        """Announce a node once.

        Args:
            node_id (str): node to announce

        Yields:
            dict[str, Any]: one 'node_started' event, or none if already started or completed.
        """
        if node_id in self._started or node_id in self._completed:
            return
        self._started.add(node_id)
        yield build_event("node_started", node_id=node_id)

    def _advance(self, node_id: str, rows: int | None, total: int | None = None) -> Iterator[dict[str, Any]]:
        """Announce row progress when the count has changed.

        Args:
            node_id (str): node to report
            rows (int | None): rows processed so far
            total (int | None): expected rows

        Yields:
            dict[str, Any]: 'node_started' and 'node_progress' events; none if rows is empty, unchanged or the node is
                completed.
        """
        if rows is None or rows <= 0 or node_id in self._completed or self._rows.get(node_id) == rows:
            return
        self._rows[node_id] = rows
        yield from self._start(node_id)
        yield build_event("node_progress", node_id=node_id, rows_processed=rows, rows_total=total)

    def _finish(self, node_id: str) -> Iterator[dict[str, Any]]:
        """Announce that a node is done, once.

        Args:
            node_id (str): node to complete

        Yields:
            dict[str, Any]: 'node_started' if needed, then 'node_completed'.
        """
        if node_id in self._completed:
            return
        yield from self._start(node_id)
        self._completed.add(node_id)
        yield build_event(
            "node_completed",
            node_id=node_id,
            processed=len(self._completed),
            total=len(self._order),
            rows_processed=self._rows.get(node_id),
        )
