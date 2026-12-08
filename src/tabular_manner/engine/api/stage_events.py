from collections.abc import Iterable, Iterator
from typing import Any

from ..application.runtime.progress import ProgressTracker
from .events import build_event


class StageReporter:
    def __init__(self, node_ids: Iterable[str], tracker: ProgressTracker | None):
        self._order = list(node_ids)
        self._tracker = tracker
        self._started: set[str] = set()
        self._completed: set[str] = set()
        self._rows: dict[str, int] = {}
        self._lineage: tuple[str, ...] = ()

    @property
    def completed(self) -> int:
        return len(self._completed)

    def begin(self, sink_id: str, lineage: tuple[str, ...]) -> Iterator[dict[str, Any]]:
        self._lineage = lineage
        if self._tracker is not None:
            self._tracker.reset(lineage)
        yield from self._start(sink_id)

    def tick(self, sink_id: str, processed: int | None, total: int | None) -> Iterator[dict[str, Any]]:
        for node_id, rows in self._upstream().items():
            yield from self._advance(node_id, rows)
        yield from self._advance(sink_id, processed, total)

    def end(self, sink_id: str) -> Iterator[dict[str, Any]]:
        upstream = self._upstream()
        for node_id, rows in upstream.items():
            yield from self._advance(node_id, rows)
        for node_id in self._lineage:
            yield from self._finish(node_id)
        if sink_id not in self._rows and self._lineage:
            rows = upstream.get(self._lineage[-1])
            yield from self._advance(sink_id, rows, rows)
        yield from self._finish(sink_id)

    def finish_all(self) -> Iterator[dict[str, Any]]:
        for node_id in self._order:
            yield from self._finish(node_id)

    def _upstream(self) -> dict[str, int]:
        if self._tracker is None:
            return {}
        return self._tracker.snapshot(self._lineage)

    def _start(self, node_id: str) -> Iterator[dict[str, Any]]:
        if node_id in self._started or node_id in self._completed:
            return
        self._started.add(node_id)
        yield build_event("node_started", node_id=node_id)

    def _advance(self, node_id: str, rows: int | None, total: int | None = None) -> Iterator[dict[str, Any]]:
        if rows is None or rows <= 0 or node_id in self._completed or self._rows.get(node_id) == rows:
            return
        self._rows[node_id] = rows
        yield from self._start(node_id)
        yield build_event("node_progress", node_id=node_id, rows_processed=rows, rows_total=total)

    def _finish(self, node_id: str) -> Iterator[dict[str, Any]]:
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
