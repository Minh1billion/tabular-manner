import logging
import threading
from datetime import timedelta
from typing import Protocol

logger = logging.getLogger(__name__)


class StaleCleanable(Protocol):
    def cleanup_stale(self, older_than: timedelta) -> int: ...


class CombinedCleanable:
    def __init__(self, *targets: StaleCleanable):
        self._targets = targets

    def cleanup_stale(self, older_than: timedelta) -> int:
        removed = 0
        for target in self._targets:
            try:
                removed += target.cleanup_stale(older_than)
            except Exception:
                logger.warning("stale output cleanup failed", exc_info=True)
        return removed


class StaleCleaner:
    def __init__(self, target: StaleCleanable, interval: timedelta, min_age: timedelta):
        if interval.total_seconds() <= 0:
            raise ValueError("'interval' must be positive")
        if min_age.total_seconds() <= 0:
            raise ValueError("'min_age' must be positive")
        self._target = target
        self._interval = interval
        self._min_age = min_age
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="tm-stale-cleaner", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout)

    def run_once(self) -> int:
        try:
            removed = self._target.cleanup_stale(self._min_age)
        except Exception:
            logger.warning("stale output cleanup failed", exc_info=True)
            return 0
        if removed:
            logger.info("stale output cleanup removed %d leftover item(s)", removed)
        return removed

    def _run(self) -> None:
        # Sweep once on start: leftovers from a previous crash should not wait a full interval.
        while not self._stop.is_set():
            self.run_once()
            self._stop.wait(self._interval.total_seconds())
