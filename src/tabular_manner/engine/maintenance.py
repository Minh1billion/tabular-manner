"""Background sweeping of stale temporary outputs."""

import logging
import threading
from datetime import timedelta
from typing import Protocol

logger = logging.getLogger(__name__)


class StaleCleanable(Protocol):
    """Anything that can delete leftovers of interrupted writes."""

    def cleanup_stale(self, older_than: timedelta) -> int:
        """Delete leftovers older than a given age.

        Args:
            older_than (timedelta): minimum age of what is removed

        Returns:
            int: number of items removed.
        """


class CombinedCleanable:
    """Runs several cleanables in turn; one failing does not stop the others."""

    def __init__(self, *targets: StaleCleanable):
        """Keep the targets.

        Args:
            *targets (StaleCleanable): cleanables to run

        Returns:
            None: nothing.
        """
        self._targets = targets

    def cleanup_stale(self, older_than: timedelta) -> int:
        """Run cleanup_stale on every target, logging failures.

        Args:
            older_than (timedelta): minimum age of what is removed

        Returns:
            int: total number of items removed.
        """
        removed = 0
        for target in self._targets:
            try:
                removed += target.cleanup_stale(older_than)
            except Exception:
                logger.warning("stale output cleanup failed", exc_info=True)
        return removed


class StaleCleaner:
    """Calls cleanup_stale on a target at fixed intervals in a background thread."""

    def __init__(self, target: StaleCleanable, interval: timedelta, min_age: timedelta):
        """Keep the settings.

        Args:
            target (StaleCleanable): what to clean
            interval (timedelta): wait between sweeps
            min_age (timedelta): only leftovers older than this are removed

        Returns:
            None: nothing; raises ValueError for a non-positive interval or age.
        """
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
        """Start the background thread, once.

        Returns:
            None: nothing.
        """
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="tm-stale-cleaner", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """Stop the thread and wait for it.

        Args:
            timeout (float): seconds to wait for the thread

        Returns:
            None: nothing.
        """
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout)

    def run_once(self) -> int:
        """Do one sweep now; errors are logged, not raised.

        Returns:
            int: number of items removed, 0 if the sweep failed.
        """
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
        """Thread loop: sweep, then wait for the next interval or for stop().

        Returns:
            None: nothing.
        """
        while not self._stop.is_set():
            self.run_once()
            self._stop.wait(self._interval.total_seconds())
