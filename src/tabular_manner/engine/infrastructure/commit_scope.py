"""Collects file publishes during a run so they can be committed together or rolled back."""

import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar


class CommitScope:
    """Holds pairs of (finalize, abort) actions until commit() or abort() is called."""

    def __init__(self) -> None:
        """Start with no actions.

        Returns:
            None: nothing.
        """
        self._lock = threading.Lock()
        self._actions: list[tuple[Callable[[], None], Callable[[], None]]] = []

    def defer(self, finalize: Callable[[], None], abort: Callable[[], None]) -> None:
        """Register one deferred publish.

        Args:
            finalize (Callable[[], None]): makes the output visible
            abort (Callable[[], None]): discards the output instead

        Returns:
            None: nothing.
        """
        with self._lock:
            self._actions.append((finalize, abort))

    def commit(self) -> None:
        """Run every finalize action in order; if one fails, abort the rest.

        Returns:
            None: nothing; re-raises the failure.
        """
        with self._lock:
            # Swapping under the lock makes every action run exactly once, outside the lock.
            actions, self._actions = self._actions, []
        for index, (finalize, _) in enumerate(actions):
            try:
                finalize()
            except BaseException:
                self._abort_all(actions[index:])
                raise

    def abort(self) -> None:
        """Run every abort action.

        Returns:
            None: nothing.
        """
        with self._lock:
            actions, self._actions = self._actions, []
        self._abort_all(actions)

    @staticmethod
    def _abort_all(actions: list[tuple[Callable[[], None], Callable[[], None]]]) -> None:
        """Run abort actions, latest first, ignoring their errors.

        Args:
            actions (list[tuple[Callable[[], None], Callable[[], None]]]): (finalize, abort) pairs to abort

        Returns:
            None: nothing.
        """
        # Latest first, so publishes are undone in reverse order; errors are ignored so one failing cleanup does not
        # stop the others.
        for _, abort in reversed(actions):
            try:
                abort()
            except Exception:
                pass


# A ContextVar keeps the scope per thread or task, so concurrent runs never share one.
_current: ContextVar[CommitScope | None] = ContextVar("commit_scope", default=None)


def current_scope() -> CommitScope | None:
    """Get the commit scope active in this context.

    Returns:
        CommitScope | None: active scope, or None.
    """
    return _current.get()


@contextmanager
def activate(scope: CommitScope) -> Iterator[CommitScope]:
    """Make a scope active inside a with-block.

    Args:
        scope (CommitScope): scope to activate

    Yields:
        CommitScope: the same scope; the previous one is restored on exit.
    """
    token = _current.set(scope)
    try:
        yield scope
    finally:
        _current.reset(token)
