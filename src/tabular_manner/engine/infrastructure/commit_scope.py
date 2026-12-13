import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar


class CommitScope:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._actions: list[tuple[Callable[[], None], Callable[[], None]]] = []

    def defer(self, finalize: Callable[[], None], abort: Callable[[], None]) -> None:
        with self._lock:
            self._actions.append((finalize, abort))

    def commit(self) -> None:
        with self._lock:
            actions, self._actions = self._actions, []
        for index, (finalize, _) in enumerate(actions):
            try:
                finalize()
            except BaseException:
                self._abort_all(actions[index:])
                raise

    def abort(self) -> None:
        with self._lock:
            actions, self._actions = self._actions, []
        self._abort_all(actions)

    @staticmethod
    def _abort_all(actions: list[tuple[Callable[[], None], Callable[[], None]]]) -> None:
        for _, abort in reversed(actions):
            try:
                abort()
            except Exception:
                pass


_current: ContextVar[CommitScope | None] = ContextVar("commit_scope", default=None)


def current_scope() -> CommitScope | None:
    return _current.get()


@contextmanager
def activate(scope: CommitScope) -> Iterator[CommitScope]:
    token = _current.set(scope)
    try:
        yield scope
    finally:
        _current.reset(token)
