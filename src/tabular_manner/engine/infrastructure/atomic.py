import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager

from .commit_scope import current_scope


def _discard(path: str) -> None:
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def commit_file(tmp_path: str, target_path: str) -> bool:
    scope = current_scope()
    if scope is None:
        os.replace(tmp_path, target_path)
        return False
    scope.defer(lambda: os.replace(tmp_path, target_path), lambda: _discard(str(tmp_path)))
    return True


@contextmanager
def atomic_path(path: str) -> Iterator[str]:
    if "://" in path:
        yield path
        return

    target = os.path.realpath(os.path.expanduser(path))
    tmp_path = f"{target}.tmp-{uuid.uuid4().hex}"
    deferred = False
    try:
        yield tmp_path
        deferred = commit_file(tmp_path, target)
    finally:
        if not deferred and os.path.exists(tmp_path):
            os.remove(tmp_path)
