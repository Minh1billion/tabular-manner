import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager

from .commit_scope import current_scope
from .tmp_journal import TmpJournal


def new_tmp_path(target: str, journal: TmpJournal | None = None) -> str:
    tmp_path = f"{target}.tmp-{uuid.uuid4().hex}"
    if journal is not None:
        journal.record(tmp_path)
    return tmp_path


def discard_tmp(tmp_path: str, journal: TmpJournal | None = None) -> None:
    try:
        os.remove(tmp_path)
    except FileNotFoundError:
        pass
    if journal is not None:
        journal.forget(tmp_path)


def commit_file(tmp_path: str, target_path: str, journal: TmpJournal | None = None) -> bool:
    def finalize() -> None:
        os.replace(tmp_path, target_path)
        if journal is not None:
            journal.forget(tmp_path)

    scope = current_scope()
    if scope is None:
        finalize()
        return False
    scope.defer(finalize, lambda: discard_tmp(tmp_path, journal))
    return True


@contextmanager
def atomic_path(path: str, journal: TmpJournal | None = None) -> Iterator[str]:
    if "://" in path:
        yield path
        return

    target = os.path.realpath(os.path.expanduser(path))
    tmp_path = new_tmp_path(target, journal)
    deferred = False
    try:
        yield tmp_path
        deferred = commit_file(tmp_path, target, journal)
    finally:
        if not deferred:
            discard_tmp(tmp_path, journal)
