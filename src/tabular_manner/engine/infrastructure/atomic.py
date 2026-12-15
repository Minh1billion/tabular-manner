"""Atomic file writes: write to a temporary path, then publish it with a rename (or leave that to a commit scope)."""

import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager

from .commit_scope import current_scope
from .tmp_journal import TmpJournal


def new_tmp_path(target: str, journal: TmpJournal | None = None) -> str:
    """Create a unique temporary path next to a target and record it in the journal.

    Args:
        target (str): final file path
        journal (TmpJournal | None): where the temporary path is recorded

    Returns:
        str: temporary path ending in '.tmp-<id>'.
    """
    tmp_path = f"{target}.tmp-{uuid.uuid4().hex}"
    if journal is not None:
        journal.record(tmp_path)
    return tmp_path


def discard_tmp(tmp_path: str, journal: TmpJournal | None = None) -> None:
    """Delete a temporary file and its journal entry.

    Args:
        tmp_path (str): temporary file
        journal (TmpJournal | None): journal holding its entry

    Returns:
        None: nothing; a missing file is ignored.
    """
    try:
        os.remove(tmp_path)
    except FileNotFoundError:
        pass
    if journal is not None:
        journal.forget(tmp_path)


def commit_file(tmp_path: str, target_path: str, journal: TmpJournal | None = None) -> bool:
    """Publish a temporary file as the target, now or when the active commit scope commits.

    Args:
        tmp_path (str): temporary file
        target_path (str): final file path
        journal (TmpJournal | None): journal holding the entry

    Returns:
        bool: True if the rename was deferred to a commit scope, False if it happened now.
    """

    def finalize() -> None:
        """Rename the temporary file over the target and forget it.

        Returns:
            None: nothing.
        """
        os.replace(tmp_path, target_path)
        if journal is not None:
            journal.forget(tmp_path)

    scope = current_scope()
    if scope is None:
        finalize()
        return False
    # Inside a run nothing is published yet: commit() renames the file, abort() deletes it.
    scope.defer(finalize, lambda: discard_tmp(tmp_path, journal))
    return True


@contextmanager
def atomic_path(path: str, journal: TmpJournal | None = None) -> Iterator[str]:
    """Give a temporary path to write to and publish it as the target when the block ends.

    Args:
        path (str): final file path or URI
        journal (TmpJournal | None): records the temporary path

    Yields:
        str: path to write to; remote URIs ('://') are passed through unchanged.
    """
    # Remote targets such as S3 cannot be renamed here, so they are written directly.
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
        # A deferred rename still needs the temporary file, so it is only discarded when it was not handed to a scope.
        if not deferred:
            discard_tmp(tmp_path, journal)
