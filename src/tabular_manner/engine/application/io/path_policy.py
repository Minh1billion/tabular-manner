"""Restricts which local folders file readers and writers may use."""

from collections.abc import Iterable, Sequence
from pathlib import Path


def normalize_roots(roots: Iterable[str | Path] | None) -> tuple[Path, ...] | None:
    """Resolve allowed folders to absolute paths.

    Args:
        roots (Iterable[str | Path] | None): allowed folders, None means no restriction

    Returns:
        tuple[Path, ...] | None: resolved folders, or None.
    """
    if roots is None:
        return None
    return tuple(Path(root).resolve() for root in roots)


def ensure_path_allowed(path: object, roots: Sequence[Path] | None) -> None:
    """Raise if a path is not inside the allowed folders.

    Args:
        path (object): path taken from user params
        roots (Sequence[Path] | None): resolved folders, None skips the check

    Returns:
        None: nothing; raises ValueError for a non-string, remote ('://') or outside path.
    """
    if roots is None:
        return
    if not isinstance(path, str) or not path.strip() or "://" in path:
        raise ValueError(f"Path '{path}' is not allowed")
    # resolve() follows '..' and symlinks, so traversal tricks cannot escape the allowed folders.
    candidate = Path(path).resolve()
    if not any(candidate == root or root in candidate.parents for root in roots):
        raise ValueError(f"Path '{path}' is outside the allowed roots")
