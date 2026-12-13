from collections.abc import Iterable, Sequence
from pathlib import Path


def normalize_roots(roots: Iterable[str | Path] | None) -> tuple[Path, ...] | None:
    if roots is None:
        return None
    return tuple(Path(root).resolve() for root in roots)


def ensure_path_allowed(path: object, roots: Sequence[Path] | None) -> None:
    if roots is None:
        return
    if not isinstance(path, str) or not path.strip() or "://" in path:
        raise ValueError(f"Path '{path}' is not allowed")
    candidate = Path(path).resolve()
    if not any(candidate == root or root in candidate.parents for root in roots):
        raise ValueError(f"Path '{path}' is outside the allowed roots")
