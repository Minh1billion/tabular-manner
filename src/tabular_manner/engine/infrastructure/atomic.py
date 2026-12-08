import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager


@contextmanager
def atomic_path(path: str) -> Iterator[str]:
    if "://" in path:
        yield path
        return

    target = os.path.realpath(os.path.expanduser(path))
    tmp_path = f"{target}.tmp-{uuid.uuid4().hex}"
    try:
        yield tmp_path
        os.replace(tmp_path, target)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
