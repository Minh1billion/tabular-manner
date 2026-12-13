from collections.abc import Iterable
from pathlib import Path

from ..ports.reader_adapter import ReaderAdapter
from .path_policy import ensure_path_allowed, normalize_roots


class ReaderFactory:
    def __init__(
        self,
        adapters: dict[str, type[ReaderAdapter]] | None = None,
        allowed_roots: Iterable[str | Path] | None = None,
    ):
        self._allowed_roots = normalize_roots(allowed_roots)
        self._adapters: dict[str, type[ReaderAdapter]] = dict(self._default_adapters())
        if adapters:
            self._adapters.update(adapters)

    @staticmethod
    def _default_adapters() -> dict[str, type[ReaderAdapter]]:
        from ...infrastructure.reader.database import DatabaseReaderAdapter
        from ...infrastructure.reader.file import FileReaderAdapter
        from ...infrastructure.reader.s3 import S3ReaderAdapter

        return {
            "file": FileReaderAdapter,
            "database": DatabaseReaderAdapter,
            "s3": S3ReaderAdapter,
        }

    def register(self, kind: str, adapter_cls: type[ReaderAdapter]) -> "ReaderFactory":
        self._adapters[kind] = adapter_cls
        return self

    def create(self, kind: str, **params) -> ReaderAdapter:
        if kind not in self._adapters:
            raise KeyError(f"Unknown reader kind '{kind}'. Available: {list(self._adapters)}")
        if kind == "file":
            ensure_path_allowed(params.get("path"), self._allowed_roots)
        return self._adapters[kind](**params)

    def read(self, kind: str, **params):
        return self.create(kind, **params).execute()
