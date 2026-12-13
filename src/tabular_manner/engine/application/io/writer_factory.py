from collections.abc import Iterable
from pathlib import Path

import polars as pl

from ...infrastructure.tmp_journal import TmpJournal
from ..ports.writer_adapter import WriterAdapter
from .path_policy import ensure_path_allowed, normalize_roots


class WriterFactory:
    def __init__(
        self,
        adapters: dict[str, type[WriterAdapter]] | None = None,
        allowed_roots: Iterable[str | Path] | None = None,
        journal: TmpJournal | None = None,
    ):
        self._journal = journal
        self._allowed_roots = normalize_roots(allowed_roots)
        self._adapters: dict[str, type[WriterAdapter]] = dict(self._default_adapters())
        if adapters:
            self._adapters.update(adapters)

    @staticmethod
    def _default_adapters() -> dict[str, type[WriterAdapter]]:
        from ...infrastructure.writer.database import DatabaseWriterAdapter
        from ...infrastructure.writer.file import FileWriterAdapter
        from ...infrastructure.writer.s3 import S3WriterAdapter

        return {
            "file": FileWriterAdapter,
            "database": DatabaseWriterAdapter,
            "s3": S3WriterAdapter,
        }

    def register(self, kind: str, adapter_cls: type[WriterAdapter]) -> "WriterFactory":
        self._adapters[kind] = adapter_cls
        return self

    def create(self, kind: str, **params) -> WriterAdapter:
        if kind not in self._adapters:
            raise KeyError(f"Unknown writer kind '{kind}'. Available: {list(self._adapters)}")
        if kind == "file":
            ensure_path_allowed(params.get("path"), self._allowed_roots)
        adapter = self._adapters[kind](**params)
        if kind == "file":
            adapter.journal = self._journal
        return adapter

    def write(self, kind: str, lf: pl.LazyFrame, **params) -> None:
        self.create(kind, **params).execute(lf)
