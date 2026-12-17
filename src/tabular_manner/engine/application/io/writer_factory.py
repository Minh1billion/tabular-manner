"""Creates writer adapters by kind ('file', 'database', 's3')."""

from collections.abc import Iterable
from pathlib import Path

import polars as pl

from ...infrastructure.tmp_journal import TmpJournal
from ..ports.writer_adapter import WriterAdapter
from .path_policy import ensure_path_allowed, normalize_roots


class WriterFactory:
    """Registry of writer adapters by kind; file paths are checked against the allowed folders."""

    def __init__(
        self,
        adapters: dict[str, type[WriterAdapter]] | None = None,
        allowed_roots: Iterable[str | Path] | None = None,
        journal: TmpJournal | None = None,
    ):
        """Load the built-in adapters and add custom ones.

        Args:
            adapters (dict[str, type[WriterAdapter]] | None): extra or replacement adapters by kind
            allowed_roots (Iterable[str | Path] | None): folders that file adapters may use, None means no limit
            journal (TmpJournal | None): records the temporary files of file writers

        Returns:
            None: nothing.
        """
        self._journal = journal
        self._allowed_roots = normalize_roots(allowed_roots)
        self._adapters: dict[str, type[WriterAdapter]] = dict(self._default_adapters())
        if adapters:
            self._adapters.update(adapters)

    def register(self, kind: str, adapter_cls: type[WriterAdapter]) -> "WriterFactory":
        """Add or replace an adapter kind.

        Args:
            kind (str): name such as 'file'
            adapter_cls (type[WriterAdapter]): adapter class

        Returns:
            WriterFactory: self, for chaining.
        """
        self._adapters[kind] = adapter_cls
        return self

    def create(self, kind: str, **params) -> WriterAdapter:
        """Build an adapter.

        Args:
            kind (str): adapter kind
            **params (Any): arguments for the adapter constructor

        Returns:
            WriterAdapter: ready adapter; raises KeyError for an unknown kind and ValueError for a disallowed file
                path.
        """
        if kind not in self._adapters:
            raise KeyError(f"Unknown writer kind '{kind}'. Available: {list(self._adapters)}")
        if kind == "file":
            # Only the 'file' kind touches the local disk, so only it is checked against the allowed folders.
            ensure_path_allowed(params.get("path"), self._allowed_roots)
        adapter = self._adapters[kind](**params)
        if kind == "file":
            # Only file writers create temporary files, so only they get the journal.
            adapter.journal = self._journal
        return adapter

    def write(self, kind: str, lf: pl.LazyFrame, **params) -> None:
        """Create an adapter and write to it.

        Args:
            kind (str): adapter kind
            lf (pl.LazyFrame): data to write
            **params (Any): arguments for the adapter

        Returns:
            None: nothing.
        """
        self.create(kind, **params).execute(lf)

    @staticmethod
    def _default_adapters() -> dict[str, type[WriterAdapter]]:
        """Load the built-in adapters.

        Returns:
            dict[str, type[WriterAdapter]]: adapter class by kind ('file', 'database', 's3').
        """
        # Imported inside the function so the application layer does not import infrastructure when the module loads.
        from ...infrastructure.writer.database import DatabaseWriterAdapter
        from ...infrastructure.writer.file import FileWriterAdapter
        from ...infrastructure.writer.s3 import S3WriterAdapter

        return {
            "file": FileWriterAdapter,
            "database": DatabaseWriterAdapter,
            "s3": S3WriterAdapter,
        }
