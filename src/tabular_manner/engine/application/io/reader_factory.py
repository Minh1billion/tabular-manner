"""Creates reader adapters by kind ('file', 'database', 's3')."""

from collections.abc import Iterable
from pathlib import Path

from ..ports.reader_adapter import ReaderAdapter
from .path_policy import ensure_path_allowed, normalize_roots


class ReaderFactory:
    """Registry of reader adapters by kind; file paths are checked against the allowed folders."""

    def __init__(
        self,
        adapters: dict[str, type[ReaderAdapter]] | None = None,
        allowed_roots: Iterable[str | Path] | None = None,
    ):
        """Load the built-in adapters and add custom ones.

        Args:
            adapters (dict[str, type[ReaderAdapter]] | None): extra or replacement adapters by kind
            allowed_roots (Iterable[str | Path] | None): folders that file adapters may use, None means no limit

        Returns:
            None: nothing.
        """
        self._allowed_roots = normalize_roots(allowed_roots)
        self._adapters: dict[str, type[ReaderAdapter]] = dict(self._default_adapters())
        if adapters:
            self._adapters.update(adapters)

    def register(self, kind: str, adapter_cls: type[ReaderAdapter]) -> "ReaderFactory":
        """Add or replace an adapter kind.

        Args:
            kind (str): name such as 'file'
            adapter_cls (type[ReaderAdapter]): adapter class

        Returns:
            ReaderFactory: self, for chaining.
        """
        self._adapters[kind] = adapter_cls
        return self

    def create(self, kind: str, **params) -> ReaderAdapter:
        """Build an adapter.

        Args:
            kind (str): adapter kind
            **params (Any): arguments for the adapter constructor

        Returns:
            ReaderAdapter: ready adapter; raises KeyError for an unknown kind and ValueError for a disallowed file
                path.
        """
        if kind not in self._adapters:
            raise KeyError(f"Unknown reader kind '{kind}'. Available: {list(self._adapters)}")
        if kind == "file":
            # Only the 'file' kind touches the local disk, so only it is checked against the allowed folders.
            ensure_path_allowed(params.get("path"), self._allowed_roots)
        return self._adapters[kind](**params)

    def read(self, kind: str, **params):
        """Create an adapter and read from it.

        Args:
            kind (str): adapter kind
            **params (Any): arguments for the adapter

        Returns:
            pl.LazyFrame: lazy data of the source.
        """
        return self.create(kind, **params).execute()

    @staticmethod
    def _default_adapters() -> dict[str, type[ReaderAdapter]]:
        """Load the built-in adapters.

        Returns:
            dict[str, type[ReaderAdapter]]: adapter class by kind ('file', 'database', 's3').
        """
        # Imported inside the function so the application layer does not import infrastructure when the module loads.
        from ...infrastructure.reader.database import DatabaseReaderAdapter
        from ...infrastructure.reader.file import FileReaderAdapter
        from ...infrastructure.reader.s3 import S3ReaderAdapter

        return {
            "file": FileReaderAdapter,
            "database": DatabaseReaderAdapter,
            "s3": S3ReaderAdapter,
        }
