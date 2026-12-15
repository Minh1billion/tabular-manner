"""Writer for local files; supports batch writing with progress for CSV, Parquet and Arrow."""

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

from ...application.io.defaults import CHUNK_ROWS, FILE_FORMATS, PROGRESS_THRESHOLD_ROWS
from ...application.ports.writer_adapter import WriterAdapter
from ..atomic import atomic_path, commit_file, discard_tmp, new_tmp_path
from ..tmp_journal import TmpJournal


class FileWriterAdapter(WriterAdapter):
    """Writes a LazyFrame to a local file, atomically; temporary files are recorded in `journal` when one is set."""

    _SUPPORTED_FORMATS = FILE_FORMATS
    _STREAMABLE_FORMATS = ("csv", "parquet", "arrow")

    def __init__(
        self,
        path: str,
        format: str = "csv",
        separator: str = ",",
        include_header: bool = True,
    ):
        """Keep the write settings.

        Args:
            path (str): target file
            format (str): 'csv', 'parquet', 'arrow' or 'json'
            separator (str): CSV delimiter
            include_header (bool): write a CSV header row

        Returns:
            None: nothing; raises ValueError for an unsupported format.
        """
        if format not in self._SUPPORTED_FORMATS:
            raise ValueError(f"Unsupported file format '{format}'. Expected one of {self._SUPPORTED_FORMATS}.")

        self.path = path
        self.format = format
        self.separator = separator
        self.include_header = include_header
        self.journal: TmpJournal | None = None

    def execute(self, lf: pl.LazyFrame) -> None:
        """Write all data through a temporary file, then publish it.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """
        with atomic_path(self.path, self.journal) as target:
            self._sink(lf, target)

    def execute_streaming(
        self,
        lf: pl.LazyFrame,
        chunk_size: int = CHUNK_ROWS,
        progress_threshold_rows: int | None = PROGRESS_THRESHOLD_ROWS,
        total: int | None = None,
        estimate_total: bool = True,
    ) -> Iterator[dict[str, Any]] | None:
        """Prepare a batch writer that reports progress, when the format allows it.

        Args:
            lf (pl.LazyFrame): data to write
            chunk_size (int): rows per batch
            progress_threshold_rows (int | None): at or below this size the data is written in one go
            total (int | None): known row count
            estimate_total (bool): count the rows first

        Returns:
            Iterator[dict[str, Any]] | None: progress items with 'processed' and 'total', or None for formats that
                cannot be batched.
        """
        if self.format not in self._STREAMABLE_FORMATS:
            return None
        return self._execute_streaming(lf, chunk_size, progress_threshold_rows, total, estimate_total)

    def _sink(self, lf: pl.LazyFrame, target: str) -> None:
        """Write with the Polars sink of the file format.

        Args:
            lf (pl.LazyFrame): data to write
            target (str): path to write to

        Returns:
            None: nothing.
        """
        if self.format == "csv":
            lf.sink_csv(target, separator=self.separator, include_header=self.include_header, mkdir=True)
        elif self.format == "parquet":
            lf.sink_parquet(target, mkdir=True)
        elif self.format == "arrow":
            lf.sink_ipc(target, mkdir=True)
        elif self.format == "json":
            lf.sink_ndjson(target, mkdir=True)
        else:  # pragma: no cover - guarded in __init__
            raise ValueError(f"Unsupported file format '{self.format}'.")

    def _execute_streaming(
        self,
        lf: pl.LazyFrame,
        chunk_size: int,
        progress_threshold_rows: int | None,
        total: int | None = None,
        estimate_total: bool = True,
    ) -> Iterator[dict[str, Any]]:
        """Write batch by batch and report progress.

        Args:
            lf (pl.LazyFrame): data to write
            chunk_size (int): rows per batch
            progress_threshold_rows (int | None): at or below this size use the normal write
            total (int | None): known row count
            estimate_total (bool): count the rows first

        Yields:
            dict[str, Any]: {'processed', 'total'} after each batch.
        """
        path = Path(self.path)
        path.parent.mkdir(parents=True, exist_ok=True)

        if estimate_total:
            try:
                total = lf.select(pl.len()).collect().item()
            except Exception:
                total = None

        # Small outputs skip batching and use the normal atomic write.
        if total is not None and progress_threshold_rows is not None and total <= progress_threshold_rows:
            self.execute(lf)
            return

        # Batches go to a temporary file next to the target, so a failure never leaves partial output at the target.
        tmp_path = Path(new_tmp_path(str(path), self.journal))
        processed = 0
        parquet_writer: pq.ParquetWriter | None = None
        ipc_writer: ipc.RecordBatchFileWriter | None = None
        csv_file = None
        wrote_any_batch = False
        try:
            for i, batch in enumerate(lf.collect_batches(chunk_size=chunk_size)):
                wrote_any_batch = True
                if self.format == "parquet":
                    table = batch.to_arrow()
                    if parquet_writer is None:
                        parquet_writer = pq.ParquetWriter(str(tmp_path), table.schema)
                    parquet_writer.write_table(table)
                elif self.format == "arrow":
                    table = batch.to_arrow()
                    if ipc_writer is None:
                        ipc_writer = ipc.new_file(str(tmp_path), table.schema)
                    ipc_writer.write_table(table)
                else:
                    if csv_file is None:
                        csv_file = open(tmp_path, "w", encoding="utf-8", newline="")
                    batch.write_csv(
                        csv_file,
                        separator=self.separator,
                        # Only the first batch writes the CSV header.
                        include_header=(i == 0 and self.include_header),
                    )
                processed += batch.height
                yield {"processed": processed, "total": total}
        # BaseException also covers cancellation (GeneratorExit), so writers are closed and the temporary file is
        # removed.
        except BaseException:
            self._close_writers(parquet_writer, ipc_writer, csv_file)
            discard_tmp(str(tmp_path), self.journal)
            raise
        else:
            self._close_writers(parquet_writer, ipc_writer, csv_file)
            # No batches means the data is empty, so the normal writer produces the empty file instead.
            if not wrote_any_batch:
                discard_tmp(str(tmp_path), self.journal)
                self.execute(lf)
            else:
                # Renames now or, inside a run, when the run commits, so a cancelled run publishes nothing.
                commit_file(str(tmp_path), str(path), self.journal)

    @staticmethod
    def _close_writers(parquet_writer, ipc_writer, csv_file) -> None:
        """Close whichever writers were opened.

        Args:
            parquet_writer (pq.ParquetWriter | None): Parquet writer
            ipc_writer (ipc.RecordBatchFileWriter | None): Arrow writer
            csv_file (IO | None): open CSV file

        Returns:
            None: nothing.
        """
        if parquet_writer is not None:
            parquet_writer.close()
        if ipc_writer is not None:
            ipc_writer.close()
        if csv_file is not None:
            csv_file.close()
