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
    _SUPPORTED_FORMATS = FILE_FORMATS
    _STREAMABLE_FORMATS = ("csv", "parquet", "arrow")

    def __init__(
        self,
        path: str,
        format: str = "csv",
        separator: str = ",",
        include_header: bool = True,
    ):
        if format not in self._SUPPORTED_FORMATS:
            raise ValueError(f"Unsupported file format '{format}'. Expected one of {self._SUPPORTED_FORMATS}.")

        self.path = path
        self.format = format
        self.separator = separator
        self.include_header = include_header
        self.journal: TmpJournal | None = None

    def execute(self, lf: pl.LazyFrame) -> None:
        with atomic_path(self.path, self.journal) as target:
            self._sink(lf, target)

    def _sink(self, lf: pl.LazyFrame, target: str) -> None:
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

    def execute_streaming(
        self,
        lf: pl.LazyFrame,
        chunk_size: int = CHUNK_ROWS,
        progress_threshold_rows: int | None = PROGRESS_THRESHOLD_ROWS,
        total: int | None = None,
        estimate_total: bool = True,
    ) -> Iterator[dict[str, Any]] | None:
        if self.format not in self._STREAMABLE_FORMATS:
            return None
        return self._execute_streaming(lf, chunk_size, progress_threshold_rows, total, estimate_total)

    def _execute_streaming(
        self,
        lf: pl.LazyFrame,
        chunk_size: int,
        progress_threshold_rows: int | None,
        total: int | None = None,
        estimate_total: bool = True,
    ) -> Iterator[dict[str, Any]]:
        path = Path(self.path)
        path.parent.mkdir(parents=True, exist_ok=True)

        if estimate_total:
            try:
                total = lf.select(pl.len()).collect().item()
            except Exception:
                total = None

        if total is not None and progress_threshold_rows is not None and total <= progress_threshold_rows:
            self.execute(lf)
            return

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
                        include_header=(i == 0 and self.include_header),
                    )
                processed += batch.height
                yield {"processed": processed, "total": total}
        except BaseException:
            self._close_writers(parquet_writer, ipc_writer, csv_file)
            discard_tmp(str(tmp_path), self.journal)
            raise
        else:
            self._close_writers(parquet_writer, ipc_writer, csv_file)
            if not wrote_any_batch:
                discard_tmp(str(tmp_path), self.journal)
                self.execute(lf)
            else:
                commit_file(str(tmp_path), str(path), self.journal)

    @staticmethod
    def _close_writers(parquet_writer, ipc_writer, csv_file) -> None:
        if parquet_writer is not None:
            parquet_writer.close()
        if ipc_writer is not None:
            ipc_writer.close()
        if csv_file is not None:
            csv_file.close()
