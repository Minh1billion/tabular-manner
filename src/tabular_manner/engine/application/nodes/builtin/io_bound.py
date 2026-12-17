"""Built-in nodes that read data from (Fetch*) or write data to (Push*) external systems."""

from collections.abc import Iterator
from typing import Any

import polars as pl

from ....domain.models import param_meta as pm
from ....domain.models.operator import Operator
from ....domain.models.plan import Plan
from ....domain.models.schema import Schema
from ...io.defaults import (
    CHUNK_ROWS,
    DEFAULT_PROGRESS_MODE,
    FILE_FORMATS,
    INTERNAL_PROGRESS_THRESHOLD_ROWS,
    PROGRESS_MODES,
    PROGRESS_THRESHOLD_ROWS,
    SCANNERS,
)
from ...runtime.progress import SOURCE_ROWS_KEY, TRACKER_META_KEY
from ..registry import NodeRegistry


def _row_counter(lf: pl.LazyFrame):
    """Build a function that counts the rows of a frame.

    Args:
        lf (pl.LazyFrame): data to count

    Returns:
        Callable[[], int]: function that runs the count when called.
    """

    def count() -> int:
        """Count the rows with the streaming engine.

        Returns:
            int: number of rows.
        """
        return lf.select(pl.len()).collect(engine="streaming").item()

    return count


class SourceIO(Operator):
    """Base class of nodes that bring data into the pipeline."""

    optional = {"schema": (dict, None)}
    param_meta = {"schema": pm.mapping(pm.text(), pm.enum(pm.DTYPE_NAMES))}

    def forward(self, plan: Plan) -> tuple[Plan, str]:
        """Load the source and put it in the plan.

        Args:
            plan (Plan): incoming plan, empty at an entry node

        Returns:
            tuple[Plan, str]: plan holding the loaded data, and the default port.
        """
        fetched = self._stream()
        result = plan.commit(fetched, step=self.name)
        if self._counts_from_metadata():
            result = result.with_meta(**{SOURCE_ROWS_KEY: _row_counter(fetched)})
        return result, self.default_port

    def infer_schema(self) -> Schema:
        """Take the schema from the `schema` param if set, otherwise from the source.

        Returns:
            Schema: schema of the loaded data.
        """
        if self.schema is not None:
            return Schema.from_declared(self.schema)
        return Schema.from_polars(self._sample_schema())

    def _counts_from_metadata(self) -> bool:
        """Tell whether the row count is cheap to get, for example from file metadata.

        Returns:
            bool: True if progress may use a source row count; False by default.
        """
        return False

    def _stream(self) -> pl.LazyFrame:
        """Hook that opens the source lazily.

        Returns:
            pl.LazyFrame: lazy data of the source.
        """
        raise NotImplementedError("Not implemented yet.")

    def _sample_schema(self) -> pl.Schema:
        """Read only the schema of the source.

        Returns:
            pl.Schema: column names and types.
        """
        return self._stream().collect_schema()


class SinkIO(Operator):
    """Base class of nodes that write data out; the data passes through unchanged."""

    is_sink = True

    def __init_subclass__(cls, **kwargs):
        """Give every progress-capable sink a 'progress' param ('auto', 'exact' or 'off').

        Args:
            **kwargs (Any): passed on to the parent hook

        Returns:
            None: nothing.
        """
        super().__init_subclass__(**kwargs)
        if cls.supports_progress and "progress" not in cls.optional:
            # New dicts are built instead of editing the parent's, so base classes keep their own params.
            cls.optional = {**cls.optional, "progress": (str, DEFAULT_PROGRESS_MODE)}
            cls.param_meta = {**cls.param_meta, "progress": pm.enum(PROGRESS_MODES)}

    def validate(self):
        """Also check that `progress` is a known mode.

        Returns:
            None: nothing; raises ValueError for an unknown mode.
        """
        super().validate()
        if self.supports_progress and self.progress not in PROGRESS_MODES:
            raise ValueError(f"'progress' must be one of {list(PROGRESS_MODES)}")

    def forward(self, plan: Plan) -> tuple[Plan, str]:
        """Write all data and return the plan unchanged.

        Args:
            plan (Plan): data to write

        Returns:
            tuple[Plan, str]: the same plan and the default port.
        """
        self._persist(plan.handle)
        return plan, self.default_port

    def forward_streaming(self, plan: Plan) -> Iterator[dict[str, Any]]:
        """Write in batches while reporting progress, or in one go when progress is off.

        Args:
            plan (Plan): data to write

        Yields:
            dict[str, Any]: 'progress' items with processed and total rows, then one 'result' item with the plan and
                port.
        """
        if self.progress == "off":
            self._persist(plan.handle)
            yield {"kind": "result", "plan": plan, "port": self.default_port}
            return
        sub = self._persist_streaming(plan.handle, **self._progress_totals(plan))
        try:
            for progress in sub:
                yield {"kind": "progress", **progress}
        finally:
            sub.close()
        yield {"kind": "result", "plan": plan, "port": self.default_port}

    def infer_schema(self, input_schema: Schema) -> Schema:
        """A sink does not change the schema.

        Args:
            input_schema (Schema): schema of the incoming data

        Returns:
            Schema: the same schema.
        """
        return input_schema

    def _persist(self, lf: pl.LazyFrame) -> None:
        """Hook that writes all data.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """
        raise NotImplementedError("Not implemented yet.")

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any) -> Iterator[dict[str, Any]]:
        """Hook that writes in batches.

        Args:
            lf (pl.LazyFrame): data to write
            **totals (Any): 'total' and 'estimate_total' from _progress_totals

        Yields:
            dict[str, Any]: progress items with processed and total rows.
        """
        raise NotImplementedError(f"'{self.type}' does not declare supports_progress=True")

    def _progress_totals(self, plan: Plan) -> dict[str, Any]:
        """Work out the row total for progress, following the `progress` mode.

        Args:
            plan (Plan): data about to be written

        Returns:
            dict[str, Any]: 'total' (None when unknown) and 'estimate_total' (False, so writers do not count again).
        """
        total = None
        if self.progress == "exact":
            tracker = plan.meta.get(TRACKER_META_KEY)
            try:
                if tracker is None:
                    total = plan.handle.select(pl.len()).collect(engine="streaming").item()
                else:
                    # Counting is paused so this extra row-count query is not added to the node counters.
                    with tracker.paused():
                        total = plan.handle.select(pl.len()).collect(engine="streaming").item()
            except Exception:
                total = None
        elif self.progress == "auto":
            # 'auto' only uses the cheap source row count and never scans the data.
            counter = plan.meta.get(SOURCE_ROWS_KEY)
            if counter is not None:
                try:
                    total = counter()
                except Exception:
                    total = None
        # Whatever the outcome, writers must not count the rows again.
        return {"total": total, "estimate_total": False}


@NodeRegistry.register("fetch_internal")
class FetchInternal(SourceIO):
    """Load a resource stored by the engine."""

    label = "Fetch (Internal)"
    category = "io"
    required = {"key": str}
    optional = {"bucket": (str, None)}
    param_meta = {"key": pm.resource()}
    context = ("resource_storage",)

    def _counts_from_metadata(self) -> bool:
        """Row counts of stored resources are cheap.

        Returns:
            bool: always True.
        """
        return True

    def _stream(self) -> pl.LazyFrame:
        """Open the stored resource.

        Returns:
            pl.LazyFrame: lazy data of the resource.
        """
        return self.resource_storage.load(self.key, bucket=self.bucket)

    def infer_schema(self) -> Schema:
        """Read the schema from the stored file.

        Returns:
            Schema: schema of the resource.
        """
        # This node has no `schema` param, so the schema always comes from the stored file.
        return Schema.from_polars(self._sample_schema())


@NodeRegistry.register("fetch_csv")
class FetchCsv(SourceIO):
    """Load a local CSV file."""

    label = "Fetch CSV"
    category = "io"
    required = {"path": str}
    optional = {**SourceIO.optional, "separator": (str, ","), "has_header": (bool, True), "encoding": (str, "utf8")}
    context = ("reader_factory",)

    def _stream(self) -> pl.LazyFrame:
        """Open the CSV file.

        Returns:
            pl.LazyFrame: lazy data of the file.
        """
        return self.reader_factory.read(
            "file",
            path=self.path,
            format="csv",
            separator=self.separator,
            has_header=self.has_header,
            encoding=self.encoding,
        )


@NodeRegistry.register("fetch_parquet")
class FetchParquet(SourceIO):
    """Load a local Parquet file."""

    label = "Fetch Parquet"
    category = "io"
    required = {"path": str}
    optional = {**SourceIO.optional, "columns": ((list, str), None), "n_rows": (int, None)}
    empty_as_none = ("columns",)
    context = ("reader_factory",)

    def _counts_from_metadata(self) -> bool:
        """Parquet files store their row count in the footer.

        Returns:
            bool: always True.
        """
        return True

    def _stream(self) -> pl.LazyFrame:
        """Open the Parquet file.

        Returns:
            pl.LazyFrame: lazy data, limited to `columns` and `n_rows` when set.
        """
        return self.reader_factory.read(
            "file",
            path=self.path,
            format="parquet",
            columns=self.columns,
            n_rows=self.n_rows,
        )


@NodeRegistry.register("fetch_arrow")
class FetchArrow(SourceIO):
    """Load a local Arrow (IPC) file."""

    label = "Fetch Arrow"
    category = "io"
    required = {"path": str}
    optional = SourceIO.optional
    context = ("reader_factory",)

    def _stream(self) -> pl.LazyFrame:
        """Open the Arrow file.

        Returns:
            pl.LazyFrame: lazy data of the file.
        """
        return self.reader_factory.read("file", path=self.path, format="arrow")


@NodeRegistry.register("fetch_s3")
class FetchS3(SourceIO):
    """Load a file from S3."""

    label = "Fetch S3"
    category = "io"
    required = {"bucket": str, "key": str}
    optional = {**SourceIO.optional, "format": (str, "parquet"), "region": (str, None), "storage_options": (dict, None)}
    param_meta = {**SourceIO.param_meta, "format": pm.enum(FILE_FORMATS)}

    def validate(self):
        """Also check that `format` is supported.

        Returns:
            None: nothing; raises ValueError for an unknown format.
        """
        super().validate()
        if self.format not in FILE_FORMATS:
            raise ValueError(f"'format' must be one of {sorted(FILE_FORMATS)}")

    def _counts_from_metadata(self) -> bool:
        """Only Parquet objects carry a cheap row count.

        Returns:
            bool: True for the 'parquet' format.
        """
        return self.format == "parquet"

    def _stream(self) -> pl.LazyFrame:
        """Open the S3 object.

        Returns:
            pl.LazyFrame: lazy data of the object.
        """
        uri = f"s3://{self.bucket}/{self.key}"
        storage_options = dict(self.storage_options or {})
        if self.region:
            storage_options.setdefault("region", self.region)

        # SCANNERS maps a format to the name of its Polars scan function, such as parquet to scan_parquet.
        return getattr(pl, SCANNERS[self.format])(uri, storage_options=storage_options)


@NodeRegistry.register("fetch_postgres")
class FetchPostgres(SourceIO):
    """Load a PostgreSQL table or query."""

    label = "Fetch Postgres"
    category = "io"
    required = {"dsn": str, "table": str}
    optional = {
        **SourceIO.optional,
        "query": (str, None),
        "partition_on": (str, None),
        "partition_num": (int, None),
    }
    context = ("reader_factory",)

    def _stream(self) -> pl.LazyFrame:
        """Read the table or query.

        Returns:
            pl.LazyFrame: data of the table or query.
        """
        return self.reader_factory.read(
            "database",
            dsn=self.dsn,
            table=self.table,
            query=self.query,
            partition_on=self.partition_on,
            partition_num=self.partition_num,
        )

    def _sample_schema(self) -> pl.Schema:
        """Read only the schema, through a one-row probe.

        Returns:
            pl.Schema: column names and types.
        """
        # Uses the adapter's one-row probe instead of reading the whole table.
        return self.reader_factory.create(
            "database",
            dsn=self.dsn,
            table=self.table,
            query=self.query,
            partition_on=self.partition_on,
            partition_num=self.partition_num,
        ).sample_schema()


@NodeRegistry.register("push_internal")
class PushInternal(SinkIO):
    """Save the data as a stored resource."""

    label = "Export (Internal)"
    category = "io"
    required = {"key": str}
    optional = {
        "bucket": (str, None),
        "chunk_rows": (int, CHUNK_ROWS),
        "progress_threshold_rows": (int, INTERNAL_PROGRESS_THRESHOLD_ROWS),
    }
    context = ("resource_storage",)
    supports_progress = True

    def _persist(self, lf: pl.LazyFrame) -> None:
        """Save the data in one go.

        Args:
            lf (pl.LazyFrame): data to save

        Returns:
            None: nothing.
        """
        self.resource_storage.save(self.key, lf, bucket=self.bucket)

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any):
        """Save the data in batches.

        Args:
            lf (pl.LazyFrame): data to save
            **totals (Any): known row totals

        Yields:
            dict[str, Any]: progress items with processed and total rows.
        """
        return self.resource_storage.save_streaming(
            self.key,
            lf,
            bucket=self.bucket,
            chunk_size=self.chunk_rows,
            progress_threshold_rows=self.progress_threshold_rows,
            **totals,
        )


@NodeRegistry.register("push_csv")
class PushCsv(SinkIO):
    """Write the data to a local CSV file."""

    label = "Export CSV"
    category = "io"
    required = {"path": str}
    optional = {
        "separator": (str, ","),
        "include_header": (bool, True),
        "chunk_rows": (int, CHUNK_ROWS),
        "progress_threshold_rows": (int, PROGRESS_THRESHOLD_ROWS),
    }
    context = ("writer_factory",)
    supports_progress = True

    def _persist(self, lf: pl.LazyFrame) -> None:
        """Write the CSV in one go.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """
        self.writer_factory.write(
            "file",
            lf,
            path=self.path,
            format="csv",
            separator=self.separator,
            include_header=self.include_header,
        )

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any):
        """Write the CSV in batches.

        Args:
            lf (pl.LazyFrame): data to write
            **totals (Any): known row totals

        Yields:
            dict[str, Any]: progress items, or nothing useful if the writer cannot stream.
        """
        adapter = self.writer_factory.create(
            "file", path=self.path, format="csv", separator=self.separator, include_header=self.include_header
        )
        return adapter.execute_streaming(
            lf, chunk_size=self.chunk_rows, progress_threshold_rows=self.progress_threshold_rows, **totals
        )


@NodeRegistry.register("push_parquet")
class PushParquet(SinkIO):
    """Write the data to a local Parquet file."""

    label = "Export Parquet"
    category = "io"
    required = {"path": str}
    optional = {"chunk_rows": (int, CHUNK_ROWS), "progress_threshold_rows": (int, PROGRESS_THRESHOLD_ROWS)}
    context = ("writer_factory",)
    supports_progress = True

    def _persist(self, lf: pl.LazyFrame) -> None:
        """Write the Parquet file in one go.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """
        self.writer_factory.write("file", lf, path=self.path, format="parquet")

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any):
        """Write the Parquet file in batches.

        Args:
            lf (pl.LazyFrame): data to write
            **totals (Any): known row totals

        Yields:
            dict[str, Any]: progress items with processed and total rows.
        """
        adapter = self.writer_factory.create("file", path=self.path, format="parquet")
        return adapter.execute_streaming(
            lf, chunk_size=self.chunk_rows, progress_threshold_rows=self.progress_threshold_rows, **totals
        )


@NodeRegistry.register("push_arrow")
class PushArrow(SinkIO):
    """Write the data to a local Arrow (IPC) file."""

    label = "Export Arrow"
    category = "io"
    required = {"path": str}
    optional = {"chunk_rows": (int, CHUNK_ROWS), "progress_threshold_rows": (int, PROGRESS_THRESHOLD_ROWS)}
    context = ("writer_factory",)
    supports_progress = True

    def _persist(self, lf: pl.LazyFrame) -> None:
        """Write the Arrow file in one go.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """
        self.writer_factory.write("file", lf, path=self.path, format="arrow")

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any):
        """Write the Arrow file in batches.

        Args:
            lf (pl.LazyFrame): data to write
            **totals (Any): known row totals

        Yields:
            dict[str, Any]: progress items with processed and total rows.
        """
        adapter = self.writer_factory.create("file", path=self.path, format="arrow")
        return adapter.execute_streaming(
            lf, chunk_size=self.chunk_rows, progress_threshold_rows=self.progress_threshold_rows, **totals
        )


@NodeRegistry.register("push_postgres")
class PushPostgres(SinkIO):
    """Write the data to a PostgreSQL table; it cannot be undone, so it is marked as not revocable."""

    label = "Export Postgres"
    category = "io"
    required = {"dsn": str, "table": str}
    optional = {"if_table_exists": (str, "append")}
    context = ("writer_factory",)
    revocable = False

    def _persist(self, lf: pl.LazyFrame) -> None:
        """Write all rows to the table.

        Args:
            lf (pl.LazyFrame): data to write

        Returns:
            None: nothing.
        """
        self.writer_factory.write(
            "database",
            lf,
            dsn=self.dsn,
            table=self.table,
            if_table_exists=self.if_table_exists,
        )
