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
    def count() -> int:
        return lf.select(pl.len()).collect(engine="streaming").item()

    return count


class SourceIO(Operator):
    optional = {"schema": (dict, None)}
    param_meta = {"schema": pm.mapping(pm.text(), pm.enum(pm.DTYPE_NAMES))}

    def _stream(self) -> pl.LazyFrame:
        raise NotImplementedError("Not implemented yet.")

    def _counts_from_metadata(self) -> bool:
        return False

    def forward(self, plan: Plan) -> tuple[Plan, str]:
        fetched = self._stream()
        result = plan.commit(fetched, step=self.name)
        if self._counts_from_metadata():
            result = result.with_meta(**{SOURCE_ROWS_KEY: _row_counter(fetched)})
        return result, self.default_port

    def infer_schema(self) -> Schema:
        if self.schema is not None:
            return Schema.from_declared(self.schema)
        return Schema.from_polars(self._sample_schema())

    def _sample_schema(self) -> pl.Schema:
        return self._stream().collect_schema()


class SinkIO(Operator):
    is_sink = True

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        if cls.supports_progress and "progress" not in cls.optional:
            cls.optional = {**cls.optional, "progress": (str, DEFAULT_PROGRESS_MODE)}
            cls.param_meta = {**cls.param_meta, "progress": pm.enum(PROGRESS_MODES)}

    def validate(self):
        super().validate()
        if self.supports_progress and self.progress not in PROGRESS_MODES:
            raise ValueError(f"'progress' must be one of {list(PROGRESS_MODES)}")

    def _persist(self, lf: pl.LazyFrame) -> None:
        raise NotImplementedError("Not implemented yet.")

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any) -> Iterator[dict[str, Any]]:
        raise NotImplementedError(f"'{self.type}' does not declare supports_progress=True")

    def _progress_totals(self, plan: Plan) -> dict[str, Any]:
        total = None
        if self.progress == "exact":
            tracker = plan.meta.get(TRACKER_META_KEY)
            try:
                if tracker is None:
                    total = plan.handle.select(pl.len()).collect(engine="streaming").item()
                else:
                    with tracker.paused():
                        total = plan.handle.select(pl.len()).collect(engine="streaming").item()
            except Exception:
                total = None
        elif self.progress == "auto":
            counter = plan.meta.get(SOURCE_ROWS_KEY)
            if counter is not None:
                try:
                    total = counter()
                except Exception:
                    total = None
        return {"total": total, "estimate_total": False}

    def forward(self, plan: Plan) -> tuple[Plan, str]:
        self._persist(plan.handle)
        return plan, self.default_port

    def forward_streaming(self, plan: Plan) -> Iterator[dict[str, Any]]:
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
        return input_schema


@NodeRegistry.register("fetch_internal")
class FetchInternal(SourceIO):
    label = "Fetch (Internal)"
    category = "io"
    required = {"key": str}
    optional = {"bucket": (str, None)}
    param_meta = {"key": pm.resource()}
    context = ("resource_storage",)

    def _counts_from_metadata(self) -> bool:
        return True

    def _stream(self) -> pl.LazyFrame:
        return self.resource_storage.load(self.key, bucket=self.bucket)

    def infer_schema(self) -> Schema:
        return Schema.from_polars(self._sample_schema())


@NodeRegistry.register("fetch_csv")
class FetchCsv(SourceIO):
    label = "Fetch CSV"
    category = "io"
    required = {"path": str}
    optional = {**SourceIO.optional, "separator": (str, ","), "has_header": (bool, True), "encoding": (str, "utf8")}
    context = ("reader_factory",)

    def _stream(self) -> pl.LazyFrame:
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
    label = "Fetch Parquet"
    category = "io"
    required = {"path": str}
    optional = {**SourceIO.optional, "columns": ((list, str), None), "n_rows": (int, None)}
    empty_as_none = ("columns",)
    context = ("reader_factory",)

    def _counts_from_metadata(self) -> bool:
        return True

    def _stream(self) -> pl.LazyFrame:
        return self.reader_factory.read(
            "file",
            path=self.path,
            format="parquet",
            columns=self.columns,
            n_rows=self.n_rows,
        )


@NodeRegistry.register("fetch_arrow")
class FetchArrow(SourceIO):
    label = "Fetch Arrow"
    category = "io"
    required = {"path": str}
    optional = SourceIO.optional
    context = ("reader_factory",)

    def _stream(self) -> pl.LazyFrame:
        return self.reader_factory.read("file", path=self.path, format="arrow")


@NodeRegistry.register("fetch_s3")
class FetchS3(SourceIO):
    label = "Fetch S3"
    category = "io"
    required = {"bucket": str, "key": str}
    optional = {**SourceIO.optional, "format": (str, "parquet"), "region": (str, None), "storage_options": (dict, None)}
    param_meta = {**SourceIO.param_meta, "format": pm.enum(FILE_FORMATS)}

    def validate(self):
        super().validate()
        if self.format not in FILE_FORMATS:
            raise ValueError(f"'format' must be one of {sorted(FILE_FORMATS)}")

    def _counts_from_metadata(self) -> bool:
        return self.format == "parquet"

    def _stream(self) -> pl.LazyFrame:
        uri = f"s3://{self.bucket}/{self.key}"
        storage_options = dict(self.storage_options or {})
        if self.region:
            storage_options.setdefault("region", self.region)

        return getattr(pl, SCANNERS[self.format])(uri, storage_options=storage_options)


@NodeRegistry.register("fetch_postgres")
class FetchPostgres(SourceIO):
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
        return self.reader_factory.read(
            "database",
            dsn=self.dsn,
            table=self.table,
            query=self.query,
            partition_on=self.partition_on,
            partition_num=self.partition_num,
        )

    def _sample_schema(self) -> pl.Schema:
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
        self.resource_storage.save(self.key, lf, bucket=self.bucket)

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any):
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
        self.writer_factory.write(
            "file",
            lf,
            path=self.path,
            format="csv",
            separator=self.separator,
            include_header=self.include_header,
        )

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any):
        adapter = self.writer_factory.create(
            "file", path=self.path, format="csv", separator=self.separator, include_header=self.include_header
        )
        return adapter.execute_streaming(
            lf, chunk_size=self.chunk_rows, progress_threshold_rows=self.progress_threshold_rows, **totals
        )


@NodeRegistry.register("push_parquet")
class PushParquet(SinkIO):
    label = "Export Parquet"
    category = "io"
    required = {"path": str}
    optional = {"chunk_rows": (int, CHUNK_ROWS), "progress_threshold_rows": (int, PROGRESS_THRESHOLD_ROWS)}
    context = ("writer_factory",)
    supports_progress = True

    def _persist(self, lf: pl.LazyFrame) -> None:
        self.writer_factory.write("file", lf, path=self.path, format="parquet")

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any):
        adapter = self.writer_factory.create("file", path=self.path, format="parquet")
        return adapter.execute_streaming(
            lf, chunk_size=self.chunk_rows, progress_threshold_rows=self.progress_threshold_rows, **totals
        )


@NodeRegistry.register("push_arrow")
class PushArrow(SinkIO):
    label = "Export Arrow"
    category = "io"
    required = {"path": str}
    optional = {"chunk_rows": (int, CHUNK_ROWS), "progress_threshold_rows": (int, PROGRESS_THRESHOLD_ROWS)}
    context = ("writer_factory",)
    supports_progress = True

    def _persist(self, lf: pl.LazyFrame) -> None:
        self.writer_factory.write("file", lf, path=self.path, format="arrow")

    def _persist_streaming(self, lf: pl.LazyFrame, **totals: Any):
        adapter = self.writer_factory.create("file", path=self.path, format="arrow")
        return adapter.execute_streaming(
            lf, chunk_size=self.chunk_rows, progress_threshold_rows=self.progress_threshold_rows, **totals
        )


@NodeRegistry.register("push_postgres")
class PushPostgres(SinkIO):
    label = "Export Postgres"
    revocable = False
    category = "io"
    required = {"dsn": str, "table": str}
    optional = {"if_table_exists": (str, "append")}
    context = ("writer_factory",)

    def _persist(self, lf: pl.LazyFrame) -> None:
        self.writer_factory.write(
            "database",
            lf,
            dsn=self.dsn,
            table=self.table,
            if_table_exists=self.if_table_exists,
        )
