"""Built-in nodes that transform the data of one input (columns, rows, text, dates, expressions)."""

import polars as pl

from ....domain.models import param_meta as pm
from ....domain.models.operator import Operator, SchemaStrategy
from ....domain.models.plan import Plan
from ....domain.models.schema import Schema, dtype_group
from ...runtime.expression_compiler import ExpressionCompiler
from ...runtime.sandbox import Sandbox
from ..registry import NodeRegistry

AGG_FUNCS = ("sum", "mean", "min", "max", "count", "median", "std", "first", "last")
KEEP_MODES = ("first", "last", "any", "none")
CASE_MODES = ("upper", "lower", "title")
RANK_METHODS = ("average", "min", "max", "dense", "ordinal", "random")

DATE_PARTS = (
    "year",
    "quarter",
    "month",
    "week",
    "weekday",
    "day",
    "ordinal_day",
    "hour",
    "minute",
    "second",
)


class _ColumnProxy:
    """Lets expressions write `df.<column>` instead of pl.col('<column>')."""

    def __getattr__(self, name: str) -> pl.Expr:
        """Turn an attribute name into a column expression.

        Args:
            name (str): column name

        Returns:
            pl.Expr: pl.col(name).
        """
        # This is what lets `df.price` mean pl.col('price') inside user expressions.
        return pl.col(name)


class Transform(Operator):
    """Base class of nodes that change the data of a single input."""

    def forward(self, plan: Plan) -> tuple[Plan, str]:
        """Apply the transform and record it in the history.

        Args:
            plan (Plan): incoming data and history

        Returns:
            tuple[Plan, str]: plan with the transformed data, and the default port.
        """
        applied = self._apply(plan.handle)
        return plan.commit(applied, step=self.name), self.default_port

    def infer_schema(self, input_schema: Schema) -> Schema:
        """Predict the output schema by running the node on an empty frame, or use its declared schema.

        Args:
            input_schema (Schema): schema of the incoming data

        Returns:
            Schema: schema of the output.
        """
        if self.schema_strategy is SchemaStrategy.DECLARED:
            return self.declared_schema(input_schema)
        self._check_column_dtypes(input_schema)
        applied = self._apply(input_schema.to_polars())
        return Schema.from_polars(applied.collect_schema())

    def _check_column_dtypes(self, input_schema: Schema) -> None:
        """Reject columns whose dtype group does not match what `param_meta` asks for (e.g. 'numeric').

        Args:
            input_schema (Schema): schema of the incoming data

        Returns:
            None: nothing; raises ValueError naming the first column of the wrong type.
        """
        for param, meta in self.param_meta.items():
            wanted = meta.get("dtype")
            if not wanted or meta.get("kind") not in ("column", "columns"):
                continue
            value = self.params.get(param)
            names = [value] if isinstance(value, str) else (value or [])
            for name in names:
                dtype = input_schema.get(name)
                # A missing column is reported by Polars with its own message, so only known columns are checked.
                if dtype is not None and dtype_group(dtype) != wanted:
                    raise ValueError(f"Column '{name}' is {dtype} but '{param}' requires {wanted} columns")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Hook that transforms the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: transformed data.
        """
        raise NotImplementedError("Not implemented yet.")


@NodeRegistry.register("select")
class Select(Transform):
    """Keep only the listed columns."""

    label = "Select Columns"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns()}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with only the selected columns.
        """
        return lf.select(self.columns)


@NodeRegistry.register("drop")
class Drop(Transform):
    """Remove the listed columns."""

    label = "Drop Columns"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns()}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data without the listed columns.
        """
        return lf.drop(self.columns)


@NodeRegistry.register("limit")
class Limit(Transform):
    """Keep the first n rows."""

    label = "Limit Rows"
    category = "transform"
    required = {"n": int}
    param_meta = {"n": pm.number(0)}

    def validate(self):
        """Check that 'n' is not negative.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.n < 0:
            raise ValueError("'n' must be >= 0")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data cut to n rows.
        """
        return lf.limit(self.n)


@NodeRegistry.register("head")
class Head(Transform):
    """Keep the first n rows."""

    label = "Head Rows"
    category = "transform"
    required = {"n": int}
    param_meta = {"n": pm.number(0)}

    def validate(self):
        """Check that 'n' is not negative.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.n < 0:
            raise ValueError("'n' must be >= 0")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with the first n rows.
        """
        return lf.head(self.n)


@NodeRegistry.register("tail")
class Tail(Transform):
    """Keep the last n rows."""

    label = "Tail Rows"
    category = "transform"
    required = {"n": int}
    param_meta = {"n": pm.number(0)}

    def validate(self):
        """Check that 'n' is not negative.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.n < 0:
            raise ValueError("'n' must be >= 0")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with the last n rows.
        """
        return lf.tail(self.n)


@NodeRegistry.register("explode")
class Explode(Transform):
    """Turn each list element into its own row."""

    label = "Explode Columns"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns()}

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with one row per list element.
        """
        # Empty lists become one null row instead of disappearing.
        return lf.explode(self.columns, empty_as_null=True)


@NodeRegistry.register("group_by")
class GroupBy(Transform):
    """Group the rows and aggregate columns."""

    label = "Group By"
    category = "transform"
    required = {"by": (list, str), "aggregations": dict}
    param_meta = {"by": pm.columns(), "aggregations": pm.mapping(pm.column(), pm.enum(AGG_FUNCS))}
    _ALLOWED_AGGS = frozenset(AGG_FUNCS)

    def validate(self):
        """Check that aggregations map column names to supported function names.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        for column, agg in self.aggregations.items():
            if not isinstance(column, str) or not isinstance(agg, str):
                raise TypeError("'aggregations' keys and values must be strings")
            if agg not in self._ALLOWED_AGGS:
                raise ValueError(f"Unknown aggregation '{agg}' for column '{column}'")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: one row per group with each aggregated column.
        """
        # agg was checked against AGG_FUNCS in validate(), so only known methods are called.
        return lf.group_by(self.by).agg(getattr(pl.col(c), agg)().alias(c) for c, agg in self.aggregations.items())


@NodeRegistry.register("log")
class Log(Transform):
    """Take the logarithm of numeric columns."""

    label = "Log Transform"
    category = "transform"
    required = {"columns": (list, str)}
    optional = {"base": (float, None)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def validate(self):
        """Check that 'base' is positive.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.base is not None and self.base <= 0:
            raise ValueError("'base' must be > 0")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with the logarithm of each column.
        """
        return lf.with_columns(
            pl.col(c).log(self.base) if self.base is not None else pl.col(c).log() for c in self.columns
        )


@NodeRegistry.register("zscore_normalize")
class ZScoreNormalize(Transform):
    """Rescale columns to mean 0 and standard deviation 1."""

    label = "Z-Score Normalize"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with standardized columns.
        """
        return lf.with_columns(((pl.col(c) - pl.col(c).mean()) / pl.col(c).std()).alias(c) for c in self.columns)


@NodeRegistry.register("minmax_normalize")
class MinMaxNormalize(Transform):
    """Rescale columns to the 0-1 range."""

    label = "Min-Max Normalize"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with rescaled columns.
        """
        return lf.with_columns(
            ((pl.col(c) - pl.col(c).min()) / (pl.col(c).max() - pl.col(c).min())).alias(c) for c in self.columns
        )


@NodeRegistry.register("fill_mean")
class FillMean(Transform):
    """Replace nulls with the column mean."""

    label = "Fill Missing (Mean)"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data without nulls in the listed columns.
        """
        return lf.with_columns(pl.col(c).fill_null(strategy="mean") for c in self.columns)


@NodeRegistry.register("fill_null")
class FillNull(Transform):
    """Replace nulls with a fixed value."""

    label = "Fill Missing (Value)"
    category = "transform"
    required = {"columns": (list, str), "value": object}
    allow_empty = ("value",)
    param_meta = {"columns": pm.columns(), "value": pm.value_like("columns")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data without nulls in the listed columns.
        """
        return lf.with_columns(pl.col(c).fill_null(self.value) for c in self.columns)


@NodeRegistry.register("drop_nulls")
class DropNulls(Transform):
    """Remove rows that contain nulls, in the listed columns or in any column."""

    label = "Drop Null Rows"
    category = "transform"
    optional = {"columns": ((list, str), None)}
    empty_as_none = ("columns",)
    param_meta = {"columns": pm.columns()}

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data without the rows that contain nulls.
        """
        return lf.drop_nulls(subset=self.columns)


@NodeRegistry.register("drop_duplicates")
class DropDuplicates(Transform):
    """Remove duplicate rows, optionally judged on a subset of columns.

    With 'low_memory' the rows are sorted by the judged columns instead of being hashed, which lets Polars spill to disk
    when it runs out of memory. The result is the same, but the step is several times slower and needs more memory when
    no memory budget is set, so it is only worth turning on for data that does not fit in memory.
    """

    label = "Drop Duplicate Rows"
    category = "transform"
    optional = {"subset": ((list, str), None), "keep": (str, "first"), "low_memory": (bool, False)}
    empty_as_none = ("subset",)
    param_meta = {"subset": pm.columns(), "keep": pm.enum(KEEP_MODES)}

    def validate(self):
        """Check that 'keep' is one of first, last, any, none.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.keep not in KEEP_MODES:
            raise ValueError("'keep' must be one of 'first', 'last', 'any', 'none'")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data without duplicate rows.
        """
        if self.low_memory:
            sorted_unique = self._sorted_unique(lf)
            if sorted_unique is not None:
                return sorted_unique
        # Keeps the original row order so results are deterministic.
        return lf.unique(subset=self.subset, keep=self.keep, maintain_order=True)

    def _sorted_unique(self, lf: pl.LazyFrame) -> pl.LazyFrame | None:
        """Remove duplicates by sorting, so the work can spill to disk, and restore the original row order.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame | None: data without duplicate rows, None when a judged column cannot be sorted (nested or
                object types) and the normal way must be used.
        """
        schema = lf.collect_schema()
        subset = [self.subset] if isinstance(self.subset, str) else self.subset
        columns = list(subset) if subset else schema.names()
        if any(schema[c].is_nested() or schema[c] == pl.Object for c in columns):
            return None
        row = "__tm_row"
        while row in schema:
            row = f"_{row}"
        position = pl.int_range(pl.len())
        # In the sorted data duplicates are neighbours and, inside a group, rows are in original order. A row starts a
        # group when it differs from the one before it, and ends one when it differs from the one after it.
        starts = (position == 0) | pl.any_horizontal(pl.col(c).ne_missing(pl.col(c).shift(1)) for c in columns)
        ends = (position == pl.len() - 1) | pl.any_horizontal(
            pl.col(c).ne_missing(pl.col(c).shift(-1)) for c in columns
        )
        keep = {"first": starts, "any": starts, "last": ends, "none": starts & ends}[self.keep]
        return lf.with_row_index(row).sort([*columns, row]).filter(keep).sort(row).drop(row)


@NodeRegistry.register("rename")
class Rename(Transform):
    """Rename columns."""

    label = "Rename Columns"
    category = "transform"
    required = {"mapping": dict}
    param_meta = {"mapping": pm.mapping(pm.column(), pm.text())}
    preserves_rows = True

    def validate(self):
        """Check that 'mapping' holds non-blank strings.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in self.mapping.items()):
            raise TypeError("'mapping' keys and values must be strings")
        if any(not k.strip() or not v.strip() for k, v in self.mapping.items()):
            raise ValueError("'mapping' names must not be blank")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with renamed columns.
        """
        return lf.rename(self.mapping)


@NodeRegistry.register("sort")
class Sort(Transform):
    """Sort rows by columns."""

    label = "Sort Rows"
    category = "transform"
    required = {"by": (list, str)}
    optional = {"descending": (bool, False)}
    param_meta = {"by": pm.columns()}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data sorted by the given columns.
        """
        return lf.sort(self.by, descending=self.descending)


@NodeRegistry.register("cast")
class Cast(Transform):
    """Change the data type of columns."""

    label = "Cast Column Type"
    category = "transform"
    required = {"types": dict}
    param_meta = {"types": pm.mapping(pm.column(), pm.enum(pm.DTYPE_NAMES))}
    preserves_rows = True

    def validate(self):
        """Check that 'types' names real Polars dtypes.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        for column, dtype_name in self.types.items():
            if not isinstance(column, str) or not isinstance(dtype_name, str):
                raise TypeError("'types' keys and values must be strings")
            dtype = getattr(pl, dtype_name, None)
            if not isinstance(dtype, type) or not issubclass(dtype, pl.DataType):
                raise ValueError(f"Unknown polars dtype '{dtype_name}'")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with the cast columns.
        """
        # Dtype names were checked in validate(), so this lookup only finds real Polars types.
        return lf.with_columns(pl.col(c).cast(getattr(pl, t)) for c, t in self.types.items())


@NodeRegistry.register("abs")
class Abs(Transform):
    """Take the absolute value of numeric columns."""

    label = "Absolute Value"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with absolute values.
        """
        return lf.with_columns(pl.col(c).abs() for c in self.columns)


@NodeRegistry.register("round")
class Round(Transform):
    """Round numeric columns."""

    label = "Round"
    category = "transform"
    required = {"columns": (list, str)}
    optional = {"decimals": (int, 0)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with rounded values.
        """
        return lf.with_columns(pl.col(c).round(self.decimals) for c in self.columns)


@NodeRegistry.register("clip")
class Clip(Transform):
    """Limit numeric columns to a lower and/or upper bound."""

    label = "Clip Values"
    category = "transform"
    required = {"columns": (list, str)}
    optional = {"lower": (float, None), "upper": (float, None)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def validate(self):
        """Check that at least one of 'lower' or 'upper' is set.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.lower is None and self.upper is None:
            raise ValueError("at least one of 'lower' or 'upper' must be set")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with clipped values.
        """
        return lf.with_columns(pl.col(c).clip(self.lower, self.upper) for c in self.columns)


@NodeRegistry.register("sqrt")
class Sqrt(Transform):
    """Take the square root of numeric columns."""

    label = "Square Root"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with square roots.
        """
        return lf.with_columns(pl.col(c).sqrt() for c in self.columns)


@NodeRegistry.register("power")
class Power(Transform):
    """Raise numeric columns to an exponent."""

    label = "Power"
    category = "transform"
    required = {"columns": (list, str), "exponent": float}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with the powered values.
        """
        return lf.with_columns(pl.col(c).pow(self.exponent) for c in self.columns)


@NodeRegistry.register("fill_forward")
class FillForward(Transform):
    """Replace nulls with the previous non-null value."""

    label = "Fill Missing (Forward)"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns()}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with forward-filled columns.
        """
        return lf.with_columns(pl.col(c).fill_null(strategy="forward") for c in self.columns)


@NodeRegistry.register("fill_backward")
class FillBackward(Transform):
    """Replace nulls with the next non-null value."""

    label = "Fill Missing (Backward)"
    category = "transform"
    required = {"columns": (list, str)}
    param_meta = {"columns": pm.columns()}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with backward-filled columns.
        """
        return lf.with_columns(pl.col(c).fill_null(strategy="backward") for c in self.columns)


@NodeRegistry.register("str_case")
class StrCase(Transform):
    """Change text to upper, lower or title case."""

    label = "Change Text Case"
    category = "transform"
    required = {"columns": (list, str), "case": str}
    param_meta = {"columns": pm.columns("string"), "case": pm.enum(CASE_MODES)}
    preserves_rows = True

    def validate(self):
        """Check that 'case' is upper, lower or title.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.case not in CASE_MODES:
            raise ValueError("'case' must be one of 'upper', 'lower', 'title'")

    def _column_expr(self, c: str) -> pl.Expr:
        """Build the expression for one column.

        Args:
            c (str): column name

        Returns:
            pl.Expr: expression that converts the column to the chosen case.
        """
        if self.case == "upper":
            return pl.col(c).str.to_uppercase()
        if self.case == "lower":
            return pl.col(c).str.to_lowercase()
        return pl.col(c).str.to_titlecase()

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with the new text case.
        """
        return lf.with_columns(self._column_expr(c) for c in self.columns)


@NodeRegistry.register("str_strip")
class StrStrip(Transform):
    """Trim characters from both ends of text."""

    label = "Strip Whitespace"
    category = "transform"
    required = {"columns": (list, str)}
    optional = {"characters": (str, None)}
    param_meta = {"columns": pm.columns("string")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with trimmed text.
        """
        return lf.with_columns(pl.col(c).str.strip_chars(self.characters) for c in self.columns)


@NodeRegistry.register("str_replace")
class StrReplace(Transform):
    """Replace text matching a pattern."""

    label = "Replace Text"
    category = "transform"
    required = {"columns": (list, str), "pattern": str, "value": str}
    optional = {"literal": (bool, False)}
    allow_empty = ("value",)
    allow_blank = ("pattern",)
    param_meta = {"columns": pm.columns("string")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with replaced text.
        """
        return lf.with_columns(
            pl.col(c).str.replace_all(self.pattern, self.value, literal=self.literal) for c in self.columns
        )


@NodeRegistry.register("rank")
class Rank(Transform):
    """Rank the values of columns."""

    label = "Rank"
    category = "transform"
    required = {"columns": (list, str)}
    optional = {"method": (str, "average"), "descending": (bool, False)}
    param_meta = {"columns": pm.columns(), "method": pm.enum(RANK_METHODS)}
    preserves_rows = True
    _ALLOWED_METHODS = frozenset(RANK_METHODS)

    def validate(self):
        """Check that 'method' is a supported ranking method.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.method not in self._ALLOWED_METHODS:
            raise ValueError(f"'method' must be one of {sorted(self._ALLOWED_METHODS)}")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with each column replaced by its ranks.
        """
        return lf.with_columns(pl.col(c).rank(method=self.method, descending=self.descending) for c in self.columns)


@NodeRegistry.register("cumulative_sum")
class CumulativeSum(Transform):
    """Running total of numeric columns."""

    label = "Cumulative Sum"
    category = "transform"
    required = {"columns": (list, str)}
    optional = {"reverse": (bool, False)}
    param_meta = {"columns": pm.columns("numeric")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with cumulative sums.
        """
        return lf.with_columns(pl.col(c).cum_sum(reverse=self.reverse) for c in self.columns)


@NodeRegistry.register("shift")
class Shift(Transform):
    """Move values down (lag) or up (lead) by n rows."""

    label = "Shift (Lag/Lead)"
    category = "transform"
    required = {"columns": (list, str), "n": int}
    param_meta = {"columns": pm.columns()}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with shifted columns.
        """
        return lf.with_columns(pl.col(c).shift(self.n) for c in self.columns)


@NodeRegistry.register("add_row_index")
class AddRowIndex(Transform):
    """Add a column that numbers the rows."""

    label = "Add Row Index"
    category = "transform"
    optional = {"index_name": (str, "index"), "offset": (int, 0)}
    preserves_rows = True

    def validate(self):
        """Check that 'index_name' is not blank.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if not self.index_name.strip():
            raise ValueError("'index_name' must not be empty")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with the index column first.
        """
        return lf.with_row_index(name=self.index_name, offset=self.offset)


@NodeRegistry.register("bin")
class Bin(Transform):
    """Split a numeric column into labelled ranges."""

    label = "Bin Into Ranges"
    category = "transform"
    required = {"column": str, "breaks": (list, float)}
    optional = {"labels": ((list, str), None), "output_column": (str, None)}
    param_meta = {"column": pm.column("numeric")}
    preserves_rows = True

    def validate(self):
        """Check that 'labels' has exactly one more entry than 'breaks'.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        # n breaks make n + 1 ranges, so labels need one more entry than breaks.
        if self.labels is not None and len(self.labels) != len(self.breaks) + 1:
            raise ValueError("'labels' must have exactly len(breaks) + 1 entries")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with an extra column holding the range of each value.
        """
        out_column = self.output_column or f"{self.column}_bin"
        return lf.with_columns(pl.col(self.column).cut(self.breaks, labels=self.labels).alias(out_column))


@NodeRegistry.register("extract_regex")
class ExtractRegex(Transform):
    """Pull a regex group out of a text column."""

    label = "Extract via Regex"
    category = "transform"
    required = {"column": str, "pattern": str}
    optional = {"group": (int, 1), "output_column": (str, None)}
    allow_blank = ("pattern",)
    param_meta = {"column": pm.column("string")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with an extra column holding the extracted text.
        """
        out_column = self.output_column or f"{self.column}_extracted"
        return lf.with_columns(pl.col(self.column).str.extract(self.pattern, self.group).alias(out_column))


@NodeRegistry.register("parse_date")
class ParseDate(Transform):
    """Convert text columns to dates."""

    label = "Parse Date"
    category = "transform"
    required = {"columns": (list, str)}
    optional = {"format": (str, None)}
    param_meta = {"columns": pm.columns("string")}
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with date columns.
        """
        return lf.with_columns(pl.col(c).str.to_date(self.format) for c in self.columns)


@NodeRegistry.register("date_part")
class DatePart(Transform):
    """Extract a date part such as year or month."""

    label = "Extract Date Part"
    category = "transform"
    required = {"column": str, "part": str}
    optional = {"output_column": (str, None)}
    param_meta = {"column": pm.column("temporal"), "part": pm.enum(DATE_PARTS)}
    preserves_rows = True
    _ALLOWED_PARTS = frozenset(DATE_PARTS)

    def validate(self):
        """Check that 'part' is a supported date part.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if self.part not in self._ALLOWED_PARTS:
            raise ValueError(f"'part' must be one of {sorted(self._ALLOWED_PARTS)}")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with an extra column holding the date part.
        """
        out_column = self.output_column or f"{self.column}_{self.part}"
        return lf.with_columns(getattr(pl.col(self.column).dt, self.part)().alias(out_column))


@NodeRegistry.register("unpivot")
class Unpivot(Transform):
    """Turn columns into rows (melt)."""

    label = "Unpivot (Melt)"
    category = "transform"
    optional = {
        "index": ((list, str), None),
        "on": ((list, str), None),
        "variable_name": (str, None),
        "value_name": (str, None),
    }
    empty_as_none = ("index", "on")
    param_meta = {"index": pm.columns(), "on": pm.columns()}

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data in long format.
        """
        return lf.unpivot(
            index=self.index,
            on=self.on,
            variable_name=self.variable_name,
            value_name=self.value_name,
        )


@NodeRegistry.register("map_values")
class MapValues(Transform):
    """Replace values of a column using a lookup table."""

    label = "Map Values"
    category = "transform"
    required = {"column": str, "mapping": dict}
    optional = {"default": (object, None)}
    param_meta = {
        "column": pm.column(),
        "mapping": pm.mapping(pm.value_like("column"), pm.value_like("column")),
        "default": pm.value_like("column"),
    }
    preserves_rows = True

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with mapped values.
        """
        # With a default, unmapped values become the default (replace_strict); without one they are left as they are.
        if self.default is not None:
            expr = pl.col(self.column).replace_strict(self.mapping, default=self.default)
        else:
            expr = pl.col(self.column).replace(self.mapping)
        return lf.with_columns(expr)


class _ExpressionTransform(Transform):
    """Base class of nodes driven by a user expression, checked by the sandbox."""

    required = {"expression": str}
    COMPILER = ExpressionCompiler()

    def __init__(self, name: str | None = None, sandbox: Sandbox | None = None, **params):
        """Create the node, using a fresh Sandbox when none is given.

        Args:
            name (str | None): display name
            sandbox (Sandbox | None): expression checker
            **params (Any): node parameters

        Returns:
            None: nothing.
        """
        # Falls back to a new Sandbox so the node also works when created outside the engine.
        super().__init__(name=name, sandbox=sandbox or Sandbox(), **params)

    def validate(self):
        """Check that the expression is not empty and passes the sandbox.

        Returns:
            None: nothing; raises ValueError for an empty or disallowed expression.
        """
        super().validate()
        if not self.expression.strip():
            raise ValueError("'expression' must not be empty")
        self.sandbox.check_expression(self.expression)

    def _compile_expr(self) -> pl.Expr:
        """Turn the expression text into a Polars expression.

        Returns:
            pl.Expr: compiled expression; raises TypeError if the result is not an expression.
        """
        expr = self.COMPILER.evaluate(self.expression, {"df": _ColumnProxy(), "pl": pl})
        if not isinstance(expr, pl.Expr):
            raise TypeError("'expression' must evaluate to a polars Expr")
        return expr


@NodeRegistry.register("filter")
class Filter(_ExpressionTransform):
    """Keep rows where an expression is true."""

    label = "Filter Rows"
    category = "transform"

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with only the matching rows.
        """
        return lf.filter(self._compile_expr())


@NodeRegistry.register("derive")
class Derive(_ExpressionTransform):
    """Add or replace a column from an expression."""

    label = "Derive Column"
    category = "transform"
    required = {**_ExpressionTransform.required, "column": str}
    preserves_rows = True

    def validate(self):
        """Check that 'column' is not blank.

        Returns:
            None: nothing; raises ValueError or TypeError when the check fails.
        """
        super().validate()
        if not self.column.strip():
            raise ValueError("'column' must not be empty")

    def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
        """Apply the node to the data.

        Args:
            lf (pl.LazyFrame): input data

        Returns:
            pl.LazyFrame: data with the new column.
        """
        return lf.with_columns(self._compile_expr().alias(self.column))
