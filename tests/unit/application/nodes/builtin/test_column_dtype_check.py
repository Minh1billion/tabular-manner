import polars as pl
import pytest

import tabular_manner.engine.application.nodes.builtin  # noqa: F401  (registers the built-in nodes)
from tabular_manner.engine.application.nodes.registry import NodeRegistry
from tabular_manner.engine.domain.models.schema import Schema


def _node(node_type, **params):
    return NodeRegistry._builtin_registry[node_type](name=node_type, **params)


# node type -> (params, dtype that violates the node's param_meta, column dtype that satisfies it)
CASES = {
    "log": ({"columns": ["c"]}, pl.String, pl.Float64),
    "zscore_normalize": ({"columns": ["c"]}, pl.String, pl.Float64),
    "minmax_normalize": ({"columns": ["c"]}, pl.String, pl.Float64),
    "fill_mean": ({"columns": ["c"]}, pl.String, pl.Float64),
    "abs": ({"columns": ["c"]}, pl.String, pl.Int64),
    "round": ({"columns": ["c"]}, pl.String, pl.Float64),
    "clip": ({"columns": ["c"], "lower": 0.0, "upper": 1.0}, pl.String, pl.Float64),
    "sqrt": ({"columns": ["c"]}, pl.String, pl.Float64),
    "power": ({"columns": ["c"], "exponent": 2.0}, pl.String, pl.Float64),
    "cumulative_sum": ({"columns": ["c"]}, pl.String, pl.Int64),
    "bin": ({"column": "c", "breaks": [1.0, 2.0]}, pl.String, pl.Float64),
    "str_case": ({"columns": ["c"], "case": "upper"}, pl.Int64, pl.String),
    "str_strip": ({"columns": ["c"]}, pl.Int64, pl.String),
    "str_replace": ({"columns": ["c"], "pattern": "a", "value": "b"}, pl.Int64, pl.String),
    "extract_regex": ({"column": "c", "pattern": "(a)"}, pl.Int64, pl.String),
    "parse_date": ({"columns": ["c"]}, pl.Int64, pl.String),
    "date_part": ({"column": "c", "part": "year"}, pl.String, pl.Date),
}


@pytest.mark.test_id("UT-473")
@pytest.mark.parametrize("node_type", CASES)
def test_wrong_dtype_group_is_rejected(node_type):
    params, bad, _ = CASES[node_type]
    node = _node(node_type, **params)

    with pytest.raises(ValueError, match=r"Column 'c' is .* requires"):
        node.infer_schema(Schema({"c": bad}))


@pytest.mark.test_id("UT-474")
@pytest.mark.parametrize("node_type", CASES)
def test_right_dtype_group_is_accepted(node_type):
    params, _, good = CASES[node_type]
    node = _node(node_type, **params)

    node.infer_schema(Schema({"c": good}))


@pytest.mark.test_id("UT-475")
def test_missing_column_is_left_to_polars():
    node = _node("log", columns=["nope"])

    with pytest.raises(pl.exceptions.ColumnNotFoundError):
        node.infer_schema(Schema({"c": pl.Float64}))
