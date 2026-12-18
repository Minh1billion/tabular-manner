import polars as pl
import pytest

from tabular_manner.engine.application.nodes.builtin.transform import FillNull, StrReplace
from tabular_manner.engine.domain.models.plan import Plan


@pytest.mark.test_id("UT-442")
def test_str_replace_accepts_empty_replacement():
    node = StrReplace(columns=["a"], pattern="x", value="")

    result, _ = node.forward(Plan(handle=pl.LazyFrame({"a": ["xy"]})))

    assert result.handle.collect()["a"].to_list() == ["y"]


@pytest.mark.test_id("UT-443")
def test_fill_null_accepts_empty_string():
    node = FillNull(columns=["a"], value="")

    result, _ = node.forward(Plan(handle=pl.LazyFrame({"a": [None]}, schema={"a": pl.String})))

    assert result.handle.collect()["a"].to_list() == [""]
