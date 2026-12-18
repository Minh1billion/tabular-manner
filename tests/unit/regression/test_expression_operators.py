import polars as pl
import pytest

from tabular_manner.engine.application.nodes.builtin.transform import Filter
from tabular_manner.engine.domain.models.plan import Plan


@pytest.mark.test_id("UT-444")
@pytest.mark.parametrize(
    "expression, expected",
    [
        ("df.a > 1 and df.a < 4", [2, 3]),
        ("df.a < 2 or df.a > 3", [1, 4]),
        ("not (df.a > 1)", [1]),
        ("1 < df.a < 4", [2, 3]),
        ("df.a > -1 and -df.a < -3", [4]),
    ],
)
def test_filter_supports_boolean_logic_and_negation(expression, expected):
    plan = Plan(handle=pl.LazyFrame({"a": [1, 2, 3, 4]}))

    result, _ = Filter(expression=expression).forward(plan)

    assert result.handle.collect()["a"].to_list() == expected
