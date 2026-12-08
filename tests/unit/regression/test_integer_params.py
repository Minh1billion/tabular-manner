import polars as pl
import pytest

from tabular_manner.engine.application.nodes.builtin.transform import Bin, Clip, Log, Power
from tabular_manner.engine.domain.models.plan import Plan


@pytest.mark.parametrize(
    "operator_cls, params",
    [
        (Power, {"columns": ["a"], "exponent": 2}),
        (Clip, {"columns": ["a"], "lower": 0}),
        (Log, {"columns": ["a"], "base": 10}),
        (Bin, {"column": "a", "breaks": [2, 3]}),
    ],
)
def test_float_params_accept_integers(operator_cls, params):
    plan = Plan(handle=pl.LazyFrame({"a": [1, 2, 3]}))

    result, _ = operator_cls(**params).forward(plan)

    assert result.handle.collect().height == 3


def test_float_params_reject_booleans():
    with pytest.raises(TypeError):
        Power(columns=["a"], exponent=True)
