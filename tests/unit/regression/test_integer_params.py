import polars as pl
import pytest

from tabular_manner.engine.application.nodes.builtin.transform import Bin, Clip, Log, Power
from tabular_manner.engine.domain.models.plan import Plan


@pytest.mark.test_id("UT-448")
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


@pytest.mark.test_id("UT-449")
def test_float_params_reject_booleans():
    with pytest.raises(TypeError):
        Power(columns=["a"], exponent=True)


@pytest.mark.test_id("UT-450")
@pytest.mark.parametrize("value", [True, False])
def test_int_params_reject_booleans(value):
    from tabular_manner.engine.application.nodes.builtin.transform import Limit

    with pytest.raises(TypeError, match="must be of type int"):
        Limit(n=value)


@pytest.mark.test_id("UT-451")
def test_int_params_still_accept_integers():
    from tabular_manner.engine.application.nodes.builtin.transform import Limit

    assert Limit(n=0).n == 0
    assert Limit(n=5).n == 5


@pytest.mark.test_id("UT-452")
def test_list_of_int_rejects_boolean_elements():
    from tabular_manner.engine.domain.models.operator import Operator

    assert Operator._check_type([1, 2], (list, int)) is True
    assert Operator._check_type([1, True], (list, int)) is False


@pytest.mark.test_id("UT-453")
def test_bool_spec_is_unchanged():
    from tabular_manner.engine.domain.models.operator import Operator

    assert Operator._check_type(True, bool) is True
    assert Operator._check_type(1, bool) is False
