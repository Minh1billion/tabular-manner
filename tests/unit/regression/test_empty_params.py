import polars as pl
import pytest

from tabular_manner.engine import build_engine
from tabular_manner.engine.application.nodes.builtin.transform import (
    AddRowIndex,
    DropDuplicates,
    DropNulls,
    Rename,
    Sort,
    StrReplace,
    Unpivot,
)
from tabular_manner.engine.application.nodes.registry import NodeRegistry
from tabular_manner.engine.application.runtime.sandbox import Sandbox
from tabular_manner.engine.domain.models.plan import Plan

REGISTRY = NodeRegistry()

VALID_BY_NAME = {
    "case": "upper",
    "part": "year",
    "expression": "df.a",
    "aggregations": {"a": "sum"},
    "types": {"a": "Int64"},
    "mapping": {"a": "b"},
    "breaks": [1.0],
    "exponent": 2.0,
}

EXTRA_BY_NODE = {"clip": {"lower": 0}}


def _valid_value(name, spec):
    if name in VALID_BY_NAME:
        return VALID_BY_NAME[name]
    if isinstance(spec, tuple):
        return ["a"]
    if spec is str:
        return "a"
    if spec is int:
        return 1
    if spec is float:
        return 1.0
    if spec is dict:
        return {"a": "b"}
    return "a"


def _empty_value(spec):
    if isinstance(spec, tuple) or spec is list:
        return []
    if spec is dict:
        return {}
    return ""


def _cases():
    for key in sorted(REGISTRY.keys()):
        cls = REGISTRY.get(key)
        for field_name, spec in cls.required.items():
            if field_name in cls.allow_empty:
                continue
            if not (isinstance(spec, tuple) or spec in (list, dict, str)):
                continue
            yield pytest.param(key, field_name, spec, id=f"{key}.{field_name}")


def _build(key, field_name, value):
    cls = REGISTRY.get(key)
    params = {name: _valid_value(name, spec) for name, spec in cls.required.items()}
    params.update(EXTRA_BY_NODE.get(key, {}))
    params[field_name] = value
    return cls(sandbox=Sandbox(), **params)


@pytest.mark.test_id("UT-429")
@pytest.mark.parametrize(("key", "field_name", "spec"), list(_cases()))
def test_required_param_rejects_empty_value(key, field_name, spec):
    with pytest.raises(ValueError, match=f"'{field_name}'"):
        _build(key, field_name, _empty_value(spec))


@pytest.mark.test_id("UT-430")
@pytest.mark.parametrize(("key", "field_name", "spec"), list(_cases()))
def test_required_param_accepts_valid_value(key, field_name, spec):
    _build(key, field_name, _valid_value(field_name, spec))


@pytest.mark.test_id("UT-431")
@pytest.mark.parametrize(
    ("key", "field_name"),
    [
        (key, field_name)
        for key in sorted(REGISTRY.keys())
        for field_name, spec in REGISTRY.get(key).required.items()
        if isinstance(spec, tuple) and spec[1] is str and field_name not in REGISTRY.get(key).allow_empty
    ],
)
def test_required_list_rejects_blank_entries(key, field_name):
    with pytest.raises(ValueError, match=f"'{field_name}' must not contain blank entries"):
        _build(key, field_name, ["a", " "])


@pytest.mark.test_id("UT-432")
@pytest.mark.parametrize("value", ["  ", "\t"])
def test_required_text_rejects_whitespace_only(value):
    with pytest.raises(ValueError, match="'path' must not be empty"):
        REGISTRY.get("fetch_csv")(path=value)


@pytest.mark.test_id("UT-433")
def test_sort_rejects_empty_by():
    with pytest.raises(ValueError, match="'by' must not be empty"):
        Sort(by=[])


@pytest.mark.test_id("UT-434")
def test_str_replace_still_accepts_whitespace_pattern():
    node = StrReplace(columns=["a"], pattern=" ", value="_")

    result, _ = node.forward(Plan(handle=pl.LazyFrame({"a": ["x y"]})))

    assert result.handle.collect()["a"].to_list() == ["x_y"]


@pytest.mark.test_id("UT-435")
@pytest.mark.parametrize(
    ("node", "field_name"),
    [
        (lambda: DropNulls(columns=[]), "columns"),
        (lambda: DropDuplicates(subset=[]), "subset"),
        (lambda: Unpivot(index=[], on=[]), "index"),
        (lambda: Unpivot(index=[], on=[]), "on"),
        (lambda: REGISTRY.get("fetch_parquet")(path="x", columns=[]), "columns"),
    ],
)
def test_optional_empty_list_means_unset(node, field_name):
    assert getattr(node(), field_name) is None


@pytest.mark.test_id("UT-436")
def test_drop_nulls_empty_list_behaves_like_omitted():
    frame = pl.LazyFrame({"a": [1, None, 3], "b": [1, 2, None]})

    empty, _ = DropNulls(columns=[]).forward(Plan(handle=frame))
    omitted, _ = DropNulls().forward(Plan(handle=frame))

    assert empty.handle.collect().equals(omitted.handle.collect())


@pytest.mark.test_id("UT-437")
def test_unpivot_empty_on_uses_every_other_column():
    frame = pl.LazyFrame({"id": [1, 2], "x": [3, 4], "y": [5, 6]})

    result, _ = Unpivot(index=["id"], on=[]).forward(Plan(handle=frame))

    assert result.handle.collect().height == 4


@pytest.mark.test_id("UT-438")
def test_optional_list_rejects_blank_entries():
    with pytest.raises(ValueError, match="'subset' must not contain blank entries"):
        DropDuplicates(subset=[""])


@pytest.mark.test_id("UT-439")
@pytest.mark.parametrize("mapping", [{"a": ""}, {"a": "  "}, {"": "b"}])
def test_rename_rejects_blank_names(mapping):
    with pytest.raises(ValueError, match="'mapping' names must not be blank"):
        Rename(mapping=mapping)


@pytest.mark.test_id("UT-440")
@pytest.mark.parametrize("index_name", ["", "  "])
def test_add_row_index_rejects_blank_name(index_name):
    with pytest.raises(ValueError, match="'index_name' must not be empty"):
        AddRowIndex(index_name=index_name)


@pytest.mark.test_id("UT-441")
@pytest.mark.parametrize(
    ("node_type", "params", "message"),
    [
        ("sort", {"by": []}, "'by' must not be empty"),
        ("select", {"columns": []}, "'columns' must not be empty"),
        ("group_by", {"by": [], "aggregations": {"a": "sum"}}, "'by' must not be empty"),
    ],
)
def test_validate_reports_empty_params_on_the_node(tmp_path, node_type, params, message):
    source = tmp_path / "in.csv"
    source.write_text("a,b\n3,x\n1,y\n")
    spec = {
        "nodes": [
            {"id": "s", "type": "fetch_csv", "params": {"path": str(source)}},
            {"id": "n", "type": node_type, "params": params},
        ],
        "connections": [{"from": "s", "to": "n"}],
    }

    event = list(build_engine(storage_root=str(tmp_path)).execution.validate(spec))[-1]

    assert event["node_id"] == "n"
    assert message in event["error"]
