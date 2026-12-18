import polars as pl
import pytest

from tabular_manner.engine import build_engine


@pytest.mark.test_id("UT-467")
@pytest.mark.parametrize(
    "node_type, params, slots",
    [("join", {"on": ["a"]}, ["left", "right"]), ("union", {}, [None, None])],
)
def test_fan_in_accepts_both_inputs_from_one_source(tmp_path, node_type, params, slots):
    source = tmp_path / "data.csv"
    pl.DataFrame({"a": [1, 2]}).write_csv(source)
    spec = {
        "nodes": [
            {"id": "s", "type": "fetch_csv", "params": {"path": str(source)}},
            {"id": "m", "type": node_type, "params": params},
        ],
        "connections": [{"from": "s", "to": "m", **({"into": slot} if slot else {})} for slot in slots],
    }
    execution = build_engine(storage_root=str(tmp_path / "store")).execution

    events = list(execution.execute(spec=spec))
    traced = list(execution.infer_schemas(spec))[-1]["data"]["nodes"]

    assert [leaf["node_id"] for leaf in events[-1]["data"]["leaves"]] == ["m"]
    assert traced["m"]["output"] is not None
