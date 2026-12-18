import polars as pl
import pytest

from tabular_manner.engine import build_engine


@pytest.mark.test_id("UT-468")
def test_validate_reports_errors_from_independent_branches(tmp_path):
    source = tmp_path / "data.csv"
    pl.DataFrame({"a": [1]}).write_csv(source)
    spec = {
        "nodes": [
            {"id": "s", "type": "fetch_csv", "params": {"path": str(source)}},
            {"id": "x", "type": "select", "params": {"columns": ["missing_x"]}},
            {"id": "y", "type": "select", "params": {"columns": ["missing_y"]}},
            {"id": "after_x", "type": "select", "params": {"columns": ["a"]}},
        ],
        "connections": [
            {"from": "s", "to": "x"},
            {"from": "s", "to": "y"},
            {"from": "x", "to": "after_x"},
        ],
    }

    event = list(build_engine(storage_root=str(tmp_path / "store")).execution.validate(spec))[-1]

    assert [error["node_id"] for error in event["errors"]] == ["x", "y"]
