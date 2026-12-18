import polars as pl
import pytest

from tabular_manner.engine import build_engine

DATA = {"a": [1, 2, 3]}


@pytest.mark.test_id("UT-427")
@pytest.mark.parametrize("fmt", ["csv", "parquet", "arrow"])
def test_file_sink_can_overwrite_its_own_source(tmp_path, fmt):
    path = str(tmp_path / f"data.{fmt}")
    writer = {"csv": "write_csv", "parquet": "write_parquet", "arrow": "write_ipc"}[fmt]
    getattr(pl.DataFrame(DATA), writer)(path)
    spec = {
        "nodes": [
            {"id": "s", "type": f"fetch_{fmt}", "params": {"path": path}},
            {"id": "p", "type": f"push_{fmt}", "params": {"path": path}},
        ],
        "connections": [{"from": "s", "to": "p"}],
    }

    events = list(build_engine(storage_root=str(tmp_path / "store")).execution.execute(spec=spec))

    reader = {"csv": pl.read_csv, "parquet": pl.read_parquet, "arrow": pl.read_ipc}[fmt]
    assert events[-1]["event"] == "completed"
    assert reader(path).to_dict(as_series=False) == DATA


@pytest.mark.test_id("UT-428")
def test_internal_sink_can_overwrite_its_own_source(tmp_path):
    engine = build_engine(storage_root=str(tmp_path))
    source = tmp_path / "data.csv"
    pl.DataFrame(DATA).write_csv(source)
    list(engine.data_resource.import_source("k", "file", {"path": str(source)}))
    spec = {
        "nodes": [
            {"id": "s", "type": "fetch_internal", "params": {"key": "k"}},
            {"id": "p", "type": "push_internal", "params": {"key": "k"}},
        ],
        "connections": [{"from": "s", "to": "p"}],
    }

    events = list(engine.execution.execute(spec=spec))

    assert events[-1]["event"] == "completed"
    assert list(engine.data_resource.get("k"))[-1]["data"]["row_count"] == 3
    assert not list(tmp_path.rglob("*.tmp-*"))
