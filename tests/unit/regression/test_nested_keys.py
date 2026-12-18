import polars as pl
import pytest

from tabular_manner.engine import build_engine


@pytest.mark.test_id("UT-455")
def test_nested_key_is_visible_after_import(tmp_path):
    source = tmp_path / "data.csv"
    pl.DataFrame({"a": [1]}).write_csv(source)
    data_resource = build_engine(storage_root=str(tmp_path / "store")).data_resource

    list(data_resource.import_source("x/y", "file", {"path": str(source)}))

    assert list(data_resource.list())[-1]["data"]["keys"] == ["x/y"]
    assert list(data_resource.get("x/y"))[-1]["event"] == "completed"
    assert list(data_resource.delete("x/y"))[-1]["event"] == "completed"
