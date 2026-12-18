import pytest

from tabular_manner.engine import build_engine


@pytest.mark.test_id("UT-454")
def test_missing_params_reports_the_required_field(tmp_path):
    spec = {"nodes": [{"id": "s", "type": "fetch_csv"}], "connections": []}

    event = list(build_engine(storage_root=str(tmp_path)).execution.validate(spec))[-1]

    assert event["node_id"] == "s"
    assert "'path' is required" in event["error"]
