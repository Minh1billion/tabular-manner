import pytest

from tabular_manner.engine import build_engine


@pytest.mark.test_id("UT-445")
@pytest.mark.parametrize(
    "call",
    [
        lambda engine: engine.data_resource.get("missing"),
        lambda engine: engine.node_library.get_node("missing"),
    ],
)
def test_failure_events_include_error_type(tmp_path, call):
    event = list(call(build_engine(storage_root=str(tmp_path))))[-1]

    assert event["event"] == "failed"
    assert event["error_type"] in {"ValueError", "KeyError"}
