import os
import time

import polars as pl
import pytest

from tabular_manner.engine import build_engine
from tabular_manner.engine.isolation import run_isolated
from tabular_manner.engine.lifecycle import EngineSettings


def _spec(tmp_path, progress, rows=1_000):
    source = tmp_path / "in.parquet"
    pl.DataFrame({"x": pl.int_range(rows, 0, -1, eager=True)}).write_parquet(source)
    sink = {"path": str(tmp_path / "out.parquet"), "progress": progress}
    return {
        "nodes": [
            {"id": "a", "type": "fetch_parquet", "params": {"path": str(source)}},
            {"id": "o", "type": "push_parquet", "params": sink},
        ],
        "connections": [{"from": "a", "to": "o"}],
    }


# Loaded by the spawned child through PYTHONPATH. It lets the real Polars sink run (so the tmp file exists on
# disk) and then blocks inside the Polars call, which makes "blocked run" deterministic instead of depending on
# how fast the machine sorts a dataset.
_BLOCKING_SITECUSTOMIZE = """
import os
import time

import polars as pl

_marker = os.environ.get("TM_TEST_BLOCK_MARKER")


def _block():
    if _marker:
        open(_marker, "w").close()
    time.sleep(30)


if _marker:
    _sink_parquet = pl.LazyFrame.sink_parquet
    _collect_batches = pl.LazyFrame.collect_batches

    def _sink_then_block(self, *args, **kwargs):
        _sink_parquet(self, *args, **kwargs)
        _block()

    def _first_batch_then_block(self, *args, **kwargs):
        for index, batch in enumerate(_collect_batches(self, *args, **kwargs)):
            yield batch
            if index == 0:
                _block()

    pl.LazyFrame.sink_parquet = _sink_then_block
    pl.LazyFrame.collect_batches = _first_batch_then_block
"""


@pytest.fixture
def blocked_marker(tmp_path, monkeypatch):
    """Make any run spawned from this test block in its sink; the returned file appears once it is blocked."""
    hook_dir = tmp_path / "hook"
    hook_dir.mkdir()
    (hook_dir / "sitecustomize.py").write_text(_BLOCKING_SITECUSTOMIZE)
    marker = hook_dir / "blocked"
    python_path = os.pathsep.join(p for p in (str(hook_dir), os.environ.get("PYTHONPATH")) if p)
    monkeypatch.setenv("PYTHONPATH", python_path)
    monkeypatch.setenv("TM_TEST_BLOCK_MARKER", str(marker))
    return marker


class TestCancelDuringBlockingSink:
    @pytest.mark.test_id("IT-001")
    def test_cancel_during_last_sink_publishes_nothing(self, tmp_path, monkeypatch):
        engine = build_engine(storage_root=str(tmp_path / "tm"))
        cancelled = []
        original = pl.LazyFrame.sink_parquet

        def sink_then_cancel(self, *args, **kwargs):
            original(self, *args, **kwargs)
            cancelled.append(True)

        monkeypatch.setattr(pl.LazyFrame, "sink_parquet", sink_then_cancel)
        spec = _spec(tmp_path, "off")
        events = list(engine.execution.execute(spec=spec, cancel_check=lambda: bool(cancelled)))

        assert events[-1]["event"] == "cancelled"
        assert sorted(p.name for p in tmp_path.iterdir() if p.is_file()) == ["in.parquet"]


class TestRunIsolated:
    def _settings(self, tmp_path):
        return EngineSettings(storage_root=str(tmp_path / "tm"))

    @pytest.mark.test_id("IT-002")
    def test_completes_and_leaves_no_journal(self, tmp_path):
        events = list(run_isolated(self._settings(tmp_path), _spec(tmp_path, "off")))

        assert events[-1]["event"] == "completed", events[-1]
        assert (tmp_path / "out.parquet").exists()
        assert list((tmp_path / "tm" / ".journal").glob("*")) == []

    @pytest.mark.test_id("IT-003")
    @pytest.mark.parametrize("progress", ["off", "auto"])
    def test_cancel_kills_blocked_run_and_removes_tmp_files(self, tmp_path, progress, blocked_marker):
        # Above PROGRESS_THRESHOLD_ROWS so that progress="auto" takes the batched (collect_batches) path.
        spec = _spec(tmp_path, progress, rows=1_000_000)
        spec["nodes"].insert(1, {"id": "s", "type": "sort", "params": {"by": ["x"]}})
        spec["connections"] = [{"from": "a", "to": "s"}, {"from": "s", "to": "o"}]
        asked: list[float] = []
        started = time.monotonic()

        def cancel_check():
            # Only cancel once the child is provably blocked inside Polars with its tmp file already written.
            if not blocked_marker.exists():
                assert time.monotonic() - started < 60, "the run never reached the blocking sink"
                return False
            asked.append(time.monotonic())
            return True

        events = list(run_isolated(self._settings(tmp_path), spec, cancel_check=cancel_check, cancel_grace=0.2))

        assert events[-1]["event"] == "cancelled"
        assert events[-1]["data"]["forced"] is True
        assert time.monotonic() - asked[0] < 2
        assert sorted(p.name for p in tmp_path.iterdir() if p.is_file()) == ["in.parquet"]

    @pytest.mark.test_id("IT-004")
    def test_closing_the_stream_stops_the_child(self, tmp_path):
        stream = run_isolated(self._settings(tmp_path), _spec(tmp_path, "off"))
        next(stream)
        stream.close()
