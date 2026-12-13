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


class TestCancelDuringBlockingSink:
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

    def test_completes_and_leaves_no_journal(self, tmp_path):
        events = list(run_isolated(self._settings(tmp_path), _spec(tmp_path, "off")))

        assert events[-1]["event"] == "completed", events[-1]
        assert (tmp_path / "out.parquet").exists()
        assert list((tmp_path / "tm" / ".journal").glob("*")) == []

    @pytest.mark.parametrize("progress", ["off", "auto"])
    def test_cancel_kills_blocked_run_and_removes_tmp_files(self, tmp_path, progress):
        spec = _spec(tmp_path, progress, rows=8_000_000)
        spec["nodes"].insert(1, {"id": "s", "type": "sort", "params": {"by": ["x"]}})
        spec["connections"] = [{"from": "a", "to": "s"}, {"from": "s", "to": "o"}]
        asked: list[float] = []
        running = []

        def cancel_check():
            if not running or time.monotonic() - running[0] < 0.2:
                return False
            asked.append(time.monotonic())
            return True

        events = []
        for event in run_isolated(self._settings(tmp_path), spec, cancel_check=cancel_check, cancel_grace=0.2):
            events.append(event)
            if event["event"] == "running":
                running.append(time.monotonic())

        assert events[-1]["event"] == "cancelled"
        assert time.monotonic() - asked[0] < 2
        assert sorted(p.name for p in tmp_path.iterdir() if p.is_file()) == ["in.parquet"]

    def test_closing_the_stream_stops_the_child(self, tmp_path):
        stream = run_isolated(self._settings(tmp_path), _spec(tmp_path, "off"))
        next(stream)
        stream.close()
