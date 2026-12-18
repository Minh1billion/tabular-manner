import polars as pl
import pytest

from tabular_manner.engine.isolation import run_isolated
from tabular_manner.engine.lifecycle import EngineSettings

MB = 1024 * 1024


def _spec(tmp_path, rows):
    source = tmp_path / "in.parquet"
    i = pl.int_range(0, rows, eager=True)
    pl.DataFrame({"x": i.hash(1), "y": i.hash(2)}).write_parquet(source, row_group_size=100_000)
    return {
        "nodes": [
            {"id": "a", "type": "fetch_parquet", "params": {"path": str(source)}},
            {"id": "s", "type": "sort", "params": {"by": ["x"]}},
            {"id": "o", "type": "push_parquet", "params": {"path": str(tmp_path / "out.parquet"), "progress": "off"}},
        ],
        "connections": [{"from": "a", "to": "s"}, {"from": "s", "to": "o"}],
    }


def _settings(tmp_path, **kwargs):
    return EngineSettings(storage_root=str(tmp_path / "tm"), **kwargs)


class TestSpillInIsolatedRun:
    @pytest.mark.test_id("IT-080")
    def test_sort_over_the_memory_budget_completes_and_leaves_no_spill_files(self, tmp_path):
        settings = _settings(tmp_path, memory_budget_bytes=32 * MB, disk_budget_bytes=2048 * MB)

        events = list(run_isolated(settings, _spec(tmp_path, 3_000_000)))

        assert events[-1]["event"] == "completed", events[-1]
        assert pl.read_parquet(tmp_path / "out.parquet")["x"].is_sorted()
        assert not list((tmp_path / "tm" / ".spill").rglob("*.*"))
        assert not (tmp_path / "tm" / ".spill" / events[0].get("run_id", "-")).exists()

    @pytest.mark.test_id("IT-081")
    def test_a_small_disk_budget_fails_the_run(self, tmp_path):
        # Proves the budgets reach the child: with 1 MB of disk the sort cannot spill what does not fit in 8 MB.
        settings = _settings(tmp_path, memory_budget_bytes=8 * MB, disk_budget_bytes=1 * MB)

        events = list(run_isolated(settings, _spec(tmp_path, 3_000_000)))

        assert events[-1]["event"] == "failed"
        assert "disk budget" in events[-1]["error"]
        assert not list((tmp_path / "tm" / ".spill").rglob("*.*"))
        assert not (tmp_path / "out.parquet").exists()


class TestLowMemoryDedup:
    @pytest.mark.test_id("IT-082")
    def test_dedup_over_the_memory_budget_spills_and_matches_the_plain_result(self, tmp_path):
        rows = 3_000_000
        source = tmp_path / "in.parquet"
        i = pl.int_range(0, rows, eager=True)
        frame = pl.DataFrame({"k": i.hash(1) % 1_000_000, "v": i})
        frame.write_parquet(source, row_group_size=100_000)
        spec = {
            "nodes": [
                {"id": "a", "type": "fetch_parquet", "params": {"path": str(source)}},
                {"id": "d", "type": "drop_duplicates", "params": {"subset": ["k"], "low_memory": True}},
                {
                    "id": "o",
                    "type": "push_parquet",
                    "params": {"path": str(tmp_path / "out.parquet"), "progress": "off"},
                },
            ],
            "connections": [{"from": "a", "to": "d"}, {"from": "d", "to": "o"}],
        }
        settings = _settings(tmp_path, memory_budget_bytes=32 * MB, disk_budget_bytes=2048 * MB)

        events = list(run_isolated(settings, spec))

        assert events[-1]["event"] == "completed", events[-1]
        assert pl.read_parquet(tmp_path / "out.parquet").equals(frame.unique(subset=["k"], maintain_order=True))
        assert not list((tmp_path / "tm" / ".spill").rglob("*.*"))
