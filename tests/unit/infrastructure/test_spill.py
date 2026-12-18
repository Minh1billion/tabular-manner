import os
import time
from datetime import timedelta

import pytest

from tabular_manner.engine.infrastructure.spill import SpillArea, SpillConfig
from tabular_manner.engine.lifecycle import EngineLifecycle, EngineSettings

DAY = timedelta(hours=24)
MB = 1024 * 1024


def _file(path, size=1, age_hours=0):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)
    stamp = time.time() - age_hours * 3600
    os.utime(path, (stamp, stamp))
    os.utime(path.parent, (stamp, stamp))
    return path


class TestSpillConfig:
    @pytest.mark.test_id("UT-400")
    def test_environ_has_directory_and_budgets_in_whole_megabytes(self, tmp_path):
        config = SpillConfig(tmp_path / "r", memory_budget_bytes=int(1.5 * MB), disk_budget_bytes=3 * MB)

        assert config.environ() == {
            "POLARS_OOC_SPILL_DIR": str(tmp_path / "r"),
            "POLARS_OOC_MEMORY_BUDGET_MB": "2",
            "POLARS_OOC_DISK_BUDGET_MB": "3",
        }

    @pytest.mark.test_id("UT-401")
    def test_environ_leaves_unset_budgets_out(self, tmp_path):
        assert list(SpillConfig(tmp_path).environ()) == ["POLARS_OOC_SPILL_DIR"]

    @pytest.mark.test_id("UT-402")
    def test_tiny_budget_is_at_least_one_megabyte(self, tmp_path):
        assert SpillConfig(tmp_path, memory_budget_bytes=1).environ()["POLARS_OOC_MEMORY_BUDGET_MB"] == "1"

    @pytest.mark.test_id("UT-403")
    def test_applied_sets_then_restores_the_environment(self, tmp_path, monkeypatch):
        monkeypatch.setenv("POLARS_OOC_MEMORY_BUDGET_MB", "7")
        monkeypatch.delenv("POLARS_OOC_SPILL_DIR", raising=False)
        monkeypatch.delenv("POLARS_OOC_DISK_BUDGET_MB", raising=False)
        config = SpillConfig(tmp_path / "r", memory_budget_bytes=5 * MB, disk_budget_bytes=9 * MB)

        with config.applied():
            assert os.environ["POLARS_OOC_MEMORY_BUDGET_MB"] == "5"
            assert os.environ["POLARS_OOC_DISK_BUDGET_MB"] == "9"
            assert os.environ["POLARS_OOC_SPILL_DIR"] == str(tmp_path / "r")
            assert (tmp_path / "r").is_dir()

        assert os.environ["POLARS_OOC_MEMORY_BUDGET_MB"] == "7"
        assert "POLARS_OOC_DISK_BUDGET_MB" not in os.environ
        assert "POLARS_OOC_SPILL_DIR" not in os.environ

    @pytest.mark.test_id("UT-404")
    def test_applied_restores_the_environment_after_an_error(self, tmp_path, monkeypatch):
        monkeypatch.delenv("POLARS_OOC_SPILL_DIR", raising=False)

        with pytest.raises(RuntimeError):
            with SpillConfig(tmp_path).applied():
                raise RuntimeError("boom")

        assert "POLARS_OOC_SPILL_DIR" not in os.environ


class TestSpillArea:
    @pytest.mark.test_id("UT-405")
    @pytest.mark.parametrize("scope", ["", ".", "..", "a/b", "../x"])
    def test_scope_must_be_a_plain_folder_name(self, tmp_path, scope):
        with pytest.raises(ValueError):
            SpillArea(tmp_path).run_directory(scope)

    @pytest.mark.test_id("UT-406")
    def test_purge_removes_only_that_run(self, tmp_path):
        mine = _file(tmp_path / "run1" / "a" / "x.spill")
        other = _file(tmp_path / "run2" / "y.spill")

        assert SpillArea(tmp_path).purge("run1") == 1
        assert not mine.parent.parent.exists() and other.exists()

    @pytest.mark.test_id("UT-407")
    def test_purge_of_a_missing_run_is_not_an_error(self, tmp_path):
        assert SpillArea(tmp_path / "nowhere").purge("run1") == 0

    @pytest.mark.test_id("UT-408")
    def test_size_counts_the_bytes_of_one_run(self, tmp_path):
        _file(tmp_path / "run1" / "a.spill", size=100)
        _file(tmp_path / "run1" / "d" / "b.spill", size=50)
        _file(tmp_path / "run2" / "c.spill", size=999)

        assert SpillArea(tmp_path).size("run1") == 150
        assert SpillArea(tmp_path).size("none") == 0

    @pytest.mark.test_id("UT-409")
    def test_cleanup_removes_only_runs_without_recent_changes(self, tmp_path):
        old = _file(tmp_path / "old" / "a.spill", age_hours=48)
        _file(tmp_path / "live" / "old.spill", age_hours=48)
        live_new = _file(tmp_path / "live" / "new.spill")

        removed = SpillArea(tmp_path).cleanup_stale(DAY)

        assert removed == 1
        assert not old.parent.exists() and live_new.exists()

    @pytest.mark.test_id("UT-410")
    def test_cleanup_without_a_root_removes_nothing(self, tmp_path):
        assert SpillArea(tmp_path / "nowhere").cleanup_stale(DAY) == 0


class TestEngineSettings:
    @pytest.mark.test_id("UT-411")
    @pytest.mark.parametrize("field", ["memory_budget_bytes", "disk_budget_bytes"])
    def test_budget_must_be_positive(self, field):
        with pytest.raises(ValueError):
            EngineSettings(**{field: 0})

    @pytest.mark.test_id("UT-412")
    def test_spill_config_uses_the_run_folder_and_the_budgets(self, tmp_path):
        settings = EngineSettings(storage_root=str(tmp_path), memory_budget_bytes=MB, disk_budget_bytes=2 * MB)

        config = settings.spill_config("run1")

        assert config.directory == (tmp_path / ".spill").resolve() / "run1"
        assert (config.memory_budget_bytes, config.disk_budget_bytes) == (MB, 2 * MB)

    @pytest.mark.test_id("UT-413")
    def test_lifecycle_sweeps_stale_spill_folders(self, tmp_path):
        stale = _file(tmp_path / ".spill" / "dead-run" / "a.spill", age_hours=48)

        lifecycle = EngineLifecycle(EngineSettings(storage_root=str(tmp_path)))
        lifecycle.start()
        deadline = time.monotonic() + 2
        while stale.parent.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        lifecycle.stop()

        assert not stale.parent.exists()
