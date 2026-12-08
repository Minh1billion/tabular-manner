import polars as pl

from tabular_manner.engine.application.runtime.progress import ProgressTracker


class TestProgressTracker:
    def test_counts_rows_only_when_plan_runs(self):
        tracker = ProgressTracker()
        lf = tracker.tap(pl.DataFrame({"a": range(10)}).lazy(), "n1")

        assert tracker.snapshot() == {"n1": 0}

        lf.collect()

        assert tracker.snapshot() == {"n1": 10}

    def test_each_node_counts_its_own_output(self):
        tracker = ProgressTracker()
        lf = tracker.tap(pl.DataFrame({"a": range(10)}).lazy(), "fetch")
        lf = tracker.tap(lf.filter(pl.col("a") >= 6), "filter")

        lf.collect()

        assert tracker.snapshot() == {"fetch": 10, "filter": 4}

    def test_tap_keeps_schema_and_data(self):
        tracker = ProgressTracker()
        source = pl.DataFrame({"a": [1, 2], "b": ["x", "y"]})

        tapped = tracker.tap(source.lazy(), "n1")

        assert tapped.collect_schema() == source.schema
        assert tapped.collect().equals(source)

    def test_snapshot_is_a_copy(self):
        tracker = ProgressTracker()
        tracker.tap(pl.LazyFrame({"a": [1]}), "n1")

        tracker.snapshot()["n1"] = 99

        assert tracker.snapshot() == {"n1": 0}


class TestProgressTrackerControl:
    def test_paused_batches_are_not_counted(self):
        tracker = ProgressTracker()
        lf = tracker.tap(pl.LazyFrame({"a": range(5)}), "n1")

        with tracker.paused():
            lf.collect()
        assert tracker.snapshot() == {"n1": 0}

        lf.collect()
        assert tracker.snapshot() == {"n1": 5}

    def test_reset_and_scoped_snapshot(self):
        tracker = ProgressTracker()
        tracker.tap(pl.LazyFrame({"a": range(3)}), "n1").collect()
        tracker.tap(pl.LazyFrame({"a": range(4)}), "n2").collect()

        assert tracker.snapshot(["n2", "ghost"]) == {"n2": 4}

        tracker.reset(["n1"])

        assert tracker.snapshot() == {"n1": 0, "n2": 4}
