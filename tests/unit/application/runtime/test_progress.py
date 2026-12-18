import polars as pl
import pytest

from tabular_manner.engine.application.runtime.progress import ProgressTracker


class TestProgressTracker:
    @pytest.mark.test_id("UT-264")
    def test_counts_rows_only_when_plan_runs(self):
        tracker = ProgressTracker()
        lf = tracker.tap(pl.DataFrame({"a": range(10)}).lazy(), "n1")

        assert tracker.snapshot() == {"n1": 0}

        lf.collect()

        assert tracker.snapshot() == {"n1": 10}

    @pytest.mark.test_id("UT-265")
    def test_each_node_counts_its_own_output(self):
        tracker = ProgressTracker()
        lf = tracker.tap(pl.DataFrame({"a": range(10)}).lazy(), "fetch")
        lf = tracker.tap(lf.filter(pl.col("a") >= 6), "filter")

        lf.collect()

        assert tracker.snapshot() == {"fetch": 10, "filter": 4}

    @pytest.mark.test_id("UT-266")
    def test_tap_keeps_schema_and_data(self):
        tracker = ProgressTracker()
        source = pl.DataFrame({"a": [1, 2], "b": ["x", "y"]})

        tapped = tracker.tap(source.lazy(), "n1")

        assert tapped.collect_schema() == source.schema
        assert tapped.collect().equals(source)

    @pytest.mark.test_id("UT-267")
    def test_snapshot_is_a_copy(self):
        tracker = ProgressTracker()
        tracker.tap(pl.LazyFrame({"a": [1]}), "n1")

        tracker.snapshot()["n1"] = 99

        assert tracker.snapshot() == {"n1": 0}


class TestProgressTrackerControl:
    @pytest.mark.test_id("UT-268")
    def test_paused_batches_are_not_counted(self):
        tracker = ProgressTracker()
        lf = tracker.tap(pl.LazyFrame({"a": range(5)}), "n1")

        with tracker.paused():
            lf.collect()
        assert tracker.snapshot() == {"n1": 0}

        lf.collect()
        assert tracker.snapshot() == {"n1": 5}

    @pytest.mark.test_id("UT-269")
    def test_reset_and_scoped_snapshot(self):
        tracker = ProgressTracker()
        tracker.tap(pl.LazyFrame({"a": range(3)}), "n1").collect()
        tracker.tap(pl.LazyFrame({"a": range(4)}), "n2").collect()

        assert tracker.snapshot(["n2", "ghost"]) == {"n2": 4}

        tracker.reset(["n1"])

        assert tracker.snapshot() == {"n1": 0, "n2": 4}


@pytest.mark.test_id("UT-270")
def test_alias_reports_target_rows_without_tapping():
    tracker = ProgressTracker()
    lf = tracker.tap(pl.LazyFrame({"a": [1, 2, 3]}), "filter")
    tracker.alias("select", "filter")
    tracker.alias("derive", "select")
    lf.collect()
    assert tracker.snapshot(["filter", "select", "derive"]) == {"filter": 3, "select": 3, "derive": 3}


@pytest.mark.test_id("UT-271")
def test_alias_follows_reset_of_target():
    tracker = ProgressTracker()
    pl.LazyFrame({"a": [1, 2]}).pipe(tracker.tap, "filter").collect()
    tracker.alias("select", "filter")
    tracker.reset(["filter", "select"])
    assert tracker.snapshot(["filter", "select"]) == {"filter": 0, "select": 0}


@pytest.mark.test_id("UT-272")
def test_row_preserving_nodes_add_no_tap_but_keep_counts():
    import polars as pl_

    from tabular_manner.engine.application.compiler.graph import _track
    from tabular_manner.engine.application.runtime.progress import LINEAGE_META_KEY, TRACKER_META_KEY
    from tabular_manner.engine.domain.models.plan import Plan

    tracker = ProgressTracker()
    base = Plan(handle=pl_.LazyFrame({"a": [1, 2, 3]}), history=(), meta={TRACKER_META_KEY: tracker})
    first = _track("src", [base], base.with_handle(base.handle.select("a")))
    second = _track("sel", [first], first.with_handle(first.handle.select("a")), preserves_rows=True)
    assert second.meta[LINEAGE_META_KEY] == ("src", "sel")
    assert "OPAQUE_PYTHON" in second.handle.explain()
    assert second.handle.explain().count("OPAQUE_PYTHON") == 1
    second.handle.collect()
    assert tracker.snapshot(["src", "sel"]) == {"src": 3, "sel": 3}
