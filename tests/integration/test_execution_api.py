import polars as pl
import pytest

from tabular_manner.engine import build_engine
from tabular_manner.engine.application.io.resource_storage import ResourceStorage
from tabular_manner.engine.infrastructure.resource_storage.local_resource_storage_repository import (
    LocalResourceStorageRepository,
)


@pytest.fixture
def engine(tmp_path):
    storage_root = tmp_path / ".resource_storage"
    repository = LocalResourceStorageRepository(root=str(storage_root), namespace=".resource")
    resource_storage = ResourceStorage(repository=repository)
    resource_storage.save("raw", pl.DataFrame({"customer": ["a", "b"], "amount": [10.0, 20.0]}).lazy())
    return build_engine(storage_root=str(storage_root))


def _simple_spec() -> dict:
    return {
        "nodes": [
            {"id": "1", "type": "fetch_internal", "name": "Fetch", "params": {"key": "raw"}},
            {"id": "2", "type": "select", "name": "Select", "params": {"columns": ["customer"]}},
        ],
        "connections": [{"from": "1", "to": "2"}],
    }


def _events_by_name(events):
    return {e["event"] for e in events}


class TestValidate:
    @pytest.mark.test_id("IT-028")
    def test_valid_spec_yields_valid_event(self, engine):
        events = list(engine.execution.validate(_simple_spec()))

        assert _events_by_name(events) == {"validating", "valid"}

    @pytest.mark.test_id("IT-029")
    def test_invalid_spec_yields_failed_event(self, engine):
        events = list(engine.execution.validate({"nodes": [], "connections": []}))

        assert "failed" in _events_by_name(events)

    @pytest.mark.test_id("IT-030")
    def test_does_not_populate_graphs_cache(self, engine):
        list(engine.execution.validate(_simple_spec()))

        assert engine.execution._graphs == {}

    @pytest.mark.test_id("IT-031")
    def test_schema_error_reports_failing_node_id_and_type(self, engine):
        spec = {
            "nodes": [
                {"id": "1", "type": "fetch_internal", "name": "Fetch", "params": {"key": "raw"}},
                {"id": "2", "type": "select", "name": "Select", "params": {"columns": ["ghost"]}},
            ],
            "connections": [{"from": "1", "to": "2"}],
        }

        events = list(engine.execution.validate(spec))
        failed = next(e for e in events if e["event"] == "failed")

        assert failed["node_id"] == "2"
        assert failed["node_type"] == "select"

    @pytest.mark.test_id("IT-032")
    def test_missing_resource_reports_failing_node_id_and_type(self, engine):
        spec = {
            "nodes": [{"id": "1", "type": "fetch_internal", "name": "Fetch", "params": {"key": "missing_key"}}],
            "connections": [],
        }

        events = list(engine.execution.validate(spec))
        failed = next(e for e in events if e["event"] == "failed")

        assert failed["node_id"] == "1"
        assert failed["node_type"] == "fetch_internal"


class TestCompile:
    @pytest.mark.test_id("IT-033")
    def test_compile_yields_compiled_event(self, engine):
        events = list(engine.execution._compile(_simple_spec()))

        assert "compiled" in _events_by_name(events)
        compiled = next(e for e in events if e["event"] == "compiled")
        assert compiled["data"]["entries"] == ["1"]
        assert compiled["data"]["node_count"] == 2

    @pytest.mark.test_id("IT-034")
    def test_compile_invalid_spec_yields_failed_event(self, engine):
        events = list(engine.execution._compile({"nodes": [], "connections": []}))

        assert "failed" in _events_by_name(events)


class TestExecuteWithSpec:
    @pytest.mark.test_id("IT-035")
    def test_execute_with_spec_compiles_and_runs(self, engine):
        events = list(engine.execution.execute(spec=_simple_spec()))

        completed = next(e for e in events if e["event"] == "completed")
        assert len(completed["data"]["leaves"]) == 1


class TestExecuteWithExecutionId:
    @pytest.mark.test_id("IT-036")
    def test_reuses_compiled_graph(self, engine):
        first_run = list(engine.execution.execute(spec=_simple_spec()))
        execution_id = next(e for e in first_run if e["event"] == "compiled")["data"]["execution_id"]

        events = list(engine.execution.execute(execution_id=execution_id))
        completed = next(e for e in events if e["event"] == "completed")

        assert completed["data"]["execution_id"] == execution_id

    @pytest.mark.test_id("IT-037")
    def test_unknown_execution_id_raises_failed_event(self, engine):
        events = list(engine.execution.execute(execution_id="does-not-exist"))

        error = next(e for e in events if e["event"] == "failed")
        assert "Unknown execution_id" in error["error"]

    @pytest.mark.test_id("IT-038")
    def test_neither_execution_id_nor_spec_raises_failed_event(self, engine):
        events = list(engine.execution.execute())

        error = next(e for e in events if e["event"] == "failed")
        assert "Either" in error["error"]


class TestExecuteCancel:
    @pytest.mark.test_id("IT-039")
    def test_cancel_before_start_yields_cancelled_event(self, engine):
        events = list(engine.execution.execute(spec=_simple_spec(), cancel_check=lambda: True))

        assert _events_by_name(events) >= {"compiled", "cancelled"}
        assert "completed" not in _events_by_name(events)

    @pytest.mark.test_id("IT-040")
    def test_cancel_discards_cached_graph(self, engine):
        events = list(engine.execution.execute(spec=_simple_spec(), cancel_check=lambda: True))
        execution_id = next(e for e in events if e["event"] == "cancelled")["data"]["execution_id"]

        assert execution_id not in engine.execution._graphs

    @pytest.mark.test_id("IT-041")
    def test_cancel_mid_traversal_stops_before_completed(self, engine):
        calls = {"n": 0}

        def cancel_after_first_node():
            calls["n"] += 1
            return calls["n"] > 1

        events = list(engine.execution.execute(spec=_simple_spec(), cancel_check=cancel_after_first_node))

        assert "cancelled" in _events_by_name(events)
        assert "completed" not in _events_by_name(events)

    @pytest.mark.test_id("IT-042")
    def test_no_cancel_check_runs_to_completion(self, engine):
        events = list(engine.execution.execute(spec=_simple_spec(), cancel_check=lambda: False))

        assert "completed" in _events_by_name(events)


class TestOutputCommit:
    @staticmethod
    def _spec(tmp_path, sinks=2):
        nodes = [{"id": "1", "type": "fetch_internal", "name": "Fetch", "params": {"key": "raw"}}]
        connections = []
        for i in range(sinks):
            node_id = str(i + 2)
            nodes.append(
                {
                    "id": node_id,
                    "type": "push_parquet",
                    "name": f"Push {node_id}",
                    "params": {"path": str(tmp_path / f"out{i}.parquet")},
                }
            )
            connections.append({"from": "1", "to": node_id})
        return {"nodes": nodes, "connections": connections}

    @pytest.mark.test_id("IT-043")
    def test_outputs_appear_only_when_execution_completes(self, engine, tmp_path):
        spec = self._spec(tmp_path)
        visible_before_completed = []

        for event in engine.execution.execute(spec=spec):
            if event["event"] == "leaf_reached":
                visible_before_completed.append(
                    [(tmp_path / f"out{i}.parquet").exists() for i in range(2)]
                )
            if event["event"] == "completed":
                assert all((tmp_path / f"out{i}.parquet").exists() for i in range(2))

        assert visible_before_completed
        assert not any(any(flags) for flags in visible_before_completed)
        assert not [p for p in tmp_path.iterdir() if ".tmp-" in p.name]

    @pytest.mark.test_id("IT-044")
    def test_cancel_after_first_sink_leaves_no_outputs(self, engine, tmp_path):
        spec = self._spec(tmp_path)
        seen = {"leaves": 0}

        def cancel_after_first_leaf():
            return seen["leaves"] >= 1

        events = []
        for event in engine.execution.execute(spec=spec, cancel_check=cancel_after_first_leaf):
            events.append(event)
            if event["event"] == "leaf_reached":
                seen["leaves"] += 1

        assert "cancelled" in _events_by_name(events)
        assert not list(tmp_path.glob("out*.parquet"))
        assert not [p for p in tmp_path.iterdir() if ".tmp-" in p.name]

    @pytest.mark.test_id("IT-045")
    def test_failure_after_first_sink_leaves_no_outputs(self, engine, tmp_path):
        spec = self._spec(tmp_path)
        spec["nodes"].append(
            {"id": "9", "type": "filter", "name": "Bad", "params": {"expression": "pl.col('missing') > 0"}}
        )
        spec["connections"].append({"from": "1", "to": "9"})

        events = list(engine.execution.execute(spec=spec))

        assert "failed" in _events_by_name(events)
        assert not list(tmp_path.glob("out*.parquet"))
        assert not [p for p in tmp_path.iterdir() if ".tmp-" in p.name]

    @pytest.mark.test_id("IT-046")
    def test_second_execution_keeps_previous_output_until_it_completes(self, engine, tmp_path):
        spec = self._spec(tmp_path, sinks=1)
        list(engine.execution.execute(spec=spec))
        before = pl.read_parquet(tmp_path / "out0.parquet")

        failing = self._spec(tmp_path, sinks=1)
        failing["nodes"].append(
            {"id": "9", "type": "filter", "name": "Bad", "params": {"expression": "pl.col('missing') > 0"}}
        )
        failing["connections"].append({"from": "1", "to": "9"})
        events = list(engine.execution.execute(spec=failing))

        assert "failed" in _events_by_name(events)
        assert pl.read_parquet(tmp_path / "out0.parquet").equals(before)


class TestExecuteFailure:
    @pytest.mark.test_id("IT-047")
    def test_node_failure_reports_node_id_and_type(self, engine):
        spec = {
            "nodes": [{"id": "1", "type": "fetch_internal", "name": "Fetch", "params": {"key": "missing_key"}}],
            "connections": [],
        }

        events = list(engine.execution.execute(spec=spec))
        error = next(e for e in events if e["event"] == "failed")

        assert error["node_id"] == "1"
        assert error["node_type"] == "fetch_internal"


def _index(events, name, node_id=None):
    return next(
        i for i, e in enumerate(events) if e["event"] == name and (node_id is None or e.get("node_id") == node_id)
    )


class TestRunProgress:
    @pytest.fixture
    def big_engine(self, tmp_path):
        root = tmp_path / ".resource_storage"
        storage = ResourceStorage(LocalResourceStorageRepository(root=str(root), namespace=".resource"))
        storage.save("big", pl.DataFrame({"n": list(range(2_000_000))}).lazy())
        return build_engine(storage_root=str(root))

    @staticmethod
    def _push(node_id, path, threshold=0, progress="exact"):
        return {
            "id": node_id,
            "type": "push_parquet",
            "name": f"Push {node_id}",
            "params": {
                "path": str(path),
                "chunk_rows": 100_000,
                "progress_threshold_rows": threshold,
                "progress": progress,
            },
        }

    def _spec(self, tmp_path, threshold=0):
        return {
            "nodes": [
                {"id": "1", "type": "fetch_internal", "name": "Fetch", "params": {"key": "big"}},
                {"id": "2", "type": "filter", "name": "Filter", "params": {"expression": "pl.col('n') % 2 == 0"}},
                self._push("3", tmp_path / "out.parquet", threshold),
            ],
            "connections": [{"from": "1", "to": "2"}, {"from": "2", "to": "3"}],
        }

    @pytest.mark.test_id("IT-048")
    def test_nothing_completes_before_data_flows(self, big_engine, tmp_path):
        events = list(big_engine.execution.execute(spec=self._spec(tmp_path)))

        first_progress = _index(events, "node_progress")
        completed = [i for i, e in enumerate(events) if e["event"] == "node_completed"]

        assert completed and min(completed) > first_progress
        assert _index(events, "node_started", "1") > _index(events, "running")

    @pytest.mark.test_id("IT-049")
    def test_every_node_reports_rows_and_sink_reports_total(self, big_engine, tmp_path):
        events = list(big_engine.execution.execute(spec=self._spec(tmp_path)))

        last = {}
        for e in events:
            if e["event"] == "node_progress":
                assert e["rows_processed"] >= last.get(e["node_id"], 0)
                last[e["node_id"]] = e["rows_processed"]

        assert last == {"1": 2_000_000, "2": 1_000_000, "3": 1_000_000}
        sink_totals = {e["rows_total"] for e in events if e["event"] == "node_progress" and e["node_id"] == "3"}
        assert sink_totals == {1_000_000}
        assert pl.read_parquet(tmp_path / "out.parquet").height == 1_000_000

    @pytest.mark.test_id("IT-050")
    def test_sink_reports_partial_progress_in_chunks(self, big_engine, tmp_path):
        events = list(big_engine.execution.execute(spec=self._spec(tmp_path)))

        sink = [e for e in events if e["event"] == "node_progress" and e["node_id"] == "3"]

        assert len(sink) > 1
        assert 0 < sink[0]["rows_processed"] < sink[0]["rows_total"]
        assert sink[-1]["rows_processed"] == sink[-1]["rows_total"]

    @pytest.mark.test_id("IT-051")
    def test_completion_order_and_counters(self, big_engine, tmp_path):
        events = list(big_engine.execution.execute(spec=self._spec(tmp_path)))

        done = [e for e in events if e["event"] == "node_completed"]

        assert [e["node_id"] for e in done] == ["1", "2", "3"]
        assert [e["processed"] for e in done] == [1, 2, 3]
        assert all(e["total"] == 3 for e in done)
        assert [e["rows_processed"] for e in done] == [2_000_000, 1_000_000, 1_000_000]
        assert events[-1]["event"] == "completed"

    @pytest.mark.test_id("IT-052")
    def test_fast_path_still_reports_final_rows(self, big_engine, tmp_path):
        spec = self._spec(tmp_path, threshold=10_000_000)

        events = list(big_engine.execution.execute(spec=spec))

        assert not [
            e
            for e in events
            if e["event"] == "node_progress" and e["node_id"] == "1" and e["rows_processed"] < 2_000_000
        ]
        done = {e["node_id"]: e["rows_processed"] for e in events if e["event"] == "node_completed"}
        assert done == {"1": 2_000_000, "2": 1_000_000, "3": 1_000_000}

    def _plain_spec(self, tmp_path, progress, with_filter):
        nodes = [{"id": "1", "type": "fetch_internal", "name": "Fetch", "params": {"key": "big"}}]
        connections = []
        previous = "1"
        if with_filter:
            nodes.append(
                {"id": "2", "type": "filter", "name": "Filter", "params": {"expression": "pl.col('n') % 2 == 0"}}
            )
            connections.append({"from": "1", "to": "2"})
            previous = "2"
        nodes.append(self._push("3", tmp_path / "out.parquet", progress=progress))
        connections.append({"from": previous, "to": "3"})
        return {"nodes": nodes, "connections": connections}

    @pytest.mark.test_id("IT-053")
    def test_auto_reports_total_from_source_when_rows_are_preserved(self, big_engine, tmp_path):
        events = list(big_engine.execution.execute(spec=self._plain_spec(tmp_path, "auto", with_filter=False)))

        totals = {e["rows_total"] for e in events if e["event"] == "node_progress" and e["node_id"] == "3"}
        assert totals == {2_000_000}
        assert pl.read_parquet(tmp_path / "out.parquet").height == 2_000_000

    @pytest.mark.test_id("IT-054")
    def test_auto_reports_unknown_total_after_row_changing_node(self, big_engine, tmp_path):
        events = list(big_engine.execution.execute(spec=self._plain_spec(tmp_path, "auto", with_filter=True)))

        totals = {e["rows_total"] for e in events if e["event"] == "node_progress" and e["node_id"] == "3"}
        assert totals == {None}
        assert pl.read_parquet(tmp_path / "out.parquet").height == 1_000_000

    @pytest.mark.test_id("IT-055")
    def test_off_writes_without_chunked_progress(self, big_engine, tmp_path):
        events = list(big_engine.execution.execute(spec=self._plain_spec(tmp_path, "off", with_filter=True)))

        sink = [e for e in events if e["event"] == "node_progress" and e["node_id"] == "3"]
        assert len(sink) == 1
        assert sink[0]["rows_processed"] == sink[0]["rows_total"] == 1_000_000
        done = {e["node_id"]: e["rows_processed"] for e in events if e["event"] == "node_completed"}
        assert done == {"1": 2_000_000, "2": 1_000_000, "3": 1_000_000}
        assert pl.read_parquet(tmp_path / "out.parquet").height == 1_000_000

    @pytest.mark.test_id("IT-056")
    def test_branches_do_not_double_count_shared_upstream(self, big_engine, tmp_path):
        spec = {
            "nodes": [
                {"id": "1", "type": "fetch_internal", "name": "Fetch", "params": {"key": "big"}},
                self._push("2", tmp_path / "a.parquet"),
                self._push("3", tmp_path / "b.parquet"),
            ],
            "connections": [{"from": "1", "to": "2"}, {"from": "1", "to": "3"}],
        }

        events = list(big_engine.execution.execute(spec=spec))

        done = [e for e in events if e["event"] == "node_completed"]
        assert sorted(e["node_id"] for e in done) == ["1", "2", "3"]
        assert {e["node_id"]: e["rows_processed"] for e in done} == {"1": 2_000_000, "2": 2_000_000, "3": 2_000_000}
        assert events[-1]["event"] == "completed"

    @pytest.mark.test_id("IT-057")
    def test_leaf_without_sink_completes_without_rows(self, engine):
        events = list(engine.execution.execute(spec=_simple_spec()))

        done = {e["node_id"]: e["rows_processed"] for e in events if e["event"] == "node_completed"}

        assert done == {"1": None, "2": None}
        assert _index(events, "leaf_reached") < _index(events, "node_completed")

    @pytest.mark.test_id("IT-058")
    def test_tracking_can_be_disabled(self, big_engine, tmp_path):
        events = list(big_engine.execution.execute(spec=self._spec(tmp_path), track_progress=False))

        assert [e["node_id"] for e in events if e["event"] == "node_completed"] == ["1", "2", "3"]
        upstream = [e for e in events if e["event"] == "node_progress" and e["node_id"] in ("1", "2")]
        assert upstream == []
        assert events[-1]["event"] == "completed"
