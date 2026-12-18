import polars as pl
import pytest

from tabular_manner.engine.application.io.reader_factory import ReaderFactory
from tabular_manner.engine.application.io.writer_factory import WriterFactory
from tabular_manner.engine.bootstrap import build_engine


def _csv(path):
    pl.DataFrame({"a": [1, 2, 3]}).write_csv(path)


@pytest.mark.test_id("UT-067")
def test_default_factories_are_unrestricted(tmp_path):
    f = tmp_path / "x.csv"
    _csv(f)
    assert ReaderFactory().read("file", path=str(f), format="csv").collect().height == 3


@pytest.mark.test_id("UT-068")
def test_reader_blocks_outside_roots(tmp_path):
    inside, outside = tmp_path / "in", tmp_path / "out"
    inside.mkdir()
    outside.mkdir()
    _csv(inside / "a.csv")
    _csv(outside / "b.csv")
    factory = ReaderFactory(allowed_roots=[inside])
    assert factory.read("file", path=str(inside / "a.csv"), format="csv").collect().height == 3
    with pytest.raises(ValueError, match="outside the allowed roots"):
        factory.read("file", path=str(outside / "b.csv"), format="csv")
    with pytest.raises(ValueError, match="outside the allowed roots"):
        factory.read("file", path=str(inside / ".." / "out" / "b.csv"), format="csv")


@pytest.mark.test_id("UT-069")
def test_symlink_escape_is_blocked(tmp_path):
    inside, outside = tmp_path / "in", tmp_path / "out"
    inside.mkdir()
    outside.mkdir()
    _csv(outside / "b.csv")
    try:
        (inside / "link.csv").symlink_to(outside / "b.csv")
    except (OSError, NotImplementedError):
        pytest.skip("symlinks are not available in this environment (e.g. Windows without Developer Mode)")
    with pytest.raises(ValueError):
        ReaderFactory(allowed_roots=[inside]).read("file", path=str(inside / "link.csv"), format="csv")


@pytest.mark.test_id("UT-070")
def test_urls_rejected_when_roots_set(tmp_path):
    with pytest.raises(ValueError, match="not allowed"):
        ReaderFactory(allowed_roots=[tmp_path]).read("file", path="s3://bucket/x.csv", format="csv")


@pytest.mark.test_id("UT-071")
def test_writer_blocks_outside_roots(tmp_path):
    inside = tmp_path / "in"
    inside.mkdir()
    factory = WriterFactory(allowed_roots=[inside])
    lf = pl.LazyFrame({"a": [1]})
    factory.write("file", lf, path=str(inside / "ok.csv"), format="csv")
    assert (inside / "ok.csv").exists()
    with pytest.raises(ValueError, match="outside the allowed roots"):
        factory.write("file", lf, path=str(tmp_path / "evil.csv"), format="csv")
    assert not (tmp_path / "evil.csv").exists()


@pytest.mark.test_id("UT-072")
def test_engine_end_to_end_with_roots(tmp_path):
    inside, outside = tmp_path / "in", tmp_path / "out"
    inside.mkdir()
    outside.mkdir()
    _csv(inside / "a.csv")
    engine = build_engine(storage_root=str(tmp_path / ".tm"), allowed_roots=[inside])

    def spec(src, dst):
        return {
            "name": "p",
            "nodes": [
                {"id": "1", "type": "fetch_csv", "params": {"path": str(src)}},
                {"id": "2", "type": "push_csv", "params": {"path": str(dst)}},
            ],
            "connections": [{"from": "1", "to": "2"}],
        }

    ok = [e["event"] for e in engine.execution.execute(spec=spec(inside / "a.csv", inside / "o.csv"))]
    assert ok[-1] == "completed" and (inside / "o.csv").exists()

    bad = list(engine.execution.execute(spec=spec(inside / "a.csv", outside / "o.csv")))
    assert bad[-1]["event"] == "failed" and not (outside / "o.csv").exists()


@pytest.mark.test_id("UT-073")
def test_lifecycle_passes_allowed_roots(tmp_path):
    from tabular_manner.engine.lifecycle import EngineLifecycle, EngineSettings

    lifecycle = EngineLifecycle(
        EngineSettings(storage_root=str(tmp_path / ".tm"), allowed_roots=(str(tmp_path / "in"),))
    )
    engine = lifecycle.start()
    try:
        with pytest.raises(ValueError, match="outside the allowed roots"):
            engine.context_manager.get("reader_factory").read("file", path=str(tmp_path / "x.csv"), format="csv")
    finally:
        lifecycle.stop()
