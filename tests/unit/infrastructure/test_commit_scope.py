import os

import pytest

from tabular_manner.engine.infrastructure.atomic import atomic_path
from tabular_manner.engine.infrastructure.commit_scope import CommitScope, activate, current_scope


class TestCommitScope:
    @pytest.mark.test_id("UT-391")
    def test_commit_runs_finalizers_in_order(self):
        scope = CommitScope()
        order = []
        scope.defer(lambda: order.append("a"), lambda: order.append("abort-a"))
        scope.defer(lambda: order.append("b"), lambda: order.append("abort-b"))

        scope.commit()

        assert order == ["a", "b"]

    @pytest.mark.test_id("UT-392")
    def test_abort_runs_aborters_in_reverse_and_skips_finalizers(self):
        scope = CommitScope()
        order = []
        scope.defer(lambda: order.append("a"), lambda: order.append("abort-a"))
        scope.defer(lambda: order.append("b"), lambda: order.append("abort-b"))

        scope.abort()

        assert order == ["abort-b", "abort-a"]

    @pytest.mark.test_id("UT-393")
    def test_failed_finalizer_aborts_itself_and_remaining(self):
        scope = CommitScope()
        order = []

        def boom():
            raise RuntimeError("boom")

        scope.defer(lambda: order.append("a"), lambda: order.append("abort-a"))
        scope.defer(boom, lambda: order.append("abort-boom"))
        scope.defer(lambda: order.append("c"), lambda: order.append("abort-c"))

        with pytest.raises(RuntimeError, match="boom"):
            scope.commit()

        assert order == ["a", "abort-c", "abort-boom"]

    @pytest.mark.test_id("UT-394")
    def test_abort_swallows_aborter_errors(self):
        scope = CommitScope()
        called = []

        def bad():
            raise RuntimeError("x")

        scope.defer(lambda: None, bad)
        scope.defer(lambda: None, lambda: called.append(True))

        scope.abort()

        assert called == [True]

    @pytest.mark.test_id("UT-395")
    def test_activate_sets_and_resets_current_scope(self):
        scope = CommitScope()
        assert current_scope() is None
        with activate(scope):
            assert current_scope() is scope
        assert current_scope() is None


class TestAtomicPathWithScope:
    @pytest.mark.test_id("UT-396")
    def test_write_is_invisible_until_commit(self, tmp_path):
        target = tmp_path / "out.txt"
        scope = CommitScope()

        with activate(scope):
            with atomic_path(str(target)) as tmp:
                with open(tmp, "w") as fh:
                    fh.write("x")

        assert not target.exists()
        scope.commit()
        assert target.read_text() == "x"

    @pytest.mark.test_id("UT-397")
    def test_abort_removes_staged_file(self, tmp_path):
        target = tmp_path / "out.txt"
        scope = CommitScope()

        with activate(scope):
            with atomic_path(str(target)) as tmp:
                with open(tmp, "w") as fh:
                    fh.write("x")

        scope.abort()

        assert not target.exists()
        assert os.listdir(tmp_path) == []

    @pytest.mark.test_id("UT-398")
    def test_error_inside_block_leaves_nothing_behind(self, tmp_path):
        target = tmp_path / "out.txt"
        scope = CommitScope()

        with activate(scope):
            with pytest.raises(RuntimeError):
                with atomic_path(str(target)) as tmp:
                    with open(tmp, "w") as fh:
                        fh.write("x")
                    raise RuntimeError("boom")

        scope.commit()
        assert os.listdir(tmp_path) == []

    @pytest.mark.test_id("UT-399")
    def test_without_scope_replaces_immediately(self, tmp_path):
        target = tmp_path / "out.txt"

        with atomic_path(str(target)) as tmp:
            with open(tmp, "w") as fh:
                fh.write("x")

        assert target.read_text() == "x"
