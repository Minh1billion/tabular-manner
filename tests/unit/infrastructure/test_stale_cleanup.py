import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import polars as pl
import pytest

from tabular_manner.engine.infrastructure.atomic import atomic_path
from tabular_manner.engine.infrastructure.commit_scope import CommitScope, activate
from tabular_manner.engine.infrastructure.resource_storage.local_resource_storage_repository import (
    LocalResourceStorageRepository,
)
from tabular_manner.engine.infrastructure.resource_storage.s3_resource_storage_repository import (
    S3ResourceStorageRepository,
)
from tabular_manner.engine.infrastructure.tmp_journal import TmpJournal
from tabular_manner.engine.lifecycle import EngineLifecycle, EngineSettings
from tabular_manner.engine.maintenance import StaleCleaner

DAY = timedelta(hours=24)


def _file(path, age_hours=0):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x")
    stamp = time.time() - age_hours * 3600
    os.utime(path, (stamp, stamp))
    return path


def _tmp_name(name="out.parquet"):
    return f"{name}.tmp-{uuid.uuid4().hex}"


class TestLocalCleanup:
    @pytest.mark.test_id("UT-414")
    def test_removes_only_old_tmp_files(self, tmp_path):
        repository = LocalResourceStorageRepository(root=tmp_path)
        old = _file(tmp_path / "default" / _tmp_name(), age_hours=48)
        fresh = _file(tmp_path / "default" / _tmp_name(), age_hours=1)
        real = _file(tmp_path / "default" / "out.parquet", age_hours=48)

        assert repository.cleanup_stale(DAY) == 1
        assert not old.exists()
        assert fresh.exists() and real.exists()


class TestTmpJournal:
    @pytest.mark.test_id("UT-415")
    def test_sweeps_recorded_file_outside_storage_root(self, tmp_path):
        journal = TmpJournal(tmp_path / "root" / ".journal")
        old = _file(tmp_path / "user" / _tmp_name(), age_hours=48)
        fresh = _file(tmp_path / "user" / _tmp_name(), age_hours=1)
        journal.record(old)
        journal.record(fresh)

        assert journal.cleanup_stale(DAY) == 1
        assert not old.exists() and fresh.exists()
        assert len(list(journal.directory.iterdir())) == 1

    @pytest.mark.test_id("UT-416")
    def test_never_deletes_a_file_without_tmp_suffix(self, tmp_path):
        journal = TmpJournal(tmp_path / ".journal")
        victim = _file(tmp_path / "keep.parquet", age_hours=48)
        journal.directory.mkdir()
        _file(journal.directory / "bogus").write_text(str(victim))

        journal.cleanup_stale(timedelta(0))
        assert victim.exists()

    @pytest.mark.test_id("UT-417")
    @pytest.mark.parametrize("outcome", ["commit", "abort"])
    def test_entry_is_forgotten_after_scope_ends(self, tmp_path, outcome):
        journal = TmpJournal(tmp_path / ".journal")
        scope = CommitScope()
        with activate(scope):
            with atomic_path(str(tmp_path / "out.bin"), journal) as tmp:
                _file(tmp_path / os.path.basename(tmp))
        assert len(list(journal.directory.iterdir())) == 1

        getattr(scope, outcome)()
        assert list(journal.directory.iterdir()) == []


class _Paginator:
    def __init__(self, pages):
        self.pages = pages

    def paginate(self, **kwargs):
        return self.pages(**kwargs)


class _CleanupClient:
    def __init__(self, objects, uploads):
        self.objects, self.uploads = objects, uploads
        self.deleted, self.aborted = [], []

    def get_paginator(self, name):
        def pages(Bucket, Prefix):
            source = self.objects if name == "list_objects_v2" else self.uploads
            key = "Contents" if name == "list_objects_v2" else "Uploads"
            return [{key: [item for item in source if item["Key"].startswith(Prefix)]}]

        return _Paginator(pages)

    def delete_object(self, Bucket, Key):
        self.deleted.append(Key)

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        self.aborted.append(Key)


class TestS3Cleanup:
    @pytest.mark.test_id("UT-418")
    def test_removes_old_staging_objects_and_own_uploads_of_any_format(self):
        old = datetime.now(timezone.utc) - timedelta(hours=48)
        new = datetime.now(timezone.utc)
        client = _CleanupClient(
            objects=[{"Key": "data/.staging/a", "LastModified": old}, {"Key": "data/.staging/b", "LastModified": new}],
            uploads=[
                {"Key": "data/w/.resource/a.csv", "UploadId": "1", "Initiated": old},
                {"Key": "data/.resource/b.parquet", "UploadId": "2", "Initiated": old},
                {"Key": "data/.resource/new.parquet", "UploadId": "3", "Initiated": new},
                {"Key": "data/someone-else.parquet", "UploadId": "4", "Initiated": old},
                {"Key": "data-other/.resource/c.parquet", "UploadId": "5", "Initiated": old},
                {"Key": "data/.staging/c", "UploadId": "6", "Initiated": old},
            ],
        )
        repository = S3ResourceStorageRepository(bucket_name="b", root_prefix="data", namespace=".resource")
        repository._client = client

        assert repository.cleanup_stale(DAY) == 4
        assert client.deleted == ["data/.staging/a"]
        assert client.aborted == ["data/w/.resource/a.csv", "data/.resource/b.parquet", "data/.staging/c"]


class TestStaleCleaner:
    @pytest.mark.test_id("UT-419")
    def test_sweeps_on_start_and_stops(self):
        calls = []

        class Target:
            def cleanup_stale(self, older_than):
                calls.append(older_than)
                return 0

        cleaner = StaleCleaner(Target(), interval=timedelta(hours=1), min_age=DAY)
        cleaner.start()
        deadline = time.monotonic() + 2
        while not calls and time.monotonic() < deadline:
            time.sleep(0.01)
        cleaner.stop()
        assert calls == [DAY]

    @pytest.mark.test_id("UT-420")
    def test_failure_is_swallowed(self):
        class Target:
            def cleanup_stale(self, older_than):
                raise OSError("boom")

        assert StaleCleaner(Target(), interval=DAY, min_age=DAY).run_once() == 0

    @pytest.mark.test_id("UT-421")
    def test_lifecycle_cleans_storage_root_and_journaled_paths(self, tmp_path):
        root = tmp_path / "root"
        inside = _file(root / "default" / _tmp_name(), age_hours=48)
        outside = _file(tmp_path / "user" / _tmp_name(), age_hours=48)
        TmpJournal(root / ".journal").record(outside)

        lifecycle = EngineLifecycle(EngineSettings(storage_root=str(root)))
        lifecycle.start()
        deadline = time.monotonic() + 2
        while (inside.exists() or outside.exists()) and time.monotonic() < deadline:
            time.sleep(0.01)
        lifecycle.stop()
        assert not inside.exists() and not outside.exists()

    @pytest.mark.test_id("UT-422")
    def test_file_sink_records_its_tmp_file(self, tmp_path, monkeypatch):
        recorded = []
        monkeypatch.setattr(TmpJournal, "record", lambda self, path: recorded.append(str(path)))
        lifecycle = EngineLifecycle(EngineSettings(storage_root=str(tmp_path), cleanup_interval=None))
        engine = lifecycle.start()
        engine.context_manager.get("writer_factory").write(
            "file", pl.LazyFrame({"a": [1]}), path=str(tmp_path / "o.csv"), format="csv"
        )
        lifecycle.stop()
        assert len(recorded) == 1 and recorded[0].startswith(str(tmp_path / "o.csv.tmp-"))
