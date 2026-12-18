from pathlib import Path

import pytest

from tabular_manner.engine.infrastructure.resource_storage.local_resource_storage_repository import (
    LocalResourceStorageRepository,
)


@pytest.fixture
def repository(tmp_path):
    return LocalResourceStorageRepository(root=str(tmp_path / ".resource_storage"))


class TestResolveWritePath:
    @pytest.mark.test_id("UT-357")
    def test_resolve_write_path_creates_bucket_dir(self, repository, tmp_path):
        path = repository.resolve_write_path(key="raw.parquet")

        assert Path(path).parent.name == "default"
        assert Path(path).parent.exists()

    @pytest.mark.test_id("UT-358")
    def test_resolve_write_path_uses_given_bucket(self, repository):
        path = repository.resolve_write_path(key="raw.parquet", bucket="team_a")

        assert Path(path).parent.name == "team_a"


class TestGetObject:
    @pytest.mark.test_id("UT-359")
    def test_get_object_raises_when_missing(self, repository):
        with pytest.raises(KeyError, match="No resource found"):
            repository.get_object(key="ghost.parquet")

    @pytest.mark.test_id("UT-360")
    def test_get_object_returns_path_when_present(self, repository):
        path = Path(repository.resolve_write_path(key="raw.parquet"))
        path.write_bytes(b"data")

        result = repository.get_object(key="raw.parquet")

        assert result == str(path)


class TestList:
    @pytest.mark.test_id("UT-361")
    def test_list_empty_bucket_returns_empty(self, repository):
        assert repository.list() == []

    @pytest.mark.test_id("UT-362")
    def test_list_returns_files_in_bucket(self, repository):
        path = Path(repository.resolve_write_path(key="raw.parquet"))
        path.write_bytes(b"data")

        assert repository.list() == ["raw.parquet"]


class TestDelete:
    @pytest.mark.test_id("UT-363")
    def test_delete_removes_file(self, repository):
        path = Path(repository.resolve_write_path(key="raw.parquet"))
        path.write_bytes(b"data")

        repository.delete(key="raw.parquet")

        assert not path.exists()

    @pytest.mark.test_id("UT-364")
    def test_delete_missing_raises(self, repository):
        with pytest.raises(KeyError, match="No resource found"):
            repository.delete(key="ghost.parquet")


class TestPathTraversalGuard:
    @pytest.mark.test_id("UT-365")
    @pytest.mark.parametrize(
        "key",
        [
            "../../../etc/passwd",
            "../secret.txt",
            "/etc/passwd",
            "a/../../b",
        ],
    )
    def test_resolve_write_path_rejects_traversal_key(self, repository, key):
        with pytest.raises(ValueError, match="Invalid key"):
            repository.resolve_write_path(key=key)

    @pytest.mark.test_id("UT-366")
    @pytest.mark.parametrize(
        "key",
        [
            "../../../etc/passwd",
            "/etc/passwd",
        ],
    )
    def test_get_object_rejects_traversal_key(self, repository, key):
        with pytest.raises(ValueError, match="Invalid key"):
            repository.get_object(key=key)

    @pytest.mark.test_id("UT-367")
    @pytest.mark.parametrize(
        "key",
        [
            "../../../etc/passwd",
            "/etc/passwd",
        ],
    )
    def test_delete_rejects_traversal_key(self, repository, key):
        with pytest.raises(ValueError, match="Invalid key"):
            repository.delete(key=key)

    @pytest.mark.test_id("UT-368")
    @pytest.mark.parametrize(
        "bucket",
        [
            "../../../etc",
            "/etc",
            "a/../..",
        ],
    )
    def test_rejects_traversal_bucket(self, repository, bucket):
        with pytest.raises(ValueError, match="Invalid bucket name"):
            repository.resolve_write_path(key="raw.parquet", bucket=bucket)

    @pytest.mark.test_id("UT-369")
    def test_empty_key_rejected(self, repository):
        with pytest.raises(ValueError, match="'key' must not be empty"):
            repository.resolve_write_path(key="")
