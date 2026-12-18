import pytest

from tabular_manner.engine.application.nodes.registry import NodeRegistryProvider
from tabular_manner.engine.domain.bucket import check_bucket_name
from tabular_manner.engine.infrastructure.node_library.local_node_library_repository import (
    LocalNodeLibraryRepository,
)
from tabular_manner.engine.infrastructure.resource_storage.local_resource_storage_repository import (
    LocalResourceStorageRepository,
)

VALID = ["acme", "tenant_1", "a-b", "3f2b8c1e-0d4a-4b7e-9c11-aa22bb33cc44", None, ""]
INVALID = ["acme/../globex", ".", "..", "a/b", "a\\b", "../x", " acme", "acme ", "a.b", "-x", "a" * 129]


@pytest.mark.test_id("UT-329")
@pytest.mark.parametrize("name", VALID)
def test_valid_names_pass(name):
    assert check_bucket_name(name) == name


@pytest.mark.test_id("UT-330")
@pytest.mark.parametrize("name", INVALID)
def test_invalid_names_rejected(name):
    with pytest.raises(ValueError, match="Invalid bucket name"):
        check_bucket_name(name)


@pytest.mark.test_id("UT-331")
@pytest.mark.parametrize("name", INVALID)
def test_registry_provider_rejects_invalid(name):
    with pytest.raises(ValueError):
        NodeRegistryProvider().get(name)


@pytest.mark.test_id("UT-332")
@pytest.mark.parametrize("name", INVALID)
def test_local_resource_repo_rejects_invalid(tmp_path, name):
    repo = LocalResourceStorageRepository(root=str(tmp_path))
    with pytest.raises(ValueError):
        repo.resolve_write_path("k.parquet", name)
    assert not any(tmp_path.rglob("k.parquet"))


@pytest.mark.test_id("UT-333")
@pytest.mark.parametrize("name", INVALID)
def test_local_node_library_rejects_invalid(tmp_path, name):
    repo = LocalNodeLibraryRepository(root=str(tmp_path))
    with pytest.raises(ValueError):
        repo.list(name)
