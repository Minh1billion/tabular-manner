"""Chooses and builds the storage backend (local folder or S3)."""

from collections.abc import Callable

from ...infrastructure.tmp_journal import TmpJournal
from ..ports.node_library_repository import NodeLibraryRepository
from ..ports.resource_storage_repository import ResourceStorageRepository

BackendFactory = Callable[["ObjectStorage"], tuple[ResourceStorageRepository, NodeLibraryRepository]]


class ObjectStorage:
    """Holds the resource and node-library repositories of one backend."""

    RESOURCE_NAMESPACE = ".resource"
    NODE_LIB_NAMESPACE = ".node_lib"

    _backends: dict[str, BackendFactory] = {}

    def __init__(
        self,
        backend: str = "local",
        root: str = ".tm",
        s3_bucket_name: str | None = None,
        s3_root_prefix: str = "",
        s3_region: str = "us-east-1",
        s3_endpoint_url: str | None = None,
        s3_access_key_id: str | None = None,
        s3_secret_access_key: str | None = None,
        s3_allow_http: bool = False,
        s3_path_style: bool = True,
        journal: TmpJournal | None = None,
    ):
        """Build the repositories of the chosen backend.

        Args:
            backend (str): registered backend key, 'local' or 's3'
            root (str): folder for local storage
            s3_bucket_name (str | None): S3 bucket, required for 's3'
            s3_root_prefix (str): key prefix inside the bucket
            s3_region (str): S3 region
            s3_endpoint_url (str | None): custom S3 endpoint
            s3_access_key_id (str | None): S3 access key
            s3_secret_access_key (str | None): S3 secret key
            s3_allow_http (bool): allow plain-HTTP endpoints
            s3_path_style (bool): use path-style S3 URLs
            journal (TmpJournal | None): records temporary files so a crash can be cleaned up

        Returns:
            None: nothing; raises ValueError for an unknown backend.
        """
        if backend not in self._backends:
            raise ValueError(
                f"Unsupported object storage backend '{backend}'. Expected one of {sorted(self._backends)}."
            )

        self._backend = backend
        self.root = root
        self.s3_bucket_name = s3_bucket_name
        self.s3_root_prefix = s3_root_prefix
        self.s3_region = s3_region
        self.s3_endpoint_url = s3_endpoint_url
        self.s3_access_key_id = s3_access_key_id
        self.s3_secret_access_key = s3_secret_access_key
        self.s3_allow_http = s3_allow_http
        self.s3_path_style = s3_path_style
        self.journal = journal

        self._resource_repository, self._node_library_repository = self._backends[backend](self)

    @classmethod
    def register_backend(cls, key: str):
        """Class decorator that registers a backend factory.

        Args:
            key (str): backend name

        Returns:
            Callable[[BackendFactory], BackendFactory]: decorator that returns the factory unchanged; raises
                ValueError for a duplicate key.
        """

        def wrapper(factory: BackendFactory) -> BackendFactory:
            """Register the decorated factory.

            Args:
                factory (BackendFactory): function that builds the repositories

            Returns:
                BackendFactory: the same function.
            """
            if key in cls._backends:
                raise ValueError(f"Object storage backend '{key}' is already registered")
            # Backends register themselves at import time, so new storage types can be added without editing this
            # class.
            cls._backends[key] = factory
            return factory

        return wrapper

    @property
    def backend(self) -> str:
        """Name of the backend in use.

        Returns:
            str: backend key.
        """
        return self._backend

    @property
    def resource_repository(self) -> ResourceStorageRepository:
        """Repository for stored datasets.

        Returns:
            ResourceStorageRepository: backend-specific repository.
        """
        return self._resource_repository

    @property
    def node_library_repository(self) -> NodeLibraryRepository:
        """Repository for custom node definitions.

        Returns:
            NodeLibraryRepository: backend-specific repository.
        """
        return self._node_library_repository

    def close(self) -> None:
        """Close repositories that hold connections.

        Returns:
            None: nothing.
        """
        # Only some repositories (those holding an S3 client) have close().
        if hasattr(self._resource_repository, "close"):
            self._resource_repository.close()
        if hasattr(self._node_library_repository, "close"):
            self._node_library_repository.close()


@ObjectStorage.register_backend("local")
def _build_local_backend(storage: ObjectStorage) -> tuple[ResourceStorageRepository, NodeLibraryRepository]:
    """Create the repositories that store data in a local folder.

    Args:
        storage (ObjectStorage): provides root and namespaces

    Returns:
        tuple[ResourceStorageRepository, NodeLibraryRepository]: resource and node-library repositories.
    """
    # Imported inside the function so the application layer does not import infrastructure when the module loads.
    from ...infrastructure.node_library.local_node_library_repository import LocalNodeLibraryRepository
    from ...infrastructure.resource_storage.local_resource_storage_repository import LocalResourceStorageRepository

    resource_repository = LocalResourceStorageRepository(
        root=storage.root, namespace=storage.RESOURCE_NAMESPACE, journal=storage.journal
    )
    node_library_repository = LocalNodeLibraryRepository(root=storage.root, namespace=storage.NODE_LIB_NAMESPACE)
    return resource_repository, node_library_repository


@ObjectStorage.register_backend("s3")
def _build_s3_backend(storage: ObjectStorage) -> tuple[ResourceStorageRepository, NodeLibraryRepository]:
    """Create the repositories that store data in an S3 bucket.

    Args:
        storage (ObjectStorage): provides bucket, credentials and namespaces

    Returns:
        tuple[ResourceStorageRepository, NodeLibraryRepository]: resource and node-library repositories; raises
            ValueError without a bucket name.
    """
    if not storage.s3_bucket_name:
        raise ValueError("'s3_bucket_name' is required for the 's3' object storage backend")

    from ...infrastructure.node_library.s3_node_library_repository import S3NodeLibraryRepository
    from ...infrastructure.resource_storage.s3_resource_storage_repository import S3ResourceStorageRepository

    resource_repository = S3ResourceStorageRepository(
        bucket_name=storage.s3_bucket_name,
        root_prefix=storage.s3_root_prefix,
        namespace=storage.RESOURCE_NAMESPACE,
        region=storage.s3_region,
        endpoint_url=storage.s3_endpoint_url,
        access_key_id=storage.s3_access_key_id,
        secret_access_key=storage.s3_secret_access_key,
        allow_http=storage.s3_allow_http,
        path_style=storage.s3_path_style,
    )
    node_library_repository = S3NodeLibraryRepository(
        bucket_name=storage.s3_bucket_name,
        root_prefix=storage.s3_root_prefix,
        namespace=storage.NODE_LIB_NAMESPACE,
        region=storage.s3_region,
        endpoint_url=storage.s3_endpoint_url,
        access_key_id=storage.s3_access_key_id,
        secret_access_key=storage.s3_secret_access_key,
        path_style=storage.s3_path_style,
    )
    return resource_repository, node_library_repository
