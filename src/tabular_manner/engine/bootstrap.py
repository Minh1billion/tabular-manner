"""Wires every engine component together into one ready-to-use Engine."""

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from .api.data_resource import DataResource
from .api.execution import Execution
from .api.node_library import NodeLibrary
from .application.io.reader_factory import ReaderFactory
from .application.io.resource_storage import ResourceStorage
from .application.io.writer_factory import WriterFactory
from .application.nodes.custom_node_service import LibraryService
from .application.nodes.registry import NodeRegistryProvider
from .application.runtime.context_manager import ContextManager
from .application.runtime.sandbox import Sandbox
from .application.storage.object_storage import ObjectStorage


@dataclass(frozen=True)
class Engine:
    """Container for all components of a running engine.

    Attributes:
        data_resource (DataResource): API for stored data resources
        node_library (NodeLibrary): API for custom nodes
        execution (Execution): API to validate and run pipelines
        context_manager (ContextManager): shared resources injected into nodes
        object_storage (ObjectStorage): storage backend in use
        registry_provider (NodeRegistryProvider): node registries per bucket
        sandbox (Sandbox): checker for user expressions
    """

    data_resource: DataResource
    node_library: NodeLibrary
    execution: Execution
    context_manager: ContextManager
    object_storage: ObjectStorage
    registry_provider: NodeRegistryProvider
    sandbox: Sandbox


def build_engine(
    object_storage: ObjectStorage | None = None,
    reader_factory: ReaderFactory | None = None,
    writer_factory: WriterFactory | None = None,
    storage_root: str = ".tm",
    max_cached_graphs: int = 128,
    allowed_roots: Sequence[str | Path] | None = None,
) -> Engine:
    """Build an Engine, creating default storage, readers and writers when not given.

    Args:
        object_storage (ObjectStorage | None): storage backend, defaults to local storage under `storage_root`
        reader_factory (ReaderFactory | None): creates data readers
        writer_factory (WriterFactory | None): creates data writers
        storage_root (str): folder used by the default local storage
        max_cached_graphs (int): number of compiled pipelines kept for reuse
        allowed_roots (Sequence[str | Path] | None): folders that file readers/writers may touch, None means no limit

    Returns:
        Engine: engine with all components connected.
    """
    object_storage = object_storage or ObjectStorage(backend="local", root=storage_root)
    reader_factory = reader_factory or ReaderFactory(allowed_roots=allowed_roots)
    writer_factory = writer_factory or WriterFactory(allowed_roots=allowed_roots)

    resource_storage = ResourceStorage(repository=object_storage.resource_repository)

    registry_provider = NodeRegistryProvider()
    sandbox = Sandbox()
    node_library_service = LibraryService(
        repository=object_storage.node_library_repository,
        registry_provider=registry_provider,
        sandbox=sandbox,
    )
    # Re-registers custom nodes saved earlier so they work right after start-up.
    node_library_service.load_persisted()
    node_library = NodeLibrary(service=node_library_service)

    context_manager = ContextManager()
    # Names registered here match the `context` tuples that nodes declare; they are attached to each node before a run.
    context_manager.register("resource_storage", resource_storage)
    context_manager.register("reader_factory", reader_factory)
    context_manager.register("writer_factory", writer_factory)

    data_resource = DataResource(
        resource_storage=resource_storage, reader_factory=reader_factory, writer_factory=writer_factory
    )
    execution = Execution(
        context_manager=context_manager,
        registry_provider=registry_provider,
        sandbox=sandbox,
        library_service=node_library_service,
        max_cached_graphs=max_cached_graphs,
    )

    return Engine(
        data_resource=data_resource,
        node_library=node_library,
        execution=execution,
        context_manager=context_manager,
        object_storage=object_storage,
        registry_provider=registry_provider,
        sandbox=sandbox,
    )
