"""Registries that map node type keys to node classes."""

import threading

from ...domain.bucket import check_bucket_name
from ...domain.models.operator import Operator


class NodeRegistry:
    """Node classes by key: built-ins are shared by every bucket, custom (dynamic) nodes belong to one registry."""

    # Class-level on purpose: shared by all registries and filled at import time by @NodeRegistry.register.
    _builtin_registry: dict[str, type[Operator]] = {}

    def __init__(self):
        """Start with no custom nodes.

        Returns:
            None: nothing.
        """
        self._dynamic_registry: dict[str, type[Operator]] = {}
        self._lock = threading.Lock()

    @classmethod
    def register(cls, key: str):
        """Class decorator that registers a built-in node.

        Args:
            key (str): node type key

        Returns:
            Callable[[type[Operator]], type[Operator]]: decorator that returns the class; raises ValueError for a
                duplicate key.
        """

        def wrapper(operator_cls: type[Operator]):
            """Register the decorated class.

            Args:
                operator_cls (type[Operator]): node class to register

            Returns:
                type[Operator]: the same class.
            """
            if key in cls._builtin_registry:
                raise ValueError(f"Node type '{key}' is already registered")
            # The key is stored on the class so a node can report its own type.
            operator_cls.registry_key = key
            cls._builtin_registry[key] = operator_cls
            return operator_cls

        return wrapper

    def register_dynamic(self, key: str, operator_cls: type[Operator]) -> None:
        """Add a custom node class.

        Args:
            key (str): node type key
            operator_cls (type[Operator]): node class

        Returns:
            None: nothing; raises ValueError for a duplicate key.
        """
        with self._lock:
            if key in self._builtin_registry or key in self._dynamic_registry:
                raise ValueError(f"Node type '{key}' is already registered")
            operator_cls.registry_key = key
            self._dynamic_registry[key] = operator_cls

    def unregister_dynamic(self, key: str) -> None:
        """Remove a custom node class.

        Args:
            key (str): node type key

        Returns:
            None: nothing; raises ValueError for built-ins and KeyError for unknown keys.
        """
        with self._lock:
            if key in self._builtin_registry:
                raise ValueError(f"Cannot unregister built-in node type '{key}'")
            if key not in self._dynamic_registry:
                raise KeyError(f"Unknown node type '{key}'")
            del self._dynamic_registry[key]

    def get(self, key: str) -> type[Operator]:
        """Look up a node class.

        Args:
            key (str): node type key

        Returns:
            type[Operator]: node class; raises KeyError for an unknown key.
        """
        with self._lock:
            if key in self._dynamic_registry:
                return self._dynamic_registry[key]
        if key in self._builtin_registry:
            return self._builtin_registry[key]
        raise KeyError(f"Unknown node type '{key}'")

    def keys(self) -> list[str]:
        """List every registered key.

        Returns:
            list[str]: built-in keys followed by custom keys.
        """
        with self._lock:
            return [*self._builtin_registry, *self._dynamic_registry]

    def is_builtin(self, key: str) -> bool:
        """Tell whether a key is a built-in node.

        Args:
            key (str): node type key

        Returns:
            bool: True for built-ins.
        """
        return key in self._builtin_registry


def _register_builtin_operators() -> None:
    """Import the built-in node modules for their registration side effect.

    Returns:
        None: nothing.
    """
    # Importing the package runs the @NodeRegistry.register decorators; it is called right after NodeRegistry exists
    # because those modules import it.
    from . import builtin  # noqa: F401


_register_builtin_operators()


class NodeRegistryProvider:
    """Gives each bucket its own NodeRegistry, created on first use."""

    DEFAULT_BUCKET = "default"

    def __init__(self):
        """Start with no registries.

        Returns:
            None: nothing.
        """
        self._registries: dict[str, NodeRegistry] = {}
        self._lock = threading.Lock()

    def get(self, bucket: str | None = None) -> NodeRegistry:
        """Get (or create) the registry of a bucket.

        Args:
            bucket (str | None): bucket name, None for 'default'

        Returns:
            NodeRegistry: registry of that bucket; raises ValueError for an invalid bucket name.
        """
        key = check_bucket_name(bucket) or self.DEFAULT_BUCKET
        with self._lock:
            registry = self._registries.get(key)
            if registry is None:
                registry = NodeRegistry()
                self._registries[key] = registry
            return registry

    def buckets(self) -> list[str]:
        """List buckets that have a registry.

        Returns:
            list[str]: bucket names, sorted.
        """
        with self._lock:
            return sorted(self._registries)

    def evict(self, bucket: str | None = None) -> None:
        """Forget the registry of a bucket.

        Args:
            bucket (str | None): bucket name, None for 'default'

        Returns:
            None: nothing.
        """
        key = bucket or self.DEFAULT_BUCKET
        with self._lock:
            self._registries.pop(key, None)
