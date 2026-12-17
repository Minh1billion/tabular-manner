"""Holds shared resources and hands them to nodes."""

from ..compiler.graph import Node


class ContextManager:
    """Registry of named resources (storage, readers, writers) that nodes request through `context`."""

    def __init__(self):
        """Start with no resources.

        Returns:
            None: nothing.
        """
        self._resources: dict[str, object] = {}

    def register(self, name: str, resource: object):
        """Add or replace a resource.

        Args:
            name (str): resource name
            resource (object): the resource

        Returns:
            ContextManager: self, for chaining.
        """
        self._resources[name] = resource
        return self

    def get(self, name: str):
        """Fetch a resource by name.

        Args:
            name (str): resource name

        Returns:
            object: the resource; raises ValueError if it is not registered.
        """
        if name not in self._resources:
            raise ValueError(f"Resource not found: {name}. Availables: {self._resources.keys()}.")
        return self._resources[name]

    def inject(self, nodes: dict[str, Node]) -> None:
        """Attach the requested resources to every node.

        Args:
            nodes (dict[str, Node]): graph nodes by id

        Returns:
            None: nothing.
        """
        for node in nodes.values():
            node.operator.bind(self._resources)
