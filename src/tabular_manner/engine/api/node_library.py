"""Public API to register, load and list custom nodes."""

from collections.abc import Iterator
from typing import Any

from ..application.nodes.custom_node_service import LibraryService
from ..domain.models.custom_node import CustomNodeDefinition
from .events import build_event, build_failure


def _serialize(definition: CustomNodeDefinition) -> dict[str, Any]:
    """Convert a definition to a plain dict.

    Args:
        definition (CustomNodeDefinition): stored custom node

    Returns:
        dict[str, Any]: name, description, created_at and expression.
    """
    return {
        "name": definition.name,
        "description": definition.description,
        "created_at": definition.created_at,
        "expression": definition.expression,
    }


class NodeLibrary:
    """Manage user-defined transform nodes; methods that return events are generators."""

    def __init__(self, service: LibraryService):
        """Keep the service that does the real work.

        Args:
            service (LibraryService): registers, stores and describes nodes

        Returns:
            None: nothing.
        """
        self._service = service

    def load_persisted(self, bucket: str | None = None) -> None:
        """Register the custom nodes saved in storage.

        Args:
            bucket (str | None): bucket to load, None for the default

        Returns:
            None: nothing.
        """
        self._service.load_persisted(bucket)

    def register_transform(
        self, name: str, expression: str, description: str = "", bucket: str | None = None
    ) -> Iterator[dict[str, Any]]:
        """Validate and save a new custom transform node.

        Args:
            name (str): node type name, must be an identifier
            expression (str): sandboxed expression that uses `value` for each column and `pl`
            description (str): free text
            bucket (str | None): target bucket

        Yields:
            dict[str, Any]: progress events; 'completed' carries the saved definition.
        """
        try:
            yield build_event("validating", node_name=name)
            definition = self._service.register_transform(
                name=name, expression=expression, description=description, bucket=bucket
            )
            yield build_event("completed", data=_serialize(definition))
        except Exception as exc:
            yield build_failure(exc)

    def unregister_node(self, name: str, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        """Remove a custom node.

        Args:
            name (str): node type name
            bucket (str | None): bucket holding it

        Yields:
            dict[str, Any]: progress events; 'completed' carries the removed name.
        """
        try:
            yield build_event("unregistering", node_name=name)
            self._service.unregister_transform(name, bucket=bucket)
            yield build_event("completed", data={"name": name})
        except Exception as exc:
            yield build_failure(exc)

    def get_node(self, name: str, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        """Read one custom node definition.

        Args:
            name (str): node type name
            bucket (str | None): bucket holding it

        Yields:
            dict[str, Any]: progress events; 'completed' carries the definition.
        """
        try:
            yield build_event("loading", node_name=name)
            definition = self._service.get_transform(name, bucket=bucket)
            yield build_event("completed", data=_serialize(definition))
        except Exception as exc:
            yield build_failure(exc)

    def list_nodes(self, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        """List built-in node keys and saved custom nodes.

        Args:
            bucket (str | None): bucket to list

        Yields:
            dict[str, Any]: progress events; 'completed' carries 'builtin' (keys) and 'custom' (definitions).
        """
        try:
            yield build_event("listing")
            custom = [_serialize(definition) for definition in self._service.list_transforms(bucket=bucket)]
            builtin = self._service.builtin_keys()
            yield build_event("completed", data={"builtin": builtin, "custom": custom})
        except Exception as exc:
            yield build_failure(exc)

    def describe_nodes(self, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        """Describe the params and ports of every node, for building a UI.

        Args:
            bucket (str | None): bucket to describe

        Yields:
            dict[str, Any]: progress events; 'completed' carries 'builtin' and 'custom' descriptions.
        """
        try:
            yield build_event("listing")
            data = self._service.describe_nodes(bucket=bucket)
            yield build_event("completed", data=data)
        except Exception as exc:
            yield build_failure(exc)
