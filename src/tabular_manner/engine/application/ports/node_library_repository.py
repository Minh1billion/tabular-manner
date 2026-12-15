"""Port: storage contract for custom node definitions."""

from typing import Protocol

from ...domain.models.custom_node import CustomNodeDefinition


class NodeLibraryRepository(Protocol):
    """Contract for saving and loading custom node definitions per bucket."""

    def save(self, definition: CustomNodeDefinition, bucket: str | None = None) -> None:
        """Store a definition, replacing one with the same name.

        Args:
            definition (CustomNodeDefinition): node to store
            bucket (str | None): target bucket

        Returns:
            None: nothing.
        """

    def get(self, name: str, bucket: str | None = None) -> CustomNodeDefinition:
        """Load one definition.

        Args:
            name (str): node type name
            bucket (str | None): bucket holding it

        Returns:
            CustomNodeDefinition: the stored definition; raises KeyError if missing.
        """

    def delete(self, name: str, bucket: str | None = None) -> None:
        """Remove one definition.

        Args:
            name (str): node type name
            bucket (str | None): bucket holding it

        Returns:
            None: nothing; raises KeyError if missing.
        """

    def list(self, bucket: str | None = None) -> list[CustomNodeDefinition]:
        """Load every definition of a bucket.

        Args:
            bucket (str | None): bucket to read

        Returns:
            list[CustomNodeDefinition]: stored definitions.
        """
