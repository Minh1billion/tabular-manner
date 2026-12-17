"""Data model for user-defined nodes."""

from dataclasses import dataclass


@dataclass(frozen=True)
class CustomNodeDefinition:
    """Stored definition of a user-made transform node.

    Attributes:
        name (str): node type name
        description (str): free-text description
        created_at (str): ISO timestamp of creation
        expression (str | None): sandboxed expression applied to each selected column
    """

    name: str
    description: str
    created_at: str
    expression: str | None = None
