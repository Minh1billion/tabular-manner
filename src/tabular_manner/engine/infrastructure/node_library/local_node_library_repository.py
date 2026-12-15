"""Local-folder storage of custom node definitions, one JSON file per node."""

import json
from dataclasses import asdict
from pathlib import Path

from ...application.ports.node_library_repository import NodeLibraryRepository
from ...domain.bucket import check_bucket_name
from ...domain.models.custom_node import CustomNodeDefinition


class LocalNodeLibraryRepository(NodeLibraryRepository):
    """Stores each definition as `<root>/<bucket>/<namespace>/<name>.json`."""

    def __init__(self, root: str = ".tm", namespace: str = ""):
        """Prepare the root folder.

        Args:
            root (str): base folder, created if missing
            namespace (str): sub-folder name inside each bucket

        Returns:
            None: nothing.
        """
        self._root = Path(root).resolve()
        self._namespace = namespace.strip("/")
        self._root.mkdir(parents=True, exist_ok=True)

    def save(self, definition: CustomNodeDefinition, bucket: str | None = None) -> None:
        """Write a definition to its file.

        Args:
            definition (CustomNodeDefinition): node to store
            bucket (str | None): target bucket

        Returns:
            None: nothing.
        """
        self._path(definition.name, bucket).write_text(json.dumps(asdict(definition), indent=2))

    def get(self, name: str, bucket: str | None = None) -> CustomNodeDefinition:
        """Read one definition.

        Args:
            name (str): node type name
            bucket (str | None): bucket holding it

        Returns:
            CustomNodeDefinition: stored definition; raises KeyError if missing.
        """
        path = self._path(name, bucket)
        if not path.exists():
            raise KeyError(f"No custom transform found under name '{name}'")
        return CustomNodeDefinition(**json.loads(path.read_text()))

    def delete(self, name: str, bucket: str | None = None) -> None:
        """Delete one definition.

        Args:
            name (str): node type name
            bucket (str | None): bucket holding it

        Returns:
            None: nothing; raises KeyError if missing.
        """
        path = self._path(name, bucket)
        if not path.exists():
            raise KeyError(f"No custom transform found under name '{name}'")
        path.unlink()

    def list(self, bucket: str | None = None) -> list[CustomNodeDefinition]:
        """Read every definition of a bucket.

        Args:
            bucket (str | None): bucket to read

        Returns:
            list[CustomNodeDefinition]: definitions sorted by file name.
        """
        bucket_dir = self._resolve_bucket_dir(bucket)
        if not bucket_dir.exists():
            return []
        return [CustomNodeDefinition(**json.loads(path.read_text())) for path in sorted(bucket_dir.glob("*.json"))]

    def _resolve_bucket_dir(self, bucket: str | None = None) -> Path:
        """Get the folder of a bucket and check it stays inside the root.

        Args:
            bucket (str | None): bucket name, None means 'default'

        Returns:
            Path: resolved folder; raises ValueError if it would leave the root.
        """
        bucket_name = check_bucket_name(bucket) or "default"
        parts = [bucket_name]
        if self._namespace:
            parts.append(self._namespace)
        candidate = self._root.joinpath(*parts).resolve()
        # Guards against path tricks such as '..' in a bucket name.
        if candidate != self._root and self._root not in candidate.parents:
            raise ValueError(f"Invalid bucket name '{bucket}'")
        return candidate

    def _path(self, name: str, bucket: str | None = None) -> Path:
        """Get the file of a definition and check it stays inside the bucket folder.

        Args:
            name (str): node type name
            bucket (str | None): bucket name

        Returns:
            Path: resolved file path; raises ValueError for an empty or escaping name.
        """
        if not name or not name.strip():
            raise ValueError("'name' must not be empty")
        bucket_dir = self._resolve_bucket_dir(bucket)
        bucket_dir.mkdir(parents=True, exist_ok=True)
        candidate = (bucket_dir / f"{name}.json").resolve()
        if bucket_dir not in candidate.parents:
            raise ValueError(f"Invalid name '{name}'")
        return candidate
