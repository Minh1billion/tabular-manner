from collections.abc import Iterator
from typing import Any

from ..application.nodes.custom_node_service import LibraryService
from ..domain.models.custom_node import CustomNodeDefinition
from .events import build_event, build_failure


def _serialize(definition: CustomNodeDefinition) -> dict[str, Any]:
    return {
        "name": definition.name,
        "description": definition.description,
        "created_at": definition.created_at,
        "expression": definition.expression,
    }


class NodeLibrary:
    def __init__(self, service: LibraryService):
        self._service = service

    def load_persisted(self, bucket: str | None = None) -> None:
        self._service.load_persisted(bucket)

    def register_transform(
        self, name: str, expression: str, description: str = "", bucket: str | None = None
    ) -> Iterator[dict[str, Any]]:
        try:
            yield build_event("validating", node_name=name)
            definition = self._service.register_transform(
                name=name, expression=expression, description=description, bucket=bucket
            )
            yield build_event("completed", data=_serialize(definition))
        except Exception as exc:
            yield build_failure(exc)

    def unregister_node(self, name: str, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        try:
            yield build_event("unregistering", node_name=name)
            self._service.unregister_transform(name, bucket=bucket)
            yield build_event("completed", data={"name": name})
        except Exception as exc:
            yield build_failure(exc)

    def get_node(self, name: str, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        try:
            yield build_event("loading", node_name=name)
            definition = self._service.get_transform(name, bucket=bucket)
            yield build_event("completed", data=_serialize(definition))
        except Exception as exc:
            yield build_failure(exc)

    def describe_nodes(self, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        try:
            yield build_event("listing")
            data = self._service.describe_nodes(bucket=bucket)
            yield build_event("completed", data=data)
        except Exception as exc:
            yield build_failure(exc)

    def list_nodes(self, bucket: str | None = None) -> Iterator[dict[str, Any]]:
        try:
            yield build_event("listing")
            custom = [_serialize(definition) for definition in self._service.list_transforms(bucket=bucket)]
            builtin = self._service.builtin_keys()
            yield build_event("completed", data={"builtin": builtin, "custom": custom})
        except Exception as exc:
            yield build_failure(exc)
