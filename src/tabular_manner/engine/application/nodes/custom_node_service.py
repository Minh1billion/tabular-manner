"""Create, store and describe user-defined transform nodes."""

import re
from datetime import datetime, timezone

import polars as pl

from ...domain.models.custom_node import CustomNodeDefinition
from ...domain.models.operator import Operator
from ..ports.node_library_repository import NodeLibraryRepository
from ..runtime.expression_compiler import ExpressionCompiler
from ..runtime.sandbox import Sandbox
from .builtin.transform import Transform
from .registry import NodeRegistry, NodeRegistryProvider


def _build_operator_class(definition: CustomNodeDefinition) -> type[Operator]:
    """Create a Transform subclass that applies a saved expression.

    Args:
        definition (CustomNodeDefinition): saved node

    Returns:
        type[Operator]: node class named after the definition.
    """
    # Captured by the class below, so each generated class keeps its own expression.
    expression = definition.expression

    class _CustomTransform(Transform):
        """Transform that runs the saved expression on each column in `columns`."""

        required = {"columns": (list, str)}

        def _apply(self, lf: pl.LazyFrame) -> pl.LazyFrame:
            """Replace each selected column with the expression result.

            Args:
                lf (pl.LazyFrame): input data

            Returns:
                pl.LazyFrame: data with the selected columns recomputed.
            """
            return lf.with_columns(
                # `value` stands for the current column; the names must match TRANSFORM_ALLOWED_NAMES.
                LibraryService.COMPILER.evaluate(expression, {"value": pl.col(c), "pl": pl}).alias(c)
                for c in self.columns
            )

    # Renamed so error messages and the default node type show the custom name.
    _CustomTransform.__name__ = definition.name
    _CustomTransform.__qualname__ = definition.name
    return _CustomTransform


class LibraryService:
    """Business logic for custom nodes: validation, storage and registration."""

    NAME_PATTERN = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
    TRANSFORM_ALLOWED_NAMES = frozenset({"value", "pl"})
    PROBE_COLUMN = "__probe__"
    COMPILER = ExpressionCompiler()

    def __init__(self, repository: NodeLibraryRepository, registry_provider: NodeRegistryProvider, sandbox: Sandbox):
        """Keep the collaborators.

        Args:
            repository (NodeLibraryRepository): storage of definitions
            registry_provider (NodeRegistryProvider): registries per bucket
            sandbox (Sandbox): expression checker

        Returns:
            None: nothing.
        """
        self._repository = repository
        self._registry_provider = registry_provider
        self._sandbox = sandbox

    def register_transform(
        self, name: str, expression: str, description: str = "", bucket: str | None = None
    ) -> CustomNodeDefinition:
        """Validate, save and register a new custom transform.

        Args:
            name (str): node type name
            expression (str): sandboxed expression using `value` and `pl`
            description (str): free text
            bucket (str | None): target bucket

        Returns:
            CustomNodeDefinition: the saved definition; raises ValueError or TypeError for invalid input.
        """
        registry = self._registry_provider.get(bucket)
        self._validate_name(name, registry)
        if not expression or not expression.strip():
            raise ValueError("'expression' must not be empty")

        self._sandbox.check_expression(expression, allowed_names=self.TRANSFORM_ALLOWED_NAMES)
        # Dry run on a dummy column to be sure the expression yields a Polars expression before it is saved.
        probe = self.COMPILER.evaluate(expression, {"value": pl.col(self.PROBE_COLUMN), "pl": pl})
        if not isinstance(probe, pl.Expr):
            raise TypeError("'expression' must evaluate to a polars Expr")

        definition = CustomNodeDefinition(
            name=name,
            description=description,
            created_at=datetime.now(timezone.utc).isoformat(),
            expression=expression,
        )
        return self._persist_and_register(definition, registry, bucket=bucket)

    def unregister_transform(self, name: str, bucket: str | None = None) -> None:
        """Remove a custom node from storage and from the registry.

        Args:
            name (str): node type name
            bucket (str | None): bucket holding it

        Returns:
            None: nothing; raises ValueError for built-ins and KeyError for unknown names.
        """
        registry = self._registry_provider.get(bucket)
        if registry.is_builtin(name):
            raise ValueError(f"Cannot unregister built-in node type '{name}'")

        definition = self._repository.get(name, bucket=bucket)
        # Registered first so removal also works when this process never loaded the node.
        self._ensure_registered(definition, registry)
        registry.unregister_dynamic(definition.name)
        self._repository.delete(definition.name, bucket=bucket)

    def get_transform(self, name: str, bucket: str | None = None) -> CustomNodeDefinition:
        """Read one saved definition.

        Args:
            name (str): node type name
            bucket (str | None): bucket holding it

        Returns:
            CustomNodeDefinition: the saved definition.
        """
        return self._repository.get(name, bucket=bucket)

    def list_transforms(self, bucket: str | None = None) -> list[CustomNodeDefinition]:
        """Read every saved definition of a bucket.

        Args:
            bucket (str | None): bucket to read

        Returns:
            list[CustomNodeDefinition]: saved definitions.
        """
        return self._repository.list(bucket=bucket)

    def load_persisted(self, bucket: str | None = None) -> None:
        """Register saved custom nodes that are not registered yet.

        Args:
            bucket (str | None): bucket to load

        Returns:
            None: nothing.
        """
        registry = self._registry_provider.get(bucket)
        for definition in self._repository.list(bucket=bucket):
            if definition.name in registry.keys():
                continue
            registry.register_dynamic(definition.name, _build_operator_class(definition))

    def builtin_keys(self) -> list[str]:
        """List built-in node keys.

        Returns:
            list[str]: sorted keys.
        """
        registry = self._registry_provider.get()
        return sorted(key for key in registry.keys() if registry.is_builtin(key))

    def describe_operator(self, operator_cls: type[Operator]) -> dict:
        """Describe the params and ports of a node class.

        Args:
            operator_cls (type[Operator]): node class

        Returns:
            dict: type, required, optional, param_meta, ports_out, fan_in and in_ports.
        """
        return {
            "type": operator_cls.registry_key or operator_cls.__name__.lower(),
            "required": {k: Operator._type_name(v) for k, v in operator_cls.required.items()},
            "optional": {k: Operator._type_name(v[0]) for k, v in operator_cls.optional.items()},
            "param_meta": {k: dict(v) for k, v in operator_cls.param_meta.items()},
            "ports_out": list(operator_cls.ports) if operator_cls.ports is not None else [operator_cls.default_port],
            "fan_in": operator_cls.fan_in,
            "in_ports": list(operator_cls.in_ports) if operator_cls.in_ports is not None else None,
        }

    def describe_nodes(self, bucket: str | None = None) -> dict:
        """Describe every built-in and custom node of a bucket.

        Args:
            bucket (str | None): bucket to describe

        Returns:
            dict: 'builtin' and 'custom' lists of node descriptions.
        """
        registry = self._registry_provider.get(bucket)
        builtin = [self.describe_operator(registry.get(key)) for key in self.builtin_keys()]
        custom_definitions = self._repository.list(bucket=bucket)
        for definition in custom_definitions:
            self._ensure_registered(definition, registry)
        custom = [self.describe_operator(registry.get(d.name)) for d in custom_definitions]
        return {"builtin": builtin, "custom": custom}

    def _validate_name(self, name: str, registry: NodeRegistry) -> None:
        """Check that a new node name is usable.

        Args:
            name (str): proposed name
            registry (NodeRegistry): registry that must not already contain it

        Returns:
            None: nothing; raises ValueError for a bad or taken name.
        """
        if not name or not self.NAME_PATTERN.fullmatch(name):
            raise ValueError(
                "'name' must be a non-empty identifier (letters, digits, underscore, not starting with a digit)"
            )
        if name in registry.keys():
            raise ValueError(f"Node type '{name}' is already registered")

    def _persist_and_register(
        self, definition: CustomNodeDefinition, registry: NodeRegistry, bucket: str | None = None
    ) -> CustomNodeDefinition:
        """Save a definition, then register its class.

        Args:
            definition (CustomNodeDefinition): node to add
            registry (NodeRegistry): registry to add it to
            bucket (str | None): target bucket

        Returns:
            CustomNodeDefinition: the same definition.
        """
        self._repository.save(definition, bucket=bucket)
        try:
            registry.register_dynamic(definition.name, _build_operator_class(definition))
        # Roll back the saved file so storage and registry stay consistent.
        except Exception:
            self._repository.delete(definition.name, bucket=bucket)
            raise
        return definition

    def _ensure_registered(self, definition: CustomNodeDefinition, registry: NodeRegistry) -> None:
        """Register a saved definition if it is not registered yet.

        Args:
            definition (CustomNodeDefinition): saved node
            registry (NodeRegistry): registry to add it to

        Returns:
            None: nothing.
        """
        if definition.name not in registry.keys():
            registry.register_dynamic(definition.name, _build_operator_class(definition))
