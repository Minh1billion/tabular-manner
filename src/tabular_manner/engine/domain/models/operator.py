"""Base class and shared rules for every pipeline node."""

from abc import ABC
from collections.abc import Iterator
from enum import Enum
from typing import Any, ClassVar

from .plan import Plan
from .schema import Schema

TypeSpec = type | tuple[type, type]


class SchemaStrategy(str, Enum):
    """How a node's output schema is found: STRUCTURAL (dry run on an empty frame) or DECLARED (the node states it)."""

    STRUCTURAL = "structural"
    DECLARED = "declared"


class Operator(ABC):
    """Base class of every node: parameters are declared as class variables and checked generically."""

    registry_key: ClassVar[str | None] = None
    label: ClassVar[str | None] = None
    category: ClassVar[str] = "custom"

    required: ClassVar[dict[str, TypeSpec]] = {}
    optional: ClassVar[dict[str, tuple[TypeSpec, Any]]] = {}
    allow_empty: ClassVar[tuple[str, ...]] = ()
    allow_blank: ClassVar[tuple[str, ...]] = ()
    empty_as_none: ClassVar[tuple[str, ...]] = ()
    param_meta: ClassVar[dict[str, dict[str, Any]]] = {}

    context: ClassVar[tuple[str, ...]] = ()

    fan_in: ClassVar[bool] = False
    in_ports: ClassVar[tuple[str, ...] | None] = None
    ports: ClassVar[tuple[str, ...] | None] = None
    default_port: ClassVar[str] = "out"

    supports_progress: ClassVar[bool] = False
    is_sink: ClassVar[bool] = False
    preserves_rows: ClassVar[bool] = False
    revocable: ClassVar[bool] = True  # False when a sink writes outside the commit scope
    schema_strategy: ClassVar[SchemaStrategy] = SchemaStrategy.STRUCTURAL

    def __init_subclass__(cls, **kwargs):
        """Reject subclasses that choose DECLARED schemas but do not implement declared_schema().

        Args:
            **kwargs (Any): passed on to the parent hook

        Returns:
            None: nothing; raises TypeError for an invalid subclass.
        """
        super().__init_subclass__(**kwargs)
        # Comparing with the base method detects that declared_schema() was not overridden.
        if cls.schema_strategy is SchemaStrategy.DECLARED and cls.declared_schema is Operator.declared_schema:
            raise TypeError(f"'{cls.__name__}' sets schema_strategy=DECLARED but does not override declared_schema()")

    def __init__(self, name: str | None = None, sandbox: object | None = None, **params):
        """Create a node and validate its parameters at once.

        Args:
            name (str | None): display name, defaults to the node type
            sandbox (object | None): expression checker for nodes that evaluate expressions
            **params (Any): node parameters declared in `required` and `optional`

        Returns:
            None: nothing; raises ValueError or TypeError for invalid params.
        """
        self.name = name or self.type
        self.sandbox = sandbox
        self.params = params
        self.validate()

    @property
    def type(self) -> str:
        """Node type key.

        Returns:
            str: registry key, or the lower-cased class name if not registered.
        """
        return self.registry_key or self.__class__.__name__.lower()

    def valid_ports(self) -> tuple[str, ...]:
        """List the output ports this node may emit to.

        Returns:
            tuple[str, ...]: declared ports, or only the default port.
        """
        return self.ports if self.ports is not None else (self.default_port,)

    def validate(self):
        """Check params against `required`/`optional` and expose each one as an attribute.

        Returns:
            None: nothing; raises ValueError or TypeError for a missing, blank or wrongly typed param.
        """
        # Every param is also set as an attribute (self.<name>); this is how subclasses read their settings.
        for field_name, spec in self.required.items():
            if field_name not in self.params:
                raise ValueError(f"'{field_name}' is required")
            value = self.params[field_name]
            if field_name not in self.allow_empty:
                self._check_not_blank(field_name, value)
            if not self._check_type(value, spec):
                raise TypeError(f"'{field_name}' must be of type {self._type_name(spec)}")
            setattr(self, field_name, value)

        for field_name, (spec, default) in self.optional.items():
            value = self.params.get(field_name, default)
            # For these params an empty list is treated as 'not provided'.
            if field_name in self.empty_as_none and isinstance(value, list) and not value:
                value = None
            if value is not None and not self._check_type(value, spec):
                raise TypeError(f"'{field_name}' must be of type {self._type_name(spec)}")
            if field_name not in self.allow_empty:
                self._check_entries(field_name, value)
            setattr(self, field_name, value)

    @staticmethod
    def _check_type(value: Any, spec: TypeSpec) -> bool:
        """Check a value against a type spec; bool is not accepted as int or float.

        Args:
            value (Any): value to check
            spec (TypeSpec): a type, or (list, element_type) for a typed list

        Returns:
            bool: True if the value matches.
        """
        if isinstance(spec, tuple) and len(spec) == 2 and spec[0] is list:
            elem_type = spec[1]
            return isinstance(value, list) and all(Operator._check_type(v, elem_type) for v in value)
        # bool is a subclass of int in Python, so it is excluded on purpose.
        if spec is int:
            return isinstance(value, int) and not isinstance(value, bool)
        if spec is float:
            return isinstance(value, (int, float)) and not isinstance(value, bool)
        return isinstance(value, spec)

    @staticmethod
    def _type_name(spec: TypeSpec) -> str:
        """Readable type name for error messages.

        Args:
            spec (TypeSpec): a type or (list, element_type)

        Returns:
            str: for example 'int' or 'list[str]'.
        """
        if isinstance(spec, tuple) and len(spec) == 2 and spec[0] is list:
            return f"list[{spec[1].__name__}]"
        return spec.__name__

    def _check_not_blank(self, field_name: str, value: Any) -> None:
        """Reject empty strings, lists and dicts for a required param.

        Args:
            field_name (str): param name used in the error
            value (Any): param value

        Returns:
            None: nothing; raises ValueError when blank or empty.
        """
        if isinstance(value, str):
            if value == "":
                raise ValueError(f"'{field_name}' is required")
            if not value.strip() and field_name not in self.allow_blank:
                raise ValueError(f"'{field_name}' must not be empty")
            return
        if isinstance(value, (list, dict)) and not value:
            raise ValueError(f"'{field_name}' must not be empty")
        self._check_entries(field_name, value)

    def _check_entries(self, field_name: str, value: Any) -> None:
        """Reject blank strings inside a list param.

        Args:
            field_name (str): param name used in the error
            value (Any): param value

        Returns:
            None: nothing; raises ValueError if an entry is blank.
        """
        if field_name in self.allow_blank or not isinstance(value, list):
            return
        if any(isinstance(item, str) and not item.strip() for item in value):
            raise ValueError(f"'{field_name}' must not contain blank entries")

    def bind(self, resources: dict[str, object]) -> None:
        """Attach the shared resources listed in `context` to this node as attributes.

        Args:
            resources (dict[str, object]): available resources by name

        Returns:
            None: nothing; names the engine does not provide are skipped.
        """
        for key in self.context:
            if key in resources:
                setattr(self, key, resources[key])

    def forward(self, plan: Plan) -> tuple[Plan, str]:
        """Run a single-input node.

        Args:
            plan (Plan): incoming data and history

        Returns:
            tuple[Plan, str]: resulting plan and the output port name; raises NotImplementedError by default.
        """
        raise NotImplementedError(f"'{self.type}' does not support single-input forward()")

    def forward_streaming(self, plan: Plan) -> Iterator[dict[str, Any]]:
        """Run a node that reports progress while working.

        Args:
            plan (Plan): incoming data and history

        Yields:
            dict[str, Any]: 'progress' items, then one 'result' item holding the plan and port; raises
                NotImplementedError by default.
        """
        raise NotImplementedError(f"'{self.type}' does not declare supports_progress=True")

    def forward_many(self, plans: list[Plan]) -> tuple[Plan, str]:
        """Run a fan-in node on several inputs.

        Args:
            plans (list[Plan]): incoming plans in the node's input order

        Returns:
            tuple[Plan, str]: merged plan and the output port name; raises NotImplementedError by default.
        """
        raise NotImplementedError(f"'{self.type}' does not support multi-input forward_many()")

    def infer_schema(self, input_schema: Schema) -> Schema:
        """Predict the output schema from a single input schema.

        Args:
            input_schema (Schema): schema of the incoming data

        Returns:
            Schema: schema this node would output; raises NotImplementedError by default.
        """
        raise NotImplementedError(f"'{self.type}' does not support single-input infer_schema()")

    def infer_schema_many(self, input_schemas: list[Schema]) -> Schema:
        """Predict the output schema from several input schemas.

        Args:
            input_schemas (list[Schema]): schemas in the node's input order

        Returns:
            Schema: schema this node would output; raises NotImplementedError by default.
        """
        raise NotImplementedError(f"'{self.type}' does not support multi-input infer_schema_many()")

    def declared_schema(self, input_schema: Schema) -> Schema:
        """Output schema stated by the node itself, for DECLARED nodes.

        Args:
            input_schema (Schema): schema of the incoming data

        Returns:
            Schema: schema the node declares; raises NotImplementedError by default.
        """
        raise NotImplementedError(f"'{self.type}' does not implement declared_schema()")

    def declared_schema_many(self, input_schemas: list[Schema]) -> Schema:
        """Same as declared_schema() for fan-in nodes.

        Args:
            input_schemas (list[Schema]): schemas in the node's input order

        Returns:
            Schema: schema the node declares; raises NotImplementedError by default.
        """
        raise NotImplementedError(f"'{self.type}' does not implement declared_schema_many()")
