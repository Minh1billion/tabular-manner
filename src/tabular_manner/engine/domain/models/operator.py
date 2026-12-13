from abc import ABC
from collections.abc import Iterator
from enum import Enum
from typing import Any, ClassVar

from .plan import Plan
from .schema import Schema

TypeSpec = type | tuple[type, type]


class SchemaStrategy(str, Enum):
    STRUCTURAL = "structural"
    DECLARED = "declared"


class Operator(ABC):
    required: ClassVar[dict[str, TypeSpec]] = {}
    optional: ClassVar[dict[str, tuple[TypeSpec, Any]]] = {}
    allow_empty: ClassVar[tuple[str, ...]] = ()
    allow_blank: ClassVar[tuple[str, ...]] = ()
    empty_as_none: ClassVar[tuple[str, ...]] = ()
    context: ClassVar[tuple[str, ...]] = ()
    default_port: ClassVar[str] = "out"
    ports: ClassVar[tuple[str, ...] | None] = None
    fan_in: ClassVar[bool] = False
    in_ports: ClassVar[tuple[str, ...] | None] = None
    registry_key: ClassVar[str | None] = None
    label: ClassVar[str | None] = None
    category: ClassVar[str] = "custom"
    schema_strategy: ClassVar[SchemaStrategy] = SchemaStrategy.STRUCTURAL
    supports_progress: ClassVar[bool] = False
    is_sink: ClassVar[bool] = False
    preserves_rows: ClassVar[bool] = False
    revocable: ClassVar[bool] = True  # False when a sink writes outside the commit scope
    param_meta: ClassVar[dict[str, dict[str, Any]]] = {}

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        if cls.schema_strategy is SchemaStrategy.DECLARED and cls.declared_schema is Operator.declared_schema:
            raise TypeError(f"'{cls.__name__}' sets schema_strategy=DECLARED but does not override declared_schema()")

    def valid_ports(self) -> tuple[str, ...]:
        return self.ports if self.ports is not None else (self.default_port,)

    def __init__(self, name: str | None = None, sandbox: object | None = None, **params):
        self.name = name or self.type
        self.sandbox = sandbox
        self.params = params
        self.validate()

    @property
    def type(self) -> str:
        return self.registry_key or self.__class__.__name__.lower()

    @staticmethod
    def _check_type(value: Any, spec: TypeSpec) -> bool:
        if isinstance(spec, tuple) and len(spec) == 2 and spec[0] is list:
            elem_type = spec[1]
            return isinstance(value, list) and all(Operator._check_type(v, elem_type) for v in value)
        if spec is int:
            return isinstance(value, int) and not isinstance(value, bool)
        if spec is float:
            return isinstance(value, (int, float)) and not isinstance(value, bool)
        return isinstance(value, spec)

    @staticmethod
    def _type_name(spec: TypeSpec) -> str:
        if isinstance(spec, tuple) and len(spec) == 2 and spec[0] is list:
            return f"list[{spec[1].__name__}]"
        return spec.__name__

    def _check_not_blank(self, field_name: str, value: Any) -> None:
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
        if field_name in self.allow_blank or not isinstance(value, list):
            return
        if any(isinstance(item, str) and not item.strip() for item in value):
            raise ValueError(f"'{field_name}' must not contain blank entries")

    def validate(self):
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
            if field_name in self.empty_as_none and isinstance(value, list) and not value:
                value = None
            if value is not None and not self._check_type(value, spec):
                raise TypeError(f"'{field_name}' must be of type {self._type_name(spec)}")
            if field_name not in self.allow_empty:
                self._check_entries(field_name, value)
            setattr(self, field_name, value)

    def bind(self, resources: dict[str, object]) -> None:
        for key in self.context:
            if key in resources:
                setattr(self, key, resources[key])

    def forward(self, plan: Plan) -> tuple[Plan, str]:
        raise NotImplementedError(f"'{self.type}' does not support single-input forward()")

    def forward_streaming(self, plan: Plan) -> Iterator[dict[str, Any]]:
        raise NotImplementedError(f"'{self.type}' does not declare supports_progress=True")

    def forward_many(self, plans: list[Plan]) -> tuple[Plan, str]:
        raise NotImplementedError(f"'{self.type}' does not support multi-input forward_many()")

    def infer_schema(self, input_schema: Schema) -> Schema:
        raise NotImplementedError(f"'{self.type}' does not support single-input infer_schema()")

    def infer_schema_many(self, input_schemas: list[Schema]) -> Schema:
        raise NotImplementedError(f"'{self.type}' does not support multi-input infer_schema_many()")

    def declared_schema(self, input_schema: Schema) -> Schema:
        raise NotImplementedError(f"'{self.type}' does not implement declared_schema()")

    def declared_schema_many(self, input_schemas: list[Schema]) -> Schema:
        raise NotImplementedError(f"'{self.type}' does not implement declared_schema_many()")
