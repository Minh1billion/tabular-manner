import polars as pl
import pytest

from tabular_manner.engine.application.compiler.schema_inference import SchemaInferenceError
from tabular_manner.engine.application.compiler.validator import NodeValidationError, Validator
from tabular_manner.engine.application.nodes.registry import NodeRegistry
from tabular_manner.engine.application.runtime.sandbox import Sandbox
from tabular_manner.engine.domain.models.operator import Operator
from tabular_manner.engine.domain.models.schema import Schema


class _NamedPortOperator(Operator):
    ports = ("true", "false")

    def forward(self, plan):
        return plan, "true"

    def infer_schema(self, input_schema=None):
        return Schema(fields={"a": pl.Int64})


def _spec(nodes, connections):
    return {"nodes": nodes, "connections": connections}


def _node(node_id, node_type="select", params=None):
    return {"id": node_id, "type": node_type, "name": node_id, "params": params or {"columns": ["a"]}}


@pytest.fixture
def validator():
    registry = NodeRegistry()
    registry.register_dynamic("named_port_op", _NamedPortOperator)
    return Validator(registry, Sandbox())


class TestStructure:
    @pytest.mark.test_id("UT-034")
    def test_missing_nodes_key_raises(self, validator):
        with pytest.raises(ValueError, match="'nodes' and 'connections'"):
            validator.validate({"connections": []})

    @pytest.mark.test_id("UT-035")
    def test_missing_connections_key_raises(self, validator):
        with pytest.raises(ValueError, match="'nodes' and 'connections'"):
            validator.validate({"nodes": []})

    @pytest.mark.test_id("UT-036")
    def test_duplicate_node_ids_raises(self, validator):
        spec = _spec([_node("1"), _node("1")], [])
        with pytest.raises(ValueError, match="Duplicate node ids"):
            validator.validate(spec)


class TestNodeTypes:
    @pytest.mark.test_id("UT-037")
    def test_unknown_node_type_raises(self, validator):
        spec = _spec([_node("1", "does_not_exist")], [])
        with pytest.raises(ValueError, match="Unknown node type"):
            validator.validate(spec)

    @pytest.mark.test_id("UT-038")
    def test_unknown_node_type_raises_with_node_id(self, validator):
        spec = _spec([_node("1", "does_not_exist")], [])
        with pytest.raises(NodeValidationError) as excinfo:
            validator.validate(spec)
        assert excinfo.value.node_id == "1"
        assert excinfo.value.node_type == "does_not_exist"


class TestConnections:
    @pytest.mark.test_id("UT-039")
    def test_unknown_from_id_raises(self, validator):
        spec = _spec([_node("1", "fetch_internal", {"key": "raw"})], [{"from": "ghost", "to": "1"}])
        with pytest.raises(ValueError, match="unknown 'from' id"):
            validator.validate(spec)

    @pytest.mark.test_id("UT-040")
    def test_unknown_to_id_raises(self, validator):
        spec = _spec([_node("1", "fetch_internal", {"key": "raw"})], [{"from": "1", "to": "ghost"}])
        with pytest.raises(ValueError, match="unknown 'to' id"):
            validator.validate(spec)


class TestEntry:
    @pytest.mark.test_id("UT-041")
    def test_no_entry_node_raises(self, validator):
        spec = _spec(
            [_node("1"), _node("2")],
            [{"from": "1", "to": "2"}, {"from": "2", "to": "1"}],
        )
        with pytest.raises(ValueError, match="at least one entry node"):
            validator.validate(spec)


class TestFanIn:
    @pytest.mark.test_id("UT-042")
    def test_non_fan_in_node_with_multiple_incoming_raises(self, validator):
        spec = _spec(
            [
                _node("1", "fetch_internal", {"key": "raw"}),
                _node("2", "fetch_internal", {"key": "raw"}),
                _node("3", "select"),
            ],
            [{"from": "1", "to": "3"}, {"from": "2", "to": "3"}],
        )
        with pytest.raises(ValueError, match="does not support fan-in"):
            validator.validate(spec)

    @pytest.mark.test_id("UT-043")
    def test_fan_in_node_with_wrong_count_raises(self, validator):
        spec = _spec(
            [_node("1", "fetch_internal", {"key": "raw"}), _node("2", "union")],
            [{"from": "1", "to": "2"}],
        )
        with pytest.raises(NodeValidationError, match="exactly 2 incoming connections") as excinfo:
            validator.validate(spec)
        assert excinfo.value.node_id == "2"
        assert excinfo.value.node_type == "union"

    @pytest.mark.test_id("UT-044")
    def test_fan_in_node_with_missing_slot_raises(self, validator):
        spec = _spec(
            [
                _node("1", "fetch_internal", {"key": "raw"}),
                _node("2", "fetch_internal", {"key": "raw"}),
                _node("3", "join", {"on": ["customer"]}),
            ],
            [{"from": "1", "to": "3", "into": "left"}, {"from": "2", "to": "3", "into": "left"}],
        )
        with pytest.raises(ValueError, match="requires each"):
            validator.validate(spec)

    @pytest.mark.test_id("UT-045")
    def test_fan_in_node_with_valid_slots_passes(self, validator):
        spec = _spec(
            [
                _node("1", "fetch_internal", {"key": "raw"}),
                _node("2", "fetch_internal", {"key": "raw"}),
                _node("3", "join", {"on": ["customer"]}),
            ],
            [{"from": "1", "to": "3", "into": "left"}, {"from": "2", "to": "3", "into": "right"}],
        )
        validator.validate(spec)


class TestPorts:
    @pytest.mark.test_id("UT-046")
    def test_invalid_port_raises(self, validator):
        spec = _spec(
            [_node("1", "named_port_op", {}), _node("2")],
            [{"from": "1", "to": "2", "on": "maybe"}],
        )
        with pytest.raises(ValueError, match="valid ports are"):
            validator.validate(spec)

    @pytest.mark.test_id("UT-047")
    def test_valid_named_port_passes(self, validator):
        spec = _spec(
            [_node("1", "named_port_op", {}), _node("2")],
            [{"from": "1", "to": "2", "on": "true"}],
        )
        validator.validate(spec)

    @pytest.mark.test_id("UT-048")
    def test_invalid_node_params_raises(self, validator):
        spec = _spec([{"id": "1", "type": "select", "name": "1", "params": {}}], [])
        with pytest.raises(ValueError, match="Invalid params for node"):
            validator.validate(spec)

    @pytest.mark.test_id("UT-049")
    def test_invalid_node_params_raises_with_node_id(self, validator):
        spec = _spec([{"id": "1", "type": "select", "name": "1", "params": {}}], [])
        with pytest.raises(NodeValidationError) as excinfo:
            validator.validate(spec)
        assert excinfo.value.node_id == "1"
        assert excinfo.value.node_type == "select"

    @pytest.mark.test_id("UT-050")
    def test_invalid_port_raises_with_node_id(self, validator):
        spec = _spec(
            [_node("1", "named_port_op", {}), _node("2")],
            [{"from": "1", "to": "2", "on": "maybe"}],
        )
        with pytest.raises(NodeValidationError) as excinfo:
            validator.validate(spec)
        assert excinfo.value.node_id == "1"
        assert excinfo.value.node_type == "named_port_op"


class TestCycles:
    @pytest.mark.test_id("UT-051")
    def test_self_loop_raises(self, validator):
        spec = _spec(
            [_node("0", "fetch_internal", {"key": "raw"}), _node("1", "union", {})],
            [{"from": "0", "to": "1"}, {"from": "1", "to": "1"}],
        )
        with pytest.raises(ValueError, match="Cycle detected"):
            validator.validate(spec)

    @pytest.mark.test_id("UT-052")
    def test_indirect_cycle_raises(self, validator):
        spec = _spec(
            [
                _node("0", "fetch_internal", {"key": "raw"}),
                _node("1", "union", {}),
                _node("2"),
                _node("3"),
            ],
            [
                {"from": "0", "to": "1"},
                {"from": "1", "to": "2"},
                {"from": "2", "to": "3"},
                {"from": "3", "to": "1"},
            ],
        )
        with pytest.raises(ValueError, match="Cycle detected"):
            validator.validate(spec)

    @pytest.mark.test_id("UT-053")
    def test_valid_dag_passes(self, validator):
        spec = _spec(
            [_node("1", "fetch_internal", {"key": "raw"}), _node("2"), _node("3")],
            [{"from": "1", "to": "2"}, {"from": "1", "to": "3"}],
        )
        validator.validate(spec)


class TestSchema:
    @pytest.mark.test_id("UT-054")
    def test_unknown_column_reference_raises_with_node_id(self, validator):
        spec = _spec(
            [
                _node("src", "fetch_csv", {"path": "x.csv", "schema": {"a": "Int64"}}),
                _node("sel", "select", {"columns": ["ghost"]}),
            ],
            [{"from": "src", "to": "sel"}],
        )
        with pytest.raises(SchemaInferenceError) as excinfo:
            validator.validate(spec)
        assert excinfo.value.node_id == "sel"
        assert excinfo.value.node_type == "select"

    @pytest.mark.test_id("UT-055")
    def test_valid_schema_chain_passes(self, validator):
        spec = _spec(
            [
                _node("src", "fetch_csv", {"path": "x.csv", "schema": {"a": "Int64", "b": "String"}}),
                _node("sel", "select", {"columns": ["a"]}),
            ],
            [{"from": "src", "to": "sel"}],
        )
        validator.validate(spec)

    @pytest.mark.test_id("UT-056")
    def test_source_without_declared_schema_and_no_context_does_not_raise(self, validator):
        spec = _spec([_node("1", "fetch_internal", {"key": "raw"})], [])
        validator.validate(spec)
