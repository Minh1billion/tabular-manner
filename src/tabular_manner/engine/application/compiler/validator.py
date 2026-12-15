"""Checks a pipeline spec for structure, wiring and schema errors before it runs."""

from collections import deque
from types import SimpleNamespace

from ...domain.models.operator import Operator
from ...domain.models.schema import Schema
from ..nodes.registry import NodeRegistry
from ..runtime.sandbox import Sandbox
from .graph import Graph
from .parser import Parser
from .schema_inference import SchemaInference, SchemaInferenceError


class NodeValidationError(ValueError):
    """Validation error tied to one node."""

    def __init__(self, node_id: str, node_type: str, message: str):
        """Keep the node details.

        Args:
            node_id (str): node with the problem
            node_type (str): its type key
            message (str): what is wrong

        Returns:
            None: nothing.
        """
        super().__init__(message)
        self.node_id = node_id
        self.node_type = node_type


class Validator:
    """Validates a pipeline spec in stages: structure, params, wiring and schemas."""

    def __init__(self, registry: NodeRegistry, sandbox: Sandbox, context_manager=None):
        """Keep the collaborators.

        Args:
            registry (NodeRegistry): node classes by type
            sandbox (Sandbox): expression checker
            context_manager (ContextManager | None): supplies resources that some nodes need during schema inference

        Returns:
            None: nothing.
        """
        self.registry = registry
        self.sandbox = sandbox
        self.context_manager = context_manager

    def validate(self, spec: dict) -> None:
        """Run every check on a spec.

        Args:
            spec (dict): pipeline JSON with 'nodes' and 'connections'

        Returns:
            None: nothing; raises NodeValidationError for the first node problem (all problems are in its `.errors`)
                or ValueError for a structural problem.
        """
        self._check_structure(spec)
        self._check_node_types(spec)
        self._check_connections(spec)
        self._check_has_entry(spec)
        self._check_no_cycles(spec)

        node_types = {n["id"]: n["type"] for n in spec["nodes"]}
        incoming_ids: dict[str, list[str]] = {n["id"]: [] for n in spec["nodes"]}
        for c in spec["connections"]:
            incoming_ids[c["to"]].append(c["from"])

        local_errors = self._collect_local_errors(spec)
        order = self._topological_order(spec)

        # Nodes with their own error, and everything downstream, skip schema inference so one mistake is not reported
        # again as many.
        blocked: set[str] = set()
        surfaced: list[dict] = []

        for node_id in order:
            if node_id in local_errors:
                surfaced.append(
                    {
                        "node_id": node_id,
                        "node_type": node_types[node_id],
                        "message": local_errors[node_id],
                        "exception": NodeValidationError(node_id, node_types[node_id], local_errors[node_id]),
                    }
                )
                blocked.add(node_id)
                continue
            if any(parent in blocked or parent in local_errors for parent in incoming_ids[node_id]):
                blocked.add(node_id)

        reduced = {
            "nodes": [n for n in spec["nodes"] if n["id"] not in blocked],
            "connections": [c for c in spec["connections"] if c["from"] not in blocked and c["to"] not in blocked],
        }

        if reduced["nodes"]:
            graph = Parser.from_json(reduced, self.registry, self.sandbox)
            if self.context_manager is not None:
                self.context_manager.inject(graph.nodes)
            surfaced.extend(self._infer_schema_errors(graph))

        if not surfaced:
            return

        errors = [{"node_id": e["node_id"], "node_type": e["node_type"], "message": e["message"]} for e in surfaced]
        exc = surfaced[0]["exception"]
        # The first exception carries every problem in `.errors`.
        exc.errors = errors
        raise exc

    def trace_schemas(self, spec: dict) -> dict[str, dict]:
        """Compute the input and output schema of every node, for display.

        Args:
            spec (dict): pipeline JSON

        Returns:
            dict[str, dict]: per node id, 'inputs' (schema by slot) and 'output' (schema, or None when it cannot be
                inferred).
        """
        self._check_structure(spec)
        self._check_node_types(spec)
        self._check_connections(spec)
        self._check_no_cycles(spec)

        node_by_id = {n["id"]: n for n in spec["nodes"]}
        incoming: dict[str, list[dict]] = {}
        for c in spec["connections"]:
            incoming.setdefault(c["to"], []).append(c)

        outputs: dict[str, Schema] = {}
        trace: dict[str, dict] = {}

        for node_id in self._topological_order(spec):
            node = node_by_id[node_id]
            conns = incoming.get(node_id, [])
            operator_cls = self.registry.get(node["type"])
            inputs = self._collect_inputs(operator_cls, conns, outputs)
            output = self._infer_output(node, operator_cls, inputs, bool(conns))
            if output is not None:
                outputs[node_id] = output
            trace[node_id] = {
                "inputs": {slot: schema.describe() for slot, schema in inputs.items()},
                "output": output.describe() if output is not None else None,
            }

        return trace

    def _check_structure(self, spec: dict) -> None:
        """Check that 'nodes' and 'connections' exist and node ids are unique.

        Args:
            spec (dict): pipeline JSON

        Returns:
            None: nothing; raises ValueError.
        """
        if "nodes" not in spec or "connections" not in spec:
            raise ValueError("Spec must contain 'nodes' and 'connections'")

        ids = [n["id"] for n in spec["nodes"]]
        if len(ids) != len(set(ids)):
            raise ValueError("Duplicate node ids found")

    def _check_node_types(self, spec: dict) -> None:
        """Check that every node type is registered.

        Args:
            spec (dict): pipeline JSON

        Returns:
            None: nothing; raises NodeValidationError whose `.errors` lists every unknown type.
        """
        unknown = [n for n in spec["nodes"] if n["type"] not in self.registry.keys()]
        if not unknown:
            return
        errors = [
            {
                "node_id": n["id"],
                "node_type": n["type"],
                "message": f"Unknown node type '{n['type']}' for node '{n['id']}'",
            }
            for n in unknown
        ]
        exc = NodeValidationError(errors[0]["node_id"], errors[0]["node_type"], errors[0]["message"])
        exc.errors = errors
        raise exc

    def _check_connections(self, spec: dict) -> None:
        """Check that connections only refer to existing nodes.

        Args:
            spec (dict): pipeline JSON

        Returns:
            None: nothing; raises ValueError.
        """
        id_set = {n["id"] for n in spec["nodes"]}
        for c in spec["connections"]:
            if c["from"] not in id_set:
                raise ValueError(f"Connection references unknown 'from' id '{c['from']}'")
            if c["to"] not in id_set:
                raise ValueError(f"Connection references unknown 'to' id '{c['to']}'")

    def _check_has_entry(self, spec: dict) -> None:
        """Check that at least one node has no incoming connection.

        Args:
            spec (dict): pipeline JSON

        Returns:
            None: nothing; raises ValueError.
        """
        incoming = {c["to"] for c in spec["connections"]}
        entry_candidates = [n["id"] for n in spec["nodes"] if n["id"] not in incoming]
        if not entry_candidates:
            raise ValueError("Expected at least one entry node, found none")

    def _check_no_cycles(self, spec: dict) -> None:
        """Detect cycles with an iterative depth-first search.

        Args:
            spec (dict): pipeline JSON

        Returns:
            None: nothing; raises ValueError that names the cycle.
        """
        adjacency: dict[str, list[str]] = {n["id"]: [] for n in spec["nodes"]}
        for c in spec["connections"]:
            adjacency[c["from"]].append(c["to"])

        # White is unvisited, gray is on the current path, black is finished; reaching a gray node means a cycle.
        WHITE, GRAY, BLACK = 0, 1, 2
        color = {node_id: WHITE for node_id in adjacency}

        for start_id in adjacency:
            if color[start_id] != WHITE:
                continue

            stack: list[tuple[str, list]] = [(start_id, iter(adjacency[start_id]))]
            path = [start_id]
            color[start_id] = GRAY

            while stack:
                node_id, neighbors = stack[-1]
                next_id = next(neighbors, None)

                if next_id is None:
                    color[node_id] = BLACK
                    path.pop()
                    stack.pop()
                    continue

                if color[next_id] == GRAY:
                    cycle = " -> ".join(path[path.index(next_id) :] + [next_id])
                    raise ValueError(f"Cycle detected in graph: {cycle}")
                if color[next_id] == WHITE:
                    color[next_id] = GRAY
                    path.append(next_id)
                    stack.append((next_id, iter(adjacency[next_id])))

    def _topological_order(self, spec: dict) -> list[str]:
        """Order node ids so that sources come before their targets (Kahn's algorithm).

        Args:
            spec (dict): pipeline JSON

        Returns:
            list[str]: node ids; nodes inside a cycle are left out.
        """
        in_degree: dict[str, int] = {n["id"]: 0 for n in spec["nodes"]}
        adjacency: dict[str, list[str]] = {n["id"]: [] for n in spec["nodes"]}
        for c in spec["connections"]:
            adjacency[c["from"]].append(c["to"])
            in_degree[c["to"]] += 1

        queue = deque(node_id for node_id, degree in in_degree.items() if degree == 0)
        order: list[str] = []
        while queue:
            node_id = queue.popleft()
            order.append(node_id)
            for next_id in adjacency[node_id]:
                in_degree[next_id] -= 1
                if in_degree[next_id] == 0:
                    queue.append(next_id)
        return order

    def _collect_local_errors(self, spec: dict) -> dict[str, str]:
        """Find errors visible from one node and its own connections.

        Args:
            spec (dict): pipeline JSON

        Returns:
            dict[str, str]: message by node id for invalid params, wrong number of inputs, missing 'into' slots or an
                unknown output port.
        """
        node_types = {n["id"]: n["type"] for n in spec["nodes"]}
        errors: dict[str, str] = {}
        operators: dict[str, object] = {}

        for n in spec["nodes"]:
            operator_cls = self.registry.get(n["type"])
            try:
                operators[n["id"]] = operator_cls(name=n.get("name"), sandbox=self.sandbox, **n.get("params", {}))
            except (ValueError, TypeError) as exc:
                errors[n["id"]] = f"Invalid params for node '{n['id']}': {exc}"

        incoming: dict[str, list[dict]] = {}
        for c in spec["connections"]:
            incoming.setdefault(c["to"], []).append(c)

        for node_id, conns in incoming.items():
            if node_id in errors:
                continue
            operator_cls = self.registry.get(node_types[node_id])
            count = len(conns)
            if operator_cls.fan_in:
                # Fan-in nodes (join, union) take exactly two inputs.
                if count != 2:
                    errors[node_id] = (
                        f"Fan-in node '{node_id}' of type '{node_types[node_id]}' must have "
                        f"exactly 2 incoming connections, found {count}"
                    )
                    continue
                if operator_cls.in_ports is not None:
                    slots = [c.get("into") for c in conns]
                    if sorted(s for s in slots if s is not None) != sorted(operator_cls.in_ports) or len(
                        set(slots)
                    ) != len(slots):
                        errors[node_id] = (
                            f"Fan-in node '{node_id}' of type '{node_types[node_id]}' requires each "
                            f"incoming connection to set 'into' to one of {operator_cls.in_ports} "
                            f"(no duplicates, no missing), got {slots}"
                        )
            elif count > 1:
                errors[node_id] = (
                    f"Node '{node_id}' of type '{node_types[node_id]}' has multiple incoming "
                    "connections but does not support fan-in"
                )

        for node_id, operator in operators.items():
            if node_id in errors:
                continue
            valid_ports = operator.valid_ports()
            for c in spec["connections"]:
                if c["from"] != node_id:
                    continue
                port = c.get("on", "out")
                if port not in valid_ports:
                    errors[node_id] = (
                        f"Connection from node '{node_id}' uses port '{port}', but valid ports are {valid_ports}"
                    )
                    break

        return errors

    def _infer_schema_errors(self, graph: Graph) -> list[dict]:
        """Run schema inference on a graph and collect the failures.

        Args:
            graph (Graph): graph built from the nodes that passed the local checks

        Returns:
            list[dict]: one entry per failing node with node_id, node_type, message and exception.
        """
        errors: list[dict] = []

        def collect(error: SchemaInferenceError, operator: Operator) -> None:
            """Record one schema error, unless the node needs resources the validator does not have.

            Args:
                error (SchemaInferenceError): failure of one node
                operator (Operator): operator of the failing node

            Returns:
                None: nothing; the error is added to the result list.
            """
            # Without a context manager, nodes that need resources cannot be inferred, so their errors are ignored.
            if self.context_manager is None and operator.context:
                return
            errors.append(
                {
                    "node_id": error.node_id,
                    "node_type": error.node_type,
                    "message": str(error),
                    "exception": error,
                }
            )

        SchemaInference().infer(graph, on_error=collect)
        return errors

    def _collect_inputs(self, operator_cls, conns: list[dict], outputs: dict[str, Schema]) -> dict[str, Schema]:
        """Gather the input schemas of one node.

        Args:
            operator_cls (type[Operator]): node class
            conns (list[dict]): incoming connections
            outputs (dict[str, Schema]): known output schema by node id

        Returns:
            dict[str, Schema]: input schema by slot: 'in' for single-input nodes, the 'into' name or source id for
                fan-in nodes.
        """
        inputs: dict[str, Schema] = {}
        if operator_cls.fan_in:
            for conn in conns:
                schema = outputs.get(conn["from"])
                if schema is None:
                    continue
                slot = conn.get("into") if operator_cls.in_ports is not None else conn["from"]
                if slot is None:
                    continue
                if operator_cls.in_ports is None and slot in inputs:
                    # Two unnamed inputs from the same source get different slot names.
                    slot = f"{slot}#2"
                inputs[slot] = schema
            return inputs
        if len(conns) == 1:
            schema = outputs.get(conns[0]["from"])
            if schema is not None:
                inputs["in"] = schema
        return inputs

    def _infer_output(self, node: dict, operator_cls, inputs: dict[str, Schema], has_incoming: bool) -> Schema | None:
        """Build the operator and infer its output schema; any failure gives None.

        Args:
            node (dict): node spec
            operator_cls (type[Operator]): node class
            inputs (dict[str, Schema]): input schema by slot
            has_incoming (bool): node has incoming connections

        Returns:
            Schema | None: output schema, or None when it cannot be inferred.
        """
        try:
            operator = operator_cls(name=node.get("name"), sandbox=self.sandbox, **node.get("params", {}))
            if self.context_manager is not None:
                self.context_manager.inject({node["id"]: SimpleNamespace(operator=operator)})

            if operator.fan_in:
                if operator.in_ports is not None:
                    if any(slot not in inputs for slot in operator.in_ports):
                        return None
                    ordered = [inputs[slot] for slot in operator.in_ports]
                else:
                    if len(inputs) < 2:
                        return None
                    ordered = [inputs[key] for key in sorted(inputs)]
                return operator.infer_schema_many(ordered)

            if not has_incoming:
                return operator.infer_schema()

            schema = inputs.get("in")
            if schema is None:
                return None
            return operator.infer_schema(schema)
        except Exception:
            return None
