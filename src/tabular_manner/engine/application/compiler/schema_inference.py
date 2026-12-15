"""Predicts the schema at every node without running any data."""

from collections import deque
from collections.abc import Callable

from ...domain.models.operator import Operator
from ...domain.models.schema import Schema
from .fan_in import collect_fan_in
from .graph import Graph


class SchemaInferenceError(RuntimeError):
    """Raised when a node cannot work out its output schema."""

    def __init__(self, node_id: str, node_type: str, original: Exception):
        """Build the message and keep the details.

        Args:
            node_id (str): failing node
            node_type (str): its type key
            original (Exception): the underlying error

        Returns:
            None: nothing.
        """
        super().__init__(f"Node '{node_id}' ({node_type}) failed schema inference: {original}")
        self.node_id = node_id
        self.node_type = node_type
        self.original = original


class SchemaInference:
    """Walks the graph in order and asks each node for its output schema."""

    def infer(
        self,
        graph: Graph,
        on_error: Callable[[SchemaInferenceError, Operator], None] | None = None,
    ) -> dict[str, Schema]:
        """Infer the output schema of every reachable node.

        Args:
            graph (Graph): compiled pipeline
            on_error (Callable[[SchemaInferenceError, Operator], None] | None): called for a failing node instead of
                raising, and that branch is then skipped

        Returns:
            dict[str, Schema]: output schema by node id; raises SchemaInferenceError when on_error is not given.
        """
        schemas: dict[str, Schema] = {}
        pending: dict[str, dict[str, list[Schema]]] = {}
        frontier: deque[tuple[str, str, Schema | None]] = deque(
            (entry_id, Graph.ENTRY_SOURCE, None) for entry_id in graph.entry_ids
        )

        while frontier:
            node_id, source_id, incoming_schema = frontier.popleft()
            node = graph.nodes[node_id]
            operator = node.operator

            try:
                if not operator.fan_in:
                    schema = (
                        # Source nodes have no input schema.
                        operator.infer_schema() if incoming_schema is None else operator.infer_schema(incoming_schema)
                    )
                else:
                    arrivals = pending.setdefault(node_id, {})
                    ordered = collect_fan_in(
                        arrivals, source_id, incoming_schema, node.in_degree, operator.in_ports, node.in_slot_map
                    )
                    # A fan-in node still waits for its other input; the other branch will reach it again.
                    if ordered is None:
                        continue
                    del pending[node_id]
                    schema = operator.infer_schema_many(ordered)
            except Exception as exc:
                error = SchemaInferenceError(node_id, operator.type, exc)
                if on_error is None:
                    raise error from exc
                on_error(error, operator)
                continue

            schemas[node_id] = schema
            for next_ids in node.out_ports.values():
                for next_id in next_ids:
                    frontier.append((next_id, node_id, schema))

        return schemas
