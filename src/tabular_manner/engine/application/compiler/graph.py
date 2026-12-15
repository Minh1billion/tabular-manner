"""Runtime graph of nodes and the traversal that executes it."""

import threading
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass

from ...domain.models.operator import Operator
from ...domain.models.plan import Plan
from ..runtime.progress import LINEAGE_META_KEY, SOURCE_ROWS_KEY, TRACKER_META_KEY
from .fan_in import collect_fan_in


class NodeExecutionError(RuntimeError):
    """Raised when a node fails while running; keeps the original error."""

    def __init__(self, node_id: str, node_type: str, original: Exception):
        """Build the message and keep the details.

        Args:
            node_id (str): failing node
            node_type (str): its type key
            original (Exception): the underlying error

        Returns:
            None: nothing.
        """
        super().__init__(f"Node '{node_id}' ({node_type}) failed: {original}")
        self.node_id = node_id
        self.node_type = node_type
        self.original = original


@dataclass(frozen=True)
class TraversalStep:
    """Result of one finished node.

    Attributes:
        node_id (str): node that ran
        plan (Plan): its output
        next_ids (list[str]): nodes that receive the output
    """

    node_id: str
    plan: Plan
    next_ids: list[str]

    @property
    def is_leaf(self) -> bool:
        """Tell whether the branch ends here.

        Returns:
            bool: True when no node follows.
        """
        return not self.next_ids


def _track(node_id: str, sources: list[Plan], result: Plan, preserves_rows: bool = False) -> Plan:
    """Attach lineage and row counting to a node's output.

    Args:
        node_id (str): node that produced the result
        sources (list[Plan]): input plans
        result (Plan): output plan
        preserves_rows (bool): node keeps the row count, so it can share the upstream counter

    Returns:
        Plan: result with lineage (and a counting step) attached.
    """
    # The data is untouched (for example a sink), so no counter or lineage entry is added.
    if len(sources) == 1 and result.handle is sources[0].handle:
        return result
    # A node that can change the row count invalidates the source row counter, so a stale total is never reported.
    if not preserves_rows and any(source.meta.get(SOURCE_ROWS_KEY) for source in sources):
        result = result.with_meta(**{SOURCE_ROWS_KEY: None})
    upstream = (node for source in sources for node in source.meta.get(LINEAGE_META_KEY, ()))
    # dict.fromkeys drops duplicates but keeps the order of first appearance.
    lineage = (*dict.fromkeys(upstream), node_id)
    tracker = result.meta.get(TRACKER_META_KEY)
    if tracker is not None:
        previous = sources[0].meta.get(LINEAGE_META_KEY, ()) if len(sources) == 1 else ()
        # Row-preserving nodes reuse the previous node's counter instead of adding another counting step.
        if preserves_rows and previous:
            tracker.alias(node_id, previous[-1])
        else:
            result = result.with_handle(tracker.tap(result.handle, node_id))
    return result.with_meta(**{LINEAGE_META_KEY: lineage})


class Node:
    """A graph node: wraps an operator, its connections and, for fan-in nodes, the inputs waiting for the others."""

    DEFAULT_EXECUTION_SCOPE = "__no_execution_id__"

    def __init__(self, id: str, operator: Operator, in_degree: int = 1):
        """Create a node with no connections yet.

        Args:
            id (str): node id
            operator (Operator): the node logic
            in_degree (int): number of incoming connections

        Returns:
            None: nothing.
        """
        self.id = id
        self.operator = operator
        self.in_degree = in_degree
        self.out_ports: dict[str, list[str]] = {}
        self.in_slot_map: dict[str, str] = {}
        self._pending: dict[str, dict[str, list[Plan]]] = {}
        self._pending_lock = threading.Lock()

    def forward_streaming(self, source_id: str, plan: Plan) -> Iterator[dict]:
        """Run the operator on one arriving input.

        Args:
            source_id (str): node that sent it
            plan (Plan): the input

        Yields:
            dict[str, Any]: 'progress' items and a 'result' item with plan and next_ids; a fan-in node yields nothing
                until all inputs have arrived.
        """
        if not self.operator.fan_in:
            if not self.operator.supports_progress:
                result_plan, port = self.operator.forward(plan)
                result_plan = _track(self.id, [plan], result_plan, self.operator.preserves_rows)
                yield {"kind": "result", "plan": result_plan, "next_ids": self.out_ports.get(port, [])}
                return

            sub = self.operator.forward_streaming(plan)
            try:
                for item in sub:
                    if item["kind"] == "progress":
                        yield item
                    else:
                        yield {
                            "kind": "result",
                            "plan": item["plan"],
                            "next_ids": self.out_ports.get(item["port"], []),
                        }
            finally:
                sub.close()
            return

        # Waiting inputs are kept per execution id, so concurrent runs of one graph never mix their inputs.
        execution_id = plan.meta.get("execution_id", self.DEFAULT_EXECUTION_SCOPE)

        with self._pending_lock:
            arrivals = self._pending.setdefault(execution_id, {})
            ordered_plans = collect_fan_in(
                arrivals, source_id, plan, self.in_degree, self.operator.in_ports, self.in_slot_map
            )
            if ordered_plans is None:
                return
            del self._pending[execution_id]

        result_plan, port = self.operator.forward_many(ordered_plans)
        result_plan = _track(self.id, ordered_plans, result_plan)
        yield {"kind": "result", "plan": result_plan, "next_ids": self.out_ports.get(port, [])}


class Graph:
    """Compiled pipeline: its nodes and its entry points."""

    ENTRY_SOURCE = "__entry__"

    def __init__(self, nodes: dict[str, Node], entry_ids: tuple[str, ...]):
        """Keep the nodes and entries.

        Args:
            nodes (dict[str, Node]): nodes by id
            entry_ids (tuple[str, ...]): nodes without incoming connections

        Returns:
            None: nothing.
        """
        self.nodes = nodes
        self.entry_ids = entry_ids

    def traverse(
        self,
        initial_plan: Plan,
        max_steps: int | None = None,
    ) -> Iterator[tuple[str, str, TraversalStep | Plan | dict | None]]:
        """Run the graph breadth-first from its entry nodes.

        Args:
            initial_plan (Plan): plan given to every entry node
            max_steps (int | None): safety limit, defaults to the edge count plus the entry count

        Yields:
            tuple[str, str, TraversalStep | Plan | dict | None]: (kind, node_id, payload) where kind is 'started',
                'progress' or 'completed'; raises NodeExecutionError when a node fails and RuntimeError when the step
                limit is hit.
        """
        limit = max_steps if max_steps is not None else self._default_max_steps()
        frontier: deque[tuple[str, str, Plan]] = deque(
            (entry_id, self.ENTRY_SOURCE, initial_plan) for entry_id in self.entry_ids
        )
        steps = 0

        while frontier:
            # An acyclic graph needs at most one step per edge plus one per entry; hitting the limit means a cycle got
            # past validation.
            if steps >= limit:
                raise RuntimeError(
                    f"Execution exceeded max_steps={limit}; the graph likely contains a cycle "
                    "that bypassed Validator (e.g. built without going through Parser.from_json)."
                )

            node_id, source_id, current_plan = frontier.popleft()
            yield ("started", node_id, current_plan)

            node = self.nodes[node_id]
            result: tuple[Plan, list[str]] | None = None
            sub = node.forward_streaming(source_id, current_plan)
            try:
                for item in sub:
                    if item["kind"] == "progress":
                        yield ("progress", node_id, item)
                    else:
                        result = (item["plan"], item["next_ids"])
            except NodeExecutionError:
                raise
            except Exception as exc:
                raise NodeExecutionError(node_id, node.operator.type, exc) from exc
            finally:
                sub.close()
            steps += 1

            if result is None:
                continue

            latest, next_ids = result
            yield ("completed", node_id, TraversalStep(node_id=node_id, plan=latest, next_ids=next_ids))

            if next_ids:
                frontier.extend((nid, node_id, latest) for nid in next_ids)

    def _default_max_steps(self) -> int:
        """Upper bound on node runs for a graph without cycles.

        Returns:
            int: number of edges plus entry nodes.
        """
        total_edges = sum(len(ids) for node in self.nodes.values() for ids in node.out_ports.values())
        return total_edges + len(self.entry_ids)
