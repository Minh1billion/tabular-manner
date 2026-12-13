import threading
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass

from ...domain.models.operator import Operator
from ...domain.models.plan import Plan
from ..runtime.progress import LINEAGE_META_KEY, SOURCE_ROWS_KEY, TRACKER_META_KEY
from .fan_in import collect_fan_in


class NodeExecutionError(RuntimeError):
    def __init__(self, node_id: str, node_type: str, original: Exception):
        super().__init__(f"Node '{node_id}' ({node_type}) failed: {original}")
        self.node_id = node_id
        self.node_type = node_type
        self.original = original


@dataclass(frozen=True)
class TraversalStep:
    node_id: str
    plan: Plan
    next_ids: list[str]

    @property
    def is_leaf(self) -> bool:
        return not self.next_ids


def _track(node_id: str, sources: list[Plan], result: Plan, preserves_rows: bool = False) -> Plan:
    if len(sources) == 1 and result.handle is sources[0].handle:
        return result
    if not preserves_rows and any(source.meta.get(SOURCE_ROWS_KEY) for source in sources):
        result = result.with_meta(**{SOURCE_ROWS_KEY: None})
    upstream = (node for source in sources for node in source.meta.get(LINEAGE_META_KEY, ()))
    lineage = (*dict.fromkeys(upstream), node_id)
    tracker = result.meta.get(TRACKER_META_KEY)
    if tracker is not None:
        previous = sources[0].meta.get(LINEAGE_META_KEY, ()) if len(sources) == 1 else ()
        if preserves_rows and previous:
            tracker.alias(node_id, previous[-1])
        else:
            result = result.with_handle(tracker.tap(result.handle, node_id))
    return result.with_meta(**{LINEAGE_META_KEY: lineage})


class Node:
    DEFAULT_EXECUTION_SCOPE = "__no_execution_id__"

    def __init__(self, id: str, operator: Operator, in_degree: int = 1):
        self.id = id
        self.operator = operator
        self.in_degree = in_degree
        self.out_ports: dict[str, list[str]] = {}
        self.in_slot_map: dict[str, str] = {}
        self._pending: dict[str, dict[str, list[Plan]]] = {}
        self._pending_lock = threading.Lock()

    def forward_streaming(self, source_id: str, plan: Plan) -> Iterator[dict]:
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
    ENTRY_SOURCE = "__entry__"

    def __init__(self, nodes: dict[str, Node], entry_ids: tuple[str, ...]):
        self.nodes = nodes
        self.entry_ids = entry_ids

    def _default_max_steps(self) -> int:
        total_edges = sum(len(ids) for node in self.nodes.values() for ids in node.out_ports.values())
        return total_edges + len(self.entry_ids)

    def traverse(
        self,
        initial_plan: Plan,
        max_steps: int | None = None,
    ) -> Iterator[tuple[str, str, TraversalStep | Plan | dict | None]]:
        limit = max_steps if max_steps is not None else self._default_max_steps()
        frontier: deque[tuple[str, str, Plan]] = deque(
            (entry_id, self.ENTRY_SOURCE, initial_plan) for entry_id in self.entry_ids
        )
        steps = 0

        while frontier:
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
