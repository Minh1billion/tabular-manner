"""Builds a runtime Graph from pipeline JSON."""

from ..nodes.registry import NodeRegistry
from ..runtime.sandbox import Sandbox
from .graph import Graph, Node


class Parser:
    """Turns a validated pipeline spec into a Graph."""

    @classmethod
    def from_json(cls, spec: dict, registry: NodeRegistry, sandbox: Sandbox) -> Graph:
        """Create the nodes and wire their connections.

        Args:
            spec (dict): pipeline JSON with 'nodes' and 'connections'
            registry (NodeRegistry): node classes by type
            sandbox (Sandbox): expression checker given to every node

        Returns:
            Graph: runtime graph; raises ValueError when there is no entry node.
        """
        incoming_counts: dict[str, int] = {}
        for conn in spec["connections"]:
            incoming_counts[conn["to"]] = incoming_counts.get(conn["to"], 0) + 1

        nodes: dict[str, Node] = {}
        for n in spec["nodes"]:
            operator_cls = registry.get(n["type"])
            operator = operator_cls(name=n.get("name"), sandbox=sandbox, **n.get("params", {}))
            # Entry nodes have no incoming edge but still wait for one input (the initial plan), so the minimum is 1.
            in_degree = incoming_counts.get(n["id"], 0) or 1
            nodes[n["id"]] = Node(id=n["id"], operator=operator, in_degree=in_degree)

        for conn in spec["connections"]:
            # 'on' picks the output port of the source that feeds this edge.
            port = conn.get("on", "out")
            nodes[conn["from"]].out_ports.setdefault(port, []).append(conn["to"])

            # 'into' names the input slot (for example left or right) that this source fills.
            into = conn.get("into")
            if into is not None:
                nodes[conn["to"]].in_slot_map[into] = conn["from"]

        incoming = {c["to"] for c in spec["connections"]}
        entry_candidates = [n["id"] for n in spec["nodes"] if n["id"] not in incoming]
        if not entry_candidates:
            raise ValueError("Expected at least one entry node, found none")
        entry_ids = tuple(entry_candidates)

        return Graph(nodes, entry_ids)
