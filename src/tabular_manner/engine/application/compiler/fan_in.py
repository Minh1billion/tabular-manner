"""Collects the inputs of a node that has several incoming connections."""

from typing import TypeVar

T = TypeVar("T")


def collect_fan_in(
    arrivals: dict[str, list[T]],
    source_id: str,
    item: T,
    in_degree: int,
    in_ports: tuple[str, ...] | None,
    in_slot_map: dict[str, str],
) -> list[T] | None:
    """Record one arriving input and return all inputs once every connection has delivered.

    Args:
        arrivals (dict[str, list[T]]): inputs received so far by source node id, updated in place
        source_id (str): node that sent this input
        item (T): the input, a Plan or a Schema
        in_degree (int): number of incoming connections
        in_ports (tuple[str, ...] | None): named input slots in the order the node expects
        in_slot_map (dict[str, str]): source node id by slot name

    Returns:
        list[T] | None: inputs in the node's order, or None while some are still missing.
    """
    arrivals.setdefault(source_id, []).append(item)
    # Counts every input, so two edges from the same source count twice.
    if sum(map(len, arrivals.values())) < in_degree:
        return None
    # Named slots (such as left/right of a join) fix the order; otherwise inputs are ordered by source id to stay
    # deterministic.
    if in_ports is not None:
        return [arrivals[in_slot_map[slot]][0] for slot in in_ports]
    return [value for key in sorted(arrivals) for value in arrivals[key]]
