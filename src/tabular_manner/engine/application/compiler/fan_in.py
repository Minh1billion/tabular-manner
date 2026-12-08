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
    arrivals.setdefault(source_id, []).append(item)
    if sum(map(len, arrivals.values())) < in_degree:
        return None
    if in_ports is not None:
        return [arrivals[in_slot_map[slot]][0] for slot in in_ports]
    return [value for key in sorted(arrivals) for value in arrivals[key]]
