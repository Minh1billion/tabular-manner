import json
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "src"))

from tabular_manner.engine.application.nodes.registry import NodeRegistry
from tabular_manner.engine.application.nodes.custom_node_service import LibraryService

def tname(spec):
    return f"list[{spec[1].__name__}]" if isinstance(spec, tuple) else spec.__name__

nodes = []
for key, cls in sorted(NodeRegistry._builtin_registry.items()):
    nodes.append({
        "type": key,
        "label": cls.label or key,
        "category": cls.category,
        "required": {k: tname(v) for k, v in cls.required.items()},
        "optional": {k: tname(v[0]) for k, v in cls.optional.items() if k != "schema"},
        "in": list(cls.in_ports) if cls.in_ports else (["in", "in"] if cls.fan_in else ([] if cls.category == "io" and not cls.context.__contains__("writer_factory") and key.startswith("fetch") else ["in"])),
        "out": list(cls.ports) if cls.ports else ([] if key.startswith("push") else ["out"]),
        "progress": cls.supports_progress,
    })

out = root / "docs" / "assets" / "nodes.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(nodes, indent=1))
print(f"{len(nodes)} nodes -> {out}")
