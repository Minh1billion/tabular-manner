<div align="center">

<img src="https://raw.githubusercontent.com/Minh1billion/tabular-manner/main/logo.svg" alt="Tabular Manner" width="120">

# Tabular Manner

An embeddable Python engine that runs tabular data pipelines described as JSON graphs, powered by [Polars](https://pola.rs/).

[![PyPI](https://img.shields.io/pypi/v/tabular-manner)](https://pypi.org/project/tabular-manner/)
[![Python](https://img.shields.io/pypi/pyversions/tabular-manner)](https://pypi.org/project/tabular-manner/)
[![CI](https://github.com/Minh1billion/tabular-manner/actions/workflows/ci.yml/badge.svg)](https://github.com/Minh1billion/tabular-manner/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-green)](https://github.com/Minh1billion/tabular-manner/blob/main/LICENSE)

[Documentation](https://minh1billion.github.io/tabular-manner/) · [PyPI](https://pypi.org/project/tabular-manner/) · [Tabular Hub](https://github.com/Minh1billion/tabular-hub)

</div>

## Table of Contents

- [Features](#features)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [How It Works](#how-it-works)
- [Pipelines](#pipelines)
- [Nodes](#nodes)
- [Storage and I/O](#storage-and-io)
- [Architecture](#architecture)
- [Documentation](#documentation)
- [Contributing](#contributing)
- [License](#license)

## Features

- **Pipelines as data.** Describe a workflow in JSON, so it is easy to generate, store and edit from any UI.
- **Checks before running.** Catch wiring, parameter and column errors before any output is written.
- **Lazy execution.** Build on Polars lazy frames and compute only when a result is needed.
- **Live events.** Follow progress, handle failures and cancel runs through one event stream.
- **Custom nodes.** Add column transforms as sandboxed expressions, without running arbitrary Python.
- **Embeddable.** Use it inside a script, service or application, with local or S3 storage.

## Installation

Requires Python 3.11 or newer.

```bash
pip install tabular-manner
```

PostgreSQL nodes need the `postgres` extra:

```bash
pip install "tabular-manner[postgres]"
```

## Quick Start

```python
from pathlib import Path

from tabular_manner.engine import build_engine

Path("orders.csv").write_text("customer_id,amount\n1,120\n2,-30\n1,80\n")

spec = {
    "nodes": [
        {"id": "load", "type": "fetch_csv", "params": {"path": "orders.csv"}},
        {"id": "clean", "type": "filter", "params": {"expression": "df.amount > 0"}},
        {"id": "save", "type": "push_csv", "params": {"path": "clean_orders.csv"}},
    ],
    "connections": [
        {"from": "load", "to": "clean"},
        {"from": "clean", "to": "save"},
    ],
}

engine = build_engine()

for event in engine.execution.execute(spec=spec):
    print(event["event"], event.get("node_id", ""), event.get("error", ""))
```

The run ends with a `completed`, `failed` or `cancelled` event, and `clean_orders.csv` holds the two positive orders.

## How It Works

<img src="https://raw.githubusercontent.com/Minh1billion/tabular-manner/main/docs/diagrams/execution-flow.svg" alt="Execution flow" width="100%">

Operations return a generator, so work advances as you iterate over its events. Pass `cancel_check` to stop a run:

```python
events = engine.execution.execute(spec=spec, cancel_check=lambda: False)
```

To check a pipeline without running it:

```python
for event in engine.execution.validate(spec):
    for error in event.get("errors", []):
        print(error["node_id"], error["message"])
```

<details>
<summary><b>Execution loop</b></summary>
<br>
<img src="https://raw.githubusercontent.com/Minh1billion/tabular-manner/main/docs/diagrams/execution-loop.svg" alt="Execution loop" width="100%">
</details>

<details>
<summary><b>Schema inference</b></summary>
<br>
<img src="https://raw.githubusercontent.com/Minh1billion/tabular-manner/main/docs/diagrams/schema-inference.svg" alt="Schema inference" width="100%">
</details>

### Interrupting a blocking step

`execute` cancels cooperatively: it checks `cancel_check` between steps and before publishing outputs, but it cannot interrupt a Polars call that is already running. `run_isolated` runs the pipeline in a child process and kills it if it does not stop within `cancel_grace` seconds:

```python
from tabular_manner.engine.isolation import run_isolated
from tabular_manner.engine.lifecycle import EngineSettings

if __name__ == "__main__":
    for event in run_isolated(EngineSettings(), spec, cancel_check=lambda: False, cancel_grace=1.0):
        print(event["event"])
```

### Running out of memory

Polars can spill sorts, group-bys, joins and window functions to disk instead of failing when a run needs more memory than it may use. `run_isolated` turns this on when `EngineSettings` has a budget:

```python
EngineSettings(
    memory_budget_bytes=512 * 1024**2,  # Polars starts spilling at this much memory
    disk_budget_bytes=4 * 1024**3,  # the run fails once it has spilled more than this
)
```

Spill files go to `<storage_root>/.spill/<run id>/` and are removed when the run ends; folders left by a killed process are removed by the stale cleaner. The budget is not a hard limit: Polars can use somewhat more than the memory budget, so set it clearly below the limit you enforce on the process. Some steps do not spill (for example `drop_duplicates`, which keeps the row order). Polars reads these settings when it is imported, so they only apply to the child process of `run_isolated`, not to `execute` in your own process.

Rows already written to a database cannot be rolled back by cancelling. A killed run can leave temporary files or incomplete S3 uploads; `EngineLifecycle` removes those older than `cleanup_min_age`. Uploads to S3 buckets other than the engine's own are not swept, so set an `AbortIncompleteMultipartUpload` lifecycle rule on them.

## Pipelines

A pipeline has `nodes` (`id`, `type`, `params`) and `connections` (`from`, `to`). It needs at least one source and no cycles. Branch by connecting one node to several others. A `join` names its inputs with `into`.

<img src="https://raw.githubusercontent.com/Minh1billion/tabular-manner/main/docs/diagrams/pipeline-graph.svg" alt="Pipeline graph" width="100%">

<details>
<summary><b>JSON for this graph</b></summary>

```json
{
  "nodes": [
    { "id": "orders", "type": "fetch_csv", "params": { "path": "orders.csv" } },
    { "id": "customers", "type": "fetch_csv", "params": { "path": "customers.csv" } },
    { "id": "clean", "type": "filter", "params": { "expression": "df.amount > 0" } },
    { "id": "match", "type": "join", "params": { "on": ["customer_id"] } },
    { "id": "revenue", "type": "group_by", "params": { "by": ["region"], "aggregations": { "amount": "sum" } } },
    { "id": "report", "type": "push_parquet", "params": { "path": "report.parquet" } },
    { "id": "details", "type": "push_csv", "params": { "path": "details.csv" } }
  ],
  "connections": [
    { "from": "orders", "to": "clean" },
    { "from": "clean", "to": "match", "into": "left" },
    { "from": "customers", "to": "match", "into": "right" },
    { "from": "match", "to": "revenue" },
    { "from": "revenue", "to": "report" },
    { "from": "match", "to": "details" }
  ]
}
```

</details>

More examples are in [`samples/json`](https://github.com/Minh1billion/tabular-manner/tree/main/samples/json).

## Nodes

| Group | Node types |
|---|---|
| Sources | `fetch_csv`, `fetch_parquet`, `fetch_arrow`, `fetch_s3`, `fetch_postgres`, `fetch_internal` |
| Rows and columns | `select`, `drop`, `rename`, `cast`, `filter`, `derive`, `sort`, `limit`, `head`, `tail`, `drop_duplicates`, `add_row_index` |
| Missing values | `drop_nulls`, `fill_null`, `fill_mean`, `fill_forward`, `fill_backward` |
| Numeric | `abs`, `round`, `clip`, `sqrt`, `power`, `log`, `rank`, `bin`, `cumulative_sum`, `shift`, `zscore_normalize`, `minmax_normalize` |
| Text and dates | `str_case`, `str_strip`, `str_replace`, `extract_regex`, `parse_date`, `date_part` |
| Reshape and combine | `group_by`, `explode`, `unpivot`, `map_values`, `join`, `union` |
| Sinks | `push_csv`, `push_parquet`, `push_arrow`, `push_postgres`, `push_internal` |

A custom node is an expression over `value`, applied to the columns you choose:

```python
for event in engine.node_library.register_transform(name="discount", expression="value * 0.9"):
    print(event["event"])
```

```json
{ "id": "sale", "type": "discount", "params": { "columns": ["amount"] } }
```

Expressions are checked against an allow-list and never passed to Python's `eval`. Custom names cannot reuse built-in names.

## Storage and I/O

Datasets shared between pipelines are stored as Parquet. Import one, then read it with `fetch_internal`:

```python
for event in engine.data_resource.import_source("orders", "file", {"path": "orders.csv"}):
    print(event["event"])
```

Data is stored under `.tm` by default. To use S3 or an S3-compatible service:

```python
from tabular_manner.engine import build_engine
from tabular_manner.engine.application.storage.object_storage import ObjectStorage

engine = build_engine(object_storage=ObjectStorage(backend="s3", s3_bucket_name="my-bucket"))
```

Most operations also accept a `bucket` argument, which isolates datasets and custom nodes per workspace.

## Architecture

<img src="https://raw.githubusercontent.com/Minh1billion/tabular-manner/main/docs/diagrams/modules.svg" alt="Module interaction" width="100%">

## Documentation

- [Phân tích dự án bằng tiếng Việt](https://minh1billion.github.io/tabular-manner/project-analysis.html)
- [API and node reference](https://minh1billion.github.io/tabular-manner/)
- [Tabular Hub](https://github.com/Minh1billion/tabular-hub), a visual workflow builder built on this engine

## Contributing

Issues and pull requests are welcome. For larger changes, please [open an issue](https://github.com/Minh1billion/tabular-manner/issues) first.

```bash
git clone https://github.com/Minh1billion/tabular-manner.git
cd tabular-manner
uv sync --dev
uv run pytest tests
uv run ruff check .
uv run ruff format --check .
```

### Test IDs

Every test has a short, stable ID: `UT-nnn` for unit tests and `IT-nnn` for integration tests, set with a marker above the test function, for example `@pytest.mark.test_id("IT-015")`. One ID belongs to one test function (the cases of a parametrized function share it). IDs are never reused or renumbered; a new test takes the next free number of its prefix. The Tabular Hub repository uses the same scheme (`WB-`, `TC_`, `E2E-`, `PF-`, `UI-`), and its `tests/list_ids.py` lists the IDs of both repositories.

## License

[MIT](https://github.com/Minh1billion/tabular-manner/blob/main/LICENSE)
