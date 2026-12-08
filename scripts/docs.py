import json
import sys
from pathlib import Path

import polars as pl

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "src"))

from tabular_manner.engine.application.nodes.registry import NodeRegistry
from tabular_manner.engine.application.runtime.sandbox import Sandbox

NUM = {"item": ["a", "b", "c", "a"], "price": [4.256, None, 9.1, 4.256], "qty": [2, 3, -1, 2]}
TXT = {"name": ["  an ", "BINH "], "email": ["an@x.com", "binh@y.org"]}
TABLES = {
    "num": NUM,
    "txt": TXT,
    "date": {"joined": ["2024-01-05", "2024-03-15"]},
    "list": {"name": ["An", "Binh"], "tags": [["a", "b"], ["c"]]},
    "left": {"id": [1, 2, 3], "name": ["An", "Binh", "Chi"]},
    "right": {"id": [1, 2, 4], "city": ["HCM", "HN", "DN"]},
    "u1": {"id": [1, 2], "name": ["An", "Binh"]},
    "u2": {"id": [3], "name": ["Chi"]},
}
# type: (description, example params, input table, second input table)
EX = {
    "abs": ("Turn negative numbers into positive ones.", {"columns": ["qty"]}, "num"),
    "add_row_index": ("Add a counter column that numbers each row.", {"index_name": "row", "offset": 1}, "num"),
    "bin": (
        "Group numbers into labelled ranges.",
        {"column": "price", "breaks": [5.0], "labels": ["low", "high"], "output_column": "band"},
        "num",
    ),
    "cast": ("Change the data type of columns.", {"types": {"qty": "String"}}, "num"),
    "clip": ("Limit numbers to a minimum and maximum.", {"columns": ["qty"], "lower": 0.0, "upper": 2.0}, "num"),
    "cumulative_sum": ("Running total down the column.", {"columns": ["qty"]}, "num"),
    "date_part": (
        "Pull the year, month, day... out of a date.",
        {"column": "joined", "part": "month", "output_column": "month"},
        "date_d",
    ),
    "derive": (
        "Create a new column from an expression.",
        {"column": "total", "expression": "pl.col('price') * pl.col('qty')"},
        "num",
    ),
    "drop": ("Remove columns.", {"columns": ["qty"]}, "num"),
    "drop_duplicates": ("Remove repeated rows.", {"subset": ["item"], "keep": "first"}, "num"),
    "drop_nulls": ("Remove rows that have missing values.", {"columns": ["price"]}, "num"),
    "explode": ("Turn each list item into its own row.", {"columns": ["tags"]}, "list"),
    "extract_regex": (
        "Capture part of a text with a pattern.",
        {"column": "email", "pattern": "@(.+)$", "group": 1, "output_column": "domain"},
        "txt",
    ),
    "fetch_arrow": ("Read an Arrow file.", {"path": "data/in.arrow"}, None),
    "fetch_csv": ("Read a CSV file.", {"path": "data/in.csv", "separator": ","}, None),
    "fetch_internal": ("Read a dataset saved in the engine.", {"key": "raw"}, None),
    "fetch_parquet": ("Read a Parquet file.", {"path": "data/in.parquet"}, None),
    "fetch_postgres": ("Read a PostgreSQL table.", {"dsn": "postgresql://user:pw@host/db", "table": "users"}, None),
    "fetch_s3": ("Read a file from S3.", {"bucket": "my-bucket", "key": "in.parquet", "format": "parquet"}, None),
    "fill_backward": ("Fill gaps with the next value below.", {"columns": ["price"]}, "num"),
    "fill_forward": ("Fill gaps with the last value above.", {"columns": ["price"]}, "num"),
    "fill_mean": ("Fill gaps with the column average.", {"columns": ["price"]}, "num"),
    "fill_null": ("Fill gaps with a fixed value.", {"columns": ["price"], "value": 0}, "num"),
    "filter": ("Keep rows that match a condition.", {"expression": "pl.col('qty') > 0"}, "num"),
    "group_by": ("Summarise rows per group.", {"by": ["item"], "aggregations": {"qty": "sum"}}, "num"),
    "head": ("Keep the first rows.", {"n": 2}, "num"),
    "join": ("Combine two tables on matching columns.", {"on": ["id"], "how": "left"}, "left", "right"),
    "limit": ("Keep at most n rows.", {"n": 2}, "num"),
    "log": ("Logarithm of numbers.", {"columns": ["price"], "base": 10.0}, "num"),
    "map_values": (
        "Replace values using a lookup.",
        {"column": "item", "mapping": {"a": "Apple", "b": "Banana"}, "default": "Other"},
        "num",
    ),
    "minmax_normalize": ("Rescale numbers to the range 0 to 1.", {"columns": ["qty"]}, "num"),
    "parse_date": ("Turn text into dates.", {"columns": ["joined"], "format": "%Y-%m-%d"}, "date"),
    "power": ("Raise numbers to a power.", {"columns": ["qty"], "exponent": 2.0}, "num"),
    "push_arrow": ("Write an Arrow file.", {"path": "out/result.arrow"}, None),
    "push_csv": ("Write a CSV file.", {"path": "out/result.csv"}, None),
    "push_internal": ("Save the result inside the engine.", {"key": "clean"}, None),
    "push_parquet": ("Write a Parquet file.", {"path": "out/result.parquet"}, None),
    "push_postgres": (
        "Write to a PostgreSQL table.",
        {"dsn": "postgresql://user:pw@host/db", "table": "result", "if_table_exists": "append"},
        None,
    ),
    "rank": ("Rank rows by a column.", {"columns": ["qty"], "method": "dense", "descending": True}, "num"),
    "rename": ("Rename columns.", {"mapping": {"qty": "quantity"}}, "num"),
    "round": ("Round numbers.", {"columns": ["price"], "decimals": 1}, "num"),
    "select": ("Keep only the columns you list.", {"columns": ["item", "qty"]}, "num"),
    "shift": ("Move values up or down by n rows.", {"columns": ["qty"], "n": 1}, "num"),
    "sort": ("Order rows by one or more columns.", {"by": ["qty"], "descending": True}, "num"),
    "sqrt": ("Square root of numbers.", {"columns": ["price"]}, "num"),
    "str_case": ("Change text to upper, lower or title case.", {"columns": ["name"], "case": "upper"}, "txt"),
    "str_replace": (
        "Replace text inside a column.",
        {"columns": ["email"], "pattern": "@", "value": " at ", "literal": True},
        "txt",
    ),
    "str_strip": ("Trim whitespace from text.", {"columns": ["name"]}, "txt"),
    "tail": ("Keep the last rows.", {"n": 2}, "num"),
    "union": ("Stack two tables with the same columns.", {"how": "vertical"}, "u1", "u2"),
    "unpivot": (
        "Turn columns into rows.",
        {"index": ["item"], "on": ["price", "qty"], "variable_name": "metric", "value_name": "value"},
        "num",
    ),
    "zscore_normalize": ("Rescale numbers by mean and spread.", {"columns": ["qty"]}, "num"),
}


def table(lf):
    df = lf.collect()
    rows = [
        [round(v, 3) if isinstance(v, float) else (str(v) if hasattr(v, "isoformat") else v) for v in r]
        for r in df.rows()
    ]
    return {"cols": df.columns, "rows": rows}


def frame(key):
    if key == "date_d":
        return pl.DataFrame(TABLES["date"]).with_columns(pl.col("joined").str.to_date()).lazy()
    return pl.DataFrame(TABLES[key]).lazy()


def tname(spec):
    return f"list[{spec[1].__name__}]" if isinstance(spec, tuple) else spec.__name__


nodes = []
for key, cls in sorted(NodeRegistry._builtin_registry.items()):
    e = EX[key]
    node = {
        "type": key,
        "label": cls.label or key,
        "category": cls.category,
        "desc": e[0],
        "params": e[1],
        "required": {k: tname(v) for k, v in cls.required.items()},
        "optional": {k: [tname(v[0]), v[1]] for k, v in cls.optional.items() if k != "schema"},
        "in": list(cls.in_ports)
        if cls.in_ports
        else (["in", "in"] if cls.fan_in else ([] if key.startswith("fetch") else ["in"])),
        "out": list(cls.ports) if cls.ports else ([] if key.startswith("push") else ["out"]),
    }
    if e[2]:
        try:
            op = cls(sandbox=Sandbox(), **e[1])
            ins = [frame(e[2])] + ([frame(e[3])] if len(e) > 3 else [])
            out = op._combine(ins) if cls.fan_in else op._apply(ins[0])
            node["example"] = {"in": [table(f) for f in ins], "out": table(out)}
        except Exception as ex:
            print("FAILED", key, type(ex).__name__, str(ex)[:90])
    nodes.append(node)

out = root / "docs" / "assets" / "nodes.json"
out.write_text(json.dumps(nodes, indent=1))
print(f"{len(nodes)} nodes, {sum('example' in n for n in nodes)} with examples -> {out}")
