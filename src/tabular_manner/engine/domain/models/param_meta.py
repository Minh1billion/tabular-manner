"""Helpers that describe each node parameter (kind, dtype group, scope) so a UI can render the right input."""

from collections.abc import Iterable
from typing import Any

DTYPE_NAMES = (
    "Int8",
    "Int16",
    "Int32",
    "Int64",
    "UInt8",
    "UInt16",
    "UInt32",
    "UInt64",
    "Float32",
    "Float64",
    "Boolean",
    "String",
    "Date",
    "Datetime",
    "Time",
    "Duration",
)


def _column_meta(kind: str, dtype: str | None, scope: str | None) -> dict[str, Any]:
    """Build the metadata dict of a column-type param.

    Args:
        kind (str): 'column' or 'columns'
        dtype (str | None): required dtype group such as 'numeric'
        scope (str | None): where the columns come from, e.g. 'common' for columns present in both join inputs

    Returns:
        dict[str, Any]: metadata with only the keys that were set.
    """
    meta: dict[str, Any] = {"kind": kind}
    if dtype:
        meta["dtype"] = dtype
    if scope:
        meta["scope"] = scope
    return meta


def column(dtype: str | None = None, scope: str | None = None) -> dict[str, Any]:
    """Meta for a param that names one column.

    Args:
        dtype (str | None): limit to a dtype group ('numeric', 'string', 'temporal', 'boolean')
        scope (str | None): column source such as 'common'

    Returns:
        dict[str, Any]: metadata dict.
    """
    return _column_meta("column", dtype, scope)


def columns(dtype: str | None = None, scope: str | None = None) -> dict[str, Any]:
    """Meta for a param that names a list of columns.

    Args:
        dtype (str | None): limit to a dtype group
        scope (str | None): column source such as 'common'

    Returns:
        dict[str, Any]: metadata dict.
    """
    return _column_meta("columns", dtype, scope)


def enum(options: Iterable[str]) -> dict[str, Any]:
    """Meta for a param with a fixed set of choices.

    Args:
        options (Iterable[str]): allowed values

    Returns:
        dict[str, Any]: metadata dict.
    """
    return {"kind": "enum", "options": list(options)}


def number(minimum: float | None = None) -> dict[str, Any]:
    """Meta for a numeric param.

    Args:
        minimum (float | None): lowest allowed value, if any

    Returns:
        dict[str, Any]: metadata dict.
    """
    meta: dict[str, Any] = {"kind": "number"}
    if minimum is not None:
        meta["min"] = minimum
    return meta


def text() -> dict[str, Any]:
    """Meta for a free-text param.

    Returns:
        dict[str, Any]: metadata dict.
    """
    return {"kind": "text"}


def mapping(key: dict[str, Any], value: dict[str, Any]) -> dict[str, Any]:
    """Meta for a dict param.

    Args:
        key (dict[str, Any]): meta describing the keys
        value (dict[str, Any]): meta describing the values

    Returns:
        dict[str, Any]: metadata dict.
    """
    return {"kind": "map", "key": key, "value": value}


def value_like(source: str) -> dict[str, Any]:
    """Meta for a literal value whose type follows another param.

    Args:
        source (str): name of the param it follows, e.g. 'column'

    Returns:
        dict[str, Any]: metadata dict.
    """
    return {"kind": "value", "like": source}


def resource() -> dict[str, Any]:
    """Meta for a param that names a stored resource.

    Returns:
        dict[str, Any]: metadata dict.
    """
    return {"kind": "resource"}
