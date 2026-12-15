"""Builders for the event dicts that every API generator yields."""

from datetime import datetime, timezone
from typing import Any


def build_event(name: str, **data: Any) -> dict[str, Any]:
    """Create an event dict.

    Args:
        name (str): event name such as 'completed'
        **data (Any): extra fields merged into the event

    Returns:
        dict[str, Any]: event with 'event', a UTC timestamp 'ts' and the extra fields.
    """
    return {"event": name, "ts": datetime.now(timezone.utc).isoformat(), **data}


def build_failure(exc: Exception, **data: Any) -> dict[str, Any]:
    """Create a 'failed' event from an exception.

    Args:
        exc (Exception): the error
        **data (Any): extra fields merged into the event

    Returns:
        dict[str, Any]: 'failed' event with the error message and error type name.
    """
    return build_event("failed", error=str(exc), error_type=type(exc).__name__, **data)
