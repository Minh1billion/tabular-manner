from datetime import datetime, timezone
from typing import Any


def build_event(name: str, **data: Any) -> dict[str, Any]:
    return {"event": name, "ts": datetime.now(timezone.utc).isoformat(), **data}


def build_failure(exc: Exception, **data: Any) -> dict[str, Any]:
    return build_event("failed", error=str(exc), error_type=type(exc).__name__, **data)
