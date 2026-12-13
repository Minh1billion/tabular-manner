"""Run a pipeline in a child process so that cancelling can interrupt a blocking Polars call."""

import logging
import multiprocessing
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import replace
from typing import Any

from .api.events import build_event
from .infrastructure.tmp_journal import TmpJournal
from .lifecycle import EngineLifecycle, EngineSettings

logger = logging.getLogger(__name__)

_TERMINAL = ("completed", "failed", "cancelled")


def _child_main(conn, cancel_event, committing, lock, settings, kwargs) -> None:
    def commit_gate(revocable: bool) -> bool:
        with lock:
            if revocable and cancel_event.is_set():
                return False
            committing.value = 1
            return True

    lifecycle = EngineLifecycle(settings)
    try:
        engine = lifecycle.start()
        for event in engine.execution.execute(cancel_check=cancel_event.is_set, commit_gate=commit_gate, **kwargs):
            conn.send(event)
    except Exception as exc:
        conn.send(build_event("failed", error=str(exc), error_type=type(exc).__name__))
    finally:
        lifecycle.stop()
        conn.close()


def run_isolated(
    settings: EngineSettings,
    spec: dict[str, Any],
    bucket: str | None = None,
    cancel_check: Callable[[], bool] | None = None,
    track_progress: bool = True,
    cancel_grace: float = 1.0,
    poll_interval: float = 0.1,
) -> Iterator[dict[str, Any]]:
    """Like ``Execution.execute``, but kill the run if it ignores a cancel for ``cancel_grace`` seconds.

    The child builds its own engine from ``settings``: operators or backends registered at runtime in the
    calling process are not visible to it. Uses the ``spawn`` start method, so a script that calls this needs
    an ``if __name__ == "__main__":`` guard.
    """
    run_id = uuid.uuid4().hex
    child_settings = replace(settings, cleanup_interval=None, journal_scope=run_id)
    ctx = multiprocessing.get_context("spawn")
    receiver, sender = ctx.Pipe(duplex=False)
    cancel_event, lock = ctx.Event(), ctx.Lock()
    committing = ctx.Value("b", 0, lock=False)
    kwargs = {"spec": spec, "bucket": bucket, "track_progress": track_progress}
    proc = ctx.Process(
        target=_child_main,
        args=(sender, cancel_event, committing, lock, child_settings, kwargs),
        name=f"tm-run-{run_id}",
        daemon=True,
    )
    proc.start()
    sender.close()

    def kill_unless_committing() -> bool:
        # The child only takes the lock inside commit_gate, so it cannot be holding it once we kill it here.
        with lock:
            if committing.value:
                return False
            proc.kill()
            proc.join()
            return True

    execution_id: str | None = None
    processed, total = 0, None
    deadline: float | None = None
    terminal_seen = False
    try:
        while not terminal_seen:
            if cancel_check is not None and deadline is None and cancel_check():
                cancel_event.set()
                deadline = time.monotonic() + cancel_grace

            if deadline is not None and time.monotonic() >= deadline and kill_unless_committing():
                logger.warning("run %s did not stop within %ss of cancelling, killed it", run_id, cancel_grace)
                data = {"execution_id": execution_id, "processed": processed, "total": total, "forced": True}
                yield build_event("cancelled", data=data)
                return

            if not receiver.poll(poll_interval):
                continue
            try:
                event = receiver.recv()
            except (EOFError, OSError):
                break

            if event["event"] == "compiled":
                execution_id, total = event["data"]["execution_id"], event["data"]["node_count"]
            elif event["event"] == "node_completed":
                processed = event["processed"]
            terminal_seen = event["event"] in _TERMINAL
            yield event

        if not terminal_seen:
            proc.join()
            yield build_event(
                "failed", error=f"Run process exited with code {proc.exitcode}", error_type="ProcessCrashed"
            )
    finally:
        # Also reached when the caller stops iterating early.
        if proc.is_alive() and (terminal_seen or not kill_unless_committing()):
            while proc.is_alive():
                # Keep draining so a child that is still publishing cannot block on a full pipe.
                try:
                    if receiver.poll(poll_interval):
                        receiver.recv()
                except (EOFError, OSError):
                    proc.join()
        proc.join()
        receiver.close()
        TmpJournal(child_settings.journal_root / run_id).purge()
