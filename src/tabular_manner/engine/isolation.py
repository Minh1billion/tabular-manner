"""Run a pipeline in a child process so that cancelling can stop even a blocking Polars call."""

import logging
import multiprocessing
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import replace
from typing import Any

from .api.events import build_event
from .infrastructure.spill import SpillArea
from .infrastructure.tmp_journal import TmpJournal
from .lifecycle import EngineLifecycle, EngineSettings

logger = logging.getLogger(__name__)

_TERMINAL = ("completed", "failed", "cancelled")


def _child_main(conn, cancel_event, committing, lock, settings, kwargs) -> None:
    """Entry point of the child process: start an engine, run the pipeline and send every event to the parent.

    Args:
        conn (Connection): pipe end used to send events
        cancel_event (Event): set by the parent to request a cancel
        committing (Value): set to 1 once the child starts publishing outputs
        lock (Lock): guards the cancel-or-commit decision
        settings (EngineSettings): engine configuration
        kwargs (dict[str, Any]): arguments for Execution.execute

    Returns:
        None: nothing.
    """

    def commit_gate(revocable: bool) -> bool:
        """Decide whether the run may publish its outputs.

        Args:
            revocable (bool): True if the outputs can still be taken back

        Returns:
            bool: False when a cancel is pending and the run is revocable, otherwise True after marking the run as
                committing.
        """
        # The parent takes the same lock before killing: either the cancel wins before publishing starts, or the child
        # is marked as committing and is left alone.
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
    """Run a pipeline in a child process and stream its events; kill it if it ignores a cancel for too long.

    Args:
        settings (EngineSettings): configuration for the child's own engine
        spec (dict[str, Any]): pipeline JSON
        bucket (str | None): bucket whose custom nodes apply
        cancel_check (Callable[[], bool] | None): polled to request a cancel
        track_progress (bool): report per-node row counts
        cancel_grace (float): seconds to wait for a clean stop before killing
        poll_interval (float): seconds between checks

    Yields:
        dict[str, Any]: events of the run; 'cancelled' with forced=True when the child was killed, 'failed' with
            ProcessCrashed when it died.
    """
    run_id = uuid.uuid4().hex
    # The child must not start its own cleaner, and gets its own journal folder so its leftovers can be purged after
    # the run.
    child_settings = replace(settings, cleanup_interval=None, journal_scope=run_id)
    # spawn starts a clean interpreter: the calling script needs an `if __name__ == "__main__":` guard, and the child
    # only sees `settings`, not runtime registrations.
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
    # Polars reads its spill settings when it is imported, so they must be in the environment the child starts with.
    spill = settings.spill_config(run_id)
    with spill.applied():
        proc.start()
    sender.close()

    def kill_unless_committing() -> bool:
        # The child only takes the lock inside commit_gate, so it cannot be holding it once we kill it here.
        """Kill the child unless it has already started publishing.

        Returns:
            bool: True if the child was killed.
        """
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
        SpillArea(settings.spill_root).purge(run_id)
