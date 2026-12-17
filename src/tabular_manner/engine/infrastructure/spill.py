"""Where Polars spills to disk, and the settings that make it do so.

Polars reads its out-of-core settings from environment variables once, when it is imported, so they must be in place
before a child process starts. They have no effect in a process that has already imported Polars.
"""

import math
import os
import shutil
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

_MB = 1024 * 1024
_ENV_LOCK = threading.Lock()


@dataclass(frozen=True)
class SpillConfig:
    """Out-of-core settings of one run.

    Attributes:
        directory (Path): folder that receives the spill files of the run
        memory_budget_bytes (int | None): memory Polars may use before it spills, None keeps the Polars default
        disk_budget_bytes (int | None): spilled data above this fails the query, None keeps the Polars default
    """

    directory: Path
    memory_budget_bytes: int | None = None
    disk_budget_bytes: int | None = None

    def environ(self) -> dict[str, str]:
        """Environment variables that apply these settings.

        Returns:
            dict[str, str]: POLARS_OOC_* variables; budgets are rounded up to whole megabytes, at least 1.
        """
        env = {"POLARS_OOC_SPILL_DIR": str(self.directory)}
        if self.memory_budget_bytes is not None:
            env["POLARS_OOC_MEMORY_BUDGET_MB"] = str(max(1, math.ceil(self.memory_budget_bytes / _MB)))
        if self.disk_budget_bytes is not None:
            env["POLARS_OOC_DISK_BUDGET_MB"] = str(max(1, math.ceil(self.disk_budget_bytes / _MB)))
        return env

    @contextmanager
    def applied(self) -> Iterator[None]:
        """Put the settings in os.environ while a child process is started, then restore it.

        Returns:
            Iterator[None]: context in which a spawned process inherits the settings; the folder is created first.
        """
        self.directory.mkdir(parents=True, exist_ok=True)
        env = self.environ()
        # os.environ is shared by the whole process, so concurrent starts must not see each other's values.
        with _ENV_LOCK:
            saved = {key: os.environ.get(key) for key in env}
            os.environ.update(env)
            try:
                yield
            finally:
                for key, value in saved.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value


class SpillArea:
    """Folder holding one sub-folder of spill files per run, so leftovers can be removed by run."""

    def __init__(self, root: str | Path):
        """Keep the root folder.

        Args:
            root (str | Path): folder holding the per-run spill folders

        Returns:
            None: nothing.
        """
        self.root = Path(root).resolve()

    def run_directory(self, scope: str) -> Path:
        """Folder of one run.

        Args:
            scope (str): run id; must be a plain folder name

        Returns:
            Path: '<root>/<scope>'; raises ValueError if the scope could point outside the root.
        """
        if not scope or scope in (".", "..") or Path(scope).name != scope:
            raise ValueError(f"Invalid spill scope: '{scope}'")
        return self.root / scope

    def purge(self, scope: str) -> int:
        """Remove the spill files of a run; only safe once the process writing them has ended.

        Args:
            scope (str): run id

        Returns:
            int: number of files removed.
        """
        directory = self.run_directory(scope)
        removed = sum(len(names) for _, _, names in os.walk(directory))
        shutil.rmtree(directory, ignore_errors=True)
        return removed

    def size(self, scope: str) -> int:
        """Bytes currently spilled by a run.

        Args:
            scope (str): run id

        Returns:
            int: total size of the files under the run folder, 0 if it does not exist.
        """
        total = 0
        for dirpath, _, names in os.walk(self.run_directory(scope)):
            for name in names:
                try:
                    total += os.stat(os.path.join(dirpath, name)).st_size
                except OSError:
                    continue
        return total

    def cleanup_stale(self, older_than: timedelta) -> int:
        """Remove run folders in which nothing changed for a given time, such as those of killed processes.

        Args:
            older_than (timedelta): minimum time since the newest change in a run folder

        Returns:
            int: number of files removed.
        """
        cutoff = time.time() - older_than.total_seconds()
        removed = 0
        try:
            entries = list(self.root.iterdir())
        except OSError:
            return 0
        for entry in entries:
            if not entry.is_dir() or self._newest_change(entry) > cutoff:
                continue
            removed += sum(len(names) for _, _, names in os.walk(entry))
            shutil.rmtree(entry, ignore_errors=True)
        return removed

    @staticmethod
    def _newest_change(directory: Path) -> float:
        """Latest modification time of a folder and everything in it.

        Args:
            directory (Path): folder to inspect

        Returns:
            float: newest mtime; the current time if the folder cannot be read, so it is not removed.
        """
        try:
            newest = directory.stat().st_mtime
            for dirpath, dirnames, names in os.walk(directory):
                for name in (*dirnames, *names):
                    newest = max(newest, os.stat(os.path.join(dirpath, name)).st_mtime)
            return newest
        except OSError:
            return time.time()
