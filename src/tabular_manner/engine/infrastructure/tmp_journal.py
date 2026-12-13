"""On-disk record of temporary output files.

Temporary files sit next to their destination, which may be anywhere the user chose. A killed process cannot
remove them, so each one is recorded here first and swept later.
"""

import os
import re
import shutil
import time
from datetime import timedelta
from pathlib import Path

TMP_SUFFIX = re.compile(r"\.tmp-([0-9a-f]{32})$")


class TmpJournal:
    def __init__(self, directory: str | Path):
        self.directory = Path(directory).resolve()

    def record(self, tmp_path: str | Path) -> None:
        match = TMP_SUFFIX.search(str(tmp_path))
        if match is None:
            raise ValueError(f"Not a temporary output path: '{tmp_path}'")
        self.directory.mkdir(parents=True, exist_ok=True)
        (self.directory / match.group(1)).write_text(os.path.abspath(tmp_path), encoding="utf-8")

    def forget(self, tmp_path: str | Path) -> None:
        match = TMP_SUFFIX.search(str(tmp_path))
        if match is not None:
            (self.directory / match.group(1)).unlink(missing_ok=True)

    def cleanup_stale(self, older_than: timedelta) -> int:
        cutoff = time.time() - older_than.total_seconds()
        removed = 0
        for dirpath, _, names in os.walk(self.directory):
            for name in names:
                entry = Path(dirpath, name)
                try:
                    target = entry.read_text(encoding="utf-8")
                    # Only ever delete files that carry our suffix, whatever the entry says.
                    if TMP_SUFFIX.search(target) and os.path.exists(target):
                        if os.stat(target).st_mtime > cutoff:
                            continue
                        os.remove(target)
                        removed += 1
                    elif entry.stat().st_mtime > cutoff:
                        continue
                    entry.unlink()
                except OSError:
                    continue
        return removed

    def purge(self) -> int:
        """Remove everything recorded here. Only safe once the writing process is gone."""
        removed = self.cleanup_stale(timedelta(seconds=-60))
        shutil.rmtree(self.directory, ignore_errors=True)
        return removed
