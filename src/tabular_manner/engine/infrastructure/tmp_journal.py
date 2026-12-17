"""Records temporary output files on disk so leftovers of a killed process can be swept later."""

import os
import re
import shutil
import time
from datetime import timedelta
from pathlib import Path

# Matches the '.tmp-<32 hex>' suffix of temporary files; the hex id is also the name of the journal entry.
TMP_SUFFIX = re.compile(r"\.tmp-([0-9a-f]{32})$")


class TmpJournal:
    """One small file per temporary output, named by its id and holding the path of the temporary file."""

    def __init__(self, directory: str | Path):
        """Keep the journal folder.

        Args:
            directory (str | Path): folder holding the journal entries

        Returns:
            None: nothing.
        """
        self.directory = Path(directory).resolve()

    def record(self, tmp_path: str | Path) -> None:
        """Note a temporary file before it is written.

        Args:
            tmp_path (str | Path): temporary file path

        Returns:
            None: nothing; raises ValueError if the path has no temporary suffix.
        """
        match = TMP_SUFFIX.search(str(tmp_path))
        if match is None:
            raise ValueError(f"Not a temporary output path: '{tmp_path}'")
        self.directory.mkdir(parents=True, exist_ok=True)
        (self.directory / match.group(1)).write_text(os.path.abspath(tmp_path), encoding="utf-8")

    def forget(self, tmp_path: str | Path) -> None:
        """Remove the journal entry of a temporary file.

        Args:
            tmp_path (str | Path): temporary file path

        Returns:
            None: nothing.
        """
        match = TMP_SUFFIX.search(str(tmp_path))
        if match is not None:
            (self.directory / match.group(1)).unlink(missing_ok=True)

    def cleanup_stale(self, older_than: timedelta) -> int:
        """Delete recorded temporary files, and their entries, older than a given age.

        Args:
            older_than (timedelta): minimum age of what is removed

        Returns:
            int: number of temporary files removed.
        """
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
                    # The temporary file is already gone, so the entry itself is only removed once it is old enough.
                    elif entry.stat().st_mtime > cutoff:
                        continue
                    entry.unlink()
                except OSError:
                    continue
        return removed

    def purge(self) -> int:
        """Remove everything recorded here; only safe once the writing process has ended.

        Returns:
            int: number of temporary files removed.
        """
        # A negative age moves the cutoff into the future, so everything counts as stale.
        removed = self.cleanup_stale(timedelta(seconds=-60))
        shutil.rmtree(self.directory, ignore_errors=True)
        return removed
