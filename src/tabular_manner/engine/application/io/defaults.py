"""Shared constants for file formats and progress reporting."""

FILE_FORMATS = ("csv", "parquet", "arrow", "json")
SCANNERS = {"csv": "scan_csv", "parquet": "scan_parquet", "arrow": "scan_ipc", "json": "scan_ndjson"}

# CHUNK_ROWS is the batch size; writes above a progress threshold report progress, smaller ones are written in one go.
CHUNK_ROWS = 100_000
PROGRESS_THRESHOLD_ROWS = 500_000
INTERNAL_PROGRESS_THRESHOLD_ROWS = 200_000

# Sink progress modes: 'auto' uses a cheap source row count when available, 'exact' counts rows first, 'off' writes
# without progress.
PROGRESS_MODES = ("auto", "exact", "off")
DEFAULT_PROGRESS_MODE = "auto"
