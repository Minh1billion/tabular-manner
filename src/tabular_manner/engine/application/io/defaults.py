FILE_FORMATS = ("csv", "parquet", "arrow", "json")
SCANNERS = {"csv": "scan_csv", "parquet": "scan_parquet", "arrow": "scan_ipc", "json": "scan_ndjson"}

CHUNK_ROWS = 100_000
PROGRESS_THRESHOLD_ROWS = 500_000
INTERNAL_PROGRESS_THRESHOLD_ROWS = 200_000

PROGRESS_MODES = ("auto", "exact", "off")
DEFAULT_PROGRESS_MODE = "auto"
