"""Start, stop and health-check an Engine, and drop per-bucket state that is no longer used."""

import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .application.io.reader_factory import ReaderFactory
from .application.io.writer_factory import WriterFactory
from .application.storage.object_storage import ObjectStorage
from .bootstrap import Engine, build_engine
from .infrastructure.spill import SpillArea, SpillConfig
from .infrastructure.tmp_journal import TmpJournal
from .maintenance import CombinedCleanable, StaleCleaner


@dataclass(frozen=True)
class EngineSettings:
    """Configuration for EngineLifecycle.

    Attributes:
        backend (str): 'local' or 's3'
        storage_root (str): folder for local storage
        s3_bucket_name (str | None): S3 bucket
        s3_root_prefix (str): key prefix inside the bucket
        s3_region (str): S3 region
        s3_endpoint_url (str | None): custom S3 endpoint
        s3_access_key_id (str | None): S3 access key
        s3_secret_access_key (str | None): S3 secret key
        s3_allow_http (bool): allow plain-HTTP endpoints
        s3_path_style (bool): use path-style S3 URLs
        max_cached_graphs (int): compiled-pipeline cache size
        bucket_idle_ttl (timedelta | None): idle time before a bucket is evicted, None disables eviction
        warm_buckets (tuple[str, ...]): buckets whose custom nodes load at start
        allowed_roots (tuple[str, ...] | None): folders that file nodes may access
        cleanup_interval (timedelta | None): time between sweeps of stale temporary outputs, None turns sweeping off
        cleanup_min_age (timedelta): only leftovers older than this are removed
        journal_scope (str): sub-folder of the journal used by one process, empty for the main engine
        memory_budget_bytes (int | None): memory a run may use before Polars spills to disk, None keeps the Polars
            default; only applied to child processes started by run_isolated
        disk_budget_bytes (int | None): spilled data above this fails the run, None keeps the Polars default; only
            applied to child processes started by run_isolated
    """

    backend: str = "local"
    storage_root: str = ".tm"
    s3_bucket_name: str | None = None
    s3_root_prefix: str = ""
    s3_region: str = "us-east-1"
    s3_endpoint_url: str | None = None
    s3_access_key_id: str | None = None
    s3_secret_access_key: str | None = None
    s3_allow_http: bool = False
    s3_path_style: bool = True
    max_cached_graphs: int = 128
    bucket_idle_ttl: timedelta | None = None
    warm_buckets: tuple[str, ...] = ()
    allowed_roots: tuple[str, ...] | None = None
    cleanup_interval: timedelta | None = timedelta(hours=1)
    cleanup_min_age: timedelta = timedelta(hours=24)
    journal_scope: str = ""
    memory_budget_bytes: int | None = None
    disk_budget_bytes: int | None = None

    def __post_init__(self):
        """Check that the budgets are positive.

        Returns:
            None: nothing; raises ValueError for a budget below 1 byte.
        """
        for name in ("memory_budget_bytes", "disk_budget_bytes"):
            value = getattr(self, name)
            if value is not None and value < 1:
                raise ValueError(f"'{name}' must be positive")

    @property
    def journal_root(self) -> Path:
        """Folder where temporary-file journals are kept.

        Returns:
            Path: '<storage_root>/.journal'.
        """
        return Path(self.storage_root) / ".journal"

    @property
    def spill_root(self) -> Path:
        """Folder where runs spill to disk.

        Returns:
            Path: '<storage_root>/.spill'.
        """
        return Path(self.storage_root) / ".spill"

    def spill_config(self, scope: str) -> SpillConfig:
        """Out-of-core settings for one run.

        Args:
            scope (str): run id, the name of the run's spill folder

        Returns:
            SpillConfig: spill folder of the run and the budgets of these settings.
        """
        return SpillConfig(
            directory=SpillArea(self.spill_root).run_directory(scope),
            memory_budget_bytes=self.memory_budget_bytes,
            disk_budget_bytes=self.disk_budget_bytes,
        )


class EngineLifecycle:
    """Owns one Engine, its stale-output cleaner and bucket usage; safe to call from several threads."""

    def __init__(self, settings: EngineSettings):
        """Keep the settings; the engine itself is built by start().

        Args:
            settings (EngineSettings): configuration used by start()

        Returns:
            None: nothing.
        """
        self._settings = settings
        self._engine: Engine | None = None
        self._cleaner: StaleCleaner | None = None
        self._lock = threading.Lock()
        self._bucket_last_used: dict[str, datetime] = {}

    @property
    def engine(self) -> Engine:
        """The running engine.

        Returns:
            Engine: engine created by start(); raises RuntimeError if not started.
        """
        if self._engine is None:
            raise RuntimeError("EngineLifecycle has not been started")
        return self._engine

    def start(self) -> Engine:
        """Create the engine once, preload the warm buckets and start the stale-output cleaner.

        Returns:
            Engine: the running engine, the same instance if already started.
        """
        with self._lock:
            if self._engine is not None:
                return self._engine

            # Every temporary output is recorded in this journal, so a crash cannot leave unknown files behind.
            journal = TmpJournal(self._settings.journal_root / self._settings.journal_scope)
            object_storage = ObjectStorage(
                journal=journal,
                backend=self._settings.backend,
                root=self._settings.storage_root,
                s3_bucket_name=self._settings.s3_bucket_name,
                s3_root_prefix=self._settings.s3_root_prefix,
                s3_region=self._settings.s3_region,
                s3_endpoint_url=self._settings.s3_endpoint_url,
                s3_access_key_id=self._settings.s3_access_key_id,
                s3_secret_access_key=self._settings.s3_secret_access_key,
                s3_allow_http=self._settings.s3_allow_http,
                s3_path_style=self._settings.s3_path_style,
            )

            engine = build_engine(
                object_storage=object_storage,
                reader_factory=ReaderFactory(allowed_roots=self._settings.allowed_roots),
                writer_factory=WriterFactory(allowed_roots=self._settings.allowed_roots, journal=journal),
                storage_root=self._settings.storage_root,
                max_cached_graphs=self._settings.max_cached_graphs,
            )

            now = datetime.now(timezone.utc)
            for bucket in self._settings.warm_buckets:
                engine.node_library.load_persisted(bucket)
                self._bucket_last_used[bucket] = now

            if self._settings.cleanup_interval is not None:
                # The cleaner watches the whole journal root, so it also sweeps entries left by other, killed,
                # processes.
                self._cleaner = StaleCleaner(
                    CombinedCleanable(
                        object_storage.resource_repository,
                        TmpJournal(self._settings.journal_root),
                        SpillArea(self._settings.spill_root),
                    ),
                    interval=self._settings.cleanup_interval,
                    min_age=self._settings.cleanup_min_age,
                )
                self._cleaner.start()

            self._engine = engine
            return engine

    def stop(self) -> None:
        """Stop the cleaner, close storage and discard the engine.

        Returns:
            None: nothing; does nothing if not started.
        """
        with self._lock:
            if self._engine is None:
                return
            if self._cleaner is not None:
                self._cleaner.stop()
                self._cleaner = None
            self._engine.object_storage.close()
            self._engine = None
            self._bucket_last_used.clear()

    def healthcheck(self) -> bool:
        """Check that the engine can still reach its node storage.

        Returns:
            bool: True if started and node loading works, otherwise False.
        """
        with self._lock:
            engine = self._engine
        if engine is None:
            return False
        try:
            # Used as a cheap probe: it reads node storage without changing any state.
            engine.node_library.load_persisted()
            return True
        except Exception:
            return False

    def touch_bucket(self, bucket: str) -> None:
        """Mark a bucket as used now so it is not evicted.

        Args:
            bucket (str): bucket name

        Returns:
            None: nothing.
        """
        with self._lock:
            self._bucket_last_used[bucket] = datetime.now(timezone.utc)

    def evict_idle_buckets(self) -> list[str]:
        """Drop registries of buckets unused for longer than the idle TTL.

        Returns:
            list[str]: names of the buckets that were evicted.
        """
        ttl = self._settings.bucket_idle_ttl
        with self._lock:
            if ttl is None or self._engine is None:
                return []
            cutoff = datetime.now(timezone.utc) - ttl
            expired = [bucket for bucket, last_used in self._bucket_last_used.items() if last_used < cutoff]
            for bucket in expired:
                self._engine.registry_provider.evict(bucket)
                del self._bucket_last_used[bucket]
            return expired
