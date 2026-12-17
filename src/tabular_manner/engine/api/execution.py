"""Public API to validate, compile and run pipelines, reporting progress as events."""

import logging
import threading
import uuid
from collections import OrderedDict
from collections.abc import Callable, Iterator
from typing import Any

import polars as pl

from ..application.compiler.graph import Graph, NodeExecutionError
from ..application.compiler.parser import Parser
from ..application.compiler.schema_inference import SchemaInferenceError
from ..application.compiler.validator import NodeValidationError, Validator
from ..application.nodes.custom_node_service import LibraryService
from ..application.nodes.registry import NodeRegistry, NodeRegistryProvider
from ..application.runtime.context_manager import ContextManager
from ..application.runtime.progress import LINEAGE_META_KEY, TRACKER_META_KEY, ProgressTracker
from ..application.runtime.sandbox import Sandbox
from ..domain.models.plan import Plan
from ..infrastructure.commit_scope import CommitScope, activate
from .events import build_event, build_failure
from .stage_events import StageReporter

logger = logging.getLogger(__name__)

# Marker for 'traversal finished'; it cannot be confused with a real item.
_DONE = object()


def _step(traversal: Iterator[Any], scope: CommitScope) -> Any:
    """Advance the graph traversal by one step with the commit scope active.

    Args:
        traversal (Iterator[Any]): generator returned by Graph.traverse
        scope (CommitScope): collects the file publishes made during the step

    Returns:
        Any: next traversal item, or the _DONE marker when the traversal has finished.
    """
    with activate(scope):
        return next(traversal, _DONE)


def _failure_event(exc: Exception) -> dict[str, Any]:
    """Build a 'failed' event and log the error.

    Args:
        exc (Exception): error raised while compiling or running

    Returns:
        dict[str, Any]: 'failed' event; adds node_id and node_type when a node caused it.
    """
    node_error_types = (NodeExecutionError, SchemaInferenceError, NodeValidationError)
    # Node errors wrap the real exception, so the original type is reported to the caller.
    root = exc.original if isinstance(exc, (NodeExecutionError, SchemaInferenceError)) else exc
    logger.error("Execution failed: %s", exc, exc_info=True)
    data: dict[str, Any] = {
        "error": str(exc),
        "error_type": type(root).__name__,
    }
    if isinstance(exc, node_error_types):
        data["node_id"] = exc.node_id
        data["node_type"] = exc.node_type
    return build_event("failed", **data)


def _apply_default_bucket(spec: dict[str, Any], registry: NodeRegistry, bucket: str | None) -> dict[str, Any]:
    """Fill in the default bucket on nodes that read or write stored resources.

    Args:
        spec (dict[str, Any]): pipeline JSON
        registry (NodeRegistry): used to look up node classes
        bucket (str | None): default bucket, None leaves the spec alone

    Returns:
        dict[str, Any]: the same spec if nothing changed, otherwise a copy with 'bucket' added to those nodes' params.
    """
    if bucket is None:
        return spec

    changed = False
    nodes = []
    for n in spec.get("nodes", []):
        try:
            operator_cls = registry.get(n["type"])
        except KeyError:
            nodes.append(n)
            continue

        # Only nodes that use resource storage and accept a bucket param get the default; a bucket set in the spec
        # wins.
        binds_storage = "resource_storage" in operator_cls.context and "bucket" in operator_cls.optional
        params = n.get("params", {})
        if binds_storage and "bucket" not in params:
            n = {**n, "params": {**params, "bucket": bucket}}
            changed = True
        nodes.append(n)

    return {**spec, "nodes": nodes} if changed else spec


class Execution:
    """Compile, validate and run pipelines; compiled graphs are cached by execution id."""

    def __init__(
        self,
        context_manager: ContextManager,
        registry_provider: NodeRegistryProvider,
        sandbox: Sandbox,
        library_service: LibraryService,
        max_cached_graphs: int = 128,
    ):
        """Keep the collaborators and create an empty graph cache.

        Args:
            context_manager (ContextManager): shared resources injected into nodes
            registry_provider (NodeRegistryProvider): node registries per bucket
            sandbox (Sandbox): expression checker
            library_service (LibraryService): loads saved custom nodes
            max_cached_graphs (int): number of compiled graphs to keep

        Returns:
            None: nothing.
        """
        self._context_manager = context_manager
        self._registry_provider = registry_provider
        self._sandbox = sandbox
        self._library_service = library_service
        self._max_cached_graphs = max_cached_graphs
        self._graphs: OrderedDict[str, Graph] = OrderedDict()
        self._lock = threading.Lock()

    def validate(self, spec: dict[str, Any], bucket: str | None = None) -> Iterator[dict[str, Any]]:
        """Check a pipeline spec without running it.

        Args:
            spec (dict[str, Any]): pipeline JSON with 'nodes' and 'connections'
            bucket (str | None): bucket whose custom nodes apply

        Yields:
            dict[str, Any]: 'valid' on success, or 'failed' (with an 'errors' list when several nodes are wrong).
        """
        try:
            registry, spec = self._prepare(spec, bucket)
            yield build_event("validating")
            Validator(registry, self._sandbox, self._context_manager).validate(spec)
            yield build_event("valid")
        except Exception as exc:
            event = _failure_event(exc)
            errors = getattr(exc, "errors", None)
            if errors is not None:
                event["errors"] = errors
            yield event

    def infer_schemas(self, spec: dict[str, Any], bucket: str | None = None) -> Iterator[dict[str, Any]]:
        """Work out the input and output schema of each node without running data.

        Args:
            spec (dict[str, Any]): pipeline JSON
            bucket (str | None): bucket whose custom nodes apply

        Yields:
            dict[str, Any]: 'completed' carries 'nodes', the schemas per node.
        """
        try:
            registry, spec = self._prepare(spec, bucket)
            yield build_event("inferring")
            nodes = Validator(registry, self._sandbox, self._context_manager).trace_schemas(spec)
            yield build_event("completed", data={"nodes": nodes})
        except Exception as exc:
            yield build_failure(exc)

    def execute(
        self,
        execution_id: str | None = None,
        spec: dict[str, Any] | None = None,
        bucket: str | None = None,
        cancel_check: Callable[[], bool] | None = None,
        track_progress: bool = True,
        commit_gate: Callable[[bool], bool] | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Run a pipeline from a compiled execution id or directly from a spec.

        Args:
            execution_id (str | None): id from an earlier compile
            spec (dict[str, Any] | None): pipeline JSON compiled on the fly when no id is given
            bucket (str | None): bucket whose custom nodes apply
            cancel_check (Callable[[], bool] | None): polled between steps, True stops the run
            track_progress (bool): report per-node row counts
            commit_gate (Callable[[bool], bool] | None): asked just before outputs are published with 'all sinks are
                revocable', False cancels the run

        Yields:
            dict[str, Any]: events from 'running' to 'leaf_reached' and 'completed'; 'cancelled' or 'failed' end the
                run early.
        """
        try:
            if execution_id is None and spec is None:
                raise ValueError("Either 'execution_id' or 'spec' must be provided")

            if execution_id is None:
                for event in self._compile(spec, bucket=bucket):
                    yield event
                    if event["event"] == "failed":
                        return
                    if event["event"] == "compiled":
                        execution_id = event["data"]["execution_id"]

            graph = self._recall(execution_id)
            if graph is None:
                raise ValueError(f"Unknown execution_id '{execution_id}'")

            if cancel_check is not None and cancel_check():
                yield build_event(
                    "cancelled", data={"execution_id": execution_id, "processed": 0, "total": len(graph.nodes)}
                )
                self.discard(execution_id)
                return

            yield build_event("injecting_context")
            self._context_manager.inject(graph.nodes)

            total = len(graph.nodes)
            leaves: list[dict[str, Any]] = []

            tracker = ProgressTracker() if track_progress else None
            meta: dict[str, Any] = {"execution_id": execution_id}
            if tracker is not None:
                meta[TRACKER_META_KEY] = tracker
            # Entry nodes start from an empty frame; source nodes replace it.
            initial_plan = Plan(handle=pl.LazyFrame(), meta=meta)
            reporter = StageReporter(graph.nodes, tracker)

            def cancelled() -> dict[str, Any]:
                """Build the 'cancelled' event of the current run.

                Returns:
                    dict[str, Any]: event with execution_id, nodes completed so far and total nodes.
                """
                return build_event(
                    "cancelled",
                    data={"execution_id": execution_id, "processed": reporter.completed, "total": total},
                )

            yield build_event("running", total_nodes=total)
            traversal = graph.traverse(initial_plan)
            # Files written during the run are held in this scope and published only at the end, so a cancel can still
            # take them back.
            scope = CommitScope()
            committed = False
            revocable = True
            try:
                try:
                    while True:
                        # traverse() yields 'started' and 'progress' while a node works, then 'completed' with a
                        # TraversalStep.
                        item = _step(traversal, scope)
                        if item is _DONE:
                            break
                        kind, node_id, step = item
                        is_sink = graph.nodes[node_id].operator.is_sink

                        if kind == "started":
                            if cancel_check is not None and cancel_check():
                                yield cancelled()
                                self.discard(execution_id)
                                return
                            if is_sink:
                                # Data is lazy, so upstream nodes only do work while the sink writes; their progress is
                                # read from the tracker.
                                yield from reporter.begin(node_id, step.meta.get(LINEAGE_META_KEY, ()))
                            continue

                        if kind == "progress":
                            if cancel_check is not None and cancel_check():
                                yield cancelled()
                                self.discard(execution_id)
                                return
                            yield from reporter.tick(node_id, step.get("processed"), step.get("total"))
                            continue

                        if is_sink:
                            # A sink that writes outside the scope (such as Postgres) cannot be undone, so a late
                            # cancel may no longer veto the run.
                            revocable = revocable and graph.nodes[node_id].operator.revocable
                            yield from reporter.end(node_id)

                        if step.is_leaf:
                            leaf = {
                                "node_id": step.node_id,
                                "history": list(step.plan.history),
                                "columns": step.plan.handle.collect_schema().names(),
                            }
                            leaves.append(leaf)
                            yield build_event("leaf_reached", **leaf)
                finally:
                    traversal.close()
                # A cancel that arrived during the last blocking sink is honoured here, before anything is
                # published. Once something has been written outside the scope it is too late to take back.
                vetoed = revocable and cancel_check is not None and cancel_check()
                if not vetoed and commit_gate is not None:
                    vetoed = not commit_gate(revocable)
                if vetoed:
                    scope.abort()
                    yield cancelled()
                    self.discard(execution_id)
                    return
                scope.commit()
                committed = True
            finally:
                if not committed:
                    scope.abort()

            yield from reporter.finish_all()
            yield build_event("completed", data={"execution_id": execution_id, "leaves": leaves})
        except Exception as exc:
            yield _failure_event(exc)

    def discard(self, execution_id: str) -> None:
        """Forget a compiled graph.

        Args:
            execution_id (str): id to remove

        Returns:
            None: nothing; unknown ids are ignored.
        """
        with self._lock:
            self._graphs.pop(execution_id, None)

    def _remember(self, execution_id: str, graph: Graph) -> None:
        """Cache a compiled graph and drop the oldest ones when the cache is full.

        Args:
            execution_id (str): id to store under
            graph (Graph): compiled pipeline

        Returns:
            None: nothing.
        """
        with self._lock:
            self._graphs[execution_id] = graph
            self._graphs.move_to_end(execution_id)
            # The dict keeps usage order, so popitem(last=False) removes the least recently used graph.
            while len(self._graphs) > self._max_cached_graphs:
                self._graphs.popitem(last=False)

    def _recall(self, execution_id: str) -> Graph | None:
        """Fetch a cached graph and mark it as recently used.

        Args:
            execution_id (str): id to look up

        Returns:
            Graph | None: the graph, or None if unknown or evicted.
        """
        with self._lock:
            graph = self._graphs.get(execution_id)
            if graph is not None:
                self._graphs.move_to_end(execution_id)
            return graph

    def _prepare(self, spec: dict[str, Any], bucket: str | None) -> tuple[NodeRegistry, dict[str, Any]]:
        """Load saved custom nodes and apply the default bucket before compiling or validating.

        Args:
            spec (dict[str, Any]): pipeline JSON
            bucket (str | None): bucket whose nodes apply

        Returns:
            tuple[NodeRegistry, dict[str, Any]]: registry of the bucket and the updated spec.
        """
        self._library_service.load_persisted(bucket)
        registry = self._registry_provider.get(bucket)
        spec = _apply_default_bucket(spec, registry, bucket)
        return registry, spec

    def _compile(self, spec: dict[str, Any], bucket: str | None = None) -> Iterator[dict[str, Any]]:
        """Validate and parse a spec into a cached graph.

        Args:
            spec (dict[str, Any]): pipeline JSON
            bucket (str | None): bucket whose custom nodes apply

        Yields:
            dict[str, Any]: 'compiled' carries execution_id, entries and node_count; 'failed' on error.
        """
        try:
            registry, spec = self._prepare(spec, bucket)

            yield build_event("validating")
            Validator(registry, self._sandbox, self._context_manager).validate(spec)

            yield build_event("parsing")
            graph = Parser.from_json(spec, registry, self._sandbox)

            execution_id = str(uuid.uuid4())
            self._remember(execution_id, graph)
            yield build_event(
                "compiled",
                data={"execution_id": execution_id, "entries": list(graph.entry_ids), "node_count": len(graph.nodes)},
            )
        except Exception as exc:
            yield _failure_event(exc)
