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

_DONE = object()


def _step(traversal: Iterator[Any], scope: CommitScope) -> Any:
    with activate(scope):
        return next(traversal, _DONE)


def _failure_event(exc: Exception) -> dict[str, Any]:
    node_error_types = (NodeExecutionError, SchemaInferenceError, NodeValidationError)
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

        binds_storage = "resource_storage" in operator_cls.context and "bucket" in operator_cls.optional
        params = n.get("params", {})
        if binds_storage and "bucket" not in params:
            n = {**n, "params": {**params, "bucket": bucket}}
            changed = True
        nodes.append(n)

    return {**spec, "nodes": nodes} if changed else spec


class Execution:
    def __init__(
        self,
        context_manager: ContextManager,
        registry_provider: NodeRegistryProvider,
        sandbox: Sandbox,
        library_service: LibraryService,
        max_cached_graphs: int = 128,
    ):
        self._context_manager = context_manager
        self._registry_provider = registry_provider
        self._sandbox = sandbox
        self._library_service = library_service
        self._max_cached_graphs = max_cached_graphs
        self._graphs: OrderedDict[str, Graph] = OrderedDict()
        self._lock = threading.Lock()

    def _prepare(self, spec: dict[str, Any], bucket: str | None) -> tuple[NodeRegistry, dict[str, Any]]:
        self._library_service.load_persisted(bucket)
        registry = self._registry_provider.get(bucket)
        spec = _apply_default_bucket(spec, registry, bucket)
        return registry, spec

    def _remember(self, execution_id: str, graph: Graph) -> None:
        with self._lock:
            self._graphs[execution_id] = graph
            self._graphs.move_to_end(execution_id)
            while len(self._graphs) > self._max_cached_graphs:
                self._graphs.popitem(last=False)

    def _recall(self, execution_id: str) -> Graph | None:
        with self._lock:
            graph = self._graphs.get(execution_id)
            if graph is not None:
                self._graphs.move_to_end(execution_id)
            return graph

    def discard(self, execution_id: str) -> None:
        with self._lock:
            self._graphs.pop(execution_id, None)

    def _compile(self, spec: dict[str, Any], bucket: str | None = None) -> Iterator[dict[str, Any]]:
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

    def validate(self, spec: dict[str, Any], bucket: str | None = None) -> Iterator[dict[str, Any]]:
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
            initial_plan = Plan(handle=pl.LazyFrame(), meta=meta)
            reporter = StageReporter(graph.nodes, tracker)

            def cancelled() -> dict[str, Any]:
                return build_event(
                    "cancelled",
                    data={"execution_id": execution_id, "processed": reporter.completed, "total": total},
                )

            yield build_event("running", total_nodes=total)
            traversal = graph.traverse(initial_plan)
            scope = CommitScope()
            committed = False
            revocable = True
            try:
                try:
                    while True:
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
