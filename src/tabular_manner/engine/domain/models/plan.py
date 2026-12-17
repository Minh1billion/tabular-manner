"""Immutable carrier that passes data and history from node to node."""

from dataclasses import dataclass, field, replace
from typing import Any

import polars as pl


@dataclass(frozen=True)
class Plan:
    """Lazy data plus the history of nodes applied to it; every method returns a new Plan.

    Attributes:
        handle (pl.LazyFrame): lazy data at this point of the pipeline
        history (tuple[str, ...]): names of the nodes applied so far
        meta (dict[str, Any]): side info such as execution id, lineage and progress tracker
    """

    handle: pl.LazyFrame
    history: tuple[str, ...] = field(default_factory=tuple)
    meta: dict[str, Any] = field(default_factory=dict)

    def commit(self, new_handle: pl.LazyFrame, step: str = "") -> "Plan":
        """Return a copy with new data and one more history entry.

        Args:
            new_handle (pl.LazyFrame): data after the node ran
            step (str): name of the node that produced it

        Returns:
            Plan: updated copy.
        """
        return replace(self, handle=new_handle, history=self.history + (step,))

    def with_handle(self, new_handle: pl.LazyFrame) -> "Plan":
        """Return a copy with new data and the same history.

        Args:
            new_handle (pl.LazyFrame): replacement data

        Returns:
            Plan: updated copy.
        """
        return replace(self, handle=new_handle)

    def with_meta(self, **kwargs) -> "Plan":
        """Return a copy with extra meta entries.

        Args:
            **kwargs (Any): meta keys to add or overwrite

        Returns:
            Plan: updated copy.
        """
        return replace(self, meta={**self.meta, **kwargs})
