"""Built-in nodes that combine two inputs: union and join."""

import polars as pl

from ....domain.models import param_meta as pm
from ....domain.models.operator import Operator
from ....domain.models.plan import Plan
from ....domain.models.schema import Schema
from ..registry import NodeRegistry


class Merge(Operator):
    """Base class of fan-in nodes; subclasses implement `_combine`."""

    fan_in = True

    def forward_many(self, plans: list[Plan]) -> tuple[Plan, str]:
        """Combine the input plans into one.

        Args:
            plans (list[Plan]): incoming plans in input order

        Returns:
            tuple[Plan, str]: plan with the combined data, joined history and merged meta, and the default port.
        """
        combined = self._combine([p.handle for p in plans])

        history: tuple[str, ...] = ()
        meta: dict = {}
        for p in plans:
            history += p.history
            # On duplicate keys the later input wins.
            meta.update(p.meta)
        history += (self.name,)

        merged_plan = Plan(handle=combined, history=history, meta=meta)
        return merged_plan, self.default_port

    def infer_schema_many(self, input_schemas: list[Schema]) -> Schema:
        """Predict the combined schema by combining empty frames.

        Args:
            input_schemas (list[Schema]): schemas in input order

        Returns:
            Schema: schema of the combined data.
        """
        combined = self._combine([s.to_polars() for s in input_schemas])
        return Schema.from_polars(combined.collect_schema())

    def _combine(self, lfs: list[pl.LazyFrame]) -> pl.LazyFrame:
        """Hook that combines the lazy frames.

        Args:
            lfs (list[pl.LazyFrame]): data to combine

        Returns:
            pl.LazyFrame: combined data.
        """
        raise NotImplementedError("Not implemented yet.")


@NodeRegistry.register("union")
class Union(Merge):
    """Stack the two inputs on top of each other."""

    label = "Union"
    category = "merge"
    optional = {"how": (str, "vertical_relaxed")}
    param_meta = {"how": pm.enum(("vertical", "vertical_relaxed", "diagonal", "diagonal_relaxed"))}

    def _combine(self, lfs: list[pl.LazyFrame]) -> pl.LazyFrame:
        """Concatenate the inputs with the chosen `how` mode.

        Args:
            lfs (list[pl.LazyFrame]): data to stack

        Returns:
            pl.LazyFrame: stacked data.
        """
        return pl.concat(lfs, how=self.how)


@NodeRegistry.register("join")
class Join(Merge):
    """Join the 'left' and 'right' inputs on shared columns."""

    label = "Join"
    category = "merge"
    required = {"on": (list, str)}
    optional = {"how": (str, "inner")}
    param_meta = {
        "on": pm.columns(scope="common"),
        "how": pm.enum(("inner", "left", "right", "full", "semi", "anti")),
    }
    in_ports = ("left", "right")

    def _combine(self, lfs: list[pl.LazyFrame]) -> pl.LazyFrame:
        """Join the two inputs.

        Args:
            lfs (list[pl.LazyFrame]): [left, right] data

        Returns:
            pl.LazyFrame: joined data.
        """
        # The order follows in_ports (left, right), which each connection sets through its 'into' field.
        left, right = lfs
        return left.join(right, on=self.on, how=self.how)
