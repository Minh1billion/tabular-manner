"""Column names and types used to check pipelines before they run."""

from dataclasses import dataclass

import polars as pl


def dtype_group(dtype: pl.DataType) -> str:
    """Map a Polars dtype to a coarse group used by validation and the UI.

    Args:
        dtype (pl.DataType): column type

    Returns:
        str: 'numeric', 'boolean', 'string', 'temporal' or 'other'.
    """
    if dtype.is_numeric():
        return "numeric"
    if dtype == pl.Boolean:
        return "boolean"
    if dtype == pl.String:
        return "string"
    if dtype.is_temporal():
        return "temporal"
    return "other"


@dataclass(frozen=True)
class Schema:
    """Column names and types of a dataset.

    Attributes:
        fields (dict[str, pl.DataType]): dtype by column name, in column order
    """

    fields: dict[str, pl.DataType]

    @classmethod
    def from_polars(cls, schema: pl.Schema) -> "Schema":
        """Create a Schema from a Polars schema.

        Args:
            schema (pl.Schema): schema of a LazyFrame or DataFrame

        Returns:
            Schema: equivalent schema.
        """
        return cls(dict(schema))

    @classmethod
    def from_declared(cls, declared: dict[str, str]) -> "Schema":
        """Create a Schema from dtype names written by a user.

        Args:
            declared (dict[str, str]): Polars dtype name by column name, e.g. {'age': 'Int64'}

        Returns:
            Schema: equivalent schema; raises ValueError for an unknown dtype name.
        """
        fields: dict[str, pl.DataType] = {}
        for name, dtype_name in declared.items():
            # The name is looked up on the polars module, then checked to be a DataType so names like 'col' are
            # rejected.
            dtype = getattr(pl, dtype_name, None)
            if not isinstance(dtype, type) or not issubclass(dtype, pl.DataType):
                raise ValueError(f"Unknown polars dtype '{dtype_name}' for column '{name}'")
            fields[name] = dtype
        return cls(fields)

    def names(self) -> list[str]:
        """List the column names.

        Returns:
            list[str]: names in column order.
        """
        return list(self.fields.keys())

    def get(self, name: str) -> pl.DataType | None:
        """Look up one column type.

        Args:
            name (str): column name

        Returns:
            pl.DataType | None: its dtype, or None if the column does not exist.
        """
        return self.fields.get(name)

    def describe(self) -> list[dict[str, str]]:
        """Describe every column for API output.

        Returns:
            list[dict[str, str]]: one dict per column with 'name', 'dtype' and 'group'.
        """
        return [{"name": name, "dtype": str(dtype), "group": dtype_group(dtype)} for name, dtype in self.fields.items()]

    def as_str_dict(self) -> dict[str, str]:
        """Convert dtypes to text.

        Returns:
            dict[str, str]: dtype name by column name.
        """
        return {k: str(v) for k, v in self.fields.items()}

    def to_polars(self) -> pl.LazyFrame:
        """Build an empty LazyFrame with this schema.

        Returns:
            pl.LazyFrame: frame with no rows, used to dry-run nodes without data.
        """
        return pl.LazyFrame(schema=self.fields)
