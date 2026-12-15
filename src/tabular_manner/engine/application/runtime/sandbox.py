"""Static safety check for user-written expressions."""

import ast


class Sandbox:
    """Whitelist validator: only listed syntax, names and attributes may appear in an expression."""

    ALLOWED_AST_NODES = (
        ast.Expression,
        ast.BoolOp,
        ast.And,
        ast.Or,
        ast.UnaryOp,
        ast.Not,
        ast.USub,
        ast.BinOp,
        ast.Add,
        ast.Sub,
        ast.Mult,
        ast.Div,
        ast.Mod,
        ast.Compare,
        ast.Eq,
        ast.NotEq,
        ast.Lt,
        ast.LtE,
        ast.Gt,
        ast.GtE,
        ast.Attribute,
        ast.Name,
        ast.Load,
        ast.Constant,
        ast.Call,
    )

    # Attributes allowed directly on `pl`, and methods allowed when chaining on an expression such as
    # pl.col('a').mean().
    DEFAULT_ALLOWED_PL_ATTRS = frozenset({"col", "lit", "when"})

    DEFAULT_ALLOWED_CHAIN_ATTRS = frozenset(
        {
            "mean",
            "sum",
            "min",
            "max",
            "median",
            "std",
            "count",
            "len",
            "first",
            "last",
            "when",
            "then",
            "otherwise",
        }
    )

    DEFAULT_ALLOWED_NAMES = frozenset({"df", "pl"})

    def __init__(
        self,
        allowed_pl_attrs: frozenset[str] = DEFAULT_ALLOWED_PL_ATTRS,
        allowed_chain_attrs: frozenset[str] = DEFAULT_ALLOWED_CHAIN_ATTRS,
    ):
        """Set which attributes expressions may use.

        Args:
            allowed_pl_attrs (frozenset[str]): names allowed as `pl.<name>`
            allowed_chain_attrs (frozenset[str]): methods allowed on chained expressions

        Returns:
            None: nothing.
        """
        self.allowed_pl_attrs = allowed_pl_attrs
        self.allowed_chain_attrs = allowed_chain_attrs

    def check_expression(self, expression: str, allowed_names: frozenset[str] = DEFAULT_ALLOWED_NAMES) -> None:
        """Validate an expression before it is compiled or saved.

        Args:
            expression (str): source text
            allowed_names (frozenset[str]): variable names it may use

        Returns:
            None: nothing; raises ValueError for bad syntax, unknown names, private attributes or disallowed calls.
        """
        try:
            tree = ast.parse(expression, mode="eval")
        except SyntaxError as exc:
            raise ValueError("Invalid or disallowed expression") from exc

        for node in ast.walk(tree):
            if not isinstance(node, self.ALLOWED_AST_NODES):
                raise ValueError(f"Disallowed expression syntax: {type(node).__name__}")
            if isinstance(node, ast.Name) and node.id not in allowed_names:
                raise ValueError(f"Unknown identifier '{node.id}' in expression")
            # Private and dunder attributes such as __class__ are blocked because they can escape the sandbox.
            if isinstance(node, ast.Attribute) and node.attr.startswith("_"):
                raise ValueError(f"Disallowed attribute access '{node.attr}' in expression")
            # `pl.<x>` must be whitelisted, `df.<column>` is a free column lookup, and any other attribute must be an
            # allowed chain method.
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "pl":
                if node.attr not in self.allowed_pl_attrs:
                    raise ValueError(f"Disallowed attribute access 'pl.{node.attr}' in expression")
            elif isinstance(node, ast.Attribute) and not (isinstance(node.value, ast.Name) and node.value.id == "df"):
                if node.attr not in self.allowed_chain_attrs:
                    raise ValueError(f"Disallowed attribute access '.{node.attr}' in expression")
            if isinstance(node, ast.Call) and not isinstance(node.func, ast.Attribute):
                raise ValueError("Calls must be method/function calls via attribute access")
