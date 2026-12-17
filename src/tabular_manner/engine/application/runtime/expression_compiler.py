"""Evaluates user expressions by walking their syntax tree instead of calling eval()."""

import ast
import operator

import polars as pl


class ExpressionCompiler:
    """Evaluates whitelisted expressions (names, calls, operators) into values or Polars expressions."""

    BIN_OPS = {
        ast.Add: operator.add,
        ast.Sub: operator.sub,
        ast.Mult: operator.mul,
        ast.Div: operator.truediv,
        ast.Mod: operator.mod,
    }

    COMPARE_OPS = {
        ast.Eq: operator.eq,
        ast.NotEq: operator.ne,
        ast.Lt: operator.lt,
        ast.LtE: operator.le,
        ast.Gt: operator.gt,
        ast.GtE: operator.ge,
    }

    def evaluate(self, expression: str, names: dict[str, object]) -> object:
        """Evaluate an expression.

        Args:
            expression (str): source text
            names (dict[str, object]): variables the expression may use

        Returns:
            object: result, usually a pl.Expr.
        """
        tree = ast.parse(expression, mode="eval")
        return self._eval(tree.body, names)

    def _eval(self, node: ast.AST, names: dict[str, object]) -> object:
        """Evaluate one syntax node, recursively.

        Args:
            node (ast.AST): node to evaluate
            names (dict[str, object]): variables in scope

        Returns:
            object: value of the node; raises ValueError for unsupported syntax.
        """
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.Name):
            return names[node.id]
        # Attributes and calls are resolved with getattr; safety relies on Sandbox.check_expression approving the text
        # first.
        if isinstance(node, ast.Attribute):
            return getattr(self._eval(node.value, names), node.attr)
        if isinstance(node, ast.Call):
            func = self._eval(node.func, names)
            args = [self._eval(arg, names) for arg in node.args]
            kwargs = {kw.arg: self._eval(kw.value, names) for kw in node.keywords}
            return func(*args, **kwargs)
        if isinstance(node, ast.BinOp):
            return self.BIN_OPS[type(node.op)](self._eval(node.left, names), self._eval(node.right, names))
        if isinstance(node, ast.UnaryOp):
            return self._eval_unary_op(node, names)
        if isinstance(node, ast.BoolOp):
            return self._eval_bool_op(node, names)
        if isinstance(node, ast.Compare):
            return self._eval_compare(node, names)
        raise ValueError(f"Unsupported expression syntax: {type(node).__name__}")

    def _eval_unary_op(self, node: ast.UnaryOp, names: dict[str, object]) -> object:
        """Evaluate `-x` or `not x`.

        Args:
            node (ast.UnaryOp): the operation
            names (dict[str, object]): variables in scope

        Returns:
            object: negated value or logical not.
        """
        operand = self._eval(node.operand, names)
        if isinstance(node.op, ast.USub):
            return -operand
        if isinstance(node.op, ast.Not):
            # Python's `not` cannot be overloaded, so Polars expressions use `~` instead.
            return ~operand if isinstance(operand, pl.Expr) else not operand
        raise ValueError(f"Unsupported expression syntax: {type(node.op).__name__}")

    def _eval_bool_op(self, node: ast.BoolOp, names: dict[str, object]) -> object:
        """Evaluate chained `and` / `or`.

        Args:
            node (ast.BoolOp): the operation
            names (dict[str, object]): variables in scope

        Returns:
            object: combined value.
        """
        is_and = isinstance(node.op, ast.And)
        result = self._eval(node.values[0], names)
        for value_node in node.values[1:]:
            # Plain values short-circuit like Python; Polars expressions are combined with & and | because `and`/`or`
            # cannot be overloaded.
            if not isinstance(result, pl.Expr) and bool(result) != is_and:
                return result
            value = self._eval(value_node, names)
            result = self._combine(result, value, is_and)
        return result

    def _eval_compare(self, node: ast.Compare, names: dict[str, object]) -> object:
        """Evaluate comparisons, including chains such as `a < b < c`.

        Args:
            node (ast.Compare): the comparison
            names (dict[str, object]): variables in scope

        Returns:
            object: comparison result, or all steps combined with AND.
        """
        left = self._eval(node.left, names)
        result = None
        for op, comparator in zip(node.ops, node.comparators, strict=True):
            right = self._eval(comparator, names)
            step = self.COMPARE_OPS[type(op)](left, right)
            result = step if result is None else self._combine(result, step, is_and=True)
            left = right
        return result

    @staticmethod
    def _combine(left: object, right: object, is_and: bool) -> object:
        """Combine two operands with and/or.

        Args:
            left (object): first operand
            right (object): second operand
            is_and (bool): True for and, False for or

        Returns:
            object: `&` or `|` for Polars expressions, otherwise Python's and/or result.
        """
        if isinstance(left, pl.Expr) or isinstance(right, pl.Expr):
            return left & right if is_and else left | right
        return right if bool(left) == is_and else left
