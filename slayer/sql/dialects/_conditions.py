"""Where a predicate stands, for databases whose predicates are conditions only (SQL Server, Oracle before 23ai)."""

from __future__ import annotations

from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression


def is_predicate(node: Expr) -> bool:
    """A predicate node; ``LIKE`` under its ``ESCAPE`` clause is part of that predicate."""
    if isinstance(node.parent, exp.Escape) and node.arg_key == "this":
        return False
    return isinstance(node, (exp.Predicate, exp.Connector, exp.Not, exp.Escape))


def in_condition_position(node: Expr) -> bool:
    """WHERE / HAVING / JOIN ON / CASE WHEN / CONNECT BY condition, or an operand of a connective."""
    child, parent = node, node.parent
    while isinstance(parent, exp.Paren):
        child, parent = parent, parent.parent
    if isinstance(parent, (exp.Where, exp.Having, exp.Connector, exp.Not, exp.Connect)):
        return True
    if isinstance(parent, exp.Join):
        return child.arg_key == "on"
    return isinstance(parent, exp.If) and child.arg_key == "this"


def predicate_number(predicate: Expr) -> exp.Case:
    """``CASE WHEN p THEN 1 WHEN NOT p THEN 0 END`` — NULL when ``p`` is unknown."""
    return exp.Case(ifs=[
        exp.If(this=predicate, true=exp.Literal.number(1)),
        exp.If(this=exp.Not(this=exp.Paren(this=predicate.copy())), true=exp.Literal.number(0)),
    ])


def number_condition(value: Expression) -> exp.EQ:
    """A 1 / 0 boolean value read as a condition."""
    return exp.EQ(this=value, expression=exp.Literal.number(1))
