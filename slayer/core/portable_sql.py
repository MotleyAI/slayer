"""The canonical writer of the ``OSSIE_SQL_2026`` text SLayer stores or emits: ``INTERVAL`` arithmetic is respelled
``DATEADD(unit, n, x)`` and a ``x::type`` cast ``CAST(x AS type)``, every other byte kept as written."""

from __future__ import annotations

from typing import Any

from slayer.core.field_expression import Expression
from slayer.core.syntax import respell_portable

__all__ = ["portable_entity_expression", "portable_expression", "portable_sql"]


def portable_sql(text: str) -> str:
    """``text`` with each ``INTERVAL`` arithmetic respelled ``DATEADD(unit, n, x)`` and each ``::`` cast
    ``CAST(x AS type)``; unchanged when it holds none, or when the respelling cannot be proven to keep its meaning."""
    return respell_portable(text)


def portable_expression(expression: Expression) -> Expression:
    """A SLayer expression with its portable text in the canonical writer's spelling."""
    if isinstance(expression, str):
        return portable_sql(expression)
    sql = portable_sql(expression.sql) if expression.sql is not None else None
    return expression.model_copy(update={"sql": sql}) if sql != expression.sql else expression


def portable_entity_expression(expression: Any) -> Any:
    """An Ossie expression object (a mapping) with its portable ``sql`` in the canonical writer's spelling; dialect
    entries are kept as written."""
    if not isinstance(expression, dict):
        return expression
    out = dict(expression)
    if isinstance(out.get("sql"), str):
        out["sql"] = portable_sql(out["sql"])
    return out
