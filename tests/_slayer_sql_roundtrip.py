"""The round trip of ``lang/printer``: a native query printed, converted back, and both dry-run on one engine.

The generated SQL texts compare as sqlglot trees after one normalisation: every ``AND``/``OR`` chain flattened,
stripped of the parentheses that only group it, its operands sorted by their rendered text.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, Optional

import sqlglot
from sqlglot import exp

import slayer.lang
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import convert
from slayer.sql.dialects import dialect_for_ds_type

QueryInput = SlayerQuery | dict[str, Any] | list[SlayerQuery | dict[str, Any]]
#: How a dry run executes a query: the engine's ``execute``, or the unpatched one a test's spy cannot see.
Execute = Callable[..., Awaitable[Any]]


def to_slayer_sql(query: Any) -> str:
    """``slayer.lang.to_slayer_sql``, reached by name so a missing printer fails only its callers."""
    return getattr(slayer.lang, "to_slayer_sql")(query)


def _operands(node: exp.Expr, kind: type[exp.Expr]) -> list[exp.Expr]:
    if isinstance(node, kind):
        return [*_operands(node.this, kind), *_operands(node.expression, kind)]
    return [node]


def _canonical(node: exp.Expr, *, dialect: Optional[str]) -> exp.Expr:
    for key, value in list(node.args.items()):
        if isinstance(value, exp.Expr):
            node.set(key, _canonical(value, dialect=dialect))
        elif isinstance(value, list):
            node.set(key, [_canonical(v, dialect=dialect) if isinstance(v, exp.Expr) else v for v in value])
    if isinstance(node, exp.Paren) and isinstance(node.this, (exp.And, exp.Or)):
        return node.this
    if isinstance(node, (exp.And, exp.Or)):
        kind = type(node)
        operands = sorted(_operands(node, kind), key=lambda o: o.sql(dialect=dialect))
        joined = operands[0]
        for operand in operands[1:]:
            joined = kind(this=joined, expression=operand)
        return joined
    return node


def normalised(sql: str, *, dialect: Optional[str]) -> exp.Expr:
    """``sql`` parsed in ``dialect`` with its ``AND``/``OR`` chains flattened, ungrouped and sorted."""
    return _canonical(sqlglot.parse_one(sql, dialect=dialect), dialect=dialect)


async def engine_dialect(engine: SlayerQueryEngine, *, data_source: Optional[str] = None) -> Optional[str]:
    """The sqlglot dialect of ``engine``'s datasources when they share one (``data_source``'s when named)."""
    names = [data_source] if data_source is not None else await engine.storage.list_datasources()
    configs = [await engine.storage.get_datasource(n) for n in names]
    dialects = {dialect_for_ds_type(c.type).sqlglot_name for c in configs if c is not None}
    return dialects.pop() if len(dialects) == 1 else None


async def generated_sql(engine: SlayerQueryEngine, query: QueryInput, *, variables: Optional[dict[str, Any]] = None,
                        data_source: Optional[str] = None, execute: Optional[Execute] = None) -> str:
    """The SQL a dry run of ``query`` generates."""
    run = execute or engine.execute
    response = await run(query, variables=variables, dry_run=True, data_source=data_source)
    assert response.sql is not None
    return response.sql


async def sql_difference(engine: SlayerQueryEngine, original: QueryInput, converted: QueryInput, *,
                         variables: Optional[dict[str, Any]] = None, data_source: Optional[str] = None,
                         execute: Optional[Execute] = None) -> Optional[str]:
    """Why ``converted`` generates other SQL than ``original`` under the normalisation; ``None`` when it does not."""
    dialect = await engine_dialect(engine, data_source=data_source)
    want = await generated_sql(engine, original, variables=variables, data_source=data_source, execute=execute)
    got = await generated_sql(engine, converted, variables=variables, data_source=data_source, execute=execute)
    if normalised(want, dialect=dialect) == normalised(got, dialect=dialect):
        return None
    return f"generated SQL differs\n--- original\n{want}\n--- converted\n{got}"


async def round_trip_problem(engine: SlayerQueryEngine, query: QueryInput, *,
                             variables: Optional[dict[str, Any]] = None,
                             data_source: Optional[str] = None, execute: Optional[Execute] = None) -> Optional[str]:
    """Why ``query`` does not round-trip through the printer on ``engine``; ``None`` when it does."""
    text = to_slayer_sql(query)
    conversion = await convert(engine, text, conformance="slayer", data_source=data_source)
    converted: list[SlayerQuery | dict[str, Any]] = [*conversion.queries]
    problem = await sql_difference(engine, query, converted, variables=variables, data_source=data_source,
                                   execute=execute)
    return None if problem is None else f"{problem}\n--- statement\n{text}"
