"""SQL text as the statement path emits it: parsed, its introduced names encoded, then length-fitted."""

from __future__ import annotations

from collections.abc import Sequence
from typing import cast

import sqlglot
from sqlglot.expressions.core import Expression

from slayer.sql.dialects.base import SqlDialect


def encoded_sql(dialect: SqlDialect, sql: str, *, aliases: Sequence[str] = (),
                exempt: frozenset[str] = frozenset()) -> str:
    tree, emitted = dialect.encode_names(cast(Expression, sqlglot.parse_one(sql, dialect=dialect.sqlglot_name)),
                                         exempt=exempt)
    rendered = dialect.masked(tree.sql(dialect=dialect.sqlglot_name))
    return dialect.fit_emitted(rendered, aliases=aliases, exempt=exempt | emitted).sql
