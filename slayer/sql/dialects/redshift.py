"""RedshiftDialect: a Postgres 8 fork without ``IS NOT DISTINCT FROM``."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, ClassVar

from sqlglot.expressions.core import Expression

from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.postgres import describe_pg_cursor_column
from slayer.sql.dialects.reflection import ResultColumnType


class RedshiftDialect(SqlDialect):
    sqlglot_name: str = "redshift"
    native_lists: ClassVar[bool] = False
    database_name: ClassVar[str] = "Redshift"
    ds_type_aliases: frozenset[str] = frozenset({"redshift"})
    sa_backend_names: frozenset[str] = frozenset({"redshift"})
    explain_prefix: str | None = "EXPLAIN"
    explain_postfix: str = ""
    log10_native: bool = True
    log2_native: bool = False
    max_identifier_bytes: int | None = 127
    approx_count_distinct_native: bool = True

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        return describe_pg_cursor_column(description_row)

    def build_null_safe_eq(self, left: Expression, right: Expression) -> Expression:
        """Redshift (Postgres 8.0.2 fork) has no ``IS NOT DISTINCT
        FROM`` — emit the expanded ``a = b OR (a IS NULL AND b IS NULL)``."""
        return self._expanded_null_safe_eq(left, right)
