"""RedshiftDialect: a Postgres 8 fork without ``IS NOT DISTINCT FROM``."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, ClassVar

from sqlglot import exp
from sqlglot.expressions.core import Expression
from sqlglot.expressions.datatypes import DType

from slayer.sql.dialects.base import (
    SET_TRANSACTION_READ_ONLY,
    TIER2_LIBRARY,
    TIER2_NATIVE_FUNCTIONS,
    IdentifierFolding,
    NativeFn,
    SqlDialect,
)
from slayer.sql.dialects.postgres import PG_SYSTEM_SCHEMA_PREFIXES, PG_SYSTEM_SCHEMAS, describe_pg_cursor_column
from slayer.sql.dialects.reflection import ResultColumnType


class RedshiftDialect(SqlDialect):
    enforces_unique_keys: ClassVar[bool] = False
    sqlglot_name: str = "redshift"
    database_name: ClassVar[str] = "Redshift"
    system_schemas: ClassVar[frozenset[str]] = PG_SYSTEM_SCHEMAS
    system_schema_prefixes: ClassVar[tuple[str, ...]] = PG_SYSTEM_SCHEMA_PREFIXES
    library_functions: ClassVar[frozenset[str]] = TIER2_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = TIER2_NATIVE_FUNCTIONS
    ilike_native: ClassVar[bool] = True
    vendor_cast_types: ClassVar[frozenset[DType]] = frozenset({exp.DataType.Type.MONEY})
    ds_type_aliases: frozenset[str] = frozenset({"redshift"})
    identifier_folding: ClassVar[IdentifierFolding] = "lower"
    sa_backend_names: frozenset[str] = frozenset({"redshift"})
    explain_prefix: str | None = "EXPLAIN"
    log10_native: bool = True
    log2_native: bool = False
    max_identifier_bytes: int | None = 127
    approx_count_distinct_native: bool = True
    read_only_transaction_sql: ClassVar[str | None] = SET_TRANSACTION_READ_ONLY

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        return describe_pg_cursor_column(description_row)

    def build_null_safe_eq(self, left: Expression, right: Expression) -> Expression:
        """Redshift (Postgres 8.0.2 fork) has no ``IS NOT DISTINCT
        FROM`` — emit the expanded two-valued form."""
        return self._expanded_null_safe_eq(left, right)
