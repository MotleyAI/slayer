"""Removes, on DuckDB 1.x, the relation methods DuckDB 2.0.1 removed, so a relation read fails on every version."""

from __future__ import annotations

from typing import Any, Callable, NoReturn

import duckdb

#: DuckDB 2.0.1's removed relation methods and the replacement its error names.
REMOVED_METHODS: dict[str, str] = {
    "fetchone": "rel.limit(1).fetchall()",
    "fetchmany": "rel.limit(n).fetchall()",
    "fetch_df_chunk": "rel.to_arrow_reader() to read in batches, or rel.limit(n).df()",
    "execute": "rel.materialize() to run it once and keep its rows, or a method such as fetchall()",
}


def _stub(name: str, replacement: str) -> Callable[..., NoReturn]:
    def removed(*_args: Any, **_kwargs: Any) -> NoReturn:
        raise AttributeError(
            f"Relations no longer have {name}(): a relation keeps no result between calls, "
            f"so every call runs it again. Use {replacement} instead"
        )

    return removed


def install() -> None:
    """Stub each removed method the relation class still has; a no-op on DuckDB 2.x."""
    relation = duckdb.DuckDBPyRelation
    for name, replacement in REMOVED_METHODS.items():
        if hasattr(relation, name):
            setattr(relation, name, _stub(name, replacement))
