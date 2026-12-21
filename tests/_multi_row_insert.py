"""One INSERT of several rows in a server dialect's own form (Oracle before 23ai has no multi-row VALUES)."""

from __future__ import annotations

from collections.abc import Sequence


def insert_rows(table: str, rows: Sequence[str], *, dialect: str, columns: Sequence[str] = ()) -> str:
    """``rows`` are parenthesised value lists; on Oracle an ``INSERT ALL … SELECT 1 FROM dual``."""
    target = f"{table} ({', '.join(columns)})" if columns else table
    if dialect == "oracle":
        return "INSERT ALL " + " ".join(f"INTO {target} VALUES {row}" for row in rows) + " SELECT 1 FROM dual"
    return f"INSERT INTO {target} VALUES {', '.join(rows)}"
