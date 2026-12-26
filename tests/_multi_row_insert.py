"""One INSERT of several rows in a server dialect's own form (Oracle before 23ai has no multi-row VALUES; Snowflake's
VALUES takes constants only)."""

from __future__ import annotations

from collections.abc import Sequence


def insert_rows(table: str, rows: Sequence[str], *, dialect: str, columns: Sequence[str] = ()) -> str:
    """``rows`` are parenthesised value lists; on Oracle an ``INSERT ALL … SELECT 1 FROM dual``, on Snowflake a
    ``UNION ALL`` of ``SELECT``s."""
    target = f"{table} ({', '.join(columns)})" if columns else table
    if dialect == "oracle":
        return "INSERT ALL " + " ".join(f"INTO {target} VALUES {row}" for row in rows) + " SELECT 1 FROM dual"
    if dialect == "snowflake":
        return f"INSERT INTO {target} " + " UNION ALL ".join(f"SELECT {row.strip()[1:-1]}" for row in rows)
    return f"INSERT INTO {target} VALUES {', '.join(rows)}"
