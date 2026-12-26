"""Oracle reads a key-less table's keys through the Inspector alone: it has no INFORMATION_SCHEMA."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.sql.dialects import base as dialects_base
from slayer.sql.dialects.oracle import OracleDialect


class _KeylessInspector:
    def get_pk_constraint(self, table: str, schema: str | None = None) -> dict[str, Any]:
        return {"constrained_columns": [], "name": None}

    def get_foreign_keys(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return []

    def get_unique_constraints(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return []

    def get_indexes(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return []


def test_a_keyless_table_sends_no_information_schema_query(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[str] = []

    def _fetch(connection: Any, query: Any, *, dialect: str) -> list[tuple[Any, ...]]:
        sent.append(query.sql(dialect=dialect))
        raise RuntimeError("ORA-00942: table or view does not exist")

    monkeypatch.setattr(dialects_base, "fetch", _fetch)
    keys = OracleDialect().reflect_table_keys(connection=None, inspector=_KeylessInspector(), table="EVENTS",
                                              schema="APP", catalog=None)
    assert sent == []
    assert keys.primary_key == []
    assert keys.failed_reads == []
