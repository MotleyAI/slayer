"""Help notes that a newcomer run found missing: agents read help:sql before they write SLayer SQL."""

from __future__ import annotations

from slayer.help import builtin_catalog


def _body(topic_id: str) -> str:
    return next(t.body for t in builtin_catalog().topics if t.id == topic_id)


def test_sql_help_warns_that_least_and_greatest_propagate_null() -> None:
    body = _body("sql")
    assert "`GREATEST` and `LEAST` are\nNULL when any argument is NULL" in body
    assert "coalesce(c, a, b)" in body
