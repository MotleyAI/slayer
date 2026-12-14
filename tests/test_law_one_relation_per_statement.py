"""Law (python.sql.arc42.md §3.11): each distinct relation is emitted once per statement.

The conftest autouse fixture (``tests/_one_relation_law.py``) fails any test whose built statement
holds two CTEs with equal definitions; these are its self-tests.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
import sqlglot
from sqlglot import exp

from slayer.sql import generator
from tests import _one_relation_law as law


def _parse(sql: str) -> exp.Expr:
    return sqlglot.parse_one(sql)


class TestTwinRelations:
    def test_a_hand_built_duplicate_is_a_twin(self) -> None:
        stmt = _parse("WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t) SELECT * FROM a JOIN b ON a.x = b.x")
        assert law.twin_relations(stmt) == [("b", "a")]

    def test_distinct_bodies_are_not_twins(self) -> None:
        stmt = _parse("WITH a AS (SELECT x FROM t), b AS (SELECT y FROM t) SELECT * FROM a, b")
        assert law.twin_relations(stmt) == []

    def test_a_column_list_twin_is_not_a_twin(self) -> None:
        stmt = _parse("WITH a(k) AS (SELECT x FROM t), b(j) AS (SELECT x FROM t) SELECT * FROM a, b")
        assert law.twin_relations(stmt) == []

    def test_quoting_differs(self) -> None:
        stmt = _parse('WITH a AS (SELECT x FROM t), "b" AS (SELECT x FROM t) SELECT * FROM a, "b"')
        assert law.twin_relations(stmt) == []

    def test_a_recursive_twin_is_not_a_twin(self) -> None:
        stmt = _parse(
            "WITH RECURSIVE a AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM a WHERE n < 3), "
            "b AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM b WHERE n < 3) SELECT * FROM a, b"
        )
        assert law.twin_relations(stmt) == []

    def test_equal_members_of_a_recursive_with_are_not_twins(self) -> None:
        stmt = _parse(
            "WITH RECURSIVE a AS (SELECT x FROM t), b AS (SELECT x FROM t), "
            "r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM a, b, r"
        )
        assert law.twin_relations(stmt) == []

    def test_a_chain_collapses_bottom_up(self) -> None:
        stmt = _parse(
            "WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t), "
            "c AS (SELECT a.x FROM a), d AS (SELECT b.x FROM b) SELECT * FROM c, d"
        )
        assert law.twin_relations(stmt) == [("b", "a"), ("d", "c")]

    def test_a_shadowing_nested_definition_is_not_rebound(self) -> None:
        stmt = _parse(
            "WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t), "
            "c AS (SELECT x FROM a), d AS (WITH b AS (SELECT 2 AS x) SELECT x FROM b) SELECT * FROM c, d"
        )
        assert law.twin_relations(stmt) == [("b", "a")]

    def test_a_later_nested_sibling_does_not_shadow_an_earlier_one(self) -> None:
        stmt = _parse(
            "WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t), "
            "c AS (WITH n1 AS (SELECT x FROM a), a AS (SELECT 9 AS x) SELECT x FROM n1), "
            "d AS (WITH n1 AS (SELECT x FROM b), a AS (SELECT 9 AS x) SELECT x FROM n1) SELECT * FROM c, d"
        )
        assert law.twin_relations(stmt) == [("b", "a"), ("d", "c")]

    def test_a_qualifier_bound_to_a_nested_alias_is_not_rebound(self) -> None:
        stmt = _parse(
            "WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t), "
            "c AS (SELECT b.x FROM b WHERE EXISTS (SELECT 1 FROM u AS b WHERE b.x = 1)), "
            "d AS (SELECT a.x FROM a WHERE EXISTS (SELECT 1 FROM u AS b WHERE a.x = 1)) SELECT * FROM c, d"
        )
        assert law.twin_relations(stmt) == [("b", "a")]

    def test_a_nested_with_is_checked(self) -> None:
        stmt = _parse("SELECT * FROM (WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t) SELECT * FROM a, b) AS s")
        assert law.twin_relations(stmt) == [("b", "a")]


class TestHook:
    def test_every_target_exists(self) -> None:
        with pytest.MonkeyPatch.context() as mp:
            assert law.install(mp) == []

    def test_the_statement_builder_is_guarded(self) -> None:
        assert getattr(generator.build_planned_statement, law.GUARD_MARK, None)

    def test_a_built_duplicate_is_recorded(self) -> None:
        stmt = _parse("WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t) SELECT * FROM a, b")
        build = law.guard_builder(lambda: SimpleNamespace(statement=stmt), where="fake")
        build()
        found = law.take_violations()
        assert len(found) == 1
        assert "'b' = 'a'" in found[0]
        assert law.take_violations() == []

    def test_a_clean_statement_records_nothing(self) -> None:
        stmt = _parse("WITH a AS (SELECT x FROM t) SELECT * FROM a")
        law.guard_builder(lambda: SimpleNamespace(statement=stmt), where="fake")()
        assert law.take_violations() == []
