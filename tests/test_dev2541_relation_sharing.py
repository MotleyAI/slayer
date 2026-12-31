"""Relation sharing over one statement's CTE entries (spec: sql/statement-assembly › Each distinct relation is
emitted once per statement)."""

from __future__ import annotations

from contextlib import closing
from typing import List, Sequence

import pytest
import sqlglot
from sqlglot import exp

from slayer.storage.sqlite_conn import open_connection
from slayer.sql.render.cte_assembly import CteEntry, SharedRelations, assemble_with_chain, share_relations
from tests import _one_relation_law as law
from tests._ossie_gate import TIER1_DIALECTS, sqlglot_name


def _q(sql: str) -> exp.Select:
    tree = sqlglot.parse_one(sql)
    assert isinstance(tree, exp.Select)
    return tree


def _entry(name: str, sql: str, *, deps: Sequence[str] = (), columns: Sequence[str] = (), recursive: bool = False,
           quoted: bool = False) -> CteEntry:
    return CteEntry(name=name, query=_q(sql), depends_on=list(deps), columns=[exp.to_identifier(c) for c in columns],
                    recursive=recursive, quoted=quoted)


def _names(shared: SharedRelations) -> List[str]:
    return [e.name for e in shared.entries]


def _table_names(node: exp.Expr) -> set[str]:
    return {t.name for t in node.find_all(exp.Table)}


def _qualifiers(node: exp.Expr) -> set[str]:
    return {c.table for c in node.find_all(exp.Column) if c.table}


def _statement(shared: SharedRelations) -> exp.Select:
    return assemble_with_chain(entries=shared.entries, final=shared.final)


class TestCollapse:
    def test_equal_entries_keep_the_first(self) -> None:
        shared = share_relations(entries=[_entry("a", "SELECT x FROM t"), _entry("b", "SELECT x FROM t")],
                                 final=_q("SELECT b.x FROM b"))
        assert _names(shared) == ["a"]
        assert shared.survivor == {"b": "a"}

    def test_a_chain_collapses_bottom_up(self) -> None:
        shared = share_relations(
            entries=[_entry("a", "SELECT x FROM t"), _entry("b", "SELECT x FROM t"),
                     _entry("c", "SELECT a.x FROM a", deps=["a"]), _entry("d", "SELECT b.x FROM b", deps=["b"])],
            final=_q("SELECT c.x, d.x AS y FROM c CROSS JOIN d"),
        )
        assert _names(shared) == ["a", "c"]
        assert shared.survivor == {"b": "a", "d": "c"}
        assert _table_names(shared.entries[1].query) == {"a"}

    def test_the_final_select_reads_the_survivor(self) -> None:
        shared = share_relations(entries=[_entry("a", "SELECT 1 AS x"), _entry("b", "SELECT 1 AS x")],
                                 final=_q("SELECT a.x, b.x AS y FROM a JOIN b ON a.x = b.x"))
        assert _table_names(shared.final) == {"a"}
        # The self-join keeps the dropped spelling as its range alias.
        assert sorted((t.name, t.alias) for t in shared.final.find_all(exp.Table)) == [("a", ""), ("a", "b")]
        with open_connection(":memory:") as con:
            assert con.execute(_statement(shared).sql(dialect="sqlite")).fetchall() == [(1, 1)]

    def test_depends_on_is_rekeyed(self) -> None:
        shared = share_relations(
            entries=[_entry("a", "SELECT x FROM t"), _entry("b", "SELECT x FROM t"),
                     _entry("e", "SELECT b.x, 1 AS one FROM b", deps=["b"])],
            final=_q("SELECT e.x FROM e"),
        )
        assert [e.depends_on for e in shared.entries if e.name == "e"] == [["a"]]

    def test_no_dropped_name_is_bound_anywhere(self) -> None:
        shared = share_relations(
            entries=[_entry("a", "SELECT x FROM t"), _entry("b", "SELECT x FROM t"),
                     _entry("c", "SELECT b.x, 2 AS two FROM b WHERE b.x > 0", deps=["b"])],
            final=_q("SELECT b.x, c.two FROM b JOIN c ON b.x = c.x"),
        )
        statement = _statement(shared)
        assert "b" not in _table_names(statement)
        assert "b" not in _qualifiers(statement)
        assert law.twin_relations(statement) == []


class TestNotShared:
    def test_different_column_lists_stay_separate(self) -> None:
        shared = share_relations(
            entries=[_entry("a", "SELECT x FROM t", columns=["k"]), _entry("b", "SELECT x FROM t", columns=["j"])],
            final=_q("SELECT a.k, b.j FROM a CROSS JOIN b"),
        )
        assert _names(shared) == ["a", "b"]
        assert shared.survivor == {}

    def test_different_quoting_stays_separate(self) -> None:
        shared = share_relations(
            entries=[_entry("a", "SELECT x FROM t"), _entry("B", "SELECT x FROM t", quoted=True)],
            final=_q('SELECT a.x, "B".x AS y FROM a CROSS JOIN "B"'),
        )
        assert _names(shared) == ["a", "B"]

    def test_a_recursive_entry_is_never_shared(self) -> None:
        shared = share_relations(
            entries=[_entry("a", "SELECT 1 AS n", recursive=True), _entry("b", "SELECT 1 AS n", recursive=True)],
            final=_q("SELECT a.n FROM a CROSS JOIN b"),
        )
        assert _names(shared) == ["a", "b"]


class TestScoping:
    BODIES = {
        "derived": "SELECT b.x FROM (SELECT x FROM u) AS b",
        "alias": "SELECT b.x FROM a AS b",
        "nested": "WITH b AS (SELECT 1 AS x) SELECT b.x FROM b",
    }

    @pytest.mark.parametrize("shape", sorted(BODIES))
    def test_a_shadowing_name_is_never_redirected(self, shape: str) -> None:
        body = self.BODIES[shape]
        shared = share_relations(
            entries=[_entry("a", "SELECT x FROM t"), _entry("b", "SELECT x FROM t"),
                     _entry("c", body, deps=["a"] if shape == "alias" else [])],
            final=_q("SELECT c.x FROM c"),
        )
        kept = next(e for e in shared.entries if e.name == "c")
        assert kept.query == _q(body)

    RUNNABLE = {
        "derived": ("SELECT b.x FROM (SELECT 2 AS x) AS b", 2),
        "alias": ("SELECT b.x FROM a AS b", 1),
        "nested": ("WITH b AS (SELECT 2 AS x) SELECT b.x FROM b", 2),
    }

    @pytest.mark.parametrize("shape", sorted(RUNNABLE))
    def test_a_shadowing_statement_renders_and_runs(self, shape: str) -> None:
        body, expected = self.RUNNABLE[shape]
        shared = share_relations(
            entries=[_entry("a", "SELECT 1 AS x"), _entry("b", "SELECT 1 AS x"),
                     _entry("c", body, deps=["a"] if shape == "alias" else [])],
            final=_q("SELECT c.x FROM c CROSS JOIN b"),
        )
        statement = _statement(shared)
        for dialect in TIER1_DIALECTS:
            assert sqlglot.parse_one(statement.sql(dialect=sqlglot_name(dialect)), read=sqlglot_name(dialect)) is not None, dialect
        with open_connection(":memory:") as con:
            assert con.execute(statement.sql(dialect="sqlite")).fetchall() == [(expected,)]
        duckdb = pytest.importorskip("duckdb")
        with closing(duckdb.connect()) as dcon:
            assert dcon.execute(statement.sql(dialect="duckdb")).fetchall() == [(expected,)]

    #: Finals reading ``b`` where a nested scope holds the survivor's name ``a``; each reads 1.
    CAPTURING = {
        "nested_with": "SELECT q.x FROM (WITH a AS (SELECT 2 AS x) SELECT x FROM b) AS q",
        "nested_alias": "SELECT (SELECT b.x FROM (SELECT 2 AS x) AS a) AS x FROM b",
    }

    @pytest.mark.parametrize("shape", sorted(CAPTURING))
    def test_a_rebound_reference_is_never_captured_by_a_nested_scope(self, shape: str) -> None:
        shared = share_relations(entries=[_entry("a", "SELECT 1 AS x"), _entry("b", "SELECT 1 AS x")],
                                 final=_q(self.CAPTURING[shape]))
        with open_connection(":memory:") as con:
            assert con.execute(_statement(shared).sql(dialect="sqlite")).fetchall() == [(1,)]

    def test_a_rebound_reference_keeps_its_name_beside_a_derived_table_aliased_like_its_survivor(self) -> None:
        # The derived table is built as the generator builds one: its alias a bare identifier.
        final = _q("SELECT b.x FROM b AS b").join(
            exp.Subquery(this=_q("SELECT 2 AS x"), alias=exp.to_identifier("a")), on="b.x < a.x")
        shared = share_relations(entries=[_entry("a", "SELECT 1 AS x"), _entry("b", "SELECT 1 AS x")], final=final)
        with open_connection(":memory:") as con:
            assert con.execute(_statement(shared).sql(dialect="sqlite")).fetchall() == [(1,)]

    def test_a_physical_table_named_like_a_later_twin_is_never_redirected(self) -> None:
        # ``c`` precedes the CTE ``b``, so its ``b`` is the physical table (x = 2).
        shared = share_relations(
            entries=[_entry("a", "SELECT 1 AS x"), _entry("c", "SELECT x FROM b"), _entry("b", "SELECT 1 AS x")],
            final=_q("SELECT c.x FROM c"),
        )
        with open_connection(":memory:") as con:
            con.execute("CREATE TABLE b (x INTEGER)")
            con.execute("INSERT INTO b VALUES (2)")
            assert con.execute(_statement(shared).sql(dialect="sqlite")).fetchall() == [(2,)]

    def test_a_quoted_reference_binds_by_exact_spelling(self) -> None:
        shared = share_relations(
            entries=[_entry("a", "SELECT x FROM t"), _entry("Bq", "SELECT x FROM t", quoted=True),
                     _entry("a2", "SELECT x FROM t", quoted=True),
                     _entry("c", 'SELECT "a2".x FROM "a2" CROSS JOIN bq', deps=["a2"])],
            final=_q("SELECT c.x FROM c"),
        )
        assert shared.survivor == {"a2": "Bq"}
        c = next(e for e in shared.entries if e.name == "c")
        assert _table_names(c.query) == {"Bq", "bq"}
        assert c.depends_on == ["Bq"]


class TestStageRelations:
    def test_a_stage_relation_survives_over_an_earlier_non_stage_twin(self) -> None:
        shared = share_relations(
            entries=[_entry("_base", "SELECT x FROM t"), _entry("stage_s", "SELECT x FROM t"),
                     _entry("c", "SELECT _base.x FROM _base", deps=["_base"])],
            final=_q("SELECT c.x, stage_s.x AS y FROM c CROSS JOIN stage_s"),
            stage_relations=frozenset({"stage_s"}),
        )
        assert "stage_s" in _names(shared)
        assert "_base" not in _names(shared)
        assert shared.survivor == {"_base": "stage_s"}
        assert _table_names(next(e for e in shared.entries if e.name == "c").query) == {"stage_s"}
        assert _names(shared).index("stage_s") < _names(shared).index("c")

    def test_two_equal_stages_keep_the_first(self) -> None:
        shared = share_relations(
            entries=[_entry("s1", "SELECT x FROM t"), _entry("s2", "SELECT x FROM t")],
            final=_q("SELECT s1.x, s2.x AS y FROM s1 CROSS JOIN s2"),
            stage_relations=frozenset({"s1", "s2"}),
        )
        assert _names(shared) == ["s1"]
        assert shared.survivor == {"s2": "s1"}
