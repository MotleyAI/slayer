"""Every dialect renders a dataset's filtered dataset: a derived table, inlined to-one joins, an association in its form."""

from __future__ import annotations

from typing import Any

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expr

from slayer.core.query import SlayerQuery
from slayer.engine.plan import plan_query
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.generator import SQLGenerator
from tests._dev2210_fixtures import bundle, table_datasets
from tests._ossie_gate import TIER1_DIALECTS, sqlglot_name
from tests._trusted import trusting_all

SHAPES: dict[str, dict[str, Any]] = {
    "filtered-root": {"population": "done_orders", "dimensions": ["done_orders.id"]},
    "inlined-to-one-filter": {"population": "returns_of_done", "dimensions": ["returns_of_done.id"]},
    "association-filter": {"population": "ups_orders", "dimensions": ["ups_orders.id"]},
    "join-target": {"population": "returns", "dimensions": ["returns.id", "done_orders.status"]},
    "association-join-target": {"population": "returns", "dimensions": ["returns.id", "ups_orders.id"]},
    "pushed-down": {"population": "orders", "dimensions": ["orders.id"], "filter": ["late_returns.id is null"]},
    "forced-association": {"population": "returns_of_done", "dimensions": ["returns_of_done.id"]},
}


def _render(query: dict[str, Any], *, dialect: str, force_association: bool = False) -> str:
    """``render`` over trusted fixture datasets: these pins describe the inline-join lowering of trusted hops."""
    q = SlayerQuery.model_validate(query)
    assert isinstance(q.population, str)
    b = bundle(q.population, dialect=dialect, datasets=trusting_all(table_datasets()))
    gen = SQLGenerator(dialect=dialect_for_ds_type(dialect), force_association_filters=force_association)
    return gen.generate_from_planned(plan_query(query=q, bundle=b), bundle=b)


def _tree(shape: str, dialect: str) -> Expr:
    sql = _render(SHAPES[shape], dialect=dialect, force_association=shape == "forced-association")
    statements = sqlglot.parse(sql, read=sqlglot_name(dialect))
    assert len(statements) == 1, sql
    assert statements[0] is not None, sql
    return statements[0]


def _mentions(node: Expr, literal: str) -> bool:
    return any(isinstance(n, exp.Literal) and n.this == literal for n in node.walk())


def _restricting_selects(tree: Expr, literal: str) -> list[exp.Select]:
    """SELECTs whose own WHERE tests ``literal``."""
    return [
        s for s in tree.find_all(exp.Select)
        if (where := s.args.get("where")) is not None and _mentions(where, literal)
    ]


def _derived_tables(tree: Expr, literal: str) -> list[exp.Select]:
    """Restricting SELECTs that are derived tables."""
    return [s for s in _restricting_selects(tree, literal) if isinstance(s.parent, exp.Subquery)]


def _exists(tree: Expr, literal: str) -> list[exp.Exists]:
    return [e for e in tree.find_all(exp.Exists) if _mentions(e, literal)]


#: Dialects restricting by a keyed join: a joined derived table, never an ``EXISTS``.
KEYED = ("trino", "presto", "spark", "snowflake", "redshift", "bigquery", "clickhouse")


def _associates(tree: Expr, literal: str, *, dialect: str) -> bool:
    """``literal``'s association is ``dialect``'s form: a keyed join, else an ``EXISTS``."""
    if dialect not in KEYED:
        return bool(_exists(tree, literal))
    joined = any(isinstance(j.this, exp.Subquery) and _mentions(j.this, literal) for j in tree.find_all(exp.Join))
    return joined and not _exists(tree, literal)


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
@pytest.mark.parametrize("shape", list(SHAPES))
def test_renders_valid_sql(shape, dialect):
    _tree(shape, dialect)


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
class TestShapes:
    def test_filtered_root_is_a_derived_table(self, dialect):
        tree = _tree("filtered-root", dialect)
        assert _derived_tables(tree, "done")
        assert all(isinstance(s.parent, exp.Subquery) for s in _restricting_selects(tree, "done"))

    def test_to_one_filter_read_is_inlined(self, dialect):
        tree = _tree("inlined-to-one-filter", dialect)
        assert not list(tree.find_all(exp.Exists))
        joins = [j for j in tree.find_all(exp.Join) if isinstance(j.this, exp.Subquery) and _mentions(j.this, "done")]
        assert any(isinstance(j.parent_select.parent, exp.Subquery) for j in joins if j.parent_select is not None)

    def test_unproven_filter_read_is_an_association(self, dialect):
        assert _associates(_tree("association-filter", dialect), "ups", dialect=dialect)

    def test_forced_association_of_a_to_one_read(self, dialect):
        assert _associates(_tree("forced-association", dialect), "done", dialect=dialect)

    def test_join_target_restricted_before_the_join(self, dialect):
        tree = _tree("join-target", dialect)
        assert any(isinstance(j.this, exp.Subquery) and _mentions(j.this, "done") for j in tree.find_all(exp.Join))
        assert all(isinstance(s.parent, exp.Subquery) for s in _restricting_selects(tree, "done"))

    def test_association_join_target(self, dialect):
        tree = _tree("association-join-target", dialect)
        assert _associates(tree, "ups", dialect=dialect)
        assert any(isinstance(j.this, exp.Subquery) and _mentions(j.this, "ups") for j in tree.find_all(exp.Join))

    def test_pushed_down_filter_reads_the_filtered_target(self, dialect):
        assert _mentions(_tree("pushed-down", dialect), "late")
