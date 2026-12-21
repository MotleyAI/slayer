"""Spec: sql/forced-filters › A list's elements are scoped on Spark."""

from __future__ import annotations

from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.database.client import SlayerSQLClient
from slayer.engine.cache import QueryCache
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.physical_tables import physical_tables
from slayer.sql.session_policy import apply_session_policy
from tests._dev2189_fixtures import (
    POLICIES, SHAPES, TENANT, correlating_profile, emission_engine, parsed_query, stub_has_column,
)
from tests._ossie_gate import sqlglot_name

FAMILY = ("spark", "databricks")
JOIN_POLICY = POLICIES["join_multi_hop"]
STORED = frozenset({"regions", "customers", "orders", "items"})

#: Shape → (query, the generator its list relation holds).
LIST_QUERIES: dict[str, tuple[Any, str]] = {
    "joined": (SHAPES["list_unnest"], "EXPLODE"),
    "positioned": ({"population": "items", "dimensions": ["items.id"],
                    "metrics": [{"metric": "count(orders.tags.*)", "alias": "n"}]}, "POSEXPLODE"),
}


async def _prepared(dialect: str, payload: Any, *, policy: bool) -> Any:
    async with emission_engine(dialect) as (base, _):
        engine = SlayerQueryEngine(storage=base.storage, policy=JOIN_POLICY if policy else None)
        try:
            main, named, ds, chain = await engine._normalize_input(payload, runtime_kwarg={}, prefer_data_source=None)
            return await engine._prepare_pipeline(query=main, named_queries=named, runtime_kwarg={},
                                                  prefer_data_source=ds, splice_chain=chain)
        finally:
            engine.close()


def _stored_names(tree: exp.Expr, *, dialect: str) -> list[str]:
    """The statement's physical tables by name; one that is no stored table fails."""
    tables = physical_tables(tree, sql_dialect=dialect_for_ds_type(dialect))
    assert all(isinstance(t.this, exp.Identifier) and t.name for t in tables), [t.sql() for t in tables]
    return sorted(t.name for t in tables)


@pytest.mark.parametrize("shape", sorted(LIST_QUERIES))
@pytest.mark.parametrize("dialect", FAMILY)
async def test_a_lists_elements_are_scoped_under_a_join_ruleset(dialect: str, shape: str,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SlayerSQLClient, "server_profile", correlating_profile)
    query, generator = LIST_QUERIES[shape]
    scoped = await _prepared(dialect, query, policy=True)
    tree = parsed_query(scoped.sql, dialect=dialect)
    assert "EXPLODE" in scoped.sql.upper(), scoped.sql
    assert ("POSEXPLODE" in scoped.sql.upper()) == (generator == "POSEXPLODE"), scoped.sql
    names = _stored_names(tree, dialect=dialect)
    assert set(names) <= STORED, scoped.sql
    assert {"orders", "customers"} <= set(names), scoped.sql  # the ruleset's hop to its anchor
    assert f"{TENANT} = " in scoped.sql.replace("`", ""), scoped.sql
    assert set(scoped.tables) == {QueryCache._normalize_table_expr(t, scoped.dialect) for t in physical_tables(tree, sql_dialect=dialect_for_ds_type(dialect))}


@pytest.mark.parametrize("shape", sorted(LIST_QUERIES))
@pytest.mark.parametrize("dialect", FAMILY)
async def test_the_scoped_tables_are_those_of_another_native_list_dialect(dialect: str, shape: str,
                                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SlayerSQLClient, "server_profile", correlating_profile)
    query, _ = LIST_QUERIES[shape]
    scoped = await _prepared(dialect, query, policy=True)
    reference = await _prepared("postgres", query, policy=True)
    assert _stored_names(parsed_query(scoped.sql, dialect=dialect), dialect=dialect) == _stored_names(
        parsed_query(reference.sql, dialect="postgres"), dialect="postgres")


@pytest.mark.parametrize("shape", sorted(LIST_QUERIES))
@pytest.mark.parametrize("dialect", FAMILY)
async def test_an_unscoped_list_statement_reads_stored_tables_alone(dialect: str, shape: str,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SlayerSQLClient, "server_profile", correlating_profile)
    query, _ = LIST_QUERIES[shape]
    plain = await _prepared(dialect, query, policy=False)
    names = set(_stored_names(parsed_query(plain.sql, dialect=dialect), dialect=dialect))
    assert "orders" in names, plain.sql
    assert names <= STORED, plain.sql


@pytest.mark.parametrize("positioned", [False, True], ids=["plain", "positioned"])
@pytest.mark.parametrize("leading", [True, False], ids=["leading", "joined"])
@pytest.mark.parametrize("dialect", FAMILY)
def test_a_list_relation_is_no_physical_table(dialect: str, leading: bool, positioned: bool) -> None:
    """The relation as a subquery's first FROM item, and joined to its parent, built and rendered."""
    sql_dialect = dialect_for_ds_type(dialect)
    relation = sql_dialect.list_relation(
        exp.column("tags", table="orders"), alias=exp.to_identifier("t"), element=DataType.STRING, leading=leading,
        positioned=positioned).relation
    orders = exp.to_table("orders")
    if leading:
        inner = exp.select(exp.Literal.number(1)).from_(relation)
        statement = exp.select(exp.column("id", table="orders")).from_(orders).where(exp.Exists(this=inner))
    else:
        statement = exp.select(exp.column("value", table="t")).from_(orders).join(relation, join_type="CROSS")
    rendered = sqlglot.parse_one(statement.sql(dialect=sqlglot_name(dialect)), read=sqlglot_name(dialect))
    for tree in (statement, rendered):
        assert _stored_names(tree, dialect=dialect) == ["orders"], tree.sql(dialect=sqlglot_name(dialect))
    scoped = apply_session_policy(statement, sql_dialect=sql_dialect, policy=JOIN_POLICY, has_column=stub_has_column)
    assert set(_stored_names(scoped, dialect=dialect)) == {"orders", "customers"}, scoped.sql(dialect=sqlglot_name(dialect))
