"""Oracle's per-release forms: 21c's set operators and ``ANY_VALUE``, 23ai's booleans and ``FROM``-less SELECT, an
unknown release's form every release accepts (spec: queries/scalar-functions › One meaning on every Tier-1 dialect;
lang/set-operations; queries/window-functions)."""

from __future__ import annotations

from typing import Optional

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.sql.dialects import get_dialect
from slayer.sql.dialects.base import ServerProfile
from tests._dev2015_fixtures import DS_GRANULARITIES, TWO_FACTS, spine_datasets, spine_td
from tests._dev2120_fixtures import emit_lib, lib_query
from tests._engine_helpers import _engine_generate
from tests._oracle_emission import (
    BEFORE_21,
    BEFORE_23,
    FROM_21,
    RELEASES,
    at_release,
    boolean_types,
    calls,
    in_condition_position,
    oracle_tree,
    predicates_as_values,
    projection,
    release_id,
)
from tests._time_points_fixtures import PinnedClock

_CONSERVATIVE = (*BEFORE_21, None)


@pytest.fixture(autouse=True)
def _unknown_server(monkeypatch: pytest.MonkeyPatch) -> None:
    at_release(monkeypatch, None)


# --------------------------------------------------------------------------- #
# Set operators (21c)
# --------------------------------------------------------------------------- #
_T = SlayerDataset(name="t", source="t", data_source="shop", fields=[
    DatasetField(name="k", datatype=DataType.INTEGER), DatasetField(name="v", datatype=DataType.STRING)])
_OPERATIONS = {"intersect": exp.Intersect, "except": exp.Except}


async def _set_tree(operation: str) -> Expression:
    stage = {"population": "t", "dimensions": ["t.k", "t.v"], "distinct_dimension_values": False}
    query: list[SlayerQuery | dict] = [{"name": "a", **stage}, {"name": "b", **stage, "filter": ["t.k > 0"]},
             {"name": "u", "operation": operation, "all": True, "inputs": ["a", "b"]}]
    return oracle_tree(await _engine_generate(query=query, dataset=_T, dialect="oracle"))


def _native_all(tree: Expression, operation: str) -> bool:
    return any(node.args.get("distinct") is False for node in tree.find_all(_OPERATIONS[operation]))


@pytest.mark.parametrize("operation", sorted(_OPERATIONS))
class TestSetOperators:
    @pytest.mark.parametrize("release", FROM_21)
    async def test_native_from_21c(self, monkeypatch: pytest.MonkeyPatch, operation: str, release: str) -> None:
        at_release(monkeypatch, release)
        tree = await _set_tree(operation)
        assert _native_all(tree, operation), tree.sql(dialect="oracle")

    @pytest.mark.parametrize("release", _CONSERVATIVE, ids=release_id)
    async def test_emulated_before_21c_and_when_unknown(self, monkeypatch: pytest.MonkeyPatch, operation: str,
                                                        release: Optional[str]) -> None:
        at_release(monkeypatch, release)
        tree = await _set_tree(operation)
        assert not _native_all(tree, operation), tree.sql(dialect="oracle")
        assert any(isinstance(w.this, exp.RowNumber) for w in tree.find_all(exp.Window)), tree.sql(dialect="oracle")


# --------------------------------------------------------------------------- #
# ANY_VALUE (21c)
# --------------------------------------------------------------------------- #
def _rewritten(release: Optional[str]) -> str:
    profile = ServerProfile(version=None if release is None else RELEASES[release])
    dialect = get_dialect("oracle").model_copy(update={"server_profile": profile})
    statement = sqlglot.parse_one("SELECT k, ANY_VALUE(b) AS b FROM t GROUP BY k", read="oracle")
    assert isinstance(statement, Expression)
    return dialect.rewrite_statement(statement).sql(dialect="oracle")


@pytest.mark.parametrize("release", FROM_21)
def test_any_value_is_native_from_21c(release: str) -> None:
    assert "ANY_VALUE(" in _rewritten(release).upper()


@pytest.mark.parametrize("release", _CONSERVATIVE, ids=release_id)
def test_any_value_falls_back_before_21c_and_when_unknown(release: Optional[str]) -> None:
    sql = _rewritten(release)
    assert "ANY_VALUE(" not in sql.upper(), sql
    oracle_tree(sql)


# --------------------------------------------------------------------------- #
# Booleans (23ai)
# --------------------------------------------------------------------------- #
_FLAGS = SlayerDataset(name="flags", source="flags", data_source="test", primary_key=["id"], fields=[
    DatasetField(name="id", datatype=DataType.INTEGER),
    DatasetField(name="paid", datatype=DataType.BOOLEAN, db_type="NUMBER(1)"),
    DatasetField(name="amount", datatype=DataType.FLOAT)])


async def _flags(**body: object) -> Expression:
    query = SlayerQuery.model_validate({"population": "flags", **body})
    return oracle_tree(await _engine_generate(query=query, dataset=_FLAGS, dialect="oracle"))


def _reads_as_one(tree: Expression, column: str) -> bool:
    return any(isinstance(eq.this, exp.Column) and eq.this.name.lower() == column
               and isinstance(eq.expression, exp.Literal) and eq.expression.name == "1"
               for eq in tree.find_all(exp.EQ))


_BOOLEAN_VALUES = {
    "comparison": "lib.x > 1",
    "connective": "lib.x > 1 AND lib.a IS NULL",
    "negation": "NOT (lib.x > 1)",
    "regexp_like": "regexp_like(lib.notes, 'paid')",
    "like": "lib.code LIKE 'ab%'",
}


class TestBooleans:
    @pytest.mark.parametrize("release", [*BEFORE_23, None], ids=release_id)
    @pytest.mark.parametrize("name", sorted(_BOOLEAN_VALUES))
    async def test_a_boolean_value_is_one_or_zero_before_23ai(self, monkeypatch: pytest.MonkeyPatch, name: str,
                                                              release: Optional[str]) -> None:
        at_release(monkeypatch, release)
        tree = oracle_tree(await emit_lib(lib_query(_BOOLEAN_VALUES[name]), dialect="oracle"))
        sql = tree.sql(dialect="oracle")
        assert boolean_types(tree) == [], sql
        assert predicates_as_values(tree) == [], sql
        assert isinstance(projection(tree), exp.Case), sql

    @pytest.mark.parametrize("name", sorted(_BOOLEAN_VALUES))
    async def test_a_boolean_value_is_native_on_23ai(self, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
        at_release(monkeypatch, "23ai")
        tree = oracle_tree(await emit_lib(lib_query(_BOOLEAN_VALUES[name]), dialect="oracle"))
        assert not list(projection(tree).find_all(exp.Case)), tree.sql(dialect="oracle")

    @pytest.mark.parametrize("release", BEFORE_23)
    @pytest.mark.parametrize("written", ["flags.paid", "NOT flags.paid", "flags.paid AND flags.amount > 1"])
    async def test_a_boolean_field_over_a_number_reads_as_equal_to_one(
            self, monkeypatch: pytest.MonkeyPatch, release: str, written: str) -> None:
        at_release(monkeypatch, release)
        tree = await _flags(dimensions=["flags.id"], filters=[written])
        sql = tree.sql(dialect="oracle")
        assert _reads_as_one(tree, "paid"), sql
        assert boolean_types(tree) == [], sql
        assert predicates_as_values(tree) == [], sql

    @pytest.mark.parametrize("release", BEFORE_23)
    async def test_a_boolean_field_aggregates_without_boolean_values(self, monkeypatch: pytest.MonkeyPatch,
                                                                    release: str) -> None:
        at_release(monkeypatch, release)
        tree = await _flags(metrics=[{"metric": "count(flags.*)", "alias": "n"},
                                     {"metric": "sum(CASE WHEN flags.paid THEN flags.amount END)", "alias": "s"}],
                            dimensions=["flags.paid"])
        sql = tree.sql(dialect="oracle")
        assert boolean_types(tree) == [], sql
        assert predicates_as_values(tree) == [], sql

    @pytest.mark.parametrize("release", [*BEFORE_23, None], ids=release_id)
    async def test_regexp_like_stands_only_as_a_condition_before_23ai(self, monkeypatch: pytest.MonkeyPatch,
                                                                      release: Optional[str]) -> None:
        at_release(monkeypatch, release)
        tree = oracle_tree(await emit_lib(lib_query("regexp_like(lib.notes, 'paid')"), dialect="oracle"))
        regex = calls(tree, "REGEXP_LIKE") + list(tree.find_all(exp.RegexpLike))
        assert regex, tree.sql(dialect="oracle")
        assert all(in_condition_position(r) for r in regex), tree.sql(dialect="oracle")


# --------------------------------------------------------------------------- #
# SELECT without FROM, VALUES, FILTER (23ai)
# --------------------------------------------------------------------------- #
_ACCOUNTS = [
    SlayerDataset(name="clusters", source="clusters", data_source="test", primary_key=["pin"], fields=[
        DatasetField(name="pin", datatype=DataType.STRING), DatasetField(name="score", datatype=DataType.FLOAT)]),
    SlayerDataset(name="accounts", source="accounts", data_source="test", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="pin", datatype=DataType.STRING),
        DatasetField(name="amount", datatype=DataType.FLOAT)],
        relationships=[DatasetRelationship(to="clusters", from_columns=["pin"], to_columns=["pin"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)]),
]


async def _pre_23_battery() -> list[str]:
    """SQL whose shapes Oracle before 23ai rejects elsewhere: placeholder bases, cross-dataset aggregates, spines,
    filtered aggregates and booleans."""
    clusters, accounts = _ACCOUNTS
    out = [
        await _engine_generate(query=SlayerQuery.model_validate({
            "population": "accounts", "metrics": [{"metric": "sum(clusters.score)", "alias": "r"}]}),
            dataset=accounts, extra_datasets=[clusters], dialect="oracle"),
        await _engine_generate(query=SlayerQuery.model_validate({
            "population": "accounts", "metrics": [{"metric": "count(accounts.*)", "alias": "n"},
                                                  {"metric": "sum(accounts.amount) FILTER (WHERE accounts.amount > 1)",
                                                   "alias": "s"}]}),
            dataset=accounts, extra_datasets=[clusters], dialect="oracle"),
        await emit_lib(lib_query("lib.x > 1", {"field": "lib.s IS NULL", "alias": "w"}), dialect="oracle"),
    ]
    models = spine_datasets()
    out.append(await _engine_generate(
        query=SlayerQuery.model_validate({"metrics": TWO_FACTS, "time_dimensions": [spine_td(granularity="month")]}),
        dataset=models[0], extra_datasets=models[1:], dialect="oracle", validate=False, clock=PinnedClock(),
        datasource_fields=DS_GRANULARITIES))
    return out


@pytest.mark.parametrize("release", [*BEFORE_23, None], ids=release_id)
async def test_before_23ai_every_select_reads_a_relation(monkeypatch: pytest.MonkeyPatch,
                                                         release: Optional[str]) -> None:
    at_release(monkeypatch, release)
    for sql in await _pre_23_battery():
        tree = oracle_tree(sql)
        for select in tree.find_all(exp.Select):
            assert select.args.get("from_") is not None, f"{select.sql(dialect='oracle')}\nin\n{sql}"
        assert not list(tree.find_all(exp.Values)), sql
        assert not list(tree.find_all(exp.Filter)), sql
        assert boolean_types(tree) == [], sql


async def _grouped_by_expressions() -> Expression:
    query = SlayerQuery.model_validate({
        "population": "lib",
        "dimensions": [{"field": "upper(lib.code)", "alias": "u"}, {"field": "lib.n + 1", "alias": "n1"}],
        "time_dimensions": [{"field": "lib.ts", "granularity": "month"}],
        "metrics": [{"metric": "count(lib.*)", "alias": "c"}],
    })
    return oracle_tree(await emit_lib(query, dialect="oracle"))


def _alias_groupings(tree: Expression) -> list[str]:
    """GROUP BY items that are a bare alias of their own SELECT's projection."""
    found = []
    for select in tree.find_all(exp.Select):
        group = select.args.get("group")
        aliases = {s.alias for s in select.selects if isinstance(s, exp.Alias)}
        for item in group.expressions if group else []:
            if isinstance(item, exp.Column) and not item.table and item.name in aliases:
                found.append(item.name)
    return found


@pytest.mark.parametrize("release", [*BEFORE_23, None], ids=release_id)
async def test_before_23ai_no_group_by_names_a_select_alias(monkeypatch: pytest.MonkeyPatch,
                                                            release: Optional[str]) -> None:
    at_release(monkeypatch, release)
    tree = await _grouped_by_expressions()
    assert tree.find(exp.Group) is not None, tree.sql(dialect="oracle")
    assert _alias_groupings(tree) == [], tree.sql(dialect="oracle")


async def test_on_23ai_a_grouped_expression_query_emits(monkeypatch: pytest.MonkeyPatch) -> None:
    at_release(monkeypatch, "23ai")
    assert (await _grouped_by_expressions()).find(exp.Group) is not None


# --------------------------------------------------------------------------- #
# Conversion-error casts in a row filter (before 21c)
# --------------------------------------------------------------------------- #
def _filter_conversions(tree: Expression) -> list[exp.Cast]:
    """Conversion-error casts standing in a WHERE clause."""
    return [c for c in tree.find_all(exp.Cast) if c.args.get("default") is not None and c.find_ancestor(exp.Where)]


@pytest.mark.parametrize("release", [*BEFORE_21, None], ids=release_id)
async def test_before_21c_a_filter_conversion_reads_through_a_subquery(monkeypatch: pytest.MonkeyPatch,
                                                                       release: Optional[str]) -> None:
    """18c's session dies evaluating a ``DEFAULT … ON CONVERSION ERROR`` cast to a number in a WHERE (DPY-4011)."""
    at_release(monkeypatch, release)
    tree = oracle_tree(await emit_lib(lib_query(filters=["lib.num_txt > 100"]), dialect="oracle"))
    casts = _filter_conversions(tree)
    assert casts, tree.sql(dialect="oracle")
    assert all(isinstance(c.parent, exp.Select) and c.parent.parent is not None
               and isinstance(c.parent.parent, exp.Subquery) for c in casts), tree.sql(dialect="oracle")


@pytest.mark.parametrize("release", FROM_21)
async def test_from_21c_a_filter_conversion_stays_bare(monkeypatch: pytest.MonkeyPatch, release: str) -> None:
    at_release(monkeypatch, release)
    tree = oracle_tree(await emit_lib(lib_query(filters=["lib.num_txt > 100"]), dialect="oracle"))
    casts = _filter_conversions(tree)
    assert casts, tree.sql(dialect="oracle")
    assert not [c for c in casts if c.find_ancestor(exp.Subquery)], tree.sql(dialect="oracle")
