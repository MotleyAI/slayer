"""Attached values read by a restricting filter across a fanning hop (spec: queries/positions › A filter over
attached constituents equals the computed-dimension route: a home reached only through the restriction, a grain key
that reads another attached value, a constituent keyed across the restricting hop)."""

from __future__ import annotations

from typing import Any

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerResponse
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects.base import ServerProfile
from slayer.sql.generator import SQLGenerator, _driving_relation, _spine_outer_reads
from slayer.sql.naming import AliasAllocator

from tests._dev1737_fixtures import TableSpec
from tests._dev2212_fixtures import BACKENDS, DS, q, rows, run, seed_datasets, seed_engine, table
from tests._engine_helpers import _engine_generate
from tests._ossie_gate import sqlglot_name

REGION = "customers.region"
BAND_STATUS = "CASE WHEN sum(orders.amount, partition_by=orders.status) > 250 THEN 1 ELSE 0 END"
BAND_REGION = "CASE WHEN sum(orders.amount, partition_by=customers.region) > 300 THEN 1 ELSE 0 END"
#: Status sums: completed 150, open 500; the open band averages 250, so O4 (300) alone passes beside O1 (100 > 75).
ABOVE_STATUS_BAND_AVG = f"orders.amount > avg(orders.amount, partition_by={BAND_STATUS})"
#: One more level: each band's average (75 / 250) banded again.
ABOVE_CHAINED_BAND_AVG = (
    "orders.amount > avg(orders.amount, partition_by="
    f"CASE WHEN avg(orders.amount, partition_by={BAND_STATUS}) > 100 THEN 1 ELSE 0 END)"
)
#: Region averages: EAST 116.67, WEST 300 — only O2 (C1, 200) passes.
ABOVE_REGION_AVG = "orders.amount > avg(orders.amount, partition_by=customers.region)"
#: Region sums: EAST 350, WEST 300; EAST's band averages 116.67, WEST's 300 — only O2 passes.
ABOVE_REGION_BAND_AVG = f"orders.amount > avg(orders.amount, partition_by={BAND_REGION})"
COUNT_CUSTOMERS = {"metric": "count(customers.*)", "alias": "n"}


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _exact(resp: SlayerResponse, *keys: str) -> list[tuple]:
    """``table(resp, *keys)``, requiring the result to project exactly ``keys``."""
    assert all(set(r) == set(keys) for r in resp.data), resp.data
    return table(resp, *keys)


def _customers(predicate: str) -> dict[str, Any]:
    return dict(population="customers", dimensions=[REGION], metrics=[COUNT_CUSTOMERS], filters=[predicate])


async def _emit(dialect: str, **query: Any) -> str:
    first, *rest = seed_datasets()
    return await _engine_generate(query=q(**query), dataset=first, extra_datasets=rest, dialect=dialect,
                                  validate=False)


# --------------------------------------------------------------------------- #
# A constituent keyed across the restricting hop multiplies nothing
# --------------------------------------------------------------------------- #
class TestKeyedAcrossTheRestrictingHop:
    async def test_each_customer_counts_once(self, backend: str) -> None:
        async with seed_engine(backend) as eng:
            got = _exact(await run(eng, **_customers(ABOVE_STATUS_BAND_AVG)), REGION, "n")
            oracle = _exact(await run(eng, **_customers("orders.order_id IN ('O1', 'O4')")), REGION, "n")
        assert got == oracle == rows(("EAST", 1), ("WEST", 1))

    async def test_a_three_level_chain(self, backend: str) -> None:
        async with seed_engine(backend) as eng:
            got = _exact(await run(eng, **_customers(ABOVE_CHAINED_BAND_AVG)), REGION, "n")
        assert got == rows(("EAST", 1), ("WEST", 1))

    async def test_the_outer_rows_join_nothing_the_filter_alone_reads(self) -> None:
        sql = await _emit("duckdb", **_customers(ABOVE_STATUS_BAND_AVG))
        outer = sqlglot.parse_one(sql, read="duckdb")
        joined = [j.this.name for j in outer.args.get("joins") or []]
        assert not [n for n in joined if n == "orders" or n.startswith("_cm_")], sql


# --------------------------------------------------------------------------- #
# A home reached only through the restriction
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("partition", ["customers.region", "lower(customers.region)"])
@pytest.mark.parametrize("population", [None, "returns"])
async def test_a_home_reached_only_through_the_restriction(backend: str, partition: str, population: Any) -> None:
    query: dict[str, Any] = dict(dimensions=[REGION], metrics=["returns.total_returns"],
                                 filters=[f"orders.amount > avg(orders.amount, partition_by={partition})"])
    if population is not None:
        query["population"] = population
    async with seed_engine(backend) as eng:
        got = _exact(await run(eng, **query), REGION, "returns.total_returns")
    assert got == rows(("EAST", 25))


async def _correlating(_self: Any) -> ServerProfile:
    return ServerProfile(version=(25, 8), readonly=0, correlated_subqueries=True)


def _in_scope(join: exp.Join) -> set[str]:
    """The relations an ``ON`` may read: its SELECT's ``FROM`` and the joins up to its own."""
    select = join.parent
    assert isinstance(select, exp.Select)
    joins = select.args["joins"]
    relations = [select.args["from_"].this, *(j.this for j in joins[:joins.index(join) + 1])]
    return {r.alias_or_name.lower() for r in relations}


def test_a_relation_the_on_defines_is_never_rebound_to_the_spine() -> None:
    on = sqlglot.parse_one(
        "customers.region = a.k AND EXISTS (SELECT 1 FROM UNNEST(o.tags) AS e(v) WHERE e.v = a.k)", read="postgres")
    assert isinstance(on, Expression)
    [rebound], projection = _spine_outer_reads(
        ons=[on], spine="sp", inner_aliases={"a", "o"},
        allocator=AliasAllocator(folds_case=False),
    )
    assert rebound is not None
    assert [p.this.sql() for p in projection] == ["customers.region"]
    assert sorted({c.table for c in rebound.find_all(exp.Column)}) == ["a", "e", "o", "sp"]


#: ``members`` / ``purchases`` mirror customers / orders, joined on a key column named like a spine outer read.
SPINE_NAMED_KEY = "_sj_outer"
SPINE_NAMED_TABLES = (
    TableSpec(name="members", columns=[(SPINE_NAMED_KEY, "TEXT"), ("region", "TEXT")],
              rows=[("C1", "EAST"), ("C2", "EAST"), ("C3", "WEST"), ("C4", "NORTH")]),
    TableSpec(name="purchases", columns=[("purchase_id", "TEXT"), (SPINE_NAMED_KEY, "TEXT"), ("amount", "DOUBLE"),
                                         ("status", "TEXT")],
              rows=[("O1", "C1", 100.0, "completed"), ("O2", "C1", 200.0, "open"), ("O3", "C2", 50.0, "completed"),
                    ("O4", "C3", 300.0, "open")]),
)


def _spine_named_datasets() -> list[SlayerDataset]:
    members = SlayerDataset(name="members", source="members", data_source=DS, fields=[
        DatasetField(name=SPINE_NAMED_KEY, datatype=DataType.STRING),
        DatasetField(name="region", datatype=DataType.STRING)], primary_key=[SPINE_NAMED_KEY])
    purchases = SlayerDataset(
        name="purchases", source="purchases", data_source=DS,
        fields=[DatasetField(name="purchase_id", datatype=DataType.STRING),
                DatasetField(name=SPINE_NAMED_KEY, datatype=DataType.STRING),
                DatasetField(name="amount", datatype=DataType.FLOAT),
                DatasetField(name="status", datatype=DataType.STRING)], primary_key=['purchase_id'],
        relationships=[DatasetRelationship(to="members", from_columns=[SPINE_NAMED_KEY],
                                           to_columns=[SPINE_NAMED_KEY],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)])
    return [members, purchases]


async def test_a_spine_key_named_like_an_outer_read_stays_distinct(backend: str) -> None:
    # (region, status) averages: EAST completed 75, so O1 (C1, 100) alone passes.
    async with seed_engine(backend, datasets=_spine_named_datasets(), extra_tables=SPINE_NAMED_TABLES) as eng:
        got = _exact(await run(
            eng, population="members", dimensions=["members.region"],
            metrics=[{"metric": "count(members.*)", "alias": "n"}],
            filters=["purchases.amount > avg(purchases.amount, partition_by=[members.region, purchases.status])"],
        ), "members.region", "n")
    assert got == rows(("EAST", 1))


def _attach_joins(subquery: exp.Expr) -> list[exp.Join]:
    return [j for j in subquery.find_all(exp.Join)
            if isinstance(j.this, exp.Table) and j.this.name.lower().startswith("_cm_")]


#: The dialects whose semi-join reads the outer row in a derived table; the others: tests/test_to_many_restriction_forms.py.
DERIVED_TABLE_DIALECTS = ("postgres", "mysql", "tsql", "sqlite", "duckdb", "motherduck", "bigquery")


@pytest.mark.parametrize("dialect", DERIVED_TABLE_DIALECTS)
async def test_no_attachment_join_in_the_subquery_reads_the_outer_row(
    dialect: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(SlayerSQLClient, "server_profile", _correlating)
    sql = await _emit(dialect, dimensions=[REGION], metrics=["returns.total_returns"], filters=[ABOVE_REGION_AVG])
    subqueries = [e.this for e in sqlglot.parse_one(sql, read=sqlglot_name(dialect)).find_all(exp.Exists)]
    joins = [j for sub in subqueries for j in _attach_joins(sub)]
    assert joins, sql
    for join in joins:
        scope = _in_scope(join)
        assert not [c.sql() for c in join.args["on"].find_all(exp.Column) if c.table.lower() not in scope], sql


# --------------------------------------------------------------------------- #
# A grain key that reads another attached value
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("metrics", [
    ["orders.total_revenue"], ["returns.total_returns"], ["orders.total_revenue", "returns.total_returns"],
], ids=["orders", "returns", "both"])
async def test_a_grain_key_reading_another_attached_value(backend: str, metrics: list[str]) -> None:
    expected = {"orders.total_revenue": 200, "returns.total_returns": 25}
    async with seed_engine(backend) as eng:
        got = _exact(await run(eng, dimensions=[REGION], metrics=metrics, filters=[ABOVE_REGION_BAND_AVG]),
                     REGION, *metrics)
    assert got == rows(("EAST", *(expected[m] for m in metrics)))


REAGGREGATIONS = {
    "over-status": "avg(sum(orders.amount, partition_by=[customers.region, orders.status]))",
    "over-the-band": f"sum(sum(orders.amount, partition_by=[customers.region, {BAND_REGION}]))",
    # The operand's own producer attaches a driving relation beside the reordered ones.
    "over-a-chained-band": (
        "sum(sum(orders.amount, partition_by=[customers.region, "
        f"CASE WHEN avg(orders.amount, partition_by={BAND_REGION}) > 100 THEN 1 ELSE 0 END]))"
    ),
}


def _reaggregation(kind: str) -> dict[str, Any]:
    return dict(population="orders", dimensions=[REGION], metrics=[{"metric": REAGGREGATIONS[kind], "alias": "v"}],
                filters=[ABOVE_REGION_BAND_AVG])


@pytest.mark.parametrize("kind", sorted(REAGGREGATIONS))
async def test_a_reaggregation_beside_the_filter_reads_the_kept_rows(backend: str, kind: str) -> None:
    async with seed_engine(backend) as eng:
        got = _exact(await run(eng, **_reaggregation(kind)), REGION, "v")
    assert got == rows(("EAST", 200))


def _bundle(population: str) -> ResolvedSourceBundle:
    datasets = seed_datasets()
    return ResolvedSourceBundle(dialect="duckdb", population=next(d for d in datasets if d.name == population),
                                referenced_datasets=[d for d in datasets if d.name != population])


# --------------------------------------------------------------------------- #
# A generator holds no attached-value metadata after a render
# --------------------------------------------------------------------------- #
def test_a_generator_holds_no_attached_metadata_after_a_render(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("render failed")

    bundle = _bundle("customers")
    planned = plan_query(query=q(**_customers(ABOVE_STATUS_BAND_AVG)), bundle=bundle)
    gen = SQLGenerator(dialect="duckdb")
    gen.generate_from_planned(planned, bundle=bundle)
    assert gen._gen_attached_ctes == {}
    # The semi-join is built after the plan's attachments are rendered.
    monkeypatch.setattr(SQLGenerator, "_build_semi_join_exists", fail)
    with pytest.raises(RuntimeError, match="render failed"):
        gen.generate_from_planned(planned, bundle=bundle)
    assert gen._gen_attached_ctes == {}


def test_the_driving_relation_pairs_with_join_specs_in_dependency_order() -> None:
    # The operand's producer attaches the band average, the region sum it reads, and the driving operand reading both.
    planned = plan_query(query=q(**{**_reaggregation("over-a-chained-band"), "filters": []}), bundle=_bundle("orders"))
    producer = next(a.producer_plan for a in planned.regroup_attach_plans if a.attach_phase == "combined")
    band_avg, region_sum, operand = (a for a in producer.regroup_attach_plans if a.attach_phase == "row")
    assert operand.drives
    assert not band_avg.drives
    assert not region_sum.drives
    rest = [a for a in producer.regroup_attach_plans if a.attach_phase != "row"]
    shuffled = producer.model_copy(update={"regroup_attach_plans": [operand, band_avg, region_sum, *rest]})
    specs = [("region_sum", []), ("band_avg", []), ("operand", [])]
    assert _driving_relation(shuffled, regroup_join_specs=specs) == "operand"
