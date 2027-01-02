"""Conditioned relationships, the law test of semantics 3.5 (spec: models/relationship-conditions).

Seeds: ``tests/_conditioned_fixtures.py``.
"""

from __future__ import annotations

import contextlib
import re
import tempfile
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.plan import plan_stages
from slayer.engine.statement_reads import time_of_day_construct
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.core.relationship_walker import provably_to_one
from slayer.engine.cardinality.inference import CardinalityVerdict
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev1737_fixtures import TableSpec, exec_engine
from tests._conditioned_fixtures import (
    ACTIVE,
    BACKENDS,
    BAND,
    DS,
    REVENUE,
    TIER_AT_SALE,
    TIER_AT_SALE_REVENUE,
    TIER_NOW_REVENUE,
    TOTAL,
    _f,
    accounts_dataset,
    active_account,
    all_datasets,
    by,
    customers_dataset,
    dataset,
    engine,
    interval_test,
    later_returns,
    orders_dataset,
    q,
    refusal,
    rel,
    returns_dataset,
    revenue_by,
    rows,
    tier_at_sale,
    tier_history_dataset,
)
from tests._point_fixtures import (
    CUR_REORDERED,
    LEVEL_ROWS,
    PERIOD_TIERS,
    PERIODS,
    STEP_FEES,
    STEP_KEY,
    STEP_ROWS,
    STEP_TIERS,
    k_stage,
    over_k,
    per_step,
    point_engine,
    step,
    step_queries,
)

POSTGRES_TEST = interval_test("order_date", via="tier_at_sale").replace("order_date", "orders.order_date")
DIALECT_ONLY = ExpressionObject(nonportable_dialects=[DialectEntry(dialect="POSTGRES", expression=POSTGRES_TEST)])
WITH_ENTRY = ExpressionObject(sql=TIER_AT_SALE, nonportable_dialects=[
    DialectEntry(dialect="POSTGRES", expression=POSTGRES_TEST)])


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@contextlib.asynccontextmanager
async def dry_engine(dialect: str, datasets: list[SlayerDataset]) -> AsyncGenerator[SlayerQueryEngine]:
    """A non-executing engine over ``datasets`` on a ``dialect`` datasource."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(DatasourceConfig(name=DS, type=dialect, host="localhost", database="x"))
        for d in datasets:
            await storage.save_dataset(d, _validate=False)
        yield SlayerQueryEngine(storage=storage)


def joins_of(sql: str, *, dialect: str, table: str) -> list[exp.Join]:
    tree = sqlglot.parse_one(sql, read=dialect)
    return [j for j in tree.find_all(exp.Join) if any(t.name == table for t in j.find_all(exp.Table))]


def on_text(join: exp.Join, *, dialect: str) -> str:
    on = join.args.get("on")
    assert on is not None
    return on.sql(dialect=dialect).lower()


# --------------------------------------------------------------------------- #
# A relationship may carry a condition
# --------------------------------------------------------------------------- #
class TestDeclaration:
    def test_a_relationship_carries_a_condition_beside_its_pairs(self) -> None:
        relationship = tier_at_sale()
        assert relationship.condition == TIER_AT_SALE
        assert relationship.column_pairs == [("customer_id", "customer_id")]

    def test_a_condition_may_stand_with_no_pairs(self) -> None:
        relationship = rel("salgrade", condition=BAND, name="grade")
        assert (relationship.from_columns, relationship.to_columns, relationship.condition) == ([], [], BAND)

    def test_neither_pairs_nor_condition_is_refused_naming_the_relationship(self) -> None:
        with pytest.raises(ValueError) as raised:
            rel("salgrade", name="band")
        assert re.search(r"\bband\b", refusal(raised.value)), refusal(raised.value)

    def test_an_empty_condition_object_is_refused_naming_the_relationship(self) -> None:
        with pytest.raises(ValueError) as raised:
            tier_at_sale(condition={})
        assert "tier_at_sale" in refusal(raised.value), refusal(raised.value)

    def test_a_string_is_shorthand_for_the_object_and_each_is_stored_as_written(self) -> None:
        short = rel("accounts", pairs=[("account_id", "id")], condition=ACTIVE, name="active_account")
        full = rel("accounts", pairs=[("account_id", "id")], condition={"sql": ACTIVE}, name="active_account")
        assert short == full
        assert short.model_dump(mode="json")["condition"] == ACTIVE
        assert full.model_dump(mode="json")["condition"] == {"sql": ACTIVE}

    def test_a_relationship_without_a_condition_dumps_as_before(self) -> None:
        plain = rel("customers", pairs=[("customer_id", "id")], name="customer")
        assert plain.condition is None
        assert "condition" not in plain.model_dump(mode="json", exclude_none=True)


# --------------------------------------------------------------------------- #
# A condition reads fields of its two datasets
# --------------------------------------------------------------------------- #
class TestWhatAConditionReads:
    async def test_target_fields_are_read_through_the_relationship_name(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE

    async def test_a_name_qualified_by_the_declaring_dataset_reads_its_field(self, backend: str) -> None:
        qualified = interval_test("orders.order_date", via="tier_at_sale")
        datasets = all_datasets(orders=orders_dataset(relationships=[tier_at_sale(condition=qualified)]))
        async with engine(backend, datasets) as eng:
            assert await revenue_by(eng, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE

    async def test_an_unnamed_relationship_reads_the_target_by_its_name(self, backend: str) -> None:
        unnamed = rel("accounts", pairs=[("account_id", "id")], condition="accounts.is_active = true")
        datasets = all_datasets(orders=orders_dataset(relationships=[unnamed]))
        async with engine(backend, datasets) as eng:
            assert await revenue_by(eng, "orders.accounts.name") == {"acme": 300.0, "gamma": 110.0, None: 340.0}

    async def test_an_unnamed_self_relationship_with_a_condition_is_refused(self, tmp_path) -> None:
        employees = dataset("employees", [_f("id", DataType.INTEGER), _f("mgr", DataType.INTEGER)],
                            primary_key=["id"], relationships=[
                                rel("employees", pairs=[("mgr", "id")], condition="employees.id <> mgr")])
        storage = YAMLStorage(base_dir=str(tmp_path))
        with pytest.raises(ValueError) as raised:
            await storage.save_dataset(employees)
        assert "name" in refusal(raised.value), refusal(raised.value)

    @pytest.mark.parametrize(("condition", "named"), [
        ("sum(amount) > tier_at_sale.threshold", "sum"),
        ("row_number() over (order by order_date) = 1 and order_date >= tier_at_sale.valid_from", "row_number"),
        ("tier_at_sale.holder.name = 'Ann'", "tier_at_sale.holder.name"),
    ], ids=["aggregate", "window", "path beyond the target"])
    async def test_a_condition_that_is_not_row_level_over_the_two_datasets_is_refused(
            self, tmp_path, condition: str, named: str) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_dataset(customers_dataset(relationships=[]))
        await storage.save_dataset(tier_history_dataset())
        dataset = orders_dataset(relationships=[tier_at_sale(condition=condition)])
        with pytest.raises(ValueError) as raised:
            await storage.save_dataset(dataset)
        text = refusal(raised.value)
        assert "tier_at_sale" in text, text
        assert named in text, text

    @pytest.mark.parametrize("entry", ["SUM(amount) > t.threshold", "amount > (SELECT max(x) FROM t)"],
                             ids=["aggregate", "subquery"])
    async def test_an_aggregate_or_subquery_in_a_dialect_entry_is_refused(self, tmp_path, entry: str) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_dataset(customers_dataset(relationships=[]))
        await storage.save_dataset(tier_history_dataset())
        condition = ExpressionObject(sql=TIER_AT_SALE, nonportable_dialects=[
            DialectEntry(dialect="POSTGRES", expression=entry)])
        dataset = orders_dataset(relationships=[tier_at_sale(condition=condition)])
        with pytest.raises(ValueError) as raised:
            await storage.save_dataset(dataset)
        text = refusal(raised.value)
        assert "tier_at_sale" in text, text
        assert "POSTGRES" in text.upper(), text

    async def test_a_library_function_in_a_condition_lowers_on_each_database(self, backend: str) -> None:
        named = rel("accounts", pairs=[("account_id", "id")], name="active_account",
                    condition="active_account.is_active = true and starts_with(active_account.name, 'a')")
        datasets = all_datasets(orders=orders_dataset(relationships=[named]))
        async with engine(backend, datasets) as eng:
            assert await revenue_by(eng, "orders.active_account.name") == {"acme": 300.0, None: 450.0}

    async def test_a_condition_may_read_a_derived_field(self, backend: str) -> None:
        derived = _f("day_of_order", DataType.DATE, expression="order_date")
        condition = interval_test("day_of_order", via="tier_at_sale")
        datasets = all_datasets(orders=orders_dataset(relationships=[tier_at_sale(condition=condition)],
                                                      fields=[derived]))
        async with engine(backend, datasets) as eng:
            assert await revenue_by(eng, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE


# --------------------------------------------------------------------------- #
# Which rows a conditioned relationship relates
# --------------------------------------------------------------------------- #
class TestRows:
    async def test_a_filter_on_the_join(self, backend: str) -> None:
        async with engine(backend) as eng:
            got = await revenue_by(eng, "orders.active_account.name")
        assert got == {"acme": 300.0, "gamma": 110.0, None: 340.0}
        assert sum(got.values()) == TOTAL

    async def test_a_band_lookup_with_no_equality_pair(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(dimensions=["emp.grade.grade"],
                                       metrics=[{"metric": "count(emp.*)", "alias": "n"}]))
        assert by(resp, "emp.grade.grade", "n") == {1.0: 1.0, 3.0: 1.0, 4.0: 1.0, 5.0: 1.0}

    async def test_two_bindings_to_one_table(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(dimensions=["orders.tier_at_sale.tier", "orders.tier_now.tier"],
                                       metrics=[REVENUE]))
        assert rows(resp, "orders.tier_at_sale.tier", "orders.tier_now.tier", "revenue") == sorted([
            ("silver", "gold", 100.0), ("gold", "gold", 500.0), ("bronze", "bronze", 50.0),
            (None, "bronze", 40.0), (None, None, 60.0)], key=repr)

    async def test_each_binding_alone(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE
            assert await revenue_by(eng, "orders.tier_now.tier") == TIER_NOW_REVENUE

    async def test_the_reverse_direction(self, backend: str) -> None:
        datasets = all_datasets(orders=orders_dataset(relationships=[tier_at_sale()]))
        async with engine(backend, datasets) as eng:
            resp = await eng.execute(q(population="tier_history", dimensions=["tier_history.tier"],
                                       metrics=[{"metric": "sum(tier_history.orders.amount)", "alias": "revenue"}]))
        assert by(resp, "tier_history.tier") == {"silver": 100.0, "gold": 500.0, "bronze": 50.0}

    async def test_a_query_declared_join_with_a_condition_returns_what_the_stored_one_does(self, backend: str) -> None:
        bare = all_datasets(orders=orders_dataset(relationships=[]))
        extension = {"dataset": "orders", "relationships": [{
            "to": "tier_history", "name": "tier_at_sale", "from_columns": ["customer_id"],
            "to_columns": ["customer_id"], "condition": TIER_AT_SALE}]}
        async with engine(backend, bare) as eng:
            resp = await eng.execute(q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE],
                                       extensions=[extension]))
        assert by(resp, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE

    async def test_a_query_declared_condition_on_a_stored_edge_s_pairs_is_its_own_edge(self, backend: str) -> None:
        plain = rel("accounts", pairs=[("account_id", "id")], name="account")
        extension = {"dataset": "orders", "relationships": [{
            "to": "accounts", "name": "active_account", "from_columns": ["account_id"], "to_columns": ["id"],
            "condition": ACTIVE}]}
        async with engine(backend, all_datasets(orders=orders_dataset(relationships=[plain]))) as eng:
            resp = await eng.execute(q(dimensions=["orders.active_account.name"], metrics=[REVENUE],
                                       extensions=[extension]))
        assert by(resp, "orders.active_account.name") == {"acme": 300.0, "gamma": 110.0, None: 340.0}

    @pytest.mark.parametrize("condition", [ACTIVE, {"sql": ACTIVE}], ids=["shorthand", "object"])
    async def test_a_query_declared_join_repeating_a_stored_edge_is_that_edge(self, backend: str,
                                                                              condition: Any) -> None:
        extension = {"dataset": "orders", "relationships": [{
            "to": "accounts", "name": "active_account", "from_columns": ["account_id"], "to_columns": ["id"],
            "condition": condition}]}
        async with engine(backend) as eng:
            resp = await eng.execute(q(dimensions=["orders.active_account.name"], metrics=[REVENUE],
                                       extensions=[extension]))
            stored = await eng.execute(q(dimensions=["orders.active_account.name"], metrics=[REVENUE]))
        assert by(resp, "orders.active_account.name") == by(stored, "orders.active_account.name")

    async def test_a_query_declared_join_naming_an_edge_with_another_condition_is_refused(self, backend: str) -> None:
        extension = {"dataset": "orders", "relationships": [{
            "to": "accounts", "name": "active_account", "from_columns": ["account_id"], "to_columns": ["id"]}]}
        query = q(dimensions=["orders.active_account.name"], metrics=[REVENUE], extensions=[extension])
        async with engine(backend) as eng:
            with pytest.raises(SlayerError) as raised:
                await eng.execute(query)
        text = refusal(raised.value)
        assert "active_account" in text, text
        assert "condition" in text, text

    @pytest.mark.parametrize("population", [None, "orders"])
    async def test_an_inner_query_declared_join_with_no_key_pair_keeps_the_matched_rows(
        self, backend: str, population: str | None,
    ) -> None:
        extension = {"dataset": "orders", "relationships": [{
            "to": "tier_history", "name": "t", "join_type": "inner", "from_columns": [], "to_columns": [],
            "condition": "order_date >= t.valid_from and t.tier = 'gold'"}]}
        query = q(metrics=[REVENUE], extensions=[extension], **({"population": population} if population else {}))
        async with engine(backend, all_datasets(orders=orders_dataset(relationships=[]))) as eng:
            resp = await eng.execute(query)
        assert [r["revenue"] for r in resp.data] == [500.0]

    async def test_an_inner_query_declared_join_with_no_key_pair_onto_a_keyless_target_is_refused(
        self, backend: str,
    ) -> None:
        keyless = dataset("customers", [_f("id", DataType.INTEGER), _f("name")])
        extension = {"dataset": "orders", "relationships": [{
            "to": "customers", "name": "c", "join_type": "inner", "from_columns": [], "to_columns": [],
            "condition": "customer_id = c.id"}]}
        query = q(metrics=[REVENUE], extensions=[extension])
        datasets = all_datasets(orders=orders_dataset(relationships=[]), customers=keyless)
        async with engine(backend, datasets) as eng:
            with pytest.raises(SlayerError) as raised:
                await eng.execute(query)
        assert "primary key" in refusal(raised.value), refusal(raised.value)

    def test_a_query_declared_join_with_a_dialect_entry_is_refused(self) -> None:
        extension = {"dataset": "orders", "relationships": [{
            "to": "tier_history", "name": "tier_at_sale", "from_columns": ["customer_id"],
            "to_columns": ["customer_id"],
            "condition": {"sql": TIER_AT_SALE, "nonportable_dialects": [
                {"dialect": "POSTGRES", "expression": POSTGRES_TEST}]}}]}
        with pytest.raises(ValueError) as raised:
            q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE], extensions=[extension])
        text = refusal(raised.value)
        assert "tier_at_sale" in text, text
        assert "datasource" in text.lower(), text


# --------------------------------------------------------------------------- #
# A dialect entry runs on its dialect; the portable form is what is analysed
# --------------------------------------------------------------------------- #
class TestDialectEntries:
    async def test_a_dialect_entry_runs_on_its_dialect_and_the_portable_form_elsewhere(self) -> None:
        datasets = all_datasets(orders=orders_dataset(relationships=[tier_at_sale(condition=WITH_ENTRY)]))
        query = q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE])
        statements = {}
        for dialect in ("postgres", "duckdb"):
            async with dry_engine(dialect, datasets) as eng:
                statements[dialect] = (await eng.execute(query, dry_run=True)).sql
        (pg_join,) = joins_of(statements["postgres"], dialect="postgres", table="tier_history")
        (duck_join,) = joins_of(statements["duckdb"], dialect="duckdb", table="tier_history")
        assert " or " in on_text(pg_join, dialect="postgres")
        assert " or " not in on_text(duck_join, dialect="duckdb")

    def test_the_proof_reads_the_portable_form(self) -> None:
        assert provably_to_one(edge=tier_at_sale(condition=WITH_ENTRY), target_dataset=tier_history_dataset())

    def test_a_dialect_only_condition_is_unproven(self) -> None:
        assert not provably_to_one(edge=tier_at_sale(condition=DIALECT_ONLY), target_dataset=tier_history_dataset())

    async def test_a_dialect_only_condition_is_refused_on_another_dialect(self) -> None:
        datasets = all_datasets(orders=orders_dataset(relationships=[tier_at_sale(condition=DIALECT_ONLY)]))
        async with dry_engine("duckdb", datasets) as eng:
            query = q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE])
            with pytest.raises(SlayerError) as raised:
                await eng.execute(query, dry_run=True)
        text = refusal(raised.value)
        assert "tier_at_sale" in text, text
        assert "DUCKDB" in text.upper(), text

    async def test_a_dialect_only_condition_is_read_by_association_on_its_dialect(self) -> None:
        datasets = all_datasets(orders=orders_dataset(relationships=[tier_at_sale(condition=DIALECT_ONLY)]))
        async with dry_engine("postgres", datasets) as eng:
            sql = (await eng.execute(q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE]),
                                     dry_run=True)).sql
        assert sql is not None
        assert POSTGRES_TEST.split(" and ")[0] in sql


# --------------------------------------------------------------------------- #
# A conditioned hop's cardinality is proven, declared or unproven
# --------------------------------------------------------------------------- #
class TestCardinality:
    def test_an_interval_hop_is_provably_to_one(self) -> None:
        assert provably_to_one(edge=tier_at_sale(), target_dataset=tier_history_dataset())

    def test_pairs_covering_a_target_key_prove_a_conditioned_hop(self) -> None:
        assert provably_to_one(edge=active_account(), target_dataset=accounts_dataset())

    def test_a_declared_to_one_cardinality_makes_it_to_one(self) -> None:
        declared = rel("returns", pairs=[("customer_id", "customer_id")], condition=later_returns().condition,
                       name="later_returns", cardinality="many_to_one")
        assert provably_to_one(edge=declared, target_dataset=returns_dataset())

    def test_an_undeclared_condition_on_a_non_key_is_unproven(self) -> None:
        assert not provably_to_one(edge=later_returns(), target_dataset=returns_dataset())

    async def test_an_undeclared_unproven_condition_associates(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.later_returns.reason") == {
                "damaged": 190.0, "late": 300.0, None: 360.0}

    async def test_an_unproven_condition_never_multiplies_the_total(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(metrics=[REVENUE], filters=["orders.later_returns.reason = 'damaged'"]))
        assert [r["revenue"] for r in resp.data] == [190.0]

    async def test_profiling_skips_a_conditioned_relationship_and_reads_the_plain_one_beside_it(self) -> None:
        async with engine("duckdb") as eng:
            report = await eng.detect_relationship_cardinality(data_source=DS, persist=True)
            stored = await eng.storage.get_dataset("orders", data_source=DS)
        verdicts = {(f.dataset, f.to, tuple(f.column_pairs)): f.verdict for f in report.findings}
        assert verdicts[("orders", "customers", (("customer_id", "id"),))] == CardinalityVerdict.FILLS_NONE
        conditioned = [f for f in report.findings if (f.dataset, f.to) in {
            ("orders", "tier_history"), ("orders", "tier_changes"), ("orders", "plan_history"),
            ("orders", "accounts"), ("orders", "returns"), ("emp", "salgrade")}]
        assert conditioned
        assert {f.verdict for f in conditioned} == {CardinalityVerdict.SKIPPED_UNSUPPORTED}, conditioned
        assert stored is not None
        assert {r.name or r.to: r.cardinality for r in stored.relationships if r.condition is not None} == {
            "tier_at_sale": None, "tier_now": None, "tier_asof": None, "plan_at_sale": None, "active_account": None,
            "later_returns": None}
        assert [r.cardinality for r in stored.relationships if r.condition is None] == [
            RelationshipCardinality.MANY_TO_ONE]


# --------------------------------------------------------------------------- #
# A conditioned hop is its own path
# --------------------------------------------------------------------------- #
class TestPaths:
    async def test_the_target_name_is_ambiguous_between_two_bindings(self, backend: str) -> None:
        async with engine(backend) as eng:
            with pytest.raises(SlayerError) as raised:
                await revenue_by(eng, "orders.tier_history.tier")
        text = refusal(raised.value)
        assert "tier_at_sale" in text, text
        assert "tier_now" in text, text

    async def test_a_conditioned_route_is_not_identified_with_a_plain_one(self, backend: str) -> None:
        a = dataset("a", [_f("id", DataType.INTEGER), _f("b_id", DataType.INTEGER), _f("c_id", DataType.INTEGER),
                          _f("day", DataType.DATE)], primary_key=["id"], relationships=[
            rel("b", pairs=[("b_id", "id")]), rel("c", pairs=[("c_id", "id")], name="c"),
            rel("c", pairs=[("c_id", "id")], condition="day >= c_at.since", name="c_at")])
        b = dataset("b", [_f("id", DataType.INTEGER), _f("c_id", DataType.INTEGER)], primary_key=["id"],
                    relationships=[rel("c", pairs=[("c_id", "id")])])
        c = dataset("c", [_f("id", DataType.INTEGER), _f("label"), _f("since", DataType.DATE)], primary_key=["id"])
        tables = [
            ("a", [("id", "INT"), ("b_id", "INT"), ("c_id", "INT"), ("day", "DATE")],
             [(1, 1, 1, "2024-01-01"), (2, 1, 1, "2025-06-01")]),
            ("b", [("id", "INT"), ("c_id", "INT")], [(1, 1)]),
            ("c", [("id", "INT"), ("label", "TEXT"), ("since", "DATE")], [(1, "one", "2025-01-01")]),
        ]
        async with _small_engine(backend, tables=tables, datasets=[a, b, c]) as eng:
            plain = await eng.execute(q(dimensions=["a.id", "a.c.label", "a.b.c.label"]))
            conditioned = await eng.execute(q(dimensions=["a.id", "a.c_at.label"]))
        assert rows(plain, "a.id", "a.c.label", "a.b.c.label") == [(1.0, "one", "one"), (2.0, "one", "one")]
        assert rows(conditioned, "a.id", "a.c_at.label") == [(1.0, None), (2.0, "one")]


# --------------------------------------------------------------------------- #
# Conditioned hops work wherever hops work
# --------------------------------------------------------------------------- #
class TestPositions:
    async def test_a_filter_across_an_interval_hop(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(metrics=[REVENUE], filters=["orders.tier_at_sale.tier = 'gold'"]))
        assert [r["revenue"] for r in resp.data] == [500.0]

    async def test_an_order_key_across_an_interval_hop(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(dimensions=["orders.id"], order=[
                {"field": "orders.tier_at_sale.tier", "direction": "asc"}, {"field": "orders.id", "direction": "asc"}],
                filters=["orders.tier_at_sale.tier is not null"]))
        assert [r["orders.id"] for r in resp.data] == [5, 2, 3, 1]

    async def test_raw_rows_across_an_interval_hop(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(population="orders", distinct_dimension_values=False,
                                       dimensions=["orders.id", "orders.tier_at_sale.tier"]))
        assert rows(resp, "orders.id", "orders.tier_at_sale.tier") == [
            (1.0, "silver"), (2.0, "gold"), (3.0, "gold"), (4.0, None), (5.0, "bronze"), (6.0, None)]

    async def test_raw_rows_across_a_band_lookup(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(population="emp", distinct_dimension_values=False,
                                       dimensions=["emp.empno", "emp.grade.grade"]))
        assert rows(resp, "emp.empno", "emp.grade.grade") == [(1.0, 1.0), (2.0, 3.0), (3.0, 4.0), (4.0, 5.0)]

    async def test_a_measure_filter_over_a_grouping_by_an_interval_hop(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE],
                                       filters=["revenue > 90"]))
        assert by(resp, "orders.tier_at_sale.tier") == {"silver": 100.0, "gold": 500.0, None: 100.0}

    async def test_a_measure_homed_on_the_target_across_an_interval_hop(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(population="orders", dimensions=["orders.id"], metrics=[
                {"metric": "count(orders.tier_at_sale.*)", "alias": "versions"}]))
        assert by(resp, "orders.id", "versions") == {1.0: 1.0, 2.0: 1.0, 3.0: 1.0, 4.0: 0.0, 5.0: 1.0, 6.0: 0.0}

    async def test_a_measure_homed_across_one_of_two_bindings_infers_its_population(self, backend: str) -> None:
        # The row supply: an order no tier version matches supplies no cell (orders 4 and 6).
        async with engine(backend) as eng:
            resp = await eng.execute(q(dimensions=["orders.id"], metrics=[
                {"metric": "count(orders.tier_at_sale.*)", "alias": "versions"}]))
        assert by(resp, "orders.id", "versions") == {1.0: 1.0, 2.0: 1.0, 3.0: 1.0, 5.0: 1.0}


# --------------------------------------------------------------------------- #
# Points: bounds and instants of several values (semantics 3.5.1 to 3.5.4)
# --------------------------------------------------------------------------- #
TIED_LEVEL_ROWS = [*LEVEL_ROWS, ("A", 1, "2026-03-01", 2, "P", "platinum")]


class TestPoints:
    async def test_the_level_in_effect_at_a_step(self, backend: str) -> None:
        async with point_engine(backend) as eng:
            resp = await eng.execute(step_queries("k.cur.tier"))
        assert per_step(resp, "k.cur.tier") == STEP_TIERS

    async def test_operands_and_branches_in_another_order_relate_the_same_rows(self, backend: str) -> None:
        async with point_engine(backend) as eng:
            resp = await eng.execute(step_queries("k.cur.tier", condition=CUR_REORDERED))
        assert per_step(resp, "k.cur.tier") == STEP_TIERS

    async def test_an_instant_holding_a_null_value_joins_no_row(self, backend: str) -> None:
        unplaced = [("A", 1, "2026-03-03", None), ("A", 1, "2026-03-01", None), ("A", 1, None, 1)]
        async with point_engine(backend, step_rows=[*STEP_ROWS, *unplaced]) as eng:
            resp = await eng.execute(step_queries("k.cur.tier"))
        assert per_step(resp, "k.cur.tier") == {
            **STEP_TIERS, step("2026-03-03", None): None, step("2026-03-01", None): None, ("A", None, 1.0): None}

    async def test_a_date_ranged_table_after_a_hop_on_date_and_sequence(self, backend: str) -> None:
        async with point_engine(backend) as eng:
            resp = await eng.execute(step_queries("k.cur.at.fee"))
        assert per_step(resp, "k.cur.at.fee") == STEP_FEES

    async def test_a_date_against_a_date_and_sequence_range_key(self, backend: str) -> None:
        async with point_engine(backend) as eng:
            resp = await eng.execute(q(population="periods", distinct_dimension_values=False,
                                       dimensions=["periods.last_day", "periods.level_at.tier"]))
        assert by(resp, "periods.last_day", "periods.level_at.tier") == PERIOD_TIERS

    async def test_a_point_hop_on_an_as_of_key_counts_each_step_once(self, backend: str) -> None:
        steps = {"metric": "count(k.*)", "alias": "n"}
        async with point_engine(backend, level_rows=TIED_LEVEL_ROWS) as eng:
            by_tier = await eng.execute([k_stage(), over_k(dimensions=["k.cur.tier"], metrics=[steps])])
            per = await eng.execute([k_stage(), over_k(dimensions=[*STEP_KEY], metrics=[
                {"metric": "count(k.cur.*)", "alias": "levels"}])])
        assert sum(r["n"] for r in by_tier.data) == len(STEP_ROWS)
        assert all(r["levels"] <= 1 for r in per.data), per.data

    async def test_a_shorter_instant_on_an_as_of_key_counts_each_period_once(self, backend: str) -> None:
        async with point_engine(backend, level_rows=TIED_LEVEL_ROWS) as eng:
            resp = await eng.execute(q(dimensions=["periods.level_at.tier"],
                                       metrics=[{"metric": "count(periods.*)", "alias": "n"}]))
        assert sum(r["n"] for r in resp.data) == len(PERIODS.rows)


@contextlib.asynccontextmanager
async def _small_engine(backend: str, *, tables: list[tuple[str, list[tuple[str, str]], list[tuple]]],
                        datasets: list[SlayerDataset]) -> AsyncGenerator[SlayerQueryEngine]:
    specs = [TableSpec(name=n, columns=c, rows=r) for n, c, r in tables]
    async with exec_engine(backend, tables=specs, datasets=datasets) as eng:
        yield eng



# --------------------------------------------------------------------------- #
# A condition reading the clock makes its query read the clock
# --------------------------------------------------------------------------- #
async def _prepared(eng: Any, payload: Any) -> Any:
    main, named, ds, chain = await eng._normalize_input(payload, runtime_kwarg={}, prefer_data_source=None)
    return await eng._prepare_pipeline(query=main, named_queries=named, runtime_kwarg={}, prefer_data_source=ds,
                                       splice_chain=chain)


class TestClock:
    @pytest.mark.parametrize(("dimension", "zone", "clock"), [
        ("orders.tier_now.tier", None, True), ("orders.tier_now.tier", "Europe/Berlin", False),
        ("orders.tier_at_sale.tier", None, False)], ids=["current date", "current date under a zone", "no clock"])
    async def test_a_crossed_condition_reading_the_clock_reads_the_clock(
        self, dimension: str, zone: str | None, clock: bool,
    ) -> None:
        async with engine("duckdb") as eng:
            prepared = await _prepared(eng, q(dimensions=[dimension], metrics=[REVENUE],
                                              **({"time_zone": zone} if zone else {})))
        assert prepared.reads_clock is clock

    def test_a_condition_reading_the_time_of_day_is_a_time_of_day_construct(self) -> None:
        at_shift = rel("tier_history", pairs=[("customer_id", "customer_id")], name="t",
                       condition="current_time() >= time '09:00' and t.tier = 'gold'")
        orders = orders_dataset(relationships=[at_shift])
        bundle = ResolvedSourceBundle(dialect="clickhouse", population=orders,
                                      referenced_datasets=[tier_history_dataset()])
        plan = plan_stages(queries=[q(dimensions=["orders.t.tier"])], bundle=bundle)[-1]
        assert time_of_day_construct(plans=[plan], bundle=bundle) == "current_time()"
