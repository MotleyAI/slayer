"""Conditioned relationships and range keys into a query-backed dataset (spec: models/relationship-conditions › A
condition reads a query-backed target as its backing query defines it, › A condition into a query-backed target is
checked when its dataset is saved; models/range-keys › A query-backed dataset is read with its range keys;
queries/carried-instants › An interval hop into a query-backed dataset carries its instant)."""

from __future__ import annotations

import warnings
from collections import Counter
from typing import Any, Optional

import pytest

import slayer.core.relationship_condition as relationship_condition_module
import slayer.engine.relationship_conditions as relationship_conditions_module
from slayer.core.enums import DataType
from slayer.core.errors import AssociatedGrainWarning, RangeKeyError, RelationshipConditionError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.engine.plan import _StagePlanner, plan_query
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import dialect_for_ds_type, ossie_token
from slayer.sql.generator import SQLGenerator
from tests._conditioned_fixtures import (
    ACTIVE,
    BACKENDS,
    DS,
    LEAD_END,
    OVERLAPPING_TIER_ROWS,
    PLAN_NAME_REVENUE,
    REVENUE,
    TIER_AT_SALE,
    TIER_AT_SALE_REVENUE,
    TOTAL,
    accounts_dataset,
    all_datasets,
    by,
    engine,
    interval_test,
    orders_dataset,
    q,
    range_key,
    refusal,
    rel,
    rows,
    tier_changes_dataset,
    tier_history_dataset,
)

STORINGS = ("listed", "engine")
READERS = ("query_filter", "dimension", "dataset_filter", "metric")

ACC_QUERY = {"population": "accounts", "dimensions": ["accounts.id", "accounts.is_active"]}
TIER_QUERY = {"population": "tier_history", "dimensions": [
    f"tier_history.{c}" for c in ("customer_id", "tier", "valid_from", "valid_to")]}
PLAN_HISTORY_QUERY = {"population": "plan_history", "dimensions": [
    f"plan_history.{c}" for c in ("customer_id", "plan_id", "valid_from", "valid_to")]}
CHANGES_QUERY = {"population": "tier_changes", "dimensions": [
    f"tier_changes.{c}" for c in ("customer_id", "tier", "changed_at")]}

PLAN_IN_EFFECT = interval_test("as_of()", via="plan_in_effect")
PLAN_AT_SALE = interval_test("order_date", via="plan_at_sale")
TIER_ASOF = interval_test("order_date", via="tier_asof", start="changed_at")
INTERVAL_NATIVE = ("orders.order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or "
                   "orders.order_date < tier_at_sale.valid_to) and orders.amount > 250")
ACTIVE_NATIVE = "active_account.is_active = true and orders.amount > 100"


# --------------------------------------------------------------------------- #
# Builders
# --------------------------------------------------------------------------- #
def query_backed(name: str, query: dict[str, Any], **extra: Any) -> SlayerDataset:
    """``name`` backed by ``query``, stored with the fields ``extra`` gives (none by default)."""
    return SlayerDataset.model_validate({"name": name, "data_source": DS, "source_queries": [query], **extra})


def acc_qb(**extra: Any) -> SlayerDataset:
    return query_backed("acc_qb", ACC_QUERY, **extra)


def tier_qb(*, with_range_key: bool = True, **extra: Any) -> SlayerDataset:
    if with_range_key:
        extra.setdefault("range_keys", [range_key(["customer_id"])])
    return query_backed("tier_qb", TIER_QUERY, **extra)


def ph_qb() -> SlayerDataset:
    return query_backed("ph_qb", PLAN_HISTORY_QUERY, range_keys=[range_key(["customer_id"])], relationships=[
        rel("plans", pairs=[("plan_id", "plan_id")], condition=PLAN_IN_EFFECT, name="plan_in_effect")])


def changes_qb() -> SlayerDataset:
    """An as-of key over ``tier_changes`` whose end is a declared field over the output columns."""
    return query_backed("changes_qb", CHANGES_QUERY,
                        fields=[DatasetField(name="valid_to", datatype=DataType.DATE, expression=LEAD_END)],
                        range_keys=[range_key(["customer_id"], start="changed_at")])


def active_account(to: str, condition: Any = ACTIVE) -> DatasetRelationship:
    return rel(to, pairs=[("account_id", "id")], condition=condition, name="active_account")


def tier_at_sale(to: str, condition: Any = TIER_AT_SALE) -> DatasetRelationship:
    return rel(to, pairs=[("customer_id", "customer_id")], condition=condition, name="tier_at_sale")


class Hop:
    """A conditioned hop of ``orders`` read the same way into its table-backed and its query-backed target."""

    def __init__(self, *, name: str, table: str, build: Any, field: str, test: str, expected: float) -> None:
        self.name, self.table, self.build, self.field, self.test, self.expected = (
            name, table, build, field, test, expected)

    def relationship(self, to: str, condition: Any = None) -> DatasetRelationship:
        return self.build(to) if condition is None else self.build(to, condition)


HOPS = {
    "plain": Hop(name="active_account", table="accounts", build=active_account, field="id",
                 test="active_account.id is not null", expected=410.0),
    "interval": Hop(name="tier_at_sale", table="tier_history", build=tier_at_sale, field="tier",
                    test="tier_at_sale.tier = 'gold'", expected=500.0),
}


def _reader_query(hop: Hop, reader: str) -> Any:
    if reader == "query_filter":
        return q(metrics=[REVENUE], filters=[f"orders.{hop.test}"])
    if reader == "dimension":
        return q(dimensions=[f"orders.{hop.name}.{hop.field}"], metrics=[REVENUE])
    if reader == "dataset_filter":
        return q(metrics=[REVENUE])
    return q(dimensions=["orders.customer_id"], metrics=[{"metric": f"count(orders.{hop.name}.*)", "alias": "n"}])


def _reader_result(resp: SlayerResponse, *, hop: Hop, reader: str) -> Any:
    if reader == "dimension":
        return by(resp, f"orders.{hop.name}.{hop.field}")
    if reader == "metric":
        return by(resp, "orders.customer_id", "n")
    return [r["revenue"] for r in resp.data]


def _orders(hop: Hop, *, to: str, reader: str, condition: Any = None) -> SlayerDataset:
    filters = [hop.test] if reader == "dataset_filter" else []
    return orders_dataset(relationships=[hop.relationship(to, condition)], filters=filters)


async def _stored(eng: SlayerQueryEngine, datasets: list[SlayerDataset]) -> None:
    """Each of ``datasets`` saved through the engine, which stores a query-backed dataset's output columns."""
    for dataset in datasets:
        await eng.save_dataset(dataset)


async def _read(backend: str, *, orders: SlayerDataset, targets: list[SlayerDataset], storing: str,
                query: Any, tier_rows: Optional[list[tuple]] = None) -> SlayerResponse:
    """``query`` over ``orders`` and its query-backed ``targets``, stored as ``storing`` says."""
    if storing == "listed":
        async with engine(backend, all_datasets(orders=orders, **{t.name: t for t in targets}),
                          tier_rows=tier_rows) as eng:
            return await eng.execute(query)
    async with engine(backend, tier_rows=tier_rows) as eng:
        await _stored(eng, [*targets, orders])
        return await eng.execute(query)


async def _control(backend: str, *, orders: SlayerDataset, query: Any, tier_rows: Optional[list[tuple]] = None,
                   replace: Optional[dict[str, SlayerDataset]] = None) -> SlayerResponse:
    async with engine(backend, all_datasets(orders=orders, **(replace or {})), tier_rows=tier_rows) as eng:
        return await eng.execute(query)


def _targets(kind: str, *, with_range_key: bool) -> list[SlayerDataset]:
    return [acc_qb()] if kind == "plain" else [tier_qb(with_range_key=with_range_key)]


def _control_tables(kind: str, *, with_range_key: bool) -> dict[str, SlayerDataset]:
    return {} if kind == "plain" else {"tier_history": tier_history_dataset(with_range_key=with_range_key)}


#: DEV-2986 will keep a keyless query-backed dataset's rows holding a NULL grain value in an associated aggregation.
_NULL_GRAIN = pytest.mark.xfail(strict=True, reason="DEV-2986: associated aggregation drops NULL-grain rows")


def _case(kind: str, reader: str, rk: bool) -> Any:
    marks = [_NULL_GRAIN] if (kind, reader) == ("interval", "metric") else []
    return pytest.param(kind, reader, rk, marks=marks, id=f"{kind}-{reader}-{'rk' if rk else 'no_rk'}")


_CASES = [_case(kind, reader, rk) for kind in HOPS for reader in READERS
          for rk in ((True,) if kind == "plain" else (True, False))]


# --------------------------------------------------------------------------- #
# Every reader across the hop returns the table-backed rows
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("storing", STORINGS)
@pytest.mark.parametrize(("kind", "reader", "with_range_key"), _CASES)
async def test_a_reader_across_the_hop_returns_the_table_backed_rows(
    backend: str, storing: str, kind: str, reader: str, with_range_key: bool,
) -> None:
    hop = HOPS[kind]
    query = _reader_query(hop, reader)
    target = _targets(kind, with_range_key=with_range_key)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", AssociatedGrainWarning)
        got = await _read(backend, orders=_orders(hop, to=target[0].name, reader=reader), targets=target,
                          storing=storing, query=query)
        control = await _control(backend, orders=_orders(hop, to=hop.table, reader=reader), query=query,
                                 replace=_control_tables(kind, with_range_key=with_range_key))
    assert _reader_result(got, hop=hop, reader=reader) == _reader_result(control, hop=hop, reader=reader)
    if reader in ("query_filter", "dataset_filter"):
        assert _reader_result(got, hop=hop, reader=reader) == [hop.expected]


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("storing", STORINGS)
async def test_an_interval_hop_into_a_range_keyed_query_backed_dataset_is_to_one(backend: str, storing: str) -> None:
    query = q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE])
    with warnings.catch_warnings():
        warnings.simplefilter("error", AssociatedGrainWarning)
        resp = await _read(backend, orders=orders_dataset(relationships=[tier_at_sale("tier_qb")]),
                           targets=[tier_qb()], storing=storing, query=query)
    assert by(resp, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("storing", STORINGS)
async def test_overlapping_versions_read_as_the_table_backed_hop_reads_them(backend: str, storing: str) -> None:
    dim = "orders.tier_at_sale.tier"
    queries = [q(dimensions=[dim], metrics=[REVENUE]), q(metrics=[REVENUE]),
               q(metrics=[REVENUE], filters=["orders.tier_at_sale.tier = 'gold'"])]
    for query in queries:
        got = await _read(backend, orders=orders_dataset(relationships=[tier_at_sale("tier_qb")]),
                          targets=[tier_qb()], storing=storing, query=query, tier_rows=OVERLAPPING_TIER_ROWS)
        control = await _control(backend, orders=orders_dataset(relationships=[tier_at_sale("tier_history")]),
                                 query=query, tier_rows=OVERLAPPING_TIER_ROWS)
        assert rows(got, *got.columns) == rows(control, *control.columns), query


# --------------------------------------------------------------------------- #
# as_of() after a hop into a query-backed dataset
# --------------------------------------------------------------------------- #
def _orders_plan_at_sale() -> SlayerDataset:
    return orders_dataset(relationships=[
        rel("ph_qb", pairs=[("customer_id", "customer_id")], condition=PLAN_AT_SALE, name="plan_at_sale")])


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("storing", STORINGS)
async def test_as_of_after_a_hop_into_a_query_backed_dataset(backend: str, storing: str) -> None:
    dim = "orders.plan_at_sale.plan_in_effect.name"
    resp = await _read(backend, orders=_orders_plan_at_sale(), targets=[ph_qb()], storing=storing,
                       query=q(dimensions=[dim], metrics=[REVENUE]))
    assert by(resp, dim) == PLAN_NAME_REVENUE


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("storing", STORINGS)
async def test_a_filter_through_the_carried_instant(backend: str, storing: str) -> None:
    resp = await _read(backend, orders=_orders_plan_at_sale(), targets=[ph_qb()], storing=storing,
                       query=q(metrics=[REVENUE], filters=["orders.plan_at_sale.plan_in_effect.name = 'Pro'"]))
    assert [r["revenue"] for r in resp.data] == [500.0]


# --------------------------------------------------------------------------- #
# A relationship the query declares
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("storing", STORINGS)
@pytest.mark.parametrize("kind", sorted(HOPS))
async def test_a_query_declared_conditioned_relationship_into_a_query_backed_dataset(
    backend: str, storing: str, kind: str,
) -> None:
    hop = HOPS[kind]
    target = _targets(kind, with_range_key=True)

    def query(to: str) -> Any:
        declared = hop.relationship(to).model_dump(exclude_none=True, exclude_defaults=True)
        return q(dimensions=[f"orders.{hop.name}.{hop.field}"], metrics=[REVENUE],
                 extensions=[{"dataset": "orders", "relationships": [declared]}])

    bare = orders_dataset(relationships=[])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", AssociatedGrainWarning)
        got = await _read(backend, orders=bare, targets=target, storing=storing, query=query(target[0].name))
        control = await _control(backend, orders=bare, query=query(hop.table))
    key = f"orders.{hop.name}.{hop.field}"
    assert by(got, key) == by(control, key)


# --------------------------------------------------------------------------- #
# Stored columns that lag the backing query
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_stored_columns_that_lag_the_backing_query(backend: str) -> None:
    lagging = acc_qb(fields=[DatasetField(name="id", datatype=DataType.INTEGER)])
    resp = await _read(backend, orders=orders_dataset(relationships=[active_account("acc_qb")]), targets=[lagging],
                       storing="listed", query=q(metrics=[REVENUE], filters=["orders.active_account.id is not null"]))
    assert [r["revenue"] for r in resp.data] == [410.0]


# --------------------------------------------------------------------------- #
# A condition with a dialect entry
# --------------------------------------------------------------------------- #
_NATIVE = {"plain": (ACTIVE, ACTIVE_NATIVE, 200.0), "interval": (TIER_AT_SALE, INTERVAL_NATIVE, 300.0)}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("storing", STORINGS)
@pytest.mark.parametrize("kind", sorted(HOPS))
async def test_a_dialect_entry_into_a_query_backed_target_runs_as_written(
    backend: str, storing: str, kind: str,
) -> None:
    hop = HOPS[kind]
    portable, native, expected = _NATIVE[kind]
    condition = {"sql": portable, "nonportable_dialects": [{"dialect": ossie_token(backend), "expression": native}]}
    target = _targets(kind, with_range_key=True)
    query = _reader_query(hop, "query_filter")
    got = await _read(backend, orders=_orders(hop, to=target[0].name, reader="query_filter", condition=condition),
                      targets=target, storing=storing, query=query)
    control = await _control(backend, orders=_orders(hop, to=hop.table, reader="query_filter", condition=condition),
                             query=query)
    assert [r["revenue"] for r in got.data] == [r["revenue"] for r in control.data] == [expected]


# --------------------------------------------------------------------------- #
# Save-time checks with a query-backed target
# --------------------------------------------------------------------------- #
DOORS = ("engine", "storage")


async def _save(eng: SlayerQueryEngine, dataset: SlayerDataset, *, door: str) -> None:
    if door == "engine":
        await eng.save_dataset(dataset)
    else:
        await eng.storage.save_dataset(dataset)


async def _with_target(eng: SlayerQueryEngine, target: SlayerDataset, *, with_columns: bool) -> None:
    """``target`` stored with its output columns (through the engine) or without them (straight into storage)."""
    if with_columns:
        await eng.save_dataset(target)
    else:
        await eng.storage.save_dataset(target)
    stored = await eng.storage.get_dataset(target.name, data_source=DS)
    assert stored is not None
    assert bool(stored.fields) is with_columns, stored.fields


@pytest.mark.parametrize("door", DOORS)
async def test_a_valid_condition_into_a_target_stored_with_no_fields_saves(door: str) -> None:
    async with engine("duckdb") as eng:
        await _with_target(eng, acc_qb(), with_columns=False)
        await _save(eng, orders_dataset(relationships=[active_account("acc_qb")]), door=door)
        resp = await eng.execute(q(metrics=[REVENUE], filters=["orders.active_account.id is not null"]))
    assert [r["revenue"] for r in resp.data] == [410.0]


async def _own_column_rows(door: str, *, fields: list[DatasetField]) -> Any:
    dataset = acc_qb(fields=fields, relationships=[
        rel("accounts", pairs=[("id", "id")], condition="acc_qb.is_active = true", name="acct")])
    async with engine("duckdb") as eng:
        await _save(eng, dataset, door=door)
        resp = await eng.execute(q(population="acc_qb", dimensions=["acc_qb.acct.id"],
                                   metrics=[{"metric": "count(*)", "alias": "n"}]))
    return by(resp, "acc_qb.acct.id", "n")


@pytest.mark.parametrize("fields", [[], [DatasetField(name="id", datatype=DataType.INTEGER)]],
                         ids=["no_fields", "lagging"])
async def test_a_query_backed_datasets_condition_reading_its_own_columns(fields: list[DatasetField]) -> None:
    assert await _own_column_rows("storage", fields=fields) == await _own_column_rows("engine", fields=[])


@pytest.mark.parametrize("door", DOORS)
async def test_a_key_into_a_target_whose_stored_columns_lag_saves(door: str) -> None:
    async with engine("duckdb") as eng:
        await eng.storage.save_dataset(acc_qb(fields=[DatasetField(name="is_active", datatype=DataType.BOOLEAN)]))
        await _save(eng, orders_dataset(relationships=[active_account("acc_qb")]), door=door)
        resp = await eng.execute(q(metrics=[REVENUE], filters=["orders.active_account.id is not null"]))
    assert [r["revenue"] for r in resp.data] == [410.0]


async def test_a_range_key_over_a_column_its_stored_columns_lack_saves() -> None:
    async with engine("duckdb") as eng:
        await eng.storage.save_dataset(tier_qb(fields=[DatasetField(name="tier", datatype=DataType.STRING)]))
        stored = await eng.storage.get_dataset("tier_qb", data_source=DS)
    assert stored is not None
    assert [e.key for e in stored.range_keys] == [["customer_id"]]


@pytest.mark.parametrize("door", DOORS)
async def test_the_save_checks_run_no_sql(door: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async with engine("duckdb") as eng:
        await _with_target(eng, acc_qb(), with_columns=False)
        ran: list[str] = []
        real = SlayerSQLClient.execute

        async def recording(self: SlayerSQLClient, sql: str, *args: Any, **kwargs: Any) -> Any:
            ran.append(sql)
            return await real(self, sql, *args, **kwargs)

        monkeypatch.setattr(SlayerSQLClient, "execute", recording)
        await _save(eng, orders_dataset(relationships=[active_account("acc_qb")]), door=door)
        await eng.storage.save_dataset(tier_qb())
    assert ran == []


@pytest.mark.parametrize("door", DOORS)
@pytest.mark.parametrize("with_columns", [True, False], ids=["with_columns", "without_columns"])
async def test_an_unknown_field_of_a_query_backed_target_is_refused(door: str, with_columns: bool) -> None:
    async with engine("duckdb") as eng:
        await _with_target(eng, acc_qb(), with_columns=with_columns)
        orders = orders_dataset(relationships=[active_account("acc_qb", condition="active_account.nope = true")])
        with pytest.raises(RelationshipConditionError) as raised:
            await _save(eng, orders, door=door)
    text = refusal(raised.value)
    assert "active_account" in text, text
    assert "active_account.nope" in text, text


@pytest.mark.parametrize("door", DOORS)
async def test_a_range_key_naming_a_column_the_backing_query_lacks_is_refused(door: str) -> None:
    dataset = tier_qb(range_keys=[range_key(["nope"])])
    async with engine("duckdb") as eng:
        with pytest.raises(RangeKeyError) as raised:
            await _save(eng, dataset, door=door)
        assert await eng.storage.get_dataset("tier_qb", data_source=DS) is None
    text = refusal(raised.value)
    assert "range key" in text, text
    assert "nope" in text, text


@pytest.mark.parametrize("door", DOORS)
async def test_a_range_key_over_a_declared_field_is_kept_and_read(door: str) -> None:
    dim = "orders.tier_asof.tier"
    async with engine("duckdb") as eng:
        await _save(eng, changes_qb(), door=door)
        stored = await eng.storage.get_dataset("changes_qb", data_source=DS)
        assert stored is not None
        assert [(e.start, e.end) for e in stored.range_keys] == [("changed_at", "valid_to")]
        await _save(eng, orders_dataset(relationships=[
            rel("changes_qb", pairs=[("customer_id", "customer_id")], condition=TIER_ASOF, name="tier_asof")]),
            door=door)
        got = await eng.execute(q(dimensions=[dim], metrics=[REVENUE]))
    control = await _control("duckdb", orders=orders_dataset(relationships=[
        rel("tier_changes", pairs=[("customer_id", "customer_id")], condition=TIER_ASOF, name="tier_asof")]),
        query=q(dimensions=[dim], metrics=[REVENUE]), replace={"tier_changes": tier_changes_dataset()})
    assert by(got, dim) == by(control, dim)


# --------------------------------------------------------------------------- #
# The query-time backstop
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_stored_condition_reading_a_missing_field_refuses_only_a_query_crossing_it(backend: str) -> None:
    orders = orders_dataset(relationships=[active_account("acc_qb", condition="active_account.nope = true")])
    crossing = q(metrics=[REVENUE], filters=["orders.active_account.id is not null"])
    async with engine(backend, all_datasets(orders=orders, acc_qb=acc_qb())) as eng:
        with pytest.raises(RelationshipConditionError) as raised:
            await eng.execute(crossing)
        untouched = await eng.execute(q(metrics=[REVENUE]))
    text = refusal(raised.value)
    assert "active_account" in text, text
    assert "active_account.nope" in text, text
    assert [r["revenue"] for r in untouched.data] == [TOTAL]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_stored_range_key_naming_a_missing_column_refuses_a_query_reading_it(backend: str) -> None:
    reading = q(population="tier_qb", dimensions=["tier_qb.tier"])
    async with engine(backend, all_datasets(tier_qb=tier_qb(range_keys=[range_key(["nope"])]))) as eng:
        with pytest.raises(RangeKeyError) as raised:
            await eng.execute(reading)
    text = refusal(raised.value)
    assert "range key" in text, text
    assert "nope" in text, text


# --------------------------------------------------------------------------- #
# An edge whose end is still a stored query-backed definition
# --------------------------------------------------------------------------- #
def test_an_edge_into_a_stored_query_backed_definition_is_not_resolved() -> None:
    stored = acc_qb(fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                            DatasetField(name="is_active", datatype=DataType.BOOLEAN)], primary_key=["id"])
    orders = orders_dataset(relationships=[active_account("acc_qb")])
    bundle = ResolvedSourceBundle(dialect="duckdb", datasource_type="duckdb", population=orders,
                                  referenced_datasets=[stored, accounts_dataset()])
    query = q(population="orders", metrics=[REVENUE], filters=["orders.active_account.id is not null"])
    planned = plan_query(query=query, bundle=bundle)
    generator = SQLGenerator(dialect=dialect_for_ds_type("duckdb"))
    with pytest.raises(RelationshipConditionError) as raised:
        generator.generate_from_planned(planned, bundle=bundle)
    text = str(raised.value)
    assert "active_account" in text, text
    assert "not resolved" in text, text


# --------------------------------------------------------------------------- #
# Each condition is resolved once per statement
# --------------------------------------------------------------------------- #
@pytest.fixture
def binds(monkeypatch: pytest.MonkeyPatch) -> Counter[tuple[str, str]]:
    """Each condition bound, by its declaring dataset and text."""
    counted: Counter[tuple[str, str]] = Counter()
    real = relationship_conditions_module.bound_condition

    def counting(*, text: str, declaring: SlayerDataset, peers: Any, ds_type: Optional[str]) -> Any:
        counted[(declaring.name, text)] += 1
        return real(text=text, declaring=declaring, peers=peers, ds_type=ds_type)

    monkeypatch.setattr(relationship_conditions_module, "bound_condition", counting)
    return counted


@pytest.fixture
def attempts(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    made: list[int] = []
    real = _StagePlanner._attempt

    def counting(self: _StagePlanner, *args: Any, **kwargs: Any) -> Any:
        made.append(1)
        return real(self, *args, **kwargs)

    monkeypatch.setattr(_StagePlanner, "_attempt", counting)
    return made


async def test_a_condition_is_resolved_once_across_plan_attempts(binds, attempts) -> None:
    orders = orders_dataset(relationships=[active_account("acc_qb")])
    async with engine("duckdb", all_datasets(orders=orders, acc_qb=acc_qb())) as eng:
        resp = await eng.execute(q(metrics=[REVENUE], filters=["orders.active_account.id is not null"]))
    assert [r["revenue"] for r in resp.data] == [410.0]
    assert len(attempts) >= 2, attempts
    assert binds[("orders", ACTIVE)] == 1, binds


async def test_a_condition_is_resolved_once_across_stages(binds) -> None:
    orders = orders_dataset(relationships=[active_account("acc_qb")])
    async with engine("duckdb", all_datasets(orders=orders, acc_qb=acc_qb())) as eng:
        resp = await eng.execute([
            {"name": "s", "population": "orders", "dimensions": ["orders.active_account.id"], "metrics": [REVENUE],
             "filters": ["orders.active_account.id is not null"]},
            {"population": "s", "metrics": [{"metric": "sum(s.revenue)", "alias": "total"}]},
        ])
    assert [r["total"] for r in resp.data] == [410.0]
    assert binds[("orders", ACTIVE)] == 1, binds
    assert all(n == 1 for n in binds.values()), binds


# --------------------------------------------------------------------------- #
# No statement-build resolver remains
# --------------------------------------------------------------------------- #
def test_no_condition_resolver_remains() -> None:
    for name in ("ConditionResolver", "condition_resolver", "resolve_condition"):
        assert not hasattr(relationship_condition_module, name), name
    for name in ("condition_resolver_for", "resolved_relationships"):
        assert not hasattr(relationship_conditions_module, name), name
    assert not hasattr(relationship_condition_module, "_RESOLVER")


async def test_a_query_not_crossing_a_broken_condition_is_not_refused_by_resolution() -> None:
    """Resolving every conditioned edge of a universe raises only for an edge a query walks."""
    orders = orders_dataset(relationships=[active_account("acc_qb", condition="active_account.nope = true"),
                                           tier_at_sale("tier_qb")])
    async with engine("duckdb", all_datasets(orders=orders, acc_qb=acc_qb(), tier_qb=tier_qb())) as eng:
        resp = await eng.execute(q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE]))
    assert by(resp, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE
