"""A Mode-A placeholder with no value is refused exactly when the query reads its text (spec: queries/variables)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import VariableError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev2212_fixtures import (
    BACKENDS,
    BASKETS_STATEMENTS,
    DS,
    baskets_dataset,
    customers_dataset,
    orders_dataset,
    returns_dataset,
    rows,
    run,
    seed_datasets,
    seed_engine,
    table,
)
from tests._field_builders import native

QUOTED = {"filters": ["region = '{region}'"]}
BARE = {"filters": ["region = {region}"]}
MODEL_SQL = {"sql_table": None, "sql": "SELECT * FROM customers WHERE region = '{region}'"}
NO_VARIABLES = [None, {"other": 1}]
BOTH = ("SQLITE", "DUCKDB")


def customers(**update: Any) -> SlayerDataset:
    return customers_dataset().model_copy(update=update)


def scaled_orders() -> SlayerDataset:
    """``orders`` with ``scaled = amount * {k}`` and ``scaled_plus = orders.scaled + 1``, no default for ``k``."""
    base = orders_dataset()
    return base.model_copy(update={"fields": [
        *base.fields,
        DatasetField(name="scaled", datatype=DataType.FLOAT, expression=native("amount * {k}", BOTH)),
        DatasetField(name="scaled_plus", datatype=DataType.FLOAT, expression="orders.scaled + 1"),
    ]})


def no_default_returns() -> SlayerDataset:
    return returns_dataset().model_copy(update={"filters": ["amount > {m}"]})


async def refused(engine: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch, query: Any, *, name: str,
                  where: str) -> None:
    """``query`` fails with the undefined-variable error naming ``name``, the text's owner ``where`` and the ``{{ }}``
    hint, running no SQL."""
    executed: list[Any] = []

    async def _spy(self: Any, *args: Any, **kwargs: Any) -> Any:
        executed.append(args)
        raise AssertionError("SQL executed")

    with monkeypatch.context() as patch:
        patch.setattr(SlayerSQLClient, "execute", _spy)
        with pytest.raises(VariableError) as raised:
            await engine.execute(query)
    message = str(raised.value)
    assert f"Undefined variable '{name}'" in message
    assert repr(where) in message, message
    assert "{{" in message, message
    assert "}}" in message, message
    assert executed == []


def _query(**kw: Any) -> dict[str, Any]:
    return {k: v for k, v in kw.items() if v is not None}


# --- the population ---


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
async def test_the_populations_filter_has_no_value(backend: str, variables: dict | None,
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**QUOTED))) as eng:
        await refused(eng, monkeypatch, _query(population="customers", metrics=["count(customers.*)"],
                                               variables=variables), name="region", where="customers")


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
@pytest.mark.parametrize("update", [BARE, MODEL_SQL], ids=["bare", "model-sql"])
async def test_a_bare_placeholder_and_model_sql_have_no_value(backend: str, variables: dict | None, update: dict,
                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**update))) as eng:
        await refused(eng, monkeypatch, _query(population="customers", metrics=["count(customers.*)"],
                                               variables=variables), name="region", where="customers")


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_populations_value_given_runs(backend: str) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**QUOTED))) as eng:
        resp = await run(eng, population="customers", metrics=["count(customers.*)"], variables={"region": "EAST"})
    assert table(resp, "customers._count") == rows((2,))


# --- a related dataset ---


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
@pytest.mark.parametrize("read", [
    {"dimensions": ["orders.customers.region"]},
    {"filters": ["orders.customers.region = 'EAST'"]},
], ids=["dimension", "filter"])
async def test_a_related_dataset_that_is_read_has_no_value(backend: str, variables: dict | None, read: dict,
                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**QUOTED))) as eng:
        await refused(eng, monkeypatch, _query(population="orders", metrics=["count(orders.*)"], variables=variables,
                                               **read), name="region", where="customers")


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
@pytest.mark.parametrize("read", [
    {"metrics": ["returns.total_returns"]},
    {"metrics": ["count(customers.*)"], "filters": ["returns.amount > 0"]},
], ids=["metric", "semi-join"])
async def test_a_related_dataset_read_through_a_metric_or_a_semi_join_has_no_value(
        backend: str, variables: dict | None, read: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    datasets = [customers_dataset(), orders_dataset(), no_default_returns()]
    async with seed_engine(backend, datasets=datasets) as eng:
        await refused(eng, monkeypatch, _query(population="customers", dimensions=["customers.region"],
                                               variables=variables, **read), name="m", where="returns")


@pytest.mark.parametrize("variables", NO_VARIABLES)
async def test_a_list_parent_that_is_read_has_no_value(variables: dict | None, monkeypatch: pytest.MonkeyPatch) -> None:
    baskets = baskets_dataset().model_copy(update={"filters": ["basket_id <> '{b}'"]})
    async with seed_engine("duckdb", datasets=[*seed_datasets(), baskets],
                           extra_statements=BASKETS_STATEMENTS) as eng:
        await refused(eng, monkeypatch, _query(population="customers", metrics=["count(baskets.items.*)"],
                                               variables=variables), name="b", where="baskets")


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
async def test_a_related_dataset_that_is_not_read(backend: str, variables: dict | None) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**QUOTED))) as eng:
        resp = await eng.execute(_query(population="orders", metrics=["sum(orders.amount)"], variables=variables))
    assert table(resp, "orders.amount_sum") == rows((650,))


# --- a column ---


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
async def test_a_column_that_is_not_read(backend: str, variables: dict | None) -> None:
    async with seed_engine(backend, datasets=seed_datasets(orders=scaled_orders())) as eng:
        own = await eng.execute(_query(population="orders", metrics=["sum(orders.amount)"], variables=variables))
        related = await eng.execute(_query(population="customers", dimensions=["customers.region"],
                                           metrics=["orders.total_revenue"], variables=variables))
    assert table(own, "orders.amount_sum") == rows((650,))
    assert table(related, "customers.region", "orders.total_revenue") == rows(
        ("EAST", 350), ("WEST", 300), ("NORTH", None))


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
@pytest.mark.parametrize("read", [
    {"population": "orders", "metrics": ["sum(orders.scaled)"]},
    {"population": "orders", "metrics": ["sum(orders.scaled_plus)"]},
    {"population": "orders", "dimensions": ["orders.scaled"]},
    {"population": "customers", "metrics": ["sum(orders.scaled)"]},
    {"population": "customers", "metrics": ["sum(orders.scaled_plus)"]},
], ids=["own", "own-derived", "own-dimension", "related", "related-derived"])
async def test_a_column_that_is_read(backend: str, variables: dict | None, read: dict,
                                     monkeypatch: pytest.MonkeyPatch) -> None:
    async with seed_engine(backend, datasets=seed_datasets(orders=scaled_orders())) as eng:
        await refused(eng, monkeypatch, _query(variables=variables, **read), name="k", where="scaled")


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_column_given_its_value_runs(backend: str) -> None:
    async with seed_engine(backend, datasets=seed_datasets(orders=scaled_orders())) as eng:
        resp = await run(eng, population="orders", metrics=["sum(orders.scaled_plus)"], variables={"k": 2})
    assert table(resp, "orders.scaled_plus_sum") == rows((1304,))


def dialected_orders() -> SlayerDataset:
    """``orders`` with ``dialected``: ``amount * {k}`` on SQLite, ``amount`` on DuckDB; no default for ``k``."""
    base = orders_dataset()
    expression = ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="amount * {k}"),
                                                       DialectEntry(dialect="DUCKDB", expression="amount")])
    return base.model_copy(update={"fields": [
        *base.fields, DatasetField(name="dialected", datatype=DataType.FLOAT, expression=expression)]})


@pytest.mark.parametrize("variables", NO_VARIABLES)
async def test_another_dialects_entry_with_no_value_is_not_read(variables: dict | None) -> None:
    async with seed_engine("duckdb", datasets=seed_datasets(orders=dialected_orders())) as eng:
        resp = await eng.execute(_query(population="orders", metrics=["sum(orders.dialected)"], variables=variables))
    assert table(resp, "orders.dialected_sum") == rows((650,))


@pytest.mark.parametrize("variables", NO_VARIABLES)
async def test_the_running_dialects_entry_with_no_value_is_refused(variables: dict | None,
                                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    async with seed_engine("sqlite", datasets=seed_datasets(orders=dialected_orders())) as eng:
        await refused(eng, monkeypatch, _query(population="orders", metrics=["sum(orders.dialected)"],
                                               variables=variables), name="k", where="dialected")


# --- stages ---


def _region_stage(name: str, **variables: Any) -> dict[str, Any]:
    return {"name": name, "population": "orders", "dimensions": ["orders.customers.region"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}], **({"variables": variables} if variables else {})}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_stage_supplies_the_value(backend: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**QUOTED))) as eng:
        resp = await eng.execute([_region_stage("given", region="EAST"), _region_stage("missing"),
                                  {"population": "given", "dimensions": ["given.customers__region", "given.n"]}])
        await refused(eng, monkeypatch, [_region_stage("missing"),
                                         {"population": "missing", "dimensions": ["missing.customers__region", "missing.n"]}],
                      name="region", where="customers")
    assert table(resp, "given.customers__region", "given.n") == rows(("EAST", 3), (None, 1))


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_unread_stage_reading_a_stage_with_no_value(backend: str) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**QUOTED))) as eng:
        resp = await eng.execute([_region_stage("missing"),
                                  {"name": "uses", "population": "missing", "dimensions": ["missing.n"]},
                                  {"population": "orders", "metrics": ["sum(orders.amount)"]}])
    assert table(resp, "orders.amount_sum") == rows((650,))


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_stage_reading_a_stage_with_no_value_is_refused(backend: str,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**QUOTED))) as eng:
        await refused(eng, monkeypatch, [_region_stage("missing"),
                                         {"name": "uses", "population": "missing", "dimensions": ["missing.n"]},
                                         {"population": "uses", "dimensions": ["uses.n"]}],
                      name="region", where="customers")


def _order_counts(name: str, *extra: dict[str, str]) -> dict[str, Any]:
    return {"name": name, "population": "customers", "dimensions": ["customers.region"],
            "metrics": [{"metric": "count(orders.*)", "alias": "o"}, *extra]}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_stage_with_no_value_leaves_no_producer_to_reuse(backend: str) -> None:
    datasets = [customers_dataset(), orders_dataset(), no_default_returns()]
    root = {"population": "b", "dimensions": ["b.region", "b.o"]}
    async with seed_engine(backend, datasets=datasets) as eng:
        alone = await eng.execute([_order_counts("b"), root])
        resp = await eng.execute([_order_counts("a", {"metric": "count(returns.*)", "alias": "r"}),
                                  _order_counts("b"), root])
    assert table(resp, "b.region", "b.o") == table(alone, "b.region", "b.o")


def _query_backed() -> SlayerDataset:
    return SlayerDataset.model_validate({"name": "qb", "data_source": DS, "source_queries": [
        {"population": "orders", "dimensions": ["orders.customers.region"],
         "metrics": [{"metric": "count(orders.*)", "alias": "n"}]}]})


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_query_backed_datasets_stage_has_no_value(backend: str, monkeypatch: pytest.MonkeyPatch) -> None:
    datasets = seed_datasets(customers=customers(**QUOTED), extra=(_query_backed(),))
    async with seed_engine(backend, datasets=datasets) as eng:
        await refused(eng, monkeypatch, {"population": "qb", "dimensions": ["qb.customers__region", "qb.n"]}, name="region", where="customers")
        given = await run(eng, population="qb", dimensions=["qb.customers__region", "qb.n"], variables={"region": "EAST"})
    assert table(given, "qb.customers__region", "qb.n") == rows(("EAST", 3), (None, 1))


# --- saving ---


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_model_with_an_undefaulted_placeholder_still_saves(backend: str) -> None:
    eu = customers(name="eu_customers", **MODEL_SQL)
    async with seed_engine(backend) as eng:
        await eng.save_dataset(customers(**QUOTED))
        await eng.save_dataset(eu)
        saved, saved_eu = await eng.storage.get_dataset("customers"), await eng.storage.get_dataset("eu_customers")
    assert saved is not None
    assert saved_eu is not None
    assert (saved.filters, saved_eu.sql) == (QUOTED["filters"], MODEL_SQL["sql"])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_placeholder_in_a_non_literal_position_is_still_refused_at_save(backend: str) -> None:
    async with seed_engine(backend) as eng:
        anywhere = customers(name="anywhere", sql_table=None, sql="SELECT * FROM {table}")
        with pytest.raises(ValueError, match="variables supply literal values"):
            await eng.save_dataset(anywhere)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_saving_a_query_backed_dataset_whose_stage_has_no_value_is_refused(backend: str) -> None:
    async with seed_engine(backend, datasets=seed_datasets(customers=customers(**QUOTED))) as eng:
        query_backed = _query_backed()
        with pytest.raises(VariableError, match="Undefined variable 'region'"):
            await eng.save_dataset(query_backed)


# --- saved metrics keep their binding ---


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
async def test_an_unread_saved_metric_with_no_value_keeps_its_refusal(backend: str, variables: dict | None) -> None:
    base = orders_dataset()
    orders = base.model_copy(update={"metrics": [*base.metrics, DatasetMetric(name="scaled_total",
                                                                               expression="sum(amount) * {k}")]})
    async with seed_engine(backend, datasets=seed_datasets(orders=orders)) as eng:
        query = _query(population="orders", metrics=["sum(orders.amount)"], variables=variables)
        with pytest.raises(VariableError, match="Undefined variable 'k'"):
            await eng.execute(query)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_unread_portable_field_with_no_value_keeps_its_refusal(backend: str) -> None:
    base = orders_dataset()
    scaled = DatasetField(name="pscaled", datatype=DataType.FLOAT, expression="orders.amount * {k}")
    orders = base.model_copy(update={"fields": [*base.fields, scaled]})
    async with seed_engine(backend, datasets=seed_datasets(orders=orders)) as eng:
        query = _query(population="orders", metrics=["sum(orders.amount)"], variables={"other": 1})
        with pytest.raises(VariableError, match="Undefined variable 'k'"):
            await eng.execute(query)
