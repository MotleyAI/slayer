"""``==``, ``is [not] None``, bare ``None``, ``[…]`` after ``IN`` and the method-call form are deprecated until 3.0:
same meaning, one warning per spelling, stored as their canonical twin; SLayer never emits them (specs:
queries/expression-grammar, queries/expression-keywords, aggregations/functional-form,
compatibility/removal-tripwire)."""

from __future__ import annotations

import os
import re
from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.core.query import query_stages
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.models import DatasourceConfig, DatasetMetric, SlayerDataset
from slayer.core.syntax import canonical_metric_text, parse_expr
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.facade.catalog import build_catalog
from slayer.facade.translator import QueryResult, translate
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2215_fixtures import (
    BACKENDS,
    dev2215_engine,
    dev2215_datasets,
    future_warnings,
    m,
    num,
    orders_dataset,
    q,
    recorded_warnings,
    single,
    warnings_mentioning,
)
from tests._dataset_access_fixtures import mcp_text

SLAYER_3 = "3.0"


@pytest.fixture(params=BACKENDS)
async def engine(request) -> AsyncIterator[SlayerQueryEngine]:
    async with dev2215_engine(request.param) as eng:
        yield eng


@pytest.fixture(params=("yaml", "sqlite"))
async def storage(request, tmp_path) -> StorageBackend:
    store: StorageBackend = (YAMLStorage(base_dir=str(tmp_path)) if request.param == "yaml"
                             else SQLiteStorage(db_path=os.path.join(tmp_path, "store.db")))
    await store.save_datasource(DatasourceConfig(name="test", type="sqlite", database=":memory:"))
    for model in dev2215_datasets()[1:3]:
        await store.save_dataset(model)
    return store


def deprecations(resp: SlayerResponse) -> list[Any]:
    return warnings_mentioning(resp, SLAYER_3)


async def run(engine: SlayerQueryEngine, query: Any) -> tuple[SlayerResponse, list[str]]:
    with recorded_warnings() as caught:
        resp = await engine.execute(query)
    return resp, future_warnings(caught, SLAYER_3)


# --------------------------------------------------------------------------- #
# Fresh input keeps its meaning and warns once per spelling
# --------------------------------------------------------------------------- #
class TestFreshInput:
    async def test_python_spellings(self, engine: SlayerQueryEngine) -> None:
        legacy, python_warned = await run(engine, q(metrics=[m("count(orders.*)", "n")],
                                                    filter=["orders.status == 'paid' and orders.region is not None"]))
        canonical, sql_warned = await run(engine, q(metrics=[m("count(orders.*)", "n")],
                                                    filter=["orders.status = 'paid' AND orders.region IS NOT NULL"]))
        assert legacy.sql == canonical.sql
        assert legacy.data == canonical.data
        assert len(deprecations(legacy)) == 2
        assert len(warnings_mentioning(legacy, SLAYER_3, "IS NOT NULL")) == 1
        assert len(python_warned) == 2
        assert len([w for w in python_warned if "IS NOT NULL" in w]) == 1
        assert deprecations(canonical) == []
        assert sql_warned == []

    @pytest.mark.parametrize(("legacy", "canonical"), [
        ("sum(iif(orders.region IN ['EU', 'US'], orders.amount, None))", "sum(iif(orders.region IN ('EU', 'US'), orders.amount, NULL))"),
        ("customers.count_distinct(status)", "count_distinct(customers.status)"),
        ("customers.count(*)", "count(customers.*)"),
        ("customers.count_distinct(status || name)", "count_distinct(customers.status || customers.name)"),
        ("customers.percentile(score, 0.5)", "percentile(customers.score, 0.5)"),
        ("sum(iif(orders.region is None, 1, 0))", "sum(iif(orders.region IS NULL, 1, 0))"),
    ])
    async def test_twins_share_sql_key_and_value(self, engine: SlayerQueryEngine, legacy: str,
                                                 canonical: str) -> None:
        old, old_warned = await run(engine, q(metrics=[legacy]))
        new, new_warned = await run(engine, q(metrics=[canonical]))
        assert old.columns == new.columns
        assert old.sql == new.sql
        assert old.data == new.data
        assert deprecations(old)
        assert old_warned
        assert deprecations(new) == []
        assert new_warned == []

    async def test_method_call_warning_names_the_functional_spelling(self, engine: SlayerQueryEngine) -> None:
        resp, warned = await run(engine, q(metrics=["customers.count_distinct(status)"]))
        assert warnings_mentioning(resp, SLAYER_3, "count_distinct(customers.status)")
        assert any("count_distinct(customers.status)" in w for w in warned)

    async def test_a_date_part_method_call_shows_its_functional_spelling(self, engine: SlayerQueryEngine) -> None:
        query = q(dimensions=[{"field": "customers.month(updated_at)", "alias": "mo"}],
                  metrics=[m("count(orders.*)", "n")])
        with pytest.raises(ValueError, match=re.escape("month(customers.updated_at)")):
            await engine.execute(query)

    async def test_bare_none_list_and_method_call_warn_per_spelling(self, engine: SlayerQueryEngine) -> None:
        resp, warned = await run(engine, q(metrics=[
            m("sum(iif(orders.region IN ['EU', 'US'], orders.amount, None))", "a"), m("customers.count_distinct(status)", "b")]))
        assert len(deprecations(resp)) == 3
        assert len(warned) == 3

    async def test_a_spelling_used_twice_warns_once(self, engine: SlayerQueryEngine) -> None:
        resp, warned = await run(engine, q(metrics=[m("count(orders.*)", "n")],
                                           filter=["orders.status == 'paid'", "orders.region == 'EU'"]))
        assert len(warned) == 1
        assert len(deprecations(resp)) == 1
        assert int(single(resp, "n")) == 3

    async def test_true_false_and_not_equal_are_not_deprecated(self, engine: SlayerQueryEngine) -> None:
        resp, warned = await run(engine, q(metrics=[m("count(orders.*)", "n")],
                                           filter=["orders.status != 'void'", "(orders.amount > 15) = True"]))
        assert deprecations(resp) == []
        assert warned == []


# --------------------------------------------------------------------------- #
# A save stores the canonical twin
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("written", "stored"), [
    ("sum(iif(status == 'paid', amount, 0))", "sum(iif(status = 'paid', amount, 0))"),
    ("sum( iif(status=='paid' , amount , 0) )", "sum( iif(status='paid' , amount , 0) )"),
    ("sum(iif(region is not None, amount, None))", "sum(iif(region IS NOT NULL, amount, NULL))"),
    ("sum(iif(region in ['EU', 'US'], amount, 0))", "sum(iif(region in ('EU', 'US'), amount, 0))"),
    ("customers.count(*)", "count(customers.*)"),
])
async def test_a_save_stores_the_canonical_twin(storage: StorageBackend, written: str, stored: str) -> None:
    model = orders_dataset().model_copy(update={"metrics": [DatasetMetric(name="paid", expression=written)]})
    with recorded_warnings() as caught:
        await storage.save_dataset(model)
    loaded = await storage.get_dataset("orders", data_source="test")
    assert loaded is not None
    assert [x.expression for x in loaded.metrics] == [stored]
    assert future_warnings(caught, SLAYER_3)


async def test_a_saved_query_stores_the_canonical_twin(storage: StorageBackend) -> None:
    await storage.save_dataset(orders_dataset())
    saved = SlayerDataset.model_validate({"name": "paid_orders", "data_source": "test", "source_queries": [
        {"population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
         "filter": ["orders.status == 'paid' and orders.region is not None"]}]})
    await storage.save_dataset(saved)
    loaded = await storage.get_dataset("paid_orders", data_source="test")
    assert loaded is not None
    assert loaded.source_queries
    stage = query_stages(loaded.source_queries)[0]
    assert stage.filter == ["orders.status = 'paid' and orders.region IS NOT NULL"]


PAID_SPELLINGS = "sum(iif(status == 'paid' AND region is not None, amount, 0))"


def spelling_payloads(notes: list[Any]) -> list[Any]:
    return [n for n in notes if getattr(n, "kind", None) == "deprecated_spelling"]


async def test_an_engine_save_returns_one_warning_per_spelling(storage: StorageBackend) -> None:
    engine = SlayerQueryEngine(storage=storage)
    model = orders_dataset().model_copy(update={"metrics": [DatasetMetric(name="paid", expression=PAID_SPELLINGS)]})
    notes: list[Any] = []
    try:
        with recorded_warnings() as caught:
            await engine.save_dataset(model, warnings_out=notes)
    finally:
        engine.close()
    assert sorted(p.canonical for p in spelling_payloads(notes)) == ["=", "IS NOT NULL"]
    assert len(future_warnings(caught, SLAYER_3)) == 2
    loaded = await storage.get_dataset("orders", data_source="test")
    assert loaded is not None
    assert [x.expression for x in loaded.metrics] == ["sum(iif(status = 'paid' AND region IS NOT NULL, amount, 0))"]


async def test_a_saved_query_save_returns_its_spelling_warnings(engine: SlayerQueryEngine) -> None:
    saved = SlayerDataset.model_validate({"name": "paid_orders", "source_queries": [
        {"population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
         "filter": ["orders.status == 'paid' and orders.region is not None"]}]})
    notes: list[Any] = []
    with recorded_warnings():
        await engine.save_dataset(saved, warnings_out=notes)
    assert sorted(p.canonical for p in spelling_payloads(notes)) == ["=", "IS NOT NULL"]


async def test_a_rest_model_save_returns_the_spelling_warning(storage: StorageBackend) -> None:
    client = TestClient(create_app(storage=storage))
    body = orders_dataset().model_copy(update={"metrics": [DatasetMetric(name="paid", expression=PAID_SPELLINGS)]})
    with recorded_warnings():
        resp = client.post("/datasets", json=body.model_dump(mode="json"))
    assert resp.status_code == 200, resp.text
    kinds = [(w["kind"], w.get("canonical")) for w in resp.json()["warnings"]]
    assert sorted(kinds) == [("deprecated_spelling", "="), ("deprecated_spelling", "IS NOT NULL")]


async def test_an_mcp_model_save_lists_the_spelling_warning(storage: StorageBackend) -> None:
    with recorded_warnings():
        text = await mcp_text(storage, "create_dataset", name="orders", sql_table="orders", data_source="test",
                              fields=[{"name": "status", "datatype": "String"}, {"name": "amount", "datatype": "Float"}],
                              metrics=[{"name": "paid", "expression": "sum(iif(status == 'paid', amount, 0))"}])
    assert "Warning:" in text
    assert "`=`" in text


async def test_a_canonical_save_is_silent_and_verbatim(storage: StorageBackend) -> None:
    formula = "sum(iif(status = 'paid' AND region IS NOT NULL, amount, NULL))"
    model = orders_dataset().model_copy(update={"metrics": [DatasetMetric(name="paid", expression=formula)]})
    with recorded_warnings() as caught:
        await storage.save_dataset(model)
    loaded = await storage.get_dataset("orders", data_source="test")
    assert loaded is not None
    assert [x.expression for x in loaded.metrics] == [formula]
    assert future_warnings(caught, SLAYER_3) == []


# --------------------------------------------------------------------------- #
# SLayer never self-warns
# --------------------------------------------------------------------------- #
class TestNeverSelfWarns:
    def test_case_lowering_is_canonical(self) -> None:
        parsed = parse_expr("CASE status WHEN 'a' THEN 1 WHEN 'b' THEN 2 END")
        assert parsed == parse_expr("iif(status = 'a', 1, iif(status = 'b', 2, NULL))")
        assert canonical_metric_text(parsed) == "iif(status = 'a', 1, iif(status = 'b', 2, NULL))"

    @pytest.mark.parametrize(("text", "canonical"), [
        ("a == 1", "a = 1"),
        ("region is None", "region IS NULL"),
        ("region is not None", "region IS NOT NULL"),
        ("iif(a = 1, b, None)", "iif(a = 1, b, NULL)"),
        ("region in ['EU', 'US']", "region in ('EU', 'US')"),
    ])
    def test_canonical_text_uses_the_canonical_twins(self, text: str, canonical: str) -> None:
        rendered = canonical_metric_text(parse_expr(text))
        assert rendered == canonical
        assert parse_expr(rendered) == parse_expr(text)

    async def test_case_query(self, engine: SlayerQueryEngine) -> None:
        resp, warned = await run(engine, q(metrics=[m("sum(CASE orders.status WHEN 'paid' THEN 1 END)")],
                                           filter=["CASE WHEN orders.region IS NULL THEN 0 ELSE 1 END = 1"]))
        assert num(single(resp)) == 4.0
        assert deprecations(resp) == []
        assert warned == []

    async def test_facade_query(self, engine: SlayerQueryEngine) -> None:
        catalog = build_catalog(datasets_by_datasource={"test": dev2215_datasets()})
        result = translate("SELECT status, COUNT(*) FROM orders WHERE region IS NULL OR status IN ('a', 'b') "
                           "OR status <> 'x' GROUP BY status", catalog)
        assert isinstance(result, QueryResult)
        resp, warned = await run(engine, result.query)
        assert deprecations(resp) == []
        assert warned == []

    async def test_engine_remedies_are_canonical(self, engine: SlayerQueryEngine) -> None:
        query = q(metrics=[m("weighted_avg(orders.amount, wieght = orders.qty)")])
        with pytest.raises(ValueError) as err:
            await engine.execute(query)
        assert "==" not in str(err.value)
