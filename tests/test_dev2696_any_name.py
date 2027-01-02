"""Any non-empty string is a name: it loads, is authored on every surface and is referenced double-quoted.

Spec: queries/identifier-case › Any non-empty string is a name. Data: ``tests/_dev2696_fixtures.py``.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any, Callable

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.errors import DimensionTypeError
from slayer.core.query import FieldRef, field_ref_of
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import DS, SALES, dataset, document_engine, document_text, field
from tests._dev2696_fixtures import (
    AMOUNTS, BACKENDS, CLASSES, CUSTOMER_OF, DOTTED, FULL_NAME_OF, ORDER_IDS, class_field, class_ref, names_engine,
    non_null, ordered_rows, quoted, rows,
)
from tests._module_engines import MODULE_LOOP, checked
from tests._slayer_sql_roundtrip import round_trip_problem


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(names_engine(request.param)) as e:
        yield e


def _plain(value: Any) -> Any:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else value


def _values(response: Any, key: str) -> list[str]:
    return sorted(repr(_plain(r[key])) for r in response.data)


def _expected(values: list[Any]) -> list[str]:
    return sorted(repr(_plain(v)) for v in values)


async def _first(engine: SlayerQueryEngine, query: dict[str, Any]) -> Any:
    response = await engine.execute(query)
    assert len(response.data) == 1, response.data
    return _plain(response.data[0][response.columns[-1]])


# --------------------------------------------------------------------------- #
# Every name class in every reference position
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_every_name_class_queries_in_every_position(engine: SlayerQueryEngine) -> None:
    """Spec scenario: Every name class queries in every position."""
    response = await engine.execute({
        "dimensions": ['"My Orders"."order customer"."Full Name"'],
        "metrics": ['sum("My Orders"."Order Total")', '"My Orders"."Total Revenue"'],
        "filters": ['"My Orders"."x.y" > 0 AND "My Orders"."say ""hi""" IS NOT NULL'],
        "order": [{"field": '"My Orders"."1st"', "direction": "asc"}],
    })
    assert ordered_rows(response) == [("Ann Lee", 100.0, 100.0), ("Cy Dow", 300.0, 300.0)]


async def _dimension(engine: SlayerQueryEngine, cls: str) -> None:
    response = await engine.execute({"population": "My Orders", "dimensions": [class_ref(cls)],
                                     "metrics": [{"metric": 'count("My Orders".*)', "alias": "n"}]})
    assert _values(response, response.columns[0]) == _expected(CLASSES[cls][1])


async def _bare_dimension(engine: SlayerQueryEngine, cls: str) -> None:
    response = await engine.execute({"population": "My Orders", "dimensions": [
        {"field": quoted(class_field(cls)), "alias": "v"}], "metrics": [{"metric": 'count("My Orders".*)', "alias": "n"}]})
    assert _values(response, "v") == _expected(CLASSES[cls][1])


async def _metric(engine: SlayerQueryEngine, cls: str) -> None:
    assert await _first(engine, {"metrics": [{"metric": f"count({class_ref(cls)})", "alias": "n"}]}) == len(
        non_null(cls))


async def _filter(engine: SlayerQueryEngine, cls: str) -> None:
    query = {"metrics": [{"metric": 'count("My Orders".*)', "alias": "n"}],
             "filters": [f"{class_ref(cls)} IS NOT NULL"]}
    assert await _first(engine, query) == len(non_null(cls))


async def _order(engine: SlayerQueryEngine, cls: str) -> None:
    response = await engine.execute({
        "dimensions": [{"field": '"My Orders".order_id', "alias": "id"}, {"field": class_ref(cls), "alias": "v"}],
        "filters": [f"{class_ref(cls)} IS NOT NULL"], "order": [{"field": class_ref(cls), "direction": "asc"}]})
    pairs = [(oid, v) for oid, v in zip(ORDER_IDS, CLASSES[cls][1]) if v is not None]
    assert [r["id"] for r in response.data] == [oid for oid, _ in sorted(pairs, key=lambda p: p[1])]


async def _partition_by(engine: SlayerQueryEngine, cls: str) -> None:
    response = await engine.execute({
        "dimensions": [{"field": '"My Orders".order_id', "alias": "id"}, {"field": class_ref(cls), "alias": "v"}],
        "metrics": [{"metric": f'sum("My Orders".amount, partition_by={class_ref(cls)})', "alias": "t"}]})
    assert {r["id"]: _plain(r["t"]) for r in response.data} == dict(zip(ORDER_IDS, AMOUNTS))


async def _relationship_path(engine: SlayerQueryEngine, cls: str) -> None:
    ref = f'items."the order".{quoted(class_field(cls))}'
    response = await engine.execute({"population": "items", "dimensions": [{"field": ref, "alias": "v"}],
                                     "metrics": [{"metric": "count(items.*)", "alias": "n"}]})
    assert _values(response, "v") == _expected(CLASSES[cls][1])


async def _dataset_metric(engine: SlayerQueryEngine, cls: str) -> None:
    query = {"metrics": [{"metric": f'"My Orders".{quoted("n " + class_field(cls))}', "alias": "n"}]}
    assert await _first(engine, query) == len(non_null(cls))


async def _model_metric(engine: SlayerQueryEngine, cls: str) -> None:
    query = {"metrics": [{"metric": quoted("m " + class_field(cls)), "alias": "n"}]}
    assert await _first(engine, query) == len(non_null(cls))


async def _slayer_sql(engine: SlayerQueryEngine, cls: str) -> None:
    response = await engine.execute_slayer_sql(f'SELECT COUNT({quoted(class_field(cls))}) AS n FROM "My Orders"')
    assert [_plain(r["n"]) for r in response.data] == [len(non_null(cls))]


POSITIONS: dict[str, Callable[[SlayerQueryEngine, str], Any]] = {
    "dimension": _dimension, "bare_dimension": _bare_dimension, "metric": _metric, "filter": _filter, "order": _order, "partition_by": _partition_by,
    "relationship_path": _relationship_path, "dataset_metric": _dataset_metric, "model_metric": _model_metric,
    "slayer_sql": _slayer_sql,
}


@MODULE_LOOP
@pytest.mark.parametrize("position", list(POSITIONS))
@pytest.mark.parametrize("cls", list(CLASSES))
async def test_a_name_class_reads_in_a_position(engine: SlayerQueryEngine, cls: str, position: str) -> None:
    await POSITIONS[position](engine, cls)


@MODULE_LOOP
async def test_names_load_with_no_warning(engine: SlayerQueryEngine) -> None:
    loaded, errors = await engine.storage.load_datasets(data_source=DS)
    assert errors == []
    my_orders = next(d for d in loaded if d.name == "My Orders")
    assert {class_field(c) for c in CLASSES} <= {f.name for f in my_orders.fields}
    assert "Total Revenue" in {m.name for m in my_orders.metrics}


# --------------------------------------------------------------------------- #
# Dots, stages and keywords
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dotted_name_and_a_path_stay_apart(backend: str) -> None:
    """Spec scenario: A dotted name and a path stay apart."""
    async with names_engine(backend, documents=(DOTTED,)) as eng:
        response = await eng.execute({"population": "orders",
                                      "dimensions": [{"field": "orders.order_id", "alias": "id"},
                                                     {"field": 'orders."amount.usd"', "alias": "field"},
                                                     {"field": "orders.amount.usd", "alias": "path"}]})
    assert sorted((r["id"], _plain(r["field"]), _plain(r["path"])) for r in response.data) == [
        ("O1", 110.0, 90.0), ("O2", 220.0, 180.0), ("O3", 55.0, 45.0), ("O4", 330.0, 270.0)]


def test_a_dotted_field_reference_round_trips() -> None:
    ref = field_ref_of('"x.y"')
    assert ref is not None
    assert FieldRef.model_validate(ref.model_dump()).parts == ("x.y",)


@MODULE_LOOP
async def test_a_dotted_alias_never_reads_as_a_path(engine: SlayerQueryEngine) -> None:
    """An order key ``orders.total_revenue`` reads the saved metric, not a column aliased ``orders.total_revenue``."""
    response = await engine.execute({
        "population": "orders", "dimensions": [{"field": "orders.customer_id", "alias": "c"}],
        "metrics": [{"metric": "-sum(orders.amount)", "alias": "orders.total_revenue"}],
        "order": [{"field": "orders.total_revenue", "direction": "asc"}]})
    assert response.data[0]["c"] == "C2"


async def test_an_opaque_dotted_field_is_refused_as_a_dimension() -> None:
    blobs = document_text(name="blobs", datasets=[dataset("t", source="my_orders", primary_key=["order_id"], fields=[
        field("order_id"), field("p.q", quoted("x.y"), datatype="Opaque")])])
    async with names_engine(documents=(blobs,)) as eng:
        with pytest.raises(DimensionTypeError):
            await eng.execute({"population": "t", "dimensions": ['t."p.q"'], "metrics": ["count(t.*)"]})


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_non_regular_metric_name_is_authored_and_read(backend: str) -> None:
    """Spec scenario: A non-regular metric name is authored and read."""
    async with document_engine(backend=backend, documents=(SALES,)) as eng:
        await mcp_text(eng.storage, "edit_dataset", dataset_name="orders", data_source=DS,
                       metrics=[{"name": "Total Revenue", "expression": "SUM(amount)"}])
        await eng.storage.edit_semantic_model("sales", data_source=DS, metrics=[
            {"name": "Rev / Customer", "expression": "SUM(orders.amount) / COUNT(DISTINCT customers.customer_id)"}])
        response = await eng.execute({"metrics": ['orders."Total Revenue"', '"Rev / Customer"']})
    assert ordered_rows(response) == [(650.0, 162.5)]


@MODULE_LOOP
async def test_a_stage_is_named_like_the_dataset_it_overrides(engine: SlayerQueryEngine) -> None:
    """Spec scenario: A stage is named like the dataset it overrides."""
    response = await engine.execute([
        {"name": "My Orders", "population": "orders", "dimensions": ["orders.customer_id"],
         "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]},
        {"population": "My Orders", "metrics": [{"metric": 'max("My Orders".total)', "alias": "m"}]},
    ])
    assert [_plain(r["m"]) for r in response.data] == [300.0]


@MODULE_LOOP
@pytest.mark.parametrize("ref", ["orders.from", 'orders."from"'])
async def test_a_keyword_name_is_read_unquoted_where_the_grammar_allows_it(engine: SlayerQueryEngine, ref: str) -> None:
    """Spec scenario: A keyword name is read unquoted where the grammar allows it."""
    response = await engine.execute({"dimensions": [{"field": ref, "alias": "v"}]})
    assert _values(response, "v") == _expected(["f1", "f2", "f3", "f4"])


#: A bare field named ``select`` in each position a printed statement reads it.
QUERY_WORD_QUERIES: dict[str, dict[str, Any]] = {
    "a dimension": {"population": "My Orders", "dimensions": ["select"], "metrics": ["count(*)"]},
    "a fill's values": {"population": "My Orders", "dimensions": ["fill(order_id, select)"], "metrics": ["count(*)"]},
    "a filter": {"population": "My Orders", "dimensions": ["order_id"], "filters": ["select = 'k1'"]},
    "a metric argument in another case": {"population": "My Orders", "dimensions": ["order_id"],
                                          "metrics": ["count(SELECT)"]},
    "a filter in another case": {"population": "My Orders", "dimensions": ["order_id"], "filters": ["SeLeCt = 'k1'"]},
    "a fill's values in another case": {"population": "My Orders", "dimensions": ["fill(order_id, SELECT)"],
                                        "metrics": ["count(*)"]},
    "a derived name read in another case": {"population": "My Orders", "dimensions": ["order_id"],
                                            "metrics": ["count(SeLeCt)"], "filters": ["select_count > 0"]},
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(QUERY_WORD_QUERIES))
async def test_a_field_named_like_a_query_start_prints_and_converts_back(engine: SlayerQueryEngine, name: str) -> None:
    query = QUERY_WORD_QUERIES[name]
    assert (await engine.execute(query)).data
    assert await round_trip_problem(engine, query) is None


@pytest.mark.parametrize("typed", ["with", "WiTh"])
async def test_a_model_metric_named_like_a_query_start_converts_back(typed: str) -> None:
    async with names_engine() as eng:
        await eng.storage.edit_semantic_model("sales", data_source=DS, metrics=[
            {"name": "with", "expression": 'SUM("My Orders".amount)'}])
        query = {"population": "My Orders", "dimensions": ["order_id"], "metrics": [typed]}
        assert (await eng.execute(query)).data
        assert await round_trip_problem(eng, query) is None


@MODULE_LOOP
@pytest.mark.parametrize("key", ["order_id", "select"])
async def test_an_order_key_over_a_quoted_population_converts_back(engine: SlayerQueryEngine, key: str) -> None:
    query = {"population": "My Orders", "dimensions": [key], "order": [{"field": key, "direction": "desc"}]}
    assert (await engine.execute(query)).data
    assert await round_trip_problem(engine, query) is None


# --------------------------------------------------------------------------- #
# Authoring surfaces
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("cls", list(CLASSES))
async def test_a_dataset_tool_adds_a_field_of_any_name(cls: str) -> None:
    name = class_field(cls)
    async with names_engine() as eng:
        reply = await mcp_text(eng.storage, "edit_dataset", dataset_name="items", data_source=DS,
                               fields=[{"name": name, "expression": quoted(name)}])
        stored = await eng.storage.get_dataset("items", data_source=DS)
        assert stored is not None, reply
        assert name in {f.name for f in stored.fields}, reply
        assert await _first(eng, {"metrics": [{"metric": f"count(items.{quoted(name)})", "alias": "n"}]}) == len(
            non_null(cls))


async def test_a_dataset_tool_creates_a_dataset_of_any_name() -> None:
    async with names_engine() as eng:
        reply = await mcp_text(eng.storage, "create_dataset", name="Odd: Set.v2", data_source=DS,
                               source="my_orders", primary_key=["order_id"],
                               fields=[{"name": "order_id"},
                                       {"name": "Order Total", "expression": quoted("Order Total"),
                                        "datatype": "Float"}])
        assert await eng.storage.get_dataset("Odd: Set.v2", data_source=DS) is not None, reply
        total = await _first(eng, {"metrics": [{"metric": 'sum("Odd: Set.v2"."Order Total")', "alias": "t"}]})
    assert total == 650.0


async def test_the_rest_api_saves_and_queries_any_name() -> None:
    body = {"name": "Odd: Set.v2", "data_source": DS, "source": "my_orders", "primary_key": ["order_id"],
            "fields": [{"name": "order_id"},
                       *({"name": class_field(c), "expression": quoted(class_field(c)),
                          **({"datatype": "Float"} if c == "space" else {})} for c in CLASSES)],
            "metrics": [{"name": "Total Revenue", "expression": 'SUM("Order Total")'}]}
    async with names_engine() as eng:
        with TestClient(create_app(storage=eng.storage)) as client:
            saved = client.post("/datasets", json=body)
            assert saved.status_code == 200, saved.text
            answer = client.post("/query", json={"metrics": ['"Odd: Set.v2"."Total Revenue"',
                                                             'count("Odd: Set.v2"."say ""hi""")']})
    assert answer.status_code == 200, answer.text
    assert [list(r.values()) for r in answer.json()["data"]] == [[650.0, 3]]


async def test_mcp_query_reads_any_name() -> None:
    async with names_engine() as eng:
        reply = await mcp_text(eng.storage, "query", query={
            "dimensions": ['"My Orders"."order customer"."Full Name"'],
            "metrics": [{"metric": '"My Orders"."Total Revenue"', "alias": "Grand Total"}]})
    for customer in set(CUSTOMER_OF):
        assert FULL_NAME_OF[customer] in reply, reply
    assert "Grand Total" in reply
    assert "300" in reply


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_query_over_every_name_class_reads_the_same_on_both_stores(backend: str) -> None:
    out = []
    for kind in ("yaml", "sqlite"):
        async with names_engine(backend, kind=kind) as eng:
            out.append(rows(await eng.execute({"dimensions": [class_ref(c) for c in CLASSES]})))
    assert out[0] == out[1]
    assert len(out[0]) == 4
