"""Spec: queries/references › Result keys never depend on the population: an unaliased time dimension reading a name
another entry declares is keyed, and is one column, as that entry's definition written in place of the name."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.extensions import query_names, stage_entry_names
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2501_fixtures import join, joined
from tests._ossie_gate import IN_PROCESS
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend
from tests._slayer_sql_shop import SHOP_DS, shop_engine


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def backend_fixture(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def shop_fixture(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp(f"alias_td_keys_{backend}"), backend=backend) as engine:
        yield engine


JOINED = joined("orders", "o", join("inner", "customers", "c", on="c.id = o.customer_id"))
AMOUNT = {"metric": "sum(o.discount)", "alias": "amount"}
PLAIN_AMOUNT = {"metric": "sum(orders.discount)", "alias": "amount"}


def _td(field: str, granularity: str = "month", **extra: Any) -> dict[str, Any]:
    return {"field": field, "granularity": granularity, **extra}


def _joined(*dimensions: Any, tds: list[dict[str, Any]]) -> dict[str, Any]:
    return {"population": JOINED, "dimensions": list(dimensions), "time_dimensions": tds, "metrics": [AMOUNT]}


def _plain(*dimensions: Any, tds: list[dict[str, Any]]) -> dict[str, Any]:
    return {"population": "orders", "dimensions": list(dimensions), "time_dimensions": tds, "metrics": [PLAIN_AMOUNT]}


EXPR = "o.created_at + interval '1' day"
EXPR_D = {"field": EXPR, "alias": "d"}
VAR_EXPR = "o.created_at + interval '{days}' day"
VAR_D = {"field": VAR_EXPR, "alias": "d"}
VARS = {"variables": {"days": 1}}


def _rows(response: SlayerResponse) -> list[list[tuple[str, Any]]]:
    return sorted(([(k, repr(row[k])) for k in response.columns] for row in response.data), key=repr)


#: Name → (the query reading an alias, the same query written out, the keys both return).
KEYED: dict[str, tuple[dict[str, Any], dict[str, Any], list[str]]] = {
    "a dimension's alias": (
        _joined({"field": "o.created_at", "alias": "status"}, tds=[_td("status")]),
        _joined({"field": "o.created_at", "alias": "status"}, tds=[_td("o.created_at")]),
        ["status", "o.created_at", "amount"]),
    "an expression dimension's alias": (
        _joined({"field": "o.created_at + interval '1' day", "alias": "d"}, tds=[_td("d")]),
        _joined({"field": "o.created_at + interval '1' day", "alias": "d"},
                tds=[_td("o.created_at + interval '1' day")]),
        ["d", "o.date_add_created_at_1_day", "amount"]),
    "one name at two granularities": (
        _joined({"field": "o.created_at", "alias": "d"}, tds=[_td("d"), _td("d", "year")]),
        _joined({"field": "o.created_at", "alias": "d"}, tds=[_td("o.created_at"), _td("o.created_at", "year")]),
        ["d", "o.created_at.month", "o.created_at.year", "amount"]),
    "a chain of names": (
        _joined({"field": "o.created_at", "alias": "d"}, {"field": "d", "alias": "d2"}, tds=[_td("d2")]),
        _joined({"field": "o.created_at", "alias": "d"}, {"field": "d", "alias": "d2"}, tds=[_td("o.created_at")]),
        ["d", "d2", "o.created_at", "amount"]),
    "a time dimension's alias": (
        _joined(tds=[_td("o.created_at", "day", alias="dd"), _td("dd")]),
        _joined(tds=[_td("o.created_at", "day", alias="dd"), _td("date_trunc('day', o.created_at)")]),
        ["dd", "o.created_at_day", "amount"]),
    "a named population's expression dimension alias": (
        _plain({"field": "created_at + interval '1' day", "alias": "d"}, tds=[_td("d")]),
        _plain({"field": "created_at + interval '1' day", "alias": "d"}, tds=[_td("created_at + interval '1' day")]),
        ["d", "orders.date_add_created_at_1_day", "amount"]),
    "a named population's time dimension alias": (
        _plain(tds=[_td("created_at", "day", alias="dd"), _td("dd")]),
        _plain(tds=[_td("created_at", "day", alias="dd"), _td("date_trunc('day', created_at)")]),
        ["dd", "orders.created_at_day", "amount"]),
    "a chain of time dimension aliases": (
        _joined(tds=[_td("o.created_at", "day", alias="dd"), _td("dd", "week", alias="ww"), _td("ww")]),
        _joined(tds=[_td("o.created_at", "day", alias="dd"), _td("dd", "week", alias="ww"),
                     _td("date_trunc('week', date_trunc('day', o.created_at))")]),
        ["dd", "ww", "o.created_at_day_week", "amount"]),
    "a variable expression dimension's alias": (
        {**_joined(VAR_D, tds=[_td("d")]), **VARS},
        {**_joined(VAR_D, tds=[_td(VAR_EXPR)]), **VARS},
        ["d", "o.created_at_interval_days_day", "amount"]),
    "an expression alias beside its written-out form at another granularity": (
        _joined(EXPR_D, tds=[_td("d"), _td(EXPR, "year")]),
        _joined(EXPR_D, tds=[_td(EXPR), _td(EXPR, "year")]),
        ["d", "o.date_add_created_at_1_day.month", "o.date_add_created_at_1_day.year", "amount"]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", list(KEYED))
async def test_a_time_dimension_reading_a_name_keys_as_it_written_out(shop: SlayerQueryEngine, name: str) -> None:
    query, written_out, keys = KEYED[name]
    written = await shop.execute(written_out)
    assert written.data
    assert written.columns == keys
    response = await shop.execute(query)
    assert response.columns == keys
    assert _rows(response) == _rows(written)


#: Name → (the query with the alias read and its written-out twin, the twin alone, the one time-dimension key).
TWINS: dict[str, tuple[dict[str, Any], dict[str, Any], str]] = {
    "the joined population": (
        _joined({"field": "o.created_at", "alias": "d"}, tds=[_td("d"), _td("o.created_at")]),
        _joined({"field": "o.created_at", "alias": "d"}, tds=[_td("o.created_at")]), "o.created_at"),
    "a named population": (
        _plain({"field": "created_at", "alias": "d"}, tds=[_td("d"), _td("created_at")]),
        _plain({"field": "created_at", "alias": "d"}, tds=[_td("created_at")]), "orders.created_at"),
    "a variable expression": (
        {**_joined(VAR_D, tds=[_td("d"), _td(VAR_EXPR)]), **VARS},
        {**_joined(VAR_D, tds=[_td(VAR_EXPR)]), **VARS}, "o.created_at_interval_days_day"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", list(TWINS))
async def test_a_time_dimension_reading_an_alias_and_its_twin_are_one_column(
        shop: SlayerQueryEngine, name: str) -> None:
    both, alone, key = TWINS[name]
    twin = await shop.execute(alone)
    assert twin.columns == ["d", key, "amount"]
    response = await shop.execute(both)
    assert response.columns == twin.columns
    assert _rows(response) == _rows(twin)


def _static_names(query: dict[str, Any]) -> tuple[list[str], list[tuple[Any, ...]]]:
    """A query's stage field names and its time dimensions' declared names, read statically."""
    parsed = SlayerQuery.model_validate(query)
    return (stage_entry_names(parsed, datasets=None, respell=None),
            [(n.explicit, n.keys) for n in query_names(parsed) if n.kind == "time_dimension"])


@pytest.mark.parametrize("name", list(KEYED))
def test_the_static_names_read_the_alias_written_out(name: str) -> None:
    query, written_out, _keys = KEYED[name]
    assert _static_names(query) == _static_names(written_out)


# --------------------------------------------------------------------------- #
# Later readers
# --------------------------------------------------------------------------- #
#: Stage ``s``: the time dimension reads the dimension alias ``status``, ordered by the field it reads.
STAGE = {**_joined({"field": "o.created_at", "alias": "status"}, tds=[_td("status", label="Month")]),
         "order": [{"field": "o.created_at"}]}
WRITTEN_STAGE = {**STAGE, "time_dimensions": [_td("o.created_at", label="Month")]}


def _reader(name: str) -> dict[str, Any]:
    return {"population": name, "dimensions": [f"{name}.created_at"], "metrics": [f"sum({name}.amount)"]}


def _months(response: SlayerResponse, key: str) -> list[tuple[str, str]]:
    return sorted((repr(row[key]), repr(row[response.columns[-1]])) for row in response.data)


@MODULE_LOOP
async def test_the_order_key_and_attributes_read_the_written_out_key(shop: SlayerQueryEngine) -> None:
    written = await shop.execute(WRITTEN_STAGE)
    response = await shop.execute(STAGE)
    assert response.columns == written.columns == ["status", "o.created_at", "amount"]
    months = [row["o.created_at"] for row in response.data]
    assert months == [row["o.created_at"] for row in written.data]
    assert months == sorted(months)
    assert len(set(months)) == 5
    assert "o.created_at" in response.attributes.dimensions
    assert response.attributes.dimensions["o.created_at"].label == "Month"


@MODULE_LOOP
async def test_a_final_stage_reads_the_buckets_as_created_at(shop: SlayerQueryEngine) -> None:
    written = await shop.execute([{**WRITTEN_STAGE, "name": "s"}, _reader("s")])
    assert written.data
    response = await shop.execute([{**STAGE, "name": "s"}, _reader("s")])
    assert response.columns == written.columns
    assert _months(response, "s.created_at") == _months(written, "s.created_at")


@MODULE_LOOP
async def test_a_saved_query_backed_dataset_reads_the_buckets_as_created_at(shop: SlayerQueryEngine) -> None:
    months = {}
    for name, stage in (("alias_read_written", WRITTEN_STAGE), ("alias_read", STAGE)):
        query = {k: v for k, v in stage.items() if k != "order"}
        await shop.save_dataset(SlayerDataset.model_validate(
            {"name": name, "data_source": SHOP_DS, "source_queries": [query]}))
        response = await shop.execute(_reader(name))
        assert response.data
        months[name] = _months(response, f"{name}.created_at")
    assert months["alias_read"] == months["alias_read_written"]
