"""Spec: queries/joined-relations › the unnest operand: a relationship path's rows or a list's elements, per row of an
earlier alias."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests import _conditioned_fixtures as cf
from tests._conditioned_audit_fixtures import expected_rows
from tests._dev2501_fixtures import JOINED_RELATION_ERROR, joined, raise_inside
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows, result_rows, seal_database
from tests._slayer_sql_unnest_fixtures import SHOP_DS, lists_only, unnest_engine, unnest_fixtures

backend, shop = unnest_fixtures()


def unnest(kind: str, path: str, alias: str | None = None, **rest: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"type": kind, "unnest": path}
    if alias is not None:
        out["alias"] = alias
    return {**out, **rest}


TAGS = unnest("cross", "c.tags", "u", column="tag")
ORDERS = unnest("cross", "c.orders", "o")
BY_REGION = {"population": joined("customers", "c", ORDERS), "dimensions": ["c.region"],
             "metrics": ["o.revenue", "c.customer_count"], "order": [{"field": "c.region", "direction": "asc"}]}
TAG_COUNTS = {"population": joined("customers", "c", TAGS), "dimensions": ["u.tag"], "metrics": ["count(*)"],
              "order": [{"field": "u.tag", "direction": "asc"}]}


# --------------------------------------------------------------------------- #
# Construction
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("step", [TAGS, ORDERS, unnest("left", "c.tags", "u", column="tag", on="true"),
                                  unnest("inner", "c.orders", "o", on="o.status = 'paid'")],
                         ids=["list", "relationship", "left list", "inner relationship"])
@pytest.mark.parametrize("mode", ["python", "json"])
def test_an_unnest_operand_round_trips_and_dumps_as_authored(step: dict[str, Any], mode: str) -> None:
    population = joined("customers", "c", step)
    q = SlayerQuery.model_validate({"population": population, "metrics": ["count(*)"]})
    assert SlayerQuery.model_validate(q.model_dump(mode=mode)) == q
    assert q.model_dump(mode="json", exclude_none=True)["population"] == population


@pytest.mark.parametrize(("population", "named"), [
    (joined("customers", "c", unnest("cross", "x.tags", "u")), "x"),
    (joined("customers", "c", unnest("cross", "c.tags")), "c.tags"),
    (joined("customers", "c", unnest("full", "c.tags", "u", on="true")), "u"),
    (joined("customers", "c", unnest("right", "c.orders", "o", on="true")), "o"),
    (joined("customers", "c", unnest("inner", "c.orders", "o")), "o"),
    (joined("customers", "c", unnest("cross", "c.tags", "c")), "c"),
    (joined("customers", "c", {**unnest("cross", "c.tags", "u"), "dataset": "orders"}), "u"),
], ids=["no alias to its left", "no alias", "under a full join", "under a right join", "inner without on",
        "a duplicate alias", "an operand and a dataset"])
def test_a_malformed_unnest_operand_is_refused_at_construction(population: dict[str, Any], named: str) -> None:
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerQuery.model_validate({"population": population, "metrics": ["count(*)"]})
    refused = raise_inside(raised.value, JOINED_RELATION_ERROR)
    assert re.search(rf"(?<![\w.]){re.escape(named)}(?![\w])", str(refused)), str(refused)


def test_the_schema_advertises_the_unnest_operand() -> None:
    step = SlayerQuery.model_json_schema()["$defs"]["RelationJoin"]
    assert {"unnest", "column"} <= set(step["properties"])


# --------------------------------------------------------------------------- #
# Before any database is read
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("step", "named"), [
    (unnest("cross", "c.nothing", "u"), "c.nothing"),
    (unnest("cross", "c.region", "u"), "c.region"),
    (unnest("cross", "c.orders", "o", column="x"), "o"),
], ids=["reaches nothing", "no list", "a column on a dataset path"])
async def test_a_bad_unnest_path_fails_before_any_database_is_read(shop: SlayerQueryEngine, step: dict[str, Any],
                                                                  named: str) -> None:
    query = {"population": joined("customers", "c", step), "metrics": ["count(*)"]}
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(SlayerError) as raised:
            await shop.execute(query)
    assert named in str(raised.value)


# --------------------------------------------------------------------------- #
# Rows
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_relationship_path(shop: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await shop.execute(BY_REGION), [("APAC", 210.0, 1), ("EU", 247.5, 2), ("US", 68.0, 1)],
                backend=backend)


@MODULE_LOOP
async def test_an_alias_holding_a_double_quote(shop: SlayerQueryEngine) -> None:
    quoted = {"population": joined("customers", 'c"x', unnest("cross", '"c""x".orders', "o")), "metrics": ["count(*)"]}
    plain = {"population": joined("customers", "c", ORDERS), "metrics": ["count(*)"]}
    assert result_rows(await shop.execute(quoted)) == result_rows(await shop.execute(plain))


@MODULE_LOOP
async def test_an_inner_join_on_the_operand(shop: SlayerQueryEngine, backend: str) -> None:
    query = {"population": joined("customers", "c", unnest("inner", "c.orders", "o", on="o.status = 'paid'")),
             "dimensions": ["c.id"], "metrics": ["count(*)", "o.revenue"],
             "order": [{"field": "c.id", "direction": "asc"}]}
    assert_rows(await shop.execute(query), [(1, 2, 115.5), (2, 1, 120.0), (3, 1, 8.0)], backend=backend)


@MODULE_LOOP
async def test_a_list_field_under_a_left_join(shop: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    query = {"population": joined("customers", "c", unnest("left", "c.tags", "u", column="tag", on="true")),
             "dimensions": ["u.tag"], "metrics": ["count(*)", "c.customer_count"],
             "order": [{"field": "u.tag", "direction": "asc", "nulls": "last"}]}
    assert_rows(await shop.execute(query), [("a", 1, 1), ("b", 3, 2), (None, 2, 2)], backend=backend)


@MODULE_LOOP
async def test_an_element_column_named_by_the_alias(shop: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    query = {"population": joined("customers", "c", unnest("cross", "c.tags", "u")), "dimensions": ["u.u"],
             "metrics": ["count(*)"], "order": [{"field": "u.u", "direction": "asc"}]}
    assert_rows(await shop.execute(query), [("a", 1), ("b", 3)], backend=backend)


@MODULE_LOOP
async def test_repeated_list_elements_are_rows_of_their_own(shop: SlayerQueryEngine, backend: str) -> None:
    """Customer 2's tags are ``[b, b, NULL]``."""
    lists_only(backend)
    response = await shop.execute({**TAG_COUNTS, "filters": ["c.id = 2"]})
    assert_rows(response, [("b", 2)], backend=backend)


@MODULE_LOOP
async def test_a_measure_through_another_alias_counts_its_rows_once(shop: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    query = {"population": joined("customers", "c", TAGS, unnest("cross", "c.orders", "o")),
             "metrics": ["count(*)", "c.customer_count", "o.order_count"]}
    # Customer 1: 2 tags x 2 orders; customer 2: 2 tags x 2 orders.
    assert_rows(await shop.execute(query), [(8, 2, 4)], backend=backend)


# --------------------------------------------------------------------------- #
# Saved, stored and loaded
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("step", [TAGS, ORDERS], ids=["list", "relationship"])
async def test_a_saved_unnest_operand(backend: Backend, tmp_path: Path, step: dict[str, Any]) -> None:
    if step is TAGS:
        lists_only(backend)
    query = {"population": joined("customers", "c", step), "dimensions": ["c.region"],
             "metrics": [{"metric": "count(*)", "alias": "n"}]}
    stage = SlayerQuery.model_validate({"name": "unnested", **query})
    async with unnest_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(SlayerDataset(name="unnested", data_source=SHOP_DS, source_queries=[stage]))
        stored = await engine.storage.get_dataset("unnested", data_source=SHOP_DS)
        assert stored is not None
        (loaded,) = stored.source_queries or []
        assert isinstance(loaded, SlayerQuery)
        assert loaded.population == stage.population
        saved = await engine.execute({"population": "unnested", "dimensions": ["unnested.region", "unnested.n"]})
        unsaved = await engine.execute(query)
    assert sorted(result_rows(saved)) == sorted(result_rows(unsaved))


@pytest.mark.parametrize(("step", "named"), [(unnest("cross", "c.nothing", "u"), "c.nothing"),
                                             (unnest("cross", "c.orders", "o", column="x"), "o")],
                         ids=["reaches nothing", "a column on a dataset path"])
async def test_a_bad_saved_unnest_operand_is_refused_at_save(backend: Backend, tmp_path: Path, step: dict[str, Any],
                                                             named: str) -> None:
    stage = SlayerQuery.model_validate({"name": "bad", "population": joined("customers", "c", step),
                                        "metrics": ["count(*)"]})
    bad = SlayerDataset(name="bad", data_source=SHOP_DS, source_queries=[stage])
    async with unnest_engine(backend, tmp_path) as engine:
        with pytest.raises(SlayerError) as raised:
            await engine.storage.save_dataset(bad)
        assert named in str(raised.value)
        assert await engine.storage.get_dataset("bad", data_source=SHOP_DS) is None


async def test_a_path_past_a_lists_elements_is_refused_at_save(backend: Backend, tmp_path: Path) -> None:
    lists_only(backend)
    population = joined("customers", "c", TAGS, unnest("cross", "u.nothing", "v"))
    stage = SlayerQuery.model_validate({"name": "bad", "population": population, "metrics": ["count(*)"]})
    bad = SlayerDataset(name="bad", data_source=SHOP_DS, source_queries=[stage])
    async with unnest_engine(backend, tmp_path) as engine:
        with pytest.raises(SlayerError) as raised:
            await engine.storage.save_dataset(bad)
    assert "u.nothing" in str(raised.value)


# --------------------------------------------------------------------------- #
# An unnest step through a conditioned relationship (spec: models/relationship-conditions › A joined population
# follows a conditioned relationship)
# --------------------------------------------------------------------------- #
AT_SALE = unnest("cross", "o.tier_at_sale", "t")


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_an_unnest_through_a_conditioned_relationship_keeps_the_rows_it_selects(cond_backend: str) -> None:
    query = {"population": joined("orders", "o", AT_SALE), "dimensions": ["t.tier"],
             "metrics": [{"metric": "sum(o.amount)", "alias": "revenue"}]}
    async with cf.engine(cond_backend) as eng:
        resp = await eng.execute(query)
    assert cf.by(resp, "t.tier") == {"silver": 100.0, "gold": 500.0, "bronze": 50.0}


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_a_left_unnest_through_a_conditioned_relationship_pads_unmatched_rows(cond_backend: str) -> None:
    step = unnest("left", "o.tier_at_sale", "t", on="true")
    query = {"population": joined("orders", "o", step), "dimensions": ["o.id", "t.tier"],
             "distinct_dimension_values": False}
    async with cf.engine(cond_backend) as eng:
        resp = await eng.execute(query)
    assert cf.rows(resp, "o.id", "t.tier") == expected_rows(
        (1, "silver"), (2, "gold"), (3, "gold"), (4, None), (5, "bronze"), (6, None))


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_an_unnest_through_a_band_relationship(cond_backend: str) -> None:
    query = {"population": joined("emp", "e", unnest("cross", "e.grade", "g")), "dimensions": ["e.ename", "g.grade"],
             "distinct_dimension_values": False}
    async with cf.engine(cond_backend) as eng:
        resp = await eng.execute(query)
    assert cf.rows(resp, "e.ename", "g.grade") == expected_rows(("A", 1), ("B", 3), ("C", 4), ("D", 5))


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_an_unnest_through_an_as_of_relationship_carries_no_instant(cond_backend: str) -> None:
    query = {"population": joined("plan_history", "p", unnest("cross", "p.plan", "pl")), "dimensions": ["pl.name"],
             "metrics": ["count(*)"]}
    async with cf.engine(cond_backend) as eng:
        with pytest.raises(SlayerError) as refused:
            await eng.execute(query)
    assert "plan" in str(refused.value), str(refused.value)
    assert "instant" in str(refused.value), str(refused.value)
