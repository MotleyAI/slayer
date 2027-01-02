"""Spec: queries/joined-relations › References into a joined relation, › An unnest operand reads a path's rows per row
of an earlier alias — a path from an alias reaching or crossing a query-backed dataset, on SQLite and DuckDB.

``tier_qb`` is query-backed over ``tier_history`` (``stored`` without fields, ``saved`` through the engine) or, as the
control, a ``table`` holding the same rows."""

from __future__ import annotations

import contextlib
from collections import Counter
from collections.abc import AsyncGenerator, Sequence
from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests import _conditioned_fixtures as cf
from tests._conditioned_audit_fixtures import expected_rows
from tests._dev2501_fixtures import join, joined

FOUR = ("customer_id", "tier", "valid_from", "valid_to")
THREE = FOUR[:3]
TABLE, STORED, SAVED = "table", "stored", "saved"
KINDS = (TABLE, STORED)
POPULATION = joined("orders", "o", join("left", "customers", "c", on="o.customer_id = c.id"))
REVENUE = {"metric": "sum(o.amount)", "alias": "revenue"}
BY_TIER = {"bronze": 90.0, "gold": 600.0, "silver": 600.0, None: 60.0}
UNRESOLVABLE = "UnresolvableDimensionRelationshipError"

backends = pytest.mark.parametrize("backend", cf.BACKENDS)
kinds = pytest.mark.parametrize("kind", KINDS)


def query_backed(name: str, over: str, columns: Sequence[str], *, holder: str = "customers") -> SlayerDataset:
    """``name``, whose one stage lists ``columns`` of ``over``, declaring ``holder`` on ``customer_id = id``."""
    return SlayerDataset.model_validate({
        "name": name, "data_source": cf.DS,
        "source_queries": [{"population": over, "dimensions": [f"{over}.{c}" for c in columns]}],
        "relationships": [cf.rel(holder, pairs=[("customer_id", "id")], name="holder")]})


def tier_table(columns: Sequence[str], *, holder: str = "customers") -> SlayerDataset:
    """``tier_qb`` as a table over ``tier_history``'s ``columns``."""
    fields = [f for f in cf.tier_history_dataset().fields if f.name in columns]
    return cf.dataset("tier_qb", fields, source="tier_history",
                      relationships=[cf.rel(holder, pairs=[("customer_id", "id")], name="holder")])


def base_datasets(condition: Optional[str] = None) -> list[SlayerDataset]:
    hop = cf.rel("tier_qb", pairs=[("customer_id", "customer_id")], condition=condition, name="tier_at_sale")
    return [cf.orders_dataset([hop, cf.to_customer()]), cf.customers_dataset([]),
            cf.tier_history_dataset(relationships=[])]


@contextlib.asynccontextmanager
async def engine(backend: str, kind: str, *, columns: Sequence[str] = FOUR, condition: Optional[str] = None,
                 over: str = "tier_history") -> AsyncGenerator[SlayerQueryEngine]:
    target = tier_table(columns) if kind == TABLE else query_backed("tier_qb", over, columns)
    stored = [] if kind == SAVED else [target]
    async with cf.engine(backend, [*base_datasets(condition), *stored]) as eng:
        if kind == SAVED:
            saved = await eng.save_dataset(target)
            assert saved.fields, saved
        yield eng


def _q(**parts: Any) -> dict[str, Any]:
    return {"population": POPULATION, **parts}


def _by(dimension: str, **parts: Any) -> dict[str, Any]:
    return _q(dimensions=[dimension], metrics=[REVENUE], **parts)


async def _refusal(eng: SlayerQueryEngine, query: Any) -> SlayerError:
    with pytest.raises(SlayerError) as raised:
        await eng.execute(query)
    return raised.value


# --------------------------------------------------------------------------- #
# A path reaching or crossing the query-backed dataset
# --------------------------------------------------------------------------- #
@backends
@pytest.mark.parametrize("kind", [TABLE, STORED, SAVED])
async def test_a_path_from_an_alias_into_a_query_backed_dataset(backend: str, kind: str) -> None:
    async with engine(backend, kind) as eng:
        response = await eng.execute(_by("o.tier_at_sale.tier"))
    assert cf.by(response, "o.tier_at_sale.tier") == BY_TIER


@backends
@kinds
async def test_a_filter_through_a_query_backed_dataset(backend: str, kind: str) -> None:
    async with engine(backend, kind) as eng:
        response = await eng.execute(_by("c.name", filters=["o.tier_at_sale.tier = 'gold'"]))
    assert cf.by(response, "c.name") == {"Ann": 600.0}


@backends
@kinds
async def test_a_path_past_a_query_backed_dataset(backend: str, kind: str) -> None:
    async with engine(backend, kind) as eng:
        response = await eng.execute(_by("o.tier_at_sale.holder.name"))
    assert cf.by(response, "o.tier_at_sale.holder.name") == {"Ann": 600.0, "Bob": 90.0, None: 60.0}


@backends
@kinds
async def test_an_interval_relationship_into_a_query_backed_dataset(backend: str, kind: str) -> None:
    async with engine(backend, kind, condition=cf.TIER_AT_SALE) as eng:
        by_tier = await eng.execute(_by("o.tier_at_sale.tier"))
        gold = await eng.execute(_by("c.name", filters=["o.tier_at_sale.tier = 'gold'"]))
    assert cf.by(by_tier, "o.tier_at_sale.tier") == cf.TIER_AT_SALE_REVENUE
    assert cf.by(gold, "c.name") == {"Ann": 500.0}


@backends
@kinds
async def test_an_aggregation_over_a_query_backed_dataset(backend: str, kind: str) -> None:
    metrics = [{"metric": "count(o.tier_at_sale.tier)", "alias": "n"},
               {"metric": "max(o.tier_at_sale.tier)", "alias": "top"}]
    async with engine(backend, kind, columns=THREE) as eng:
        response = await eng.execute(_q(dimensions=["c.name"], metrics=metrics))
    assert cf.rows(response, "c.name", "n", "top") == expected_rows(
        ("Ann", 2, "silver"), ("Bob", 1, "bronze"), ("Cy", 0, None))


@backends
@kinds
async def test_a_relationship_a_query_backed_dataset_declares(backend: str, kind: str) -> None:
    async with engine(backend, kind, columns=THREE) as eng:
        counted = await eng.execute(_q(dimensions=["c.name"],
                                       metrics=[{"metric": "count(c.tier_qb.tier)", "alias": "n"}]))
        by_tier = await eng.execute(_by("c.tier_qb.tier"))
    assert cf.by(counted, "c.name", "n") == {"Ann": 2.0, "Bob": 1.0, "Cy": 0.0}
    assert by_tier.columns == ["c.holder.tier", "revenue"]
    assert cf.by(by_tier, "c.holder.tier") == BY_TIER


@backends
@kinds
async def test_a_query_backed_dataset_through_a_raw_row_stage(backend: str, kind: str) -> None:
    stage = {"name": "s", **_q(dimensions=["o.id", "c.name"], distinct_dimension_values=False)}
    reader = {"population": "s", "dimensions": ["s.name"],
              "metrics": [{"metric": "count(s.o.tier_at_sale.tier)", "alias": "n"},
                          {"metric": "sum(s.o.amount)", "alias": "revenue"}]}
    async with engine(backend, kind, columns=THREE) as eng:
        response = await eng.execute([stage, reader])
    assert cf.rows(response, "s.name", "n", "revenue") == expected_rows(
        ("Ann", 2, 600), ("Bob", 1, 90), ("Cy", 0, 60))


@backends
@kinds
async def test_a_joined_query_over_a_query_backed_dataset_stored(backend: str, kind: str) -> None:
    async with engine(backend, kind) as eng:
        saved = await eng.create_dataset_from_query(_by("o.tier_at_sale.tier"), name="by_tier")
        (tier,) = {f.name for f in saved.fields} - {"revenue"}
        loaded = await eng.storage.get_dataset("by_tier")
        assert loaded is not None
        response = await eng.execute({"population": "by_tier", "dimensions": [f"by_tier.{tier}"],
                                      "metrics": [{"metric": "sum(by_tier.revenue)", "alias": "revenue"}]})
    assert cf.by(response, f"by_tier.{tier}") == BY_TIER


# --------------------------------------------------------------------------- #
# A query-backed dataset no reference walks
# --------------------------------------------------------------------------- #
BY_NAME = {"Ann": 600.0, "Bob": 90.0, "Cy": 60.0}
BROKEN = ("customer_id", "tier", "nope")


def _unread(response: SlayerResponse) -> None:
    assert "tier_history" not in cf.sql_of(response), response.sql
    assert response.warnings == [], response.warnings


@backends
@pytest.mark.parametrize("columns", [FOUR, BROKEN], ids=["sound", "broken"])
async def test_a_query_backed_dataset_no_reference_walks_is_not_read(backend: str, columns: Sequence[str]) -> None:
    async with engine(backend, STORED, columns=columns) as eng:
        response = await eng.execute(_by("c.name"))
    assert cf.by(response, "c.name") == BY_NAME
    _unread(response)


@backends
async def test_walking_a_broken_query_backed_dataset_raises_its_own_error(backend: str) -> None:
    plain = {"population": "orders", "dimensions": ["orders.tier_at_sale.tier"], "metrics": ["sum(orders.amount)"]}
    async with engine(backend, STORED, columns=BROKEN) as eng:
        want = await _refusal(eng, plain)
        got = await _refusal(eng, _by("o.tier_at_sale.tier"))
    assert "nope" in str(want), want
    assert type(got) is type(want), got
    assert "nope" in str(got), got
    assert "__slayer_" not in str(got), got


# --------------------------------------------------------------------------- #
# A path no relationship continues
# --------------------------------------------------------------------------- #
NO_HOP = ("Cannot resolve dimension 'o.nothing.tier': not a valid relationship path from 'o'. 'nothing' is not a valid "
          "relationship chain: hop 'nothing' does not resolve from dataset 'o'")
PAST_THE_HOP = ("Cannot resolve dimension 'o.tier_at_sale.nothing.x': not a valid relationship path from 'o'. "
                "'tier_at_sale.nothing' is not a valid relationship chain: hop 'nothing' does not resolve from dataset")
REFUSED = {
    "a dimension": (_by("o.nothing.tier"), NO_HOP),
    "a filter": (_by("c.name", filters=["o.nothing.tier = 'x'"]), NO_HOP),
    "an aggregation's source": (_q(dimensions=["c.name"], metrics=["count(o.nothing.tier)"]), NO_HOP),
    "past the query-backed dataset": (_by("o.tier_at_sale.nothing.x"), PAST_THE_HOP),
}


@backends
@kinds
@pytest.mark.parametrize("name", REFUSED)
async def test_a_path_no_relationship_continues_names_the_alias(backend: str, kind: str, name: str) -> None:
    query, text = REFUSED[name]
    async with engine(backend, kind) as eng:
        refused = await _refusal(eng, query)
    assert type(refused).__name__ == UNRESOLVABLE, refused
    assert text in str(refused), refused
    assert "__slayer_" not in str(refused), refused


# --------------------------------------------------------------------------- #
# An unnest operand
# --------------------------------------------------------------------------- #
def _unnested(path: str, kind: str = "cross", **rest: Any) -> dict[str, Any]:
    population = {**POPULATION, "joins": [*POPULATION["joins"], {"type": kind, "unnest": path, "alias": "t", **rest}]}
    return {"population": population, "dimensions": ["t.tier"], "metrics": [REVENUE]}


MATCHED = {k: v for k, v in BY_TIER.items() if k is not None}
UNNESTS = {
    "from the alias": (_unnested("o.tier_at_sale"), MATCHED),
    "past another dataset": (_unnested("c.orders.tier_at_sale"), MATCHED),
    "under a left join": (_unnested("o.tier_at_sale", "left", on="true"), BY_TIER),
}


@backends
@kinds
@pytest.mark.parametrize("name", UNNESTS)
async def test_an_unnest_path_into_a_query_backed_dataset(backend: str, kind: str, name: str) -> None:
    query, want = UNNESTS[name]
    async with engine(backend, kind) as eng:
        response = await eng.execute(query)
    assert cf.by(response, "t.tier") == want


@backends
@kinds
async def test_an_interval_unnest_path_into_a_query_backed_dataset(backend: str, kind: str) -> None:
    async with engine(backend, kind, condition=cf.TIER_AT_SALE) as eng:
        response = await eng.execute(_unnested("o.tier_at_sale"))
    assert cf.by(response, "t.tier") == {"bronze": 50.0, "gold": 500.0, "silver": 100.0}


# --------------------------------------------------------------------------- #
# Two splice rounds
# --------------------------------------------------------------------------- #
def _joined_stages(response: SlayerResponse, *, dialect: str) -> Counter[str]:
    """How often each CTE of the joined relation is defined."""
    ctes = sqlglot.parse_one(response.sql or "", read=dialect).find_all(exp.CTE)
    return Counter(cte.alias for cte in ctes if cte.alias.startswith("__slayer_joined"))


@backends
async def test_a_second_query_backed_dataset_reached_through_the_first_builds_each_stage_once(backend: str) -> None:
    """``tier_qb``'s ``holder`` reaches ``holders``, query-backed over ``customers``."""
    holders = SlayerDataset.model_validate({"name": "holders", "data_source": cf.DS, "source_queries": [
        {"population": "customers", "dimensions": ["customers.id", "customers.name"]}]})
    dimension = "o.tier_at_sale.holder.name"
    found = {}
    for kind, tiers in ((TABLE, tier_table(FOUR)), (STORED, query_backed("tier_qb", "tier_history", FOUR,
                                                                         holder="holders"))):
        async with cf.engine(backend, [*base_datasets(), tiers, holders]) as eng:
            response = await eng.execute(_by(dimension))
        assert cf.by(response, dimension) == {"Ann": 600.0, "Bob": 90.0, None: 60.0}
        found[kind] = _joined_stages(response, dialect=backend)
    assert found[STORED] == found[TABLE]
    assert set(found[TABLE].values()) == {1}, found
    assert "__slayer_joined_0" in found[TABLE], found
