"""A name SLayer generates never meets a declared name.

Spec: queries/identifier-case › A name SLayer generates never meets a declared name. Data:
``tests/_dev2699_fixtures.py``. "A model without such names is unchanged" is pinned by the golden SQL baselines.
"""

from __future__ import annotations

import importlib
import re
import warnings
from typing import Any, Callable

import pytest

from slayer.core.enums import DataType
from slayer.core.keys import Hop
from slayer.core.warnings import SlayerExtensionFieldInlinedWarning
from slayer.engine.extensions import QueryScope
from slayer.storage.extension_fields import inline_extension_fields
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from tests._dev2101_fixtures import emit
from tests._dev2699_fixtures import (
    BACKENDS,
    DOOR,
    DOOR_MODULE,
    DS,
    GENERATED_COLUMNS,
    customers_dataset,
    engine_over,
    f,
    facts_dataset,
    labels_dataset,
    links_dataset,
    orders_dataset,
    recorded_mints,
    regions_dataset,
    rows,
    to,
    values,
)


def _door() -> Callable[..., str]:
    return getattr(importlib.import_module(DOOR_MODULE), DOOR)


def _q(name: str) -> str:
    return '"' + name + '"'


# --------------------------------------------------------------------------- #
# A field named like the row identity
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("with_dimension", [True, False], ids=["selected", "associated-only"])
async def test_a_field_named_like_the_row_identity(backend: str, with_dimension: bool) -> None:
    """Spec scenario: A field named like the row identity."""
    async def answer(name: str) -> list[tuple[Any, ...]]:
        query = {"population": "orders", "dimensions": ["orders.status", *([f"customers.{_q(name)}"] * with_dimension)],
                 "metrics": [{"metric": "sum(customers.spend)", "alias": "sp"}]}
        async with engine_over(backend, [orders_dataset(), customers_dataset(row_field=name)]) as eng:
            return values(await eng.execute(query))

    reference = await answer("row_ref")
    assert await answer("__slayer_row_id") == reference
    if not with_dimension:
        assert reference == [("open", 40.0), ("paid", 30.0)]


# --------------------------------------------------------------------------- #
# Relationships named like generated hops
# --------------------------------------------------------------------------- #
def _anchor(name: str) -> tuple[list[SlayerDataset], dict[str, Any]]:
    """Beside an aggregation whose frame is ``customers``."""
    datasets = [orders_dataset(relationships=[to("customers"), to("lbl", name=name)]), customers_dataset(),
                labels_dataset("lbl")]
    return datasets, {"population": "orders", "dimensions": [f"orders.{_q(name)}.label"],
                      "metrics": [{"metric": "sum(customers.spend)", "alias": "sp"}]}


def _spine(name: str) -> tuple[list[SlayerDataset], dict[str, Any]]:
    """Beside a time-spine gap fill; a relationship spelled ``time_spine`` makes the spine hop a generated one."""
    datasets = [orders_dataset(relationships=[to("customers", name="time_spine"), to("lbl", name=name)]),
                customers_dataset(), labels_dataset("lbl")]
    return datasets, {
        "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month",
                             "date_range": ["2025-01-01", "2025-04-30"]}],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "o"},
                    {"metric": f"max(orders.{_q(name)}.label)", "alias": "l"}]}


def _product(name: str) -> tuple[list[SlayerDataset], dict[str, Any]]:
    """Beside the unrelated ``regions``; a relationship spelled ``regions`` makes its product hop a generated one."""
    datasets = [orders_dataset(relationships=[to("customers"), to("customers", name="regions"), to("lbl", name=name)]),
                customers_dataset(), labels_dataset("lbl"), regions_dataset()]
    return datasets, {"population": "orders", "dimensions": [f"orders.{_q(name)}.label"],
                      "metrics": [{"metric": "count(regions.name)", "alias": "n"}]}


HOPS: dict[str, tuple[str, Callable[[str], tuple[list[SlayerDataset], dict[str, Any]]]]] = {
    "anchor": ("__slayer_anchor__customers", _anchor),
    "spine": ("__slayer_spine__", _spine),
    "product": ("__slayer_product__regions", _product),
}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("hop", list(HOPS))
async def test_relationships_named_like_generated_hops(backend: str, hop: str) -> None:
    """Spec scenario: Relationships named like generated hops."""
    name, build = HOPS[hop]

    async def answer(relationship: str) -> list[tuple[Any, ...]]:
        datasets, query = build(relationship)
        async with engine_over(backend, datasets) as eng:
            return values(await eng.execute(query))

    reference = await answer("r")
    assert reference
    assert await answer(name) == reference


# --------------------------------------------------------------------------- #
# Fields named like generated fields
# --------------------------------------------------------------------------- #
def _field_queries(backend: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {
        "windowed": {"population": "facts", "dimensions": ["facts.id", "facts.running"]},
        "source-metric": {"population": "facts", "metrics": ["facts.src_total"]},
        "portable": {"population": "facts", "dimensions": ["facts.id", "facts.doubled"]},
    }
    if backend == "duckdb":
        out["positions"] = {"population": "links", "dimensions": ["links.id"],
                            "metrics": [{"metric": "count(facts.tags.*)", "alias": "n"}]}
    return out


#: The reference answers on the seed: windowed ``running`` = 1, 3, 6; ``src_total`` = 350; tags per link 3, 3, 0.
EXPECTED = {
    "windowed": [(1.0, 1.0), (2.0, 3.0), (3.0, 6.0)],
    "source-metric": [(350.0,)],
    "portable": [(1.0, 2.0), (2.0, 4.0), (3.0, 6.0)],
    "positions": [(10.0, 3.0), (11.0, 3.0), (12.0, 0.0)],
}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_fields_named_like_generated_fields(backend: str) -> None:
    """Spec scenario: Fields named like generated fields."""
    queries = _field_queries(backend)
    async with engine_over(backend, [facts_dataset(declared=False, backend=backend), links_dataset()]) as eng:
        reference = {k: values(await eng.execute(q)) for k, q in queries.items()}
    assert reference == {k: EXPECTED[k] for k in queries}
    async with engine_over(backend, [facts_dataset(declared=True, backend=backend), links_dataset()]) as eng:
        declared = {k: values(await eng.execute(q)) for k, q in queries.items()}
        own = {c: values(await eng.execute({"population": "facts", "dimensions": ["facts.id", f"facts.{_q(c)}"]}))
               for c in GENERATED_COLUMNS}
    assert declared == reference
    assert own == {c: [(float(i), v) for i, v in enumerate(vals, start=1)] for c, vals in GENERATED_COLUMNS.items()}


# --------------------------------------------------------------------------- #
# Datasets named like generated identities
# --------------------------------------------------------------------------- #
#: How the element rows of ``facts.tags`` and the stage ``s`` are identified today.
LIST_CHILD = "__slayer_list__5_facts__tags"
STAGE = "__slayer_stage_s"


@pytest.mark.parametrize("backend", BACKENDS)
async def test_datasets_named_like_generated_identities(backend: str) -> None:
    """Spec scenario: Datasets named like generated identities."""
    lists = backend == "duckdb"
    named = [regions_dataset(STAGE), *([regions_dataset(LIST_CHILD)] if lists else [])]
    count = "count(facts.tags.*)" if lists else "count(facts.*)"
    stages: list[SlayerQuery | dict[Any, Any]] = [{"name": "s", "population": "facts", "dimensions": ["facts.grp"],
               "metrics": [{"metric": count, "alias": "n"}]},
              {"population": "s", "metrics": [{"metric": "sum(s.n)", "alias": "t"}]}]
    async with engine_over(backend, [facts_dataset(declared=False, backend=backend), *named]) as eng:
        assert values(await eng.execute(stages)) == [(4.0 if lists else 3.0,)]
        for dataset in named:
            read = await eng.execute({"metrics": [{"metric": f"count({_q(dataset.name)}.*)", "alias": "n"}]})
            assert values(read) == [(2.0,)], dataset.name


# --------------------------------------------------------------------------- #
# Generated names that would meet each other or a sibling's
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_metric_named_like_a_reader(backend: str) -> None:
    facts = facts_dataset(declared=False, backend=backend)
    facts = facts.model_copy(update={"metrics": [*facts.metrics,
                                                 DatasetMetric(name="__slayer_source_amount", expression="count(*)")]})
    async with engine_over(backend, [facts]) as eng:
        got = await eng.execute({"population": "facts", "metrics": ["facts.src_total", f"facts.{_q(facts.metrics[-1].name)}"]})
    assert values(got) == [(350.0, 3.0)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_two_windowed_fields_beside_a_field_named_like_one(backend: str) -> None:
    extra = [f("running_1", DataType.FLOAT, expression="SUM(amount) OVER (ORDER BY id)"),
             f("__slayer_w_running", DataType.FLOAT, expression="id")]
    query = {"population": "facts", "dimensions": ["facts.id", "facts.running", "facts.running_1",
                                                   f"facts.{_q('__slayer_w_running')}"]}
    async with engine_over(backend, [facts_dataset(declared=False, backend=backend, fields=extra)]) as eng:
        got = values(await eng.execute(query))
    assert got == [(1.0, 1.0, 100.0, 1.0), (2.0, 3.0, 300.0, 2.0), (3.0, 6.0, 350.0, 3.0)]


#: Aliases ``a`` and ``a_1``, crossed with the two rows of a dataset spelled like ``a``'s identity.
SELF_JOIN = {"population": {"dataset": "orders", "alias": "a", "joins": [
    {"type": "inner", "dataset": "orders", "alias": "a_1", "on": "a.order_id = a_1.order_id"},
    {"type": "cross", "dataset": "__slayer_joined_0__a", "alias": "r"}]},
    "dimensions": ["a.status"], "metrics": [{"metric": "sum(a_1.amount)", "alias": "s"}]}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_join_aliases_beside_a_dataset_named_like_one(backend: str) -> None:
    async with engine_over(backend, [orders_dataset(), regions_dataset("__slayer_joined_0__a")]) as eng:
        got = values(await eng.execute(SELF_JOIN))
    assert got == [("open", 1000.0), ("paid", 300.0)]


async def test_a_field_named_like_the_list_position_reads_its_own_column_on_snowflake() -> None:
    dataset = SlayerDataset(name="t", source="t", data_source=DS, primary_key=["id"],
                            fields=[f("id", DataType.INTEGER), f("__slayer_position", DataType.INTEGER)])
    query = SlayerQuery.model_validate({"population": "t", "dimensions": ["t.id", f"t.{_q('__slayer_position')}"]})
    sql = await emit(query, dialect="snowflake", datasets=[dataset])
    assert "t.__slayer_position AS" in sql
    assert "INDEX" not in sql.upper()


def _inlined(stage: dict[str, Any]) -> list[tuple[str, str | None]]:
    datasets = {d.name: d for d in [orders_dataset(), customers_dataset()]}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", SlayerExtensionFieldInlinedWarning)
        [query] = inline_extension_fields([stage], datasets_by_ds={DS: datasets}, data_source=DS, priority=[DS],
                                          document="d")
    return [(d.field, d.alias) for d in query.dimensions or []]


def test_a_stored_reference_resolved_through_a_generated_hop_keeps_its_written_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stage = {"population": "orders", "dimensions": ["orders.customers.dbl"],
             "extensions": [{"dataset": "customers", "columns": [{"name": "dbl", "sql": "spend * 2"}]}]}
    written = _inlined(stage)
    resolve = QueryScope.resolve

    def through_a_hop(self: QueryScope, hops: Any, **kwargs: Any) -> Any:
        found = resolve(self, hops, **kwargs)
        return None if found is None else ((Hop(kind="product", target="customers"),), found[1])

    monkeypatch.setattr(QueryScope, "resolve", through_a_hop)
    assert _inlined(stage) == written


#: A stage ``s`` and the sum of its counts.
STAGES: list[dict[str, Any]] = [
    {"name": "s", "population": "facts", "dimensions": ["facts.grp"], "metrics": [{"metric": "count(facts.*)", "alias": "n"}]},
    {"population": "s", "metrics": [{"metric": "sum(s.n)", "alias": "t"}]}]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_root_named_like_its_stage_identity(backend: str) -> None:
    stages = [STAGES[0], {**STAGES[1], "name": STAGE}]
    async with engine_over(backend, [facts_dataset(declared=False, backend=backend)]) as eng:
        assert values(await eng.execute(stages)) == [(3.0,)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_query_backed_dataset_named_like_its_stage_identity(backend: str) -> None:
    saved = SlayerDataset(name=STAGE, data_source=DS, source_queries=[SlayerQuery.model_validate(q) for q in STAGES])
    async with engine_over(backend, [facts_dataset(declared=False, backend=backend)]) as eng:
        await eng.save_dataset(saved)
        got = await eng.execute({"metrics": [{"metric": f"sum({_q(STAGE)}.t)", "alias": "x"}]})
    assert values(got) == [(3.0,)]


# --------------------------------------------------------------------------- #
# A declared name equal to each generated name of a query
# --------------------------------------------------------------------------- #
TAGGED_SQL = "SELECT order_id, amount, status, '__SLAYER_V0_X' AS tag FROM orders WHERE status = '{x}'"


def _tagged(fields: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name="tagged", data_source=DS, source=TAGGED_SQL, primary_key=["order_id"],
                         fields=[f("order_id"), f("amount", DataType.FLOAT), f("tag"), *(fields or [])])


#: Each dataset's column a declared field reads.
_KEY_COLUMN = {"orders": "order_id", "customers": "customer_id", "labels": "customer_id", "facts": "id",
               "links": "id", "tagged": "order_id"}


def _corpus_model(backend: str, names: list[str]) -> list[SlayerDataset]:
    """The corpus model; each of ``names`` is declared as a field of every dataset, a dataset and a relationship."""
    def extra(dataset: str) -> list[DatasetField]:
        return [DatasetField(name=n, expression=_KEY_COLUMN[dataset]) for n in names]

    return [
        orders_dataset(fields=extra("orders")),
        customers_dataset(fields=extra("customers"),
                          relationships=[to("labels", name=n) for n in names]),
        labels_dataset(fields=extra("labels")),
        facts_dataset(declared=False, backend=backend, fields=extra("facts")),
        links_dataset(fields=extra("links")),
        _tagged(extra("tagged")),
        *(regions_dataset(n) for n in names),
    ]


def _corpus(backend: str) -> dict[str, Any]:
    """One small query per kind of generated name."""
    out: dict[str, Any] = {
        "row-identity": {"population": "orders", "dimensions": ["orders.status"],
                         "metrics": [{"metric": "sum(customers.spend)", "alias": "sp"}]},
        "window-field": {"population": "facts", "dimensions": ["facts.id", "facts.running"]},
        "mask-field": {"population": "orders", "dimensions": ["orders.status"],
                       "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}], "filters": ["orders.amount > 60"]},
        "regroup-cell": {"population": "orders", "dimensions": ["customers.region"], "to_many_handling": "associate",
                         "metrics": [{"metric": "avg(sum(orders.amount, partition_by=orders.status))", "alias": "a"}]},
        "source-reader": {"population": "facts", "metrics": ["facts.src_total"]},
        "portable-reader": {"population": "facts", "dimensions": ["facts.id", "facts.doubled"]},
        "stage": [{"name": "s", "population": "facts", "dimensions": ["facts.grp"],
                   "metrics": [{"metric": "count(facts.*)", "alias": "n"}]},
                  {"population": "s", "metrics": [{"metric": "sum(s.n)", "alias": "t"}]}],
        "window-columns": {"population": "orders", "distinct_dimension_values": False, "filters": ["orders.amount > 60"],
                           "dimensions": [{"field": "orders.order_id", "alias": "id"},
                                          {"field": "LAG(LAG(orders.amount) OVER (ORDER BY orders.order_id)) "
                                                    "OVER (ORDER BY orders.order_id)", "alias": "v0"}]},
        "spine": {"time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month",
                                       "date_range": ["2025-01-01", "2025-04-30"]}],
                  "metrics": [{"metric": "sum(orders.amount)", "alias": "o"}]},
        "text-placeholder": {"population": "tagged", "dimensions": ["tagged.order_id", "tagged.tag"],
                             "variables": {"x": "paid"}},
    }
    if backend == "duckdb":
        out["list-elements"] = {"population": "links", "dimensions": ["links.id"],
                                "metrics": [{"metric": "count(facts.tags.*)", "alias": "n"}]}
    return out


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_declared_name_equal_to_each_generated_name_of_a_query(backend: str) -> None:
    """Spec scenario: A declared name equal to each generated name of a query."""
    door = _door()
    corpus = _corpus(backend)
    first: dict[str, Any] = {}
    minted: dict[str, list[str]] = {}
    async with engine_over(backend, _corpus_model(backend, [])) as eng:
        for kind, query in corpus.items():
            with recorded_mints(door) as found:
                first[kind] = rows(await eng.execute(query))
            minted[kind] = found
    assert [k for k, names in minted.items() if not names] == []
    names = sorted({n for found in minted.values() for n in found})
    async with engine_over(backend, _corpus_model(backend, names)) as eng:
        again = {kind: rows(await eng.execute(query)) for kind, query in corpus.items()}
    assert again == first


# --------------------------------------------------------------------------- #
# Placeholders compare without case
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_placeholders_compare_without_case(backend: str) -> None:
    """Spec scenario: Placeholders compare without case."""
    door = _door()
    async with engine_over(backend, [_tagged()]) as eng:
        with recorded_mints(door) as found:
            response = await eng.execute({"population": "tagged", "dimensions": ["tagged.order_id", "tagged.tag"],
                                          "variables": {"x": "paid"}})
    assert values(response) == [("O1", "__SLAYER_V0_X"), ("O3", "__SLAYER_V0_X")]
    assert found
    assert "__slayer_v0_x" not in {n.casefold() for n in found}
    words = set(re.findall(r"\w+", TAGGED_SQL.casefold()))
    # A minted stand-in (or a prefix one is built from) begins no word of the text, in any case.
    assert [n for n in found if any(w.startswith(n.casefold()) for w in words)] == []
