"""A sibling stage read outside the dimensions never anchors the rows (spec: queries/population › A sibling stage
read outside the dimensions never anchors the rows, Inference fails closed, Datasource scoping for root-less
queries)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import PopulationInferenceError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SetQuery, SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev2015_fixtures import bucket_key
from tests._dev2212_fixtures import BACKENDS, kinds, rows, seed_engine, table

R, REV, RET = "customers.region", "orders.total_revenue", "returns.total_returns"
#: Rows T1, T2, T3; no relationship reaches it.
ISL: dict[str, Any] = {"name": "isl", "population": "tickets",
                       "dimensions": [{"field": "upper(tickets.ticket_id)", "alias": "code"}]}
#: Inherits ``orders``' edge to ``customers``.
BIG: dict[str, Any] = {"name": "big", "population": "orders",
                       "dimensions": ["orders.customer_id", {"field": "orders.amount", "alias": "amount"}]}
TOP = {"metric": "max(isl.code)", "alias": "top"}
SPINE = {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-03-31"]}
#: "No dimensions returns one row in any metric order": (reading stage, result keys, the one row).
UNIT_CASES: dict[str, tuple[dict[str, Any], tuple[str, ...], tuple]] = {
    "sibling_alone": ({"metrics": [TOP]}, ("top",), ("T3",)),
    "sibling_first": ({"metrics": [TOP, REV]}, ("top", REV), ("T3", 650)),
    "sibling_last": ({"metrics": [REV, TOP]}, (REV, "top"), (650, "T3")),
    "sibling_in_filter": ({"metrics": [REV], "filter": "isl.code = 'T1'"}, (REV,), (650,)),
}
#: "A metric on an unrelated sibling supplies the anchor's cells".
ANCHOR_CASES: dict[str, tuple[dict[str, Any], tuple[str, ...], list[tuple]]] = {
    "beside_revenue": ({"dimensions": [R], "metrics": [REV, TOP]}, (R, REV, "top"),
                       [("EAST", 350, "T3"), ("WEST", 300, "T3"), ("NORTH", None, "T3")]),
    "alone": ({"dimensions": [R], "metrics": [TOP]}, (R, "top"), [("EAST", "T3"), ("WEST", "T3"), ("NORTH", "T3")]),
}


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest):
    async with seed_engine(request.param) as eng:
        yield eng


async def read(engine: SlayerQueryEngine, stage: dict[str, Any], *siblings: dict[str, Any],
               **kw: Any) -> SlayerResponse:
    """Run ``siblings`` (default ``isl``) followed by the reading ``stage``."""
    stages = [*(siblings or (ISL,)), stage]
    return await engine.execute([SlayerQuery.model_validate(s) for s in stages], **kw)


def regions(resp: SlayerResponse) -> set:
    return {r[R] for r in resp.data}


class TestAFilterOnASibling:
    async def test_an_unrelated_sibling_restricts_nothing_or_everything(self, engine) -> None:
        kept = await read(engine, {"dimensions": [R], "metrics": [REV], "filter": "isl.code = 'T1'"})
        emptied = await read(engine, {"dimensions": [R], "metrics": [REV], "filter": "isl.code = 'none'"})
        assert table(kept, R, REV) == rows(("EAST", 350), ("WEST", 300))
        assert kinds(kept, "semi_join_pushed")
        assert kept.population == "customers"
        assert emptied.data == []

    async def test_a_related_sibling_restricts_by_association(self, engine) -> None:
        resp = await read(engine, {"dimensions": [R], "metrics": [RET], "filter": "big.amount > 100"}, BIG)
        assert table(resp, R, RET) == rows(("EAST", 25))

    async def test_with_no_metrics(self, engine) -> None:
        stage = {"dimensions": [R], "filter": "isl.code = 'T1'"}
        grouped = await read(engine, stage)
        raw = await read(engine, {**stage, "distinct_dimension_values": False})
        assert table(grouped, R) == rows(("EAST",), ("WEST",), ("NORTH",))
        assert table(raw, R) == rows(("EAST",), ("EAST",), ("WEST",), ("NORTH",))


class TestAMetricOnASibling:
    @pytest.mark.parametrize("case", ANCHOR_CASES)
    async def test_an_unrelated_sibling_supplies_the_anchors_cells(self, engine, case: str) -> None:
        stage, keys, expected = ANCHOR_CASES[case]
        resp = await read(engine, stage)
        assert table(resp, *keys) == rows(*expected)
        (warning,) = kinds(resp, "unrelated_dataset")
        assert (warning.dataset, warning.metrics) == ("isl", ["top"])

    async def test_a_related_sibling_supplies_the_cells_its_rows_reach(self, engine) -> None:
        resp = await read(engine, {"dimensions": [R], "metrics": [RET, {"metric": "max(big.amount)", "alias": "top"}]},
                          BIG)
        assert table(resp, R, RET, "top") == rows(("EAST", 25, 200), ("WEST", None, 300), ("NORTH", 10, None))
        assert sorted(resp.row_sources or []) == ["big", "returns"]
        assert not kinds(resp, "unrelated_dataset")

    @pytest.mark.parametrize("case", UNIT_CASES)
    async def test_no_dimensions_returns_one_row_in_any_metric_order(self, engine, case: str) -> None:
        stage, keys, expected = UNIT_CASES[case]
        resp = await read(engine, stage)
        assert table(resp, *keys) == rows(expected)
        assert (resp.row_sources, resp.population) == (["unit"], None)


@pytest.mark.parametrize("extra", [
    {"filter": "max(isl.code) > 'T0'"},
    {"order": [{"field": "max(isl.code)", "direction": "asc"}]},
    {"dimensions": [R, {"field": "case when max(isl.code, partition_by=[customers.region]) > 'T0' then 'y' "
                                 "else 'n' end", "alias": "flag"}]},
], ids=["filter", "order", "computed_dimension"])
async def test_an_aggregate_over_a_sibling_adds_no_row(engine, extra: dict[str, Any]) -> None:
    resp = await read(engine, {"dimensions": [R], "metrics": [REV], **extra})
    assert regions(resp) == {"EAST", "WEST"}
    assert len(resp.data) == 2


class TestASiblingNamedLikeAStoredDataset:
    STAGE: dict[str, Any] = {**ISL, "name": "returns"}

    async def test_a_metric_reads_the_stage(self, engine) -> None:
        resp = await read(engine, {"dimensions": [R], "metrics": [REV, {"metric": "count(returns.*)", "alias": "n"}]},
                          self.STAGE)
        assert table(resp, R, REV, "n") == rows(("EAST", 350, 3), ("WEST", 300, 3), ("NORTH", None, 3))

    async def test_a_filter_on_a_field_the_stage_lacks_is_an_unknown_reference(self, engine) -> None:
        with pytest.raises(ValueError, match="stage 'returns'") as ei:
            await read(engine, {"dimensions": [R], "metrics": [REV], "filter": "returns.amount > 1"}, self.STAGE)
        assert not isinstance(ei.value, PopulationInferenceError)


async def test_a_non_final_stage_reads_a_sibling(engine) -> None:
    mid = {"name": "mid", "dimensions": [R], "metrics": [{"metric": REV, "alias": "rev"}, TOP]}
    final = {"population": "mid", "metrics": [{"metric": "sum(mid.rev)", "alias": "total"},
                                              {"metric": "count(mid.*)", "alias": "n"}]}
    resp = await read(engine, final, ISL, mid)
    assert table(resp, "total", "n") == rows((650, 3))


@pytest.mark.parametrize("extra", [{"filter": "isl.code = 'T1'"}, {"metrics": [REV, TOP]}], ids=["filter", "metric"])
async def test_a_spine_stage_reads_a_sibling(engine, extra: dict[str, Any]) -> None:
    def revenue(resp: SlayerResponse) -> dict[str, Any]:
        return {bucket_key(r["time_spine.timestamp"]): r[REV] for r in resp.data}

    plain = {"time_dimensions": [SPINE], "metrics": [REV]}
    with_sibling = await read(engine, {**plain, **extra})
    without = await read(engine, plain)
    assert len(with_sibling.data) == 3
    assert revenue(with_sibling) == revenue(without)
    assert set(revenue(with_sibling)) == {"2025-01", "2025-02", "2025-03"}


@pytest.mark.parametrize("stage", [
    *(pytest.param(UNIT_CASES[c][0], id=f"unit_{c}") for c in UNIT_CASES),
    *(pytest.param(ANCHOR_CASES[c][0], id=f"anchor_{c}") for c in ANCHOR_CASES),
])
async def test_a_saved_list_reads_a_sibling_as_the_direct_run_does(engine, stage: dict[str, Any]) -> None:
    direct = await read(engine, stage)
    await engine.create_dataset_from_query(query=[ISL, stage], name="saved_list")
    saved = await engine.execute("saved_list")
    keys = [c.split(".", 1)[-1] for c in direct.columns]
    assert [c.split(".", 1)[-1] for c in saved.columns] == keys
    assert sorted(map(repr, (list(r.values()) for r in saved.data))) == sorted(
        map(repr, (list(r.values()) for r in direct.data)))
    assert direct.data


# --------------------------------------------------------------------------- #
# Inference: a dimension anchored at a sibling is inferred, the sibling standing in as a dataset
# --------------------------------------------------------------------------- #
ORDERED: dict[str, Any] = {"name": "o", "population": "orders", "dimensions": ["orders.ordered_at"]}
PARTITIONED = "sum(orders.amount, partition_by=[isl.code])"


@pytest.mark.parametrize("sibling, stage, population, keys, expected", [
    (ISL, {"dimensions": ["isl.code"], "metrics": [REV]}, "isl", ("isl.code", REV),
     [("T1", 650), ("T2", 650), ("T3", 650)]),
    (ORDERED, {"time_dimensions": [{"field": "o.ordered_at", "granularity": "month"}], "metrics": [REV]}, "o",
     ("o.ordered_at", REV), [("2025-01", 650), ("2025-02", 650)]),
    (ISL, {"dimensions": [R, {"field": PARTITIONED, "alias": "p"}]}, "customers × isl", (R, "p"),
     [("EAST", 650), ("WEST", 650), ("NORTH", 650)]),
], ids=["dimension", "time_dimension", "partition_key"])
async def test_a_dimension_on_a_sibling_is_inferred_as_over_a_dataset(
    engine, sibling: dict[str, Any], stage: dict[str, Any], population: str, keys: tuple[str, ...],
    expected: list[tuple],
) -> None:
    resp = await read(engine, stage, sibling)
    assert (resp.population, resp.population_inferred) == (population, True)
    got = table(resp, *keys)
    if sibling is ORDERED:
        got = sorted(((bucket_key(k), v) for k, v in got), key=repr)
    assert got == rows(*expected)
    assert kinds(resp, "unrelated_dataset")


# --------------------------------------------------------------------------- #
# Datasource scoping
# --------------------------------------------------------------------------- #
S: dict[str, Any] = {"name": "s", "population": "customers", "dimensions": ["customers.customer_id"]}
S2: dict[str, Any] = {"name": "s2", "population": "s", "dimensions": ["s.customer_id"]}


ALIASED: dict[str, Any] = {"name": "s", "population": {"dataset": "customers", "alias": "c"},
                           "dimensions": ["c.customer_id"]}
RESPELLED: dict[str, Any] = {"name": "s", "dimensions": ["CUSTOMERS.customer_id"]}


@pytest.mark.parametrize("siblings, counted", [((S,), "s"), ((S, S2), "s2"), ((ALIASED,), "s"), ((RESPELLED,), "s")],
                         ids=["direct", "through_a_sibling", "joined_alias", "another_case"])
async def test_a_stage_naming_only_siblings_takes_their_datasource(engine, siblings: tuple, counted: str) -> None:
    await _elsewhere(engine, dataset="widgets", key="id")
    resp = await read(engine, {"metrics": [{"metric": f"count({counted}.*)", "alias": "n"}]}, *siblings)
    assert table(resp, "n") == rows((4,))


@pytest.mark.parametrize("pin", [{}, {"population": "time_spine"}], ids=["inferred", "named"])
async def test_a_spine_only_stage_naming_only_siblings_takes_their_datasource(engine, pin: dict[str, Any]) -> None:
    await _elsewhere(engine, dataset="widgets", key="id")
    stage = {**pin, "time_dimensions": [SPINE], "metrics": [{"metric": "count(s.*)", "alias": "n"}]}
    resp = await read(engine, stage, ALIASED)
    by_month = sorted(resp.data, key=lambda r: str(r["time_spine.timestamp"]))
    assert [r["n"] for r in by_month] == [2, 2, 0]
    assert len(resp.data) == 3


async def _elsewhere(engine: SlayerQueryEngine, *, dataset: str, key: str) -> None:
    """A second datasource holding ``dataset``."""
    await engine.storage.save_datasource(DatasourceConfig(name="other", type="sqlite", database=":memory:"))
    await engine.storage.save_dataset(SlayerDataset(
        name=dataset, data_source="other", source=dataset,
        fields=[DatasetField(name=key, datatype=DataType.INTEGER)], primary_key=[key]), _validate=False)


async def _customers_elsewhere(engine: SlayerQueryEngine) -> None:
    await _elsewhere(engine, dataset="customers", key="customer_id")


async def test_a_sibling_scopes_by_its_extensions(engine) -> None:
    await _customers_elsewhere(engine)
    joined = {"dataset": "customers", "relationships": [
        {"to": "returns", "from_columns": ["customer_id"], "to_columns": ["customer_id"]}]}
    resp = await read(engine, {"metrics": [{"metric": "count(s.*)", "alias": "n"}]}, {**S, "extensions": [joined]})
    assert table(resp, "n") == rows((4,))


@pytest.mark.parametrize("inputs", [["a", "b"], ["b", "a"]], ids=["ambiguous_first", "ambiguous_last"])
async def test_a_set_sibling_scopes_by_every_input(engine, inputs: list[str]) -> None:
    await _customers_elsewhere(engine)
    a = {"name": "a", "population": "customers", "dimensions": [{"field": "customers.customer_id", "alias": "id"}]}
    b = {"name": "b", "population": "orders", "dimensions": [{"field": "orders.customer_id", "alias": "id"}]}
    union = {"name": "u", "operation": "union", "inputs": inputs}
    final = SlayerQuery.model_validate({"metrics": [{"metric": "count(u.*)", "alias": "n"}]})
    resp = await engine.execute([SlayerQuery.model_validate(a), SlayerQuery.model_validate(b),
                                 SetQuery.model_validate(union), final])
    assert table(resp, "n") == rows((4,))


# --------------------------------------------------------------------------- #
# The demo's island
# --------------------------------------------------------------------------- #
ISLAND: dict[str, Any] = {"name": "island", "population": "supplies",
                          "dimensions": [{"field": "upper(supplies.sku)", "alias": "code"},
                                         {"field": "supplies.cost", "alias": "cost"}]}
ORDERS = {"metric": "count(orders.*)", "alias": "orders"}
PEAK = {"metric": "max(island.cost)", "alias": "peak"}
STORE = "stores.name"
BY_STORE: dict[str, Any] = {"dimensions": [STORE], "metrics": [ORDERS]}


@pytest.fixture
async def demo(doc_demo_storage: YAMLStorage):
    eng = SlayerQueryEngine(storage=doc_demo_storage)
    try:
        yield eng
    finally:
        await eng.aclose()
        eng.close()


def _by_store(resp: SlayerResponse) -> dict[str, Any]:
    return {r[STORE]: r["orders"] for r in resp.data}


@pytest.mark.parametrize("extra", [
    {},
    {"filter": "island.cost > 1"},
    {"order": [{"field": "max(island.cost)", "direction": "asc"}]},
], ids=["nothing", "filter", "order"])
async def test_the_demos_island_leaves_the_stores_with_orders(demo, extra: dict[str, Any]) -> None:
    resp = await read(demo, {**BY_STORE, **extra}, ISLAND)
    named = await read(demo, {**BY_STORE, "population": "orders"}, ISLAND)
    assert _by_store(resp) == _by_store(named)
    assert resp.data


async def test_the_demos_island_as_a_metric_reaches_every_store(demo) -> None:
    resp = await read(demo, {"dimensions": [STORE], "metrics": [ORDERS, PEAK]}, ISLAND)
    every_store = await demo.execute(SlayerQuery.model_validate({"population": "stores", "dimensions": [STORE]}))
    peak = await demo.execute(SlayerQuery.model_validate({"metrics": [{"metric": "max(supplies.cost)", "alias": "v"}]}))
    assert {r[STORE] for r in resp.data} == {r[STORE] for r in every_store.data}
    assert len(resp.data) > len(_by_store(await read(demo, {**BY_STORE, "population": "orders"}, ISLAND)))
    assert {float(r["peak"]) for r in resp.data} == {float(peak.data[0]["v"])}
    assert kinds(resp, "unrelated_dataset")


async def test_the_demos_island_as_a_metric_without_dimensions_is_one_row(demo) -> None:
    resp = await read(demo, {"metrics": [ORDERS, PEAK]}, ISLAND)
    assert len(resp.data) == 1
