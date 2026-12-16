"""A connected group no dataset determines takes its linkage as the dimension anchor (spec: queries/population › A
connected group no dataset determines is linked, Dimension-determined default, Inference fails closed, Population is
reported, Root recommendation follows the population rule, A saved query's inferred populations are pinned at save).
Seed and expected cells in ``tests/_linkage_seed.py``."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import (
    PopulationErrorReason, PopulationInferenceError, SlayerError, UnsafeRelationshipInputError,
)
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery, query_stages
from slayer.engine.population.inference import items_anchor
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev2015_fixtures import bucket_key
from tests._dev2212_fixtures import BACKENDS, rows, run, table
from tests._linkage_seed import (
    DS, LINKAGE, LINKAGE_SOURCES, LINKED, LINKED_OS, OID, OS, SID, linkage_engine,
)

SUM_OS = f"sum({OS})"
SPINE = "time_spine.timestamp"


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _m(metric: str, alias: str = "v") -> dict[str, str]:
    return {"metric": metric, "alias": alias}


async def _scalar(eng: SlayerQueryEngine, metric: str, **kw: Any) -> Any:
    (row,) = (await run(eng, metrics=[_m(metric)], **kw)).data
    return row["v"]


def _linked_values(resp: SlayerResponse, sid: str = SID) -> list[tuple]:
    return table(resp, OID, sid, "v")


LINKED_ROWS = rows(*((o, s, v) for (o, s), v in LINKED_OS.items()))


# --------------------------------------------------------------------------- #
# The seed
# --------------------------------------------------------------------------- #
async def test_the_seed_runs_under_a_named_population(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, population="items", dimensions=[OID, SID], metrics=[_m(OS)])
    assert set(LINKED_ROWS) <= set(_linked_values(resp))


# --------------------------------------------------------------------------- #
# A connected group no dataset determines is linked
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("population", [None, "items", "orders"])
async def test_a_reaggregation_over_a_linked_grain_executes_under_every_population(
        backend: str, population: Optional[str]) -> None:
    async with linkage_engine(backend) as eng:
        assert await _scalar(eng, SUM_OS, **({"population": population} if population else {})) == 25


async def test_a_combination_over_a_linked_grain_supplies_the_linked_cells(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], metrics=[_m(OS)])
    assert _linked_values(resp) == LINKED_ROWS
    assert (resp.population, resp.population_inferred, resp.row_sources) == (LINKAGE, True, LINKAGE_SOURCES)


async def test_linked_dimensions_with_no_metrics(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        ids = await run(eng, dimensions=[OID, SID])
        names = await run(eng, dimensions=[OID, "supplies.name"])
    assert table(ids, OID, SID) == rows(*LINKED)
    assert table(names, OID, "supplies.name") == rows(("O1", "flour"), ("O1", "salt"), ("O1", None), ("O2", None))


@pytest.mark.parametrize("metric", [None, OS])
async def test_a_reader_row_partly_linked_adds_no_cell(backend: str, metric: Optional[str]) -> None:
    # O2's item I6 links no supply: the inner join drops that branch, so no (O2, NULL) cell.
    async with linkage_engine(backend, orphan=True) as eng:
        resp = await run(eng, dimensions=[OID, SID], **({"metrics": [_m(metric)]} if metric else {}))
    assert table(resp, OID, SID) == rows(*LINKED)


async def test_a_connected_group_no_dataset_determines_is_linked(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID])
    assert resp.population == LINKAGE
    assert table(resp, OID, SID) == rows(*LINKED)


# --------------------------------------------------------------------------- #
# Every position
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("metric", "expected"), [(f"max({OS})", 10), (f"count({OS})", 4)])
async def test_a_linked_grain_under_another_reaggregation(backend: str, metric: str, expected: int) -> None:
    async with linkage_engine(backend) as eng:
        assert await _scalar(eng, metric) == expected


async def test_a_linked_grain_reaggregated_at_its_own_grain(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], metrics=[_m(f"sum({OS}, partition_by=[{OID}, {SID}])")])
    assert _linked_values(resp) == LINKED_ROWS


async def test_a_linked_combination_as_a_filter(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], metrics=[_m(OS)], filters=[f"{OS} > 5"])
    assert _linked_values(resp) == rows(("O1", "S2", 6), ("O1", "S3", 10))


async def test_a_linked_combination_as_an_order_key(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], metrics=[_m(OS)], order=[{"field": OS, "direction": "desc"}])
    assert [(r[OID], r[SID]) for r in resp.data] == [("O1", "S3"), ("O1", "S2"), ("O2", "S3"), ("O1", "S1")]


SIZE = {"field": f"case when {OS} >= 6 then 'big' else 'small' end", "alias": "size"}


@pytest.mark.parametrize(("metric", "expected"), [
    # Counted over the linked cells, never from a single home: the unlinked S4 and O3, O4 are in no row.
    ("count(supplies.*)", rows(("big", 2), ("small", 2))),
    ("count(orders.*)", rows(("big", 1), ("small", 2))),
    ("count(products.*)", rows(("big", 2), ("small", 2))),
    ("sum(supplies.cost)", rows(("big", 8), ("small", 7))),
])
async def test_a_linked_combination_in_a_computed_dimension(backend: str, metric: str, expected: list) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[SIZE], metrics=[_m(metric, "n")])
    assert table(resp, "size", "n") == expected


async def test_a_linked_computed_dimension_beside_a_member(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[SIZE, OID], metrics=[_m("count(supplies.*)", "n")])
    assert table(resp, "size", OID, "n") == rows(("big", "O1", 2), ("small", "O1", 1), ("small", "O2", 1))


async def test_a_linked_computed_dimension_on_the_spine(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[SIZE], metrics=[_m("count(orders.*)", "n")],
                         time_dimensions=[{"dimension": SPINE, "granularity": "month"}],
                         filters=[f"{SPINE} >= '2025-01-01'", f"{SPINE} < '2025-04-01'"])
    # O3 and O4 link no supply.
    assert [(r["size"], str(r[SPINE])[:7], r["n"]) for r in sorted(resp.data, key=lambda r: (r["size"], str(r[SPINE])))] \
        == [("big", "2025-01", 1), ("big", "2025-02", 0), ("big", "2025-03", 0),
            ("small", "2025-01", 1), ("small", "2025-02", 1), ("small", "2025-03", 0)]


@pytest.mark.parametrize("population", ["items", "orders", "supplies"])
async def test_a_named_population_keeps_refusing_the_computed_dimension(backend: str, population: str) -> None:
    metrics = [_m("count(supplies.*)", "n")]
    async with linkage_engine(backend) as eng:
        with pytest.raises(UnsafeRelationshipInputError):
            await run(eng, population=population, dimensions=[SIZE], metrics=metrics)


@pytest.mark.parametrize("population", [None, "items"])
async def test_a_row_level_combination_on_a_linked_grain_stays_refused(backend: str, population: Optional[str]) -> None:
    query = {"dimensions": [{"field": "case when supplies.cost > 2 then orders.id end", "alias": "d"}],
             "metrics": [_m("count(supplies.*)", "n")], **({"population": population} if population else {})}
    async with linkage_engine(backend) as eng:
        with pytest.raises(UnsafeRelationshipInputError) as ei:
            await run(eng, **query)
    for name in ("orders.id", "supplies.cost"):
        assert name in str(ei.value), str(ei.value)


async def test_a_field_with_one_home_combines_with_a_linked_combination(backend: str) -> None:
    field = {"field": f"case when {OS} >= 6 then orders.id else 'small' end", "alias": "d"}
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[field], metrics=[_m("count(supplies.*)", "n")])
    assert table(resp, "d", "n") == rows(("O1", 2), ("small", 2))


# --------------------------------------------------------------------------- #
# Filters
# --------------------------------------------------------------------------- #
async def test_a_field_filter_restricts_a_linkage_by_association(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], filters=["products.sku <> 'A'"])
    assert table(resp, OID, SID) == rows(("O1", "S3"), ("O2", "S3"))


async def test_a_model_filter_on_a_path_dataset_restricts_a_linkage(backend: str) -> None:
    async with linkage_engine(backend, products_filters=("sku <> 'A'",)) as eng:
        resp = await run(eng, dimensions=[OID, SID])
    assert table(resp, OID, SID) == rows(("O1", "S3"), ("O2", "S3"))


async def test_a_member_filter_keeps_exactly_its_cells(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], metrics=[_m(OS)], filters=[f"{OID} = 'O1'"])
    assert _linked_values(resp) == [r for r in LINKED_ROWS if r[0] == "O1"]


# --------------------------------------------------------------------------- #
# Ambiguous linkage and explicit routes
# --------------------------------------------------------------------------- #
def _assert_ambiguous_linkage(error: PopulationInferenceError) -> None:
    assert error.reason is PopulationErrorReason.AMBIGUOUS_LINKAGE
    text = str(error)
    for dataset in ("items", "products", "stores"):
        assert dataset in text, text


@pytest.mark.parametrize("query", [
    {"dimensions": [OID, SID]},
    {"metrics": [_m(SUM_OS)]},
], ids=["dimensions", "reaggregation"])
async def test_members_linked_by_two_join_paths_fail_closed(backend: str, query: dict) -> None:
    async with linkage_engine(backend, store=True) as eng:
        with pytest.raises(PopulationInferenceError) as ei:
            await run(eng, **query)
    _assert_ambiguous_linkage(ei.value)


async def test_an_ambiguous_linkage_lists_its_paths_and_advises(backend: str) -> None:
    async with linkage_engine(backend, store=True) as eng:
        with pytest.raises(PopulationInferenceError) as ei:
            await run(eng, dimensions=[OID, SID])
    _assert_ambiguous_linkage(ei.value)
    assert "route" in str(ei.value)
    assert "`population`" not in str(ei.value)


async def test_an_explicit_route_fixes_a_members_path(backend: str) -> None:
    routed = "orders.items.products.supplies.id"
    async with linkage_engine(backend, store=True) as eng:
        resp = await run(eng, dimensions=[OID, routed])
    assert table(resp, OID, routed) == rows(*LINKED)


async def test_two_relationships_to_one_dataset_make_a_linkage_ambiguous(backend: str) -> None:
    async with linkage_engine(backend, gift=True) as eng:
        with pytest.raises(PopulationInferenceError) as ei:
            await run(eng, dimensions=[OID, SID])
    assert ei.value.reason is PopulationErrorReason.AMBIGUOUS_LINKAGE
    assert "gift" in str(ei.value)
    assert "products" in str(ei.value)


async def test_a_route_through_a_named_relationship_joins_under_its_alias(backend: str) -> None:
    routed = "orders.items.gift.supplies.id"
    async with linkage_engine(backend, gift=True) as eng:
        resp = await run(eng, dimensions=[OID, routed])
    assert table(resp, OID, routed) == rows(*LINKED)
    assert resp.sql is not None
    aliases = {t.alias_or_name for t in sqlglot.parse_one(resp.sql).find_all(exp.Table) if t.name == "products"}
    assert any("gift" in alias for alias in aliases), resp.sql


MAIN_SID, GIFT_SID = "orders.items.main.supplies.id", "orders.items.gift.supplies.id"


async def test_one_relationship_under_two_aliases_is_two_occurrences(backend: str) -> None:
    # products → supplies is reached under `main` and under `gift`: two occurrences, one tree.
    async with linkage_engine(backend, gift=True, main=True) as eng:
        resp = await run(eng, dimensions=[OID, MAIN_SID, GIFT_SID])
    assert table(resp, OID, MAIN_SID, GIFT_SID) == rows(
        ("O1", "S1", "S1"), ("O1", "S1", "S2"), ("O1", "S2", "S1"), ("O1", "S2", "S2"), ("O1", "S3", "S3"),
        ("O2", "S3", "S3"))


async def test_an_order_key_read_off_the_linkage_is_refused(backend: str) -> None:
    key = {"field": "orders.items.gift.supplies.cost - orders.items.main.supplies.cost", "direction": "desc"}
    async with linkage_engine(backend, gift=True, main=True) as eng:
        with pytest.raises(UnsafeRelationshipInputError):
            await run(eng, dimensions=[OID, MAIN_SID], order=[key])


def test_unnamed_relationships_on_equal_keys_are_distinct_occurrences() -> None:
    def rel(to: str) -> DatasetRelationship:
        return DatasetRelationship(to=to, from_columns=["id"], to_columns=["a_id"],
                                   cardinality=RelationshipCardinality.ONE_TO_MANY)

    def ds(name: str, *fields: str, relationships: tuple[DatasetRelationship, ...] = ()) -> SlayerDataset:
        return SlayerDataset(name=name, sql_table=name, data_source=DS, relationships=list(relationships),
                             fields=[DatasetField(name=f, datatype=DataType.STRING, primary_key=f == "id")
                                     for f in ("id", *fields)])

    by_name = {d.name: d for d in (ds("a", relationships=(rel("b"), rel("c"))),
                                   ds("b", "a_id", "label"), ds("c", "a_id", "label"))}
    found = items_anchor(["a.id", "b.label", "c.label"], datasets_by_name=by_name)
    assert found.error is None
    assert [linkage.datasets for linkage in found.linkages] == [("a", "b", "c")]


# --------------------------------------------------------------------------- #
# Products and the spine
# --------------------------------------------------------------------------- #
async def test_a_linkage_is_one_factor_of_a_product(backend: str) -> None:
    async with linkage_engine(backend, ticket=True) as eng:
        resp = await run(eng, dimensions=[OID, SID, "tickets.priority"])
    assert table(resp, OID, SID, "tickets.priority") == rows(
        *((o, s, p) for o, s in LINKED for p in ("high", "low")))
    assert resp.population == f"({LINKAGE}) × tickets"
    assert resp.row_sources == [*LINKAGE_SOURCES, "tickets"]


async def test_a_linkage_over_the_time_spine(backend: str) -> None:
    month = {"field": SPINE, "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], time_dimensions=[month])
    got = sorted((r[OID], r[SID], bucket_key(r[SPINE])) for r in resp.data)
    assert got == sorted((o, s, k) for o, s in LINKED for k in ("2025-01", "2025-02"))
    assert resp.population == f"time_spine × ({LINKAGE})"


# --------------------------------------------------------------------------- #
# Modes and raw rows
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("mode", ["associate", "error", "broadcast"])
async def test_the_modes_govern_aggregates_not_the_linkage(backend: str, mode: str) -> None:
    async with linkage_engine(backend) as eng:
        assert await _scalar(eng, SUM_OS, to_many_handling=mode) == 25


async def test_error_mode_reads_a_linkage(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], to_many_handling="error")
    assert table(resp, OID, SID) == rows(*LINKED)


async def test_error_mode_refuses_an_unattributable_aggregate_over_a_linkage(backend: str) -> None:
    metrics = [_m("count(items.*)", "n")]
    async with linkage_engine(backend) as eng:
        with pytest.raises(SlayerError) as ei:
            await run(eng, dimensions=[OID, SID], metrics=metrics, to_many_handling="error")
    assert not isinstance(ei.value, PopulationInferenceError), ei.value
    assert "unattributable" in str(ei.value)
    assert SID in str(ei.value)


async def test_raw_rows_never_link(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        with pytest.raises(PopulationInferenceError):
            await run(eng, dimensions=[OID, SID], distinct_dimension_values=False)


# --------------------------------------------------------------------------- #
# Measures and stages
# --------------------------------------------------------------------------- #
async def test_adding_a_measure_keeps_the_linked_rows(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], metrics=[_m(OS), _m("count(supplies.*)", "n")])
    got = {(r[OID], r[SID]): r["v"] for r in resp.data}
    assert set(LINKED_OS) <= set(got)
    assert {k: float(got[k]) for k in LINKED_OS} == LINKED_OS


async def test_a_reaggregation_beside_another_measure(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, metrics=[_m(SUM_OS), _m("count(items.*)", "n")])
    assert [r["v"] for r in resp.data] == [25]


async def test_a_linked_stage_feeds_a_main_query(backend: str) -> None:
    stage = SlayerQuery.model_validate({"name": "pairs", "dimensions": [OID, SID], "metrics": [_m(OS)]})
    main = SlayerQuery.model_validate({"population": "pairs",
                                       "metrics": [_m("sum(pairs.v)", "total"), _m("count(*)", "n")]})
    async with linkage_engine(backend) as eng:
        resp = await eng.execute([stage, main])
    assert table(resp, "total", "n") == rows((25, 4))


# --------------------------------------------------------------------------- #
# Recommendation and save pinning
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("hint", [None, "items"])
async def test_linked_items_recommend_no_root(hint: Optional[str]) -> None:
    async with linkage_engine("sqlite") as eng:
        rec = await eng.recommend_population([OID, SID], data_source=DS, root_hint=hint)
    assert rec.population is None
    assert rec.coverage
    assert any(LINKAGE in w for w in rec.warnings), rec.warnings
    assert any(w.startswith("root_hint 'items'") for w in rec.warnings) is (hint is not None), rec.warnings


async def test_a_linked_stage_is_stored_unpinned(backend: str) -> None:
    async with linkage_engine(backend) as eng:
        await eng.create_dataset_from_query(query={"dimensions": [OID, SID], "metrics": [_m(OS)]}, name="pairs")
        model = await eng.storage.get_dataset("pairs")
        assert model is not None
        (stored,) = query_stages(model.source_queries or [])
        resp = await eng.execute("pairs")
    assert stored.population is None
    assert _linked_values(resp) == LINKED_ROWS


# --------------------------------------------------------------------------- #
# The Jaffle Shop demo against its SQL oracle
# --------------------------------------------------------------------------- #
ORACLE = """
WITH pr AS (SELECT DISTINCT i.order_id AS o, s.id AS s FROM items i JOIN supplies s ON s.sku = i.sku),
oi AS (SELECT order_id AS o, COUNT(*) AS n FROM items GROUP BY 1),
sc AS (SELECT id AS s, SUM(cost) AS c FROM supplies GROUP BY 1)
SELECT COUNT(*), SUM(oi.n * sc.c) FROM pr JOIN oi ON oi.o = pr.o JOIN sc ON sc.s = pr.s
"""


async def test_the_demos_linked_orders_and_supplies_match_the_oracle(
        doc_demo_storage: YAMLStorage, shared_demo_duckdb: str, tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    copy = str(tmp_path / "oracle.duckdb")
    shutil.copy2(shared_demo_duckdb, copy)
    with duckdb.connect(copy, read_only=True) as con:
        count, total = con.execute(ORACLE).fetchone()
    eng = SlayerQueryEngine(storage=doc_demo_storage)
    try:
        for population in (None, "items", "orders"):
            assert float(await _scalar(eng, SUM_OS, **({"population": population} if population else {}))) == (
                pytest.approx(float(total)))
        pairs = await run(eng, dimensions=[OID, SID], metrics=[_m(OS)])
    finally:
        await eng.aclose()
        eng.close()
    assert len(pairs.data) == count
    assert sum(float(r["v"]) for r in pairs.data) == pytest.approx(float(total))
