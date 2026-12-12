"""The dimension anchor is the closest viable candidate; several closest candidates are refused (spec:
queries/population › Dimension-determined default, › Inference fails closed, › Root recommendation follows the
population rule; queries/semantics › An aggregation binds from its own anchor; queries/extensions › An extension
relationship takes part in population inference).

Repro schema (every relationship many-to-one, ``<target>_id → id``)::

    x (id, v): X1 x1 | X2 x2            y (id, w): Y1 y1 | Y2 y2
    p (id, x_id): P1 X1                 q (id, y_id): Q1 Y2
    a (id, x_id, y_id): A1 X1 Y1 | A2 X2 Y2
    b (id, p_id, q_id): B1 P1 Q1

``a → x``, ``a → y``, ``b → p → x``, ``b → q → y``: ``a`` and ``b`` each determine ``x`` and ``y``, neither the other.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import (
    PopulationErrorReason,
    PopulationInferenceError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2102_fixtures import ext, relationship_to
from tests._dev2212_fixtures import BACKENDS, DS, q, rows, run, table
from tests._engine_helpers import seeded_exec_engine

XY = ["x.v", "y.w"]
XY_TEXT = "x.v || '-' || y.w"
XY_DIM = {"field": XY_TEXT, "alias": "xy"}
XY_COUNT = {"metric": f"count_distinct({XY_TEXT})", "alias": "n"}
FROM_A = "a.x.v || '-' || a.y.w"
#: The spellings from ``a`` and ``b`` as the ambiguity names them.
SPELLED_A = "concat(concat(a.x.v, '-'), a.y.w)"
SPELLED_B = "concat(concat(b.p.x.v, '-'), b.q.y.w)"
A_PAIRS = [("x1", "y1"), ("x2", "y2")]
B_PAIRS = [("x1", "y2")]


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _s(name: str, *, pk: bool = False) -> DatasetField:
    return DatasetField(name=name, datatype=DataType.STRING, primary_key=pk)


def _to(target: str, *, cardinality: Optional[RelationshipCardinality] = RelationshipCardinality.MANY_TO_ONE,
        column: Optional[str] = None) -> DatasetRelationship:
    return DatasetRelationship(to=target, from_columns=[column or f"{target}_id"], to_columns=["id"],
                               cardinality=cardinality)


def _ds(name: str, *cols: str, rels: tuple[DatasetRelationship, ...] = (), keyed: bool = True) -> SlayerDataset:
    return SlayerDataset(name=name, sql_table=name, data_source=DS, relationships=list(rels),
                         fields=[_s("id", pk=keyed), *(_s(c) for c in cols)])


def _t(name: str, cols: tuple[str, ...], *data: tuple) -> TableSpec:
    return TableSpec(name=name, columns=[(c, "TEXT") for c in cols], rows=list(data))


REPRO_TABLES = [
    _t("x", ("id", "v"), ("X1", "x1"), ("X2", "x2")),
    _t("y", ("id", "w"), ("Y1", "y1"), ("Y2", "y2")),
    _t("p", ("id", "x_id"), ("P1", "X1")),
    _t("q", ("id", "y_id"), ("Q1", "Y2")),
    _t("a", ("id", "x_id", "y_id"), ("A1", "X1", "Y1"), ("A2", "X2", "Y2")),
    _t("b", ("id", "p_id", "q_id"), ("B1", "P1", "Q1")),
]
REPRO_DATASETS = [
    _ds("x", "v"), _ds("y", "w"),
    _ds("p", "x_id", rels=(_to("x"),)), _ds("q", "y_id", rels=(_to("y"),)),
    _ds("a", "x_id", "y_id", rels=(_to("x"), _to("y"))),
    _ds("b", "p_id", "q_id", rels=(_to("p"), _to("q"))),
]


@contextlib.asynccontextmanager
async def _engine(backend: str, tables: list[TableSpec],
                  datasets: list[SlayerDataset]) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables),
                                  datasets=datasets) as (eng, _):
        yield eng


@pytest.fixture
async def repro(backend: str):
    async with _engine(backend, REPRO_TABLES, REPRO_DATASETS) as eng:
        yield eng


def _assert_tie(err: PopulationInferenceError, *candidates: str) -> None:
    assert err.reason is PopulationErrorReason.TIE
    assert sorted(err.candidates) == sorted(candidates)


# --------------------------------------------------------------------------- #
# Two candidates neither of which determines the other leave the anchor undefined
# --------------------------------------------------------------------------- #
class TestNonComparableCandidates:
    @pytest.mark.parametrize("dimensions", [XY, [XY_DIM]], ids=["dimensions", "computed"])
    async def test_refused_naming_both(self, repro: SlayerQueryEngine, dimensions: list[Any]) -> None:
        with pytest.raises(PopulationInferenceError) as ei:
            await run(repro, dimensions=dimensions)
        _assert_tie(ei.value, "a", "b")

    @pytest.mark.parametrize(("population", "pairs"), [("a", A_PAIRS), ("b", B_PAIRS)])
    async def test_naming_the_population_answers(self, repro: SlayerQueryEngine, population: str,
                                                 pairs: list[tuple[str, str]]) -> None:
        resp = await run(repro, population=population, dimensions=XY)
        assert table(resp, "x.v", "y.w") == rows(*pairs)
        computed = await run(repro, population=population, dimensions=[XY_DIM])
        assert table(computed, "xy") == rows(*((f"{v}-{w}",) for v, w in pairs))


class TestNonComparableSourceCandidates:
    """A source whose closest candidates neither determine each other is refused under every population."""

    @pytest.mark.parametrize("population", [None, "a", "b"])
    async def test_refused_naming_both_spellings(self, repro: SlayerQueryEngine, population: Optional[str]) -> None:
        with pytest.raises(UnresolvableDimensionRelationshipError) as ei:
            await run(repro, **({"population": population} if population else {}), metrics=[XY_COUNT])
        msg = str(ei.value)
        assert SPELLED_A in msg
        assert SPELLED_B in msg
        assert msg.index(SPELLED_A) < msg.index(SPELLED_B)

    async def test_the_spelling_from_a_executes(self, repro: SlayerQueryEngine) -> None:
        resp = await run(repro, metrics=[{"metric": f"count_distinct({FROM_A})", "alias": "n"}])
        assert table(resp, "n") == rows((2,))


class TestRecommendation:
    """Two non-comparable candidates recommend no root."""

    async def test_no_root_keeps_coverage(self, repro: SlayerQueryEngine) -> None:
        rec = await repro.recommend_population(XY)
        assert rec.population is None
        assert not rec.reachable
        assert ("a", tuple(XY)) in {(c.dataset_name, tuple(sorted(c.reachable_items))) for c in rec.coverage}

    async def test_a_hint_is_honoured(self, repro: SlayerQueryEngine) -> None:
        rec = await repro.recommend_population(XY, root_hint="b")
        assert (rec.population, rec.reachable) == ("b", True)


class TestStoredUnpinnedStage:
    """A stored unpinned stage with a tie fails closed when run."""

    async def _store(self, engine: SlayerQueryEngine, name: str, stage: dict[str, Any]) -> None:
        await engine.storage.save_dataset(SlayerDataset(
            name=name, data_source=DS, source_queries=[SlayerQuery.model_validate(stage)]))

    async def test_running_it_by_name_is_refused(self, repro: SlayerQueryEngine) -> None:
        await self._store(repro, "pairs", {"dimensions": XY})
        with pytest.raises(PopulationInferenceError) as ei:
            await repro.execute("pairs")
        _assert_tie(ei.value, "a", "b")

    async def test_the_stage_naming_a_population_runs(self, repro: SlayerQueryEngine) -> None:
        await self._store(repro, "pairs_a", {"population": "a", "dimensions": XY})
        resp = await repro.execute("pairs_a")
        assert len(resp.data) == len(A_PAIRS)


# --------------------------------------------------------------------------- #
# An unknown-cardinality hop orders candidates by association
# --------------------------------------------------------------------------- #
ASSOC_TABLES = [
    _t("regions", ("id", "name"), ("R1", "North"), ("R2", "South")),
    _t("customers", ("id", "region_id"), ("C1", "R1"), ("C2", "R2")),
    _t("orders", ("id", "customers_id"), ("O1", "C1"), ("O2", "C1")),
]
ASSOC_DATASETS = [
    _ds("regions", "name"),
    _ds("customers", "region_id", keyed=False, rels=(_to("regions", column="region_id"),)),
    _ds("orders", "customers_id", rels=(_to("customers", cardinality=None),)),
]


async def test_an_unknown_hop_orders_candidates_by_association(backend: str) -> None:
    async with _engine(backend, ASSOC_TABLES, ASSOC_DATASETS) as eng:
        resp = await run(eng, dimensions=["customers.regions.name"])
    assert resp.population == "customers"
    assert table(resp, "customers.regions.name") == rows(("North",), ("South",))


# --------------------------------------------------------------------------- #
# A tie created by an extension relationship is refused
# --------------------------------------------------------------------------- #
EXT_TABLES = [
    _t("customers", ("id", "name"), ("C1", "Ann"), ("C2", "Bob")),
    _t("stores", ("id", "name"), ("S1", "Phl"), ("S2", "Chi")),
    _t("orders", ("id", "customers_id", "stores_id"), ("O1", "C1", "S1"), ("O2", "C2", "S1")),
    _t("kiosks", ("id", "stores_id"), ("K1", "S2")),
    _t("visits", ("id", "customers_id", "kiosks_id"), ("V1", "C1", "K1")),
]
EXT_DATASETS = [
    _ds("customers", "name"), _ds("stores", "name"),
    _ds("orders", "customers_id", "stores_id", rels=(_to("customers"), _to("stores"))),
    _ds("kiosks", "stores_id", rels=(_to("stores"),)),
    _ds("visits", "customers_id", "kiosks_id", rels=(_to("customers"),)),
]
#: ``visits`` reaches the stores in two hops, ``orders`` in one.
VISIT_KIOSK = ext("visits", relationships=[relationship_to("kiosks", [["kiosks_id", "id"]],
                                                           cardinality="many_to_one")])
NAMES = ["customers.name", "stores.name"]


class TestExtensionTie:
    async def test_refused_naming_both(self, backend: str) -> None:
        query = q(extensions=[VISIT_KIOSK], dimensions=NAMES)
        async with _engine(backend, EXT_TABLES, EXT_DATASETS) as eng:
            with pytest.raises(PopulationInferenceError) as ei:
                await eng.execute(query)
        _assert_tie(ei.value, "orders", "visits")

    @pytest.mark.parametrize(("population", "pairs"), [("orders", [("Ann", "Phl"), ("Bob", "Phl")]),
                                                       ("visits", [("Ann", "Chi")])])
    async def test_naming_either_runs(self, backend: str, population: str, pairs: list[tuple[str, str]]) -> None:
        async with _engine(backend, EXT_TABLES, EXT_DATASETS) as eng:
            resp = await eng.execute(q(population=population, extensions=[VISIT_KIOSK], dimensions=NAMES))
        assert table(resp, *NAMES) == rows(*pairs)

    async def test_without_the_extension_orders_anchors(self, backend: str) -> None:
        async with _engine(backend, EXT_TABLES, EXT_DATASETS) as eng:
            resp = await eng.execute(q(dimensions=NAMES))
        assert resp.population == "orders"


# --------------------------------------------------------------------------- #
# A candidate reading a dimension around the only closest one leaves the anchor undefined
# --------------------------------------------------------------------------- #
def _named(name: str, target: str, column: str, cardinality: RelationshipCardinality) -> DatasetRelationship:
    return DatasetRelationship(name=name, to=target, from_columns=[column], to_columns=["id"], cardinality=cardinality)


#: ``orders`` determines ``customers`` yet reads ``stores`` by its own relationship; the second edge to
#: ``customers`` keeps ``accounts`` from determining it. ``customer`` is many-to-one onto a unique ``customers_id``:
#: ``customers`` reads ``accounts`` to-one, by no Ossie step, so ``orders``' own edge stays its one Ossie path.
AROUND_TABLES = [
    _t("customers", ("id", "name"), ("C1", "Ann"), ("C2", "Bob")),
    _t("stores", ("id", "name"), ("S1", "Phl"), ("S2", "Chi")),
    _t("accounts", ("id", "customers_id", "referrer_id", "stores_id"), ("A1", "C1", "C2", "S1")),
    _t("orders", ("id", "customers_id", "stores_id"), ("O1", "C1", "S2"), ("O2", "C2", "S2")),
]
AROUND_DATASETS = [
    _ds("customers", "name"), _ds("stores", "name"),
    _ds("accounts", "customers_id", "referrer_id", "stores_id", rels=(
        _named("customer", "customers", "customers_id", RelationshipCardinality.MANY_TO_ONE),
        _named("referrer", "customers", "referrer_id", RelationshipCardinality.MANY_TO_ONE),
        _named("home_store", "stores", "stores_id", RelationshipCardinality.MANY_TO_ONE))),
    _ds("orders", "customers_id", "stores_id", rels=(_to("customers"), _to("stores"))),
]
AROUND_DATASETS[2].fields[1] = AROUND_DATASETS[2].fields[1].model_copy(update={"unique": True})


class TestReadingAroundTheClosest:
    async def test_refused_naming_both(self, backend: str) -> None:
        query = q(dimensions=NAMES)
        async with _engine(backend, AROUND_TABLES, AROUND_DATASETS) as eng:
            with pytest.raises(PopulationInferenceError) as ei:
                await eng.execute(query)
        _assert_tie(ei.value, "customers", "orders")

    @pytest.mark.parametrize(("population", "pairs"), [("customers", [("Ann", "Phl"), ("Bob", None)]),
                                                       ("orders", [("Ann", "Chi"), ("Bob", "Chi")])])
    async def test_naming_either_runs(self, backend: str, population: str,
                                      pairs: list[tuple[str, Optional[str]]]) -> None:
        async with _engine(backend, AROUND_TABLES, AROUND_DATASETS) as eng:
            resp = await eng.execute(q(population=population, dimensions=NAMES))
        assert table(resp, *NAMES) == rows(*pairs)

    async def test_no_root_is_recommended(self, backend: str) -> None:
        async with _engine(backend, AROUND_TABLES, AROUND_DATASETS) as eng:
            rec = await eng.recommend_population(NAMES)
        assert rec.population is None

    @pytest.mark.parametrize("candidate", ["customers", "orders"])
    async def test_the_recommendation_message_names_the_candidates(self, backend: str, candidate: str) -> None:
        async with _engine(backend, AROUND_TABLES, AROUND_DATASETS) as eng:
            rec = await eng.recommend_population(NAMES)
        assert candidate in rec.message

    async def test_an_infeasible_hint_does_not_deny_the_candidates(self, backend: str) -> None:
        async with _engine(backend, AROUND_TABLES, AROUND_DATASETS) as eng:
            rec = await eng.recommend_population(NAMES, root_hint="stores")
        assert not any("no single dataset reaches every item" in w for w in rec.warnings)
