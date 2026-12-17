"""A hop into a sibling stage reads that stage (spec: queries/multi-stage › Stages are ordered by every sibling
reference; queries/references › A query reference is anchored at its first segment, › The anchor is reached by its
only to-one path; queries/population › Inference fails closed).

Every relationship is many-to-one on ``<target>_id → id``: ``a → x``, ``a → y``, ``b → p → x``, ``b → q → y``::

    x (id, v): 1 10 | 2 20 | 3 30
    y (id, w): 1 u | 2 w
    a (id, x_id, y_id): 1 1 1 | 2 1 2 | 3 2 1 | 4 3 1
    p (id, x_id): 1 1 | 2 2
    q (id, y_id): 1 1 | 2 2
    b (id, p_id, q_id): 1 1 1 | 2 2 1 | 3 1 1

Stage ``sx`` is ``x`` by ``x.id`` with ``mv = max(x.v)``; it inherits a relationship to ``a`` and to ``p``.
"""

from __future__ import annotations

import ast
import itertools
import warnings
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import (
    UnknownReferenceError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.source_names import ossie_spelling
from slayer.engine import query_engine as query_engine_module
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.engine.stage_ordering import stage_sibling_reads

from tests._engine_helpers import seed_tables, seeded_exec_engine

DS = "test"
DIALECTS = ["sqlite", "duckdb"]
_INT, _TEXT = DataType.INTEGER, DataType.STRING

_TABLES: dict[str, tuple[str, list[tuple[Any, ...]]]] = {
    "x": ("id INTEGER, v INTEGER", [(1, 10), (2, 20), (3, 30)]),
    "y": ("id INTEGER, w TEXT", [(1, "u"), (2, "w")]),
    "a": ("id INTEGER, x_id INTEGER, y_id INTEGER", [(1, 1, 1), (2, 1, 2), (3, 2, 1), (4, 3, 1)]),
    "p": ("id INTEGER, x_id INTEGER", [(1, 1), (2, 2)]),
    "q": ("id INTEGER, y_id INTEGER", [(1, 1), (2, 2)]),
    "b": ("id INTEGER, p_id INTEGER, q_id INTEGER", [(1, 1, 1), (2, 2, 1), (3, 1, 1)]),
}

#: ``max(a.sx.mv)`` per ``a.y_id``.
MV_BY_Y = {(1, 30), (2, 10)}
#: ``count(a.*)`` per ``a.sx.mv``.
A_ROWS_BY_MV = {(10, 2), (20, 1), (30, 1)}
#: ``count_distinct(<sx.mv>-<y.w>)`` over the rows of each dataset the source can be read from.
PAIRS = {"a": 4, "b": 2}


def _dataset(name: str, columns: list[tuple[str, DataType]], *targets: str) -> SlayerDataset:
    return SlayerDataset(
        name=name, data_source=DS, source=ossie_spelling(name, read=None), primary_key=[n for n, _ in columns if n == "id"],
        fields=[DatasetField(name=n, datatype=t) for n, t in columns],
        relationships=[DatasetRelationship(to=t, from_columns=[f"{t}_id"], to_columns=["id"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE) for t in targets],
    )


def _datasets() -> list[SlayerDataset]:
    return [
        _dataset("x", [("id", _INT), ("v", _INT)]),
        _dataset("y", [("id", _INT), ("w", _TEXT)]),
        _dataset("a", [("id", _INT), ("x_id", _INT), ("y_id", _INT)], "x", "y"),
        _dataset("p", [("id", _INT), ("x_id", _INT)], "x"),
        _dataset("q", [("id", _INT), ("y_id", _INT)], "y"),
        _dataset("b", [("id", _INT), ("p_id", _INT), ("q_id", _INT)], "p", "q"),
    ]


def _seed(db_path: str) -> None:
    seed_tables(db_path, _TABLES)


@asynccontextmanager
async def hop_engine(dialect: str, *extra: SlayerDataset) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=dialect, seed=_seed, datasets=[*_datasets(), *extra]) as (engine, _db):
        yield engine


def q(**fields: Any) -> SlayerQuery:
    return SlayerQuery.model_validate(fields)


def m(expr: str, alias: str = "v") -> dict:
    return {"metric": expr, "alias": alias}


def sx(name: str = "sx") -> SlayerQuery:
    return q(name=name, population="x", dimensions=["x.id"], metrics=[m("max(x.v)", "mv")])


def over_a(**fields: Any) -> SlayerQuery:
    return q(population="a", **fields)


def by_y(expr: str = "max(a.sx.mv)", **fields: Any) -> SlayerQuery:
    """``a`` by ``a.y_id`` with ``mx = <expr>``."""
    return q(dimensions=["a.y_id"], metrics=[m(expr, "mx")], **{"population": "a", **fields})


def table(resp: SlayerResponse, *keys: str) -> set[tuple]:
    return {tuple(row[k] for k in keys) for row in resp.data}


async def run(engine: SlayerQueryEngine, queries: Any) -> SlayerResponse:
    """Execute, ignoring the associated-grain warning a metric beside an unattributable dimension raises."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        return await engine.execute(queries)


async def _outcome(engine: SlayerQueryEngine, queries: Any) -> tuple[Any, ...]:
    """``queries``' population and rows, or the error it raises."""
    try:
        resp = await run(engine, queries)
    except Exception as exc:
        return type(exc), str(exc)
    return resp.population, sorted(tuple(sorted(row.items())) for row in resp.data)


async def named_spellings(engine: SlayerQueryEngine, queries: list[SlayerQuery | dict]) -> list[str]:
    """The spellings the ambiguity refusing ``queries`` names."""
    with pytest.raises(UnresolvableDimensionRelationshipError) as refused:
        await engine.execute(queries)
    reason = refused.value.reason or ""
    listed = reason.rpartition("read it from one: ")[2].rstrip(".")
    return list(ast.literal_eval(f"[{listed}]"))


def read_from(spelling: str) -> str:
    """The dataset or stage ``spelling`` reads its references from."""
    (anchor,) = {name for name in ("sa", "a", "b") if f"({name}." in spelling}
    return anchor


class TestAmbiguitySpellingsExecute:
    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_every_spelling_an_ambiguity_names_executes(self, dialect: str) -> None:
        refused = over_a(metrics=[m("count_distinct(sx.mv || '-' || y.w)")])
        async with hop_engine(dialect) as engine:
            spellings = await named_spellings(engine, [sx(), refused])
            got = {read_from(s): table(await run(engine, [sx(), over_a(metrics=[m(f"count_distinct({s})")])]), "v")
                   for s in spellings}
        assert got == {name: {(n,)} for name, n in PAIRS.items()}

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_stage_among_the_tied_candidates(self, dialect: str) -> None:
        # `sa` keeps `a`'s rows and keys, and declares its own relationship to `sx`.
        sa = q(name="sa", population="a", dimensions=["a.id", "a.x_id", "a.y_id"], metrics=[m("count(a.*)", "n")],
               extensions=[{"dataset": "a", "relationships": [
                   {"to": "sx", "from_columns": ["x_id"], "to_columns": ["id"]}]}])
        refused = q(population="sa", metrics=[m("count_distinct(sx.mv || '-' || y.w)")])
        async with hop_engine(dialect) as engine:
            spellings = await named_spellings(engine, [sx(), sa, refused])
            got = {read_from(s): table(await run(engine, [sx(), sa, q(population="sa", metrics=[
                m(f"count_distinct({s})")])]), "v") for s in spellings}
        assert got == {"sa": {(4,)}, "a": {(4,)}, "b": {(2,)}}


def _beside(query: dict, *, beside: bool) -> SlayerQuery:
    """``query`` over ``a``, with a metric anchored at ``sx`` when ``beside``."""
    metrics = [*query.get("metrics", []), *([m("max(sx.mv)", "other")] if beside else [])]
    return over_a(**{**query, "metrics": metrics})


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("beside", [False, True], ids=["alone", "beside-a-stage-anchor"])
class TestHopInEveryPosition:
    async def test_as_a_metric_argument(self, dialect: str, beside: bool) -> None:
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [sx(), _beside({"metrics": [m("max(a.sx.mv)")]}, beside=beside)])
        assert table(resp, "v") == {(30,)}

    async def test_as_a_dimension(self, dialect: str, beside: bool) -> None:
        query = {"dimensions": ["a.sx.mv"], "metrics": [m("count(a.*)")]}
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [sx(), _beside(query, beside=beside)])
        assert table(resp, "a.sx.mv", "v") == A_ROWS_BY_MV

    async def test_in_a_filter(self, dialect: str, beside: bool) -> None:
        query = {"filter": ["a.sx.mv > 10"], "metrics": [m("count(a.*)")]}
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [sx(), _beside(query, beside=beside)])
        assert table(resp, "v") == {(2,)}

    async def test_a_hop_follows_the_identifier_case_rule(self, dialect: str, beside: bool) -> None:
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [sx(), _beside({"metrics": [m("max(a.SX.mv)")]}, beside=beside)])
        assert table(resp, "v") == {(30,)}


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("beside", [False, True], ids=["alone", "beside-a-stage-anchor"])
class TestRelationshipPrecedesSameNamedStage:
    """A stage named like the dataset a relationship of the hop's source reaches."""

    @pytest.mark.parametrize("hop", ["a.y.w", "a.Y.w"])
    async def test_the_hop_reads_the_dataset(self, dialect: str, beside: bool, hop: str) -> None:
        metrics = [m(f"max({hop})"), *([m("max(y.mv)", "other")] if beside else [])]
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [sx("y"), over_a(metrics=metrics)])
        assert table(resp, "v") == {("w",)}

    async def test_a_stage_column_is_no_field_of_the_dataset(self, dialect: str, beside: bool) -> None:
        metrics = [m("max(a.y.mv)"), *([m("max(y.mv)", "other")] if beside else [])]
        queries = [sx("y"), over_a(metrics=metrics)]
        async with hop_engine(dialect) as engine:
            with pytest.raises(UnknownReferenceError) as refused:
                await run(engine, queries)
        assert refused.value.scope_summary == "dataset 'y'"

    async def test_a_reverse_walked_relationship_precedes_the_stage(self, dialect: str, beside: bool) -> None:
        # Dataset `a` has four rows, the stage `a` three.
        metrics = [m("count(x.a.id)"), *([m("max(a.mv)", "other")] if beside else [])]
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [sx("a"), q(population="x", metrics=metrics)])
        assert table(resp, "v") == {(4,)}


def _over_r() -> SlayerQuery:
    return q(population="r", dimensions=["r.y_id"], metrics=[m("max(r.mx)", "t")])


def _keyed_and_totals() -> tuple[SlayerQuery, SlayerQuery]:
    """``totals`` and ``keyed``, both ``a`` by ``a.x_id``; ``keyed`` inherits its extension's relationship to
    ``totals``."""
    totals = q(name="totals", population="a", dimensions=["a.x_id"], metrics=[m("count(a.*)", "total")])
    keyed = q(name="keyed", population="a", dimensions=["a.x_id"], metrics=[m("max(a.y_id)", "my")],
              extensions=[{"dataset": "a", "relationships": [
                  {"to": "totals", "from_columns": ["x_id"], "to_columns": ["x_id"], "name": "totals_link"}]}])
    return totals, keyed


def _linked_to_sx() -> SlayerQuery:
    """``t2``: ``x`` by ``x.id`` with ``k = min(x.v)``, inheriting its extension's relationship to ``sx``."""
    return q(name="t2", population="x", dimensions=["x.id"], metrics=[m("min(x.v)", "k")],
             extensions=[{"dataset": "x", "relationships": [
                 {"to": "sx", "from_columns": ["id"], "to_columns": ["id"], "name": "sx_link"}]}])


class TestOrdering:
    @pytest.mark.parametrize("dialect", DIALECTS)
    @pytest.mark.parametrize("stage_first", [True, False], ids=["stage-first", "reader-first"])
    async def test_a_stage_follows_the_sibling_it_hops_into(self, dialect: str, stage_first: bool) -> None:
        stages = [sx(), by_y(name="r")]
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [*(stages if stage_first else reversed(stages)), _over_r()])
        assert table(resp, "r.y_id", "t") == MV_BY_Y

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_hop_into_a_sibling_that_reads_the_stage_is_a_cycle(self, dialect: str) -> None:
        c = q(name="c", population="a", dimensions=["a.x_id"], metrics=[m("max(a.s.m)", "mm")])
        s = q(name="s", population="c", dimensions=["c.x_id"], metrics=[m("max(c.mm)", "m")])
        queries: list[SlayerQuery | dict] = [c, s, q(population="s", metrics=[m("max(s.m)", "t")])]
        async with hop_engine(dialect) as engine:
            with pytest.raises(ValueError, match=r"Cycle in query list: stages \['c', 's'\]"):
                await engine.execute(queries)

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_hop_into_the_stage_itself_is_a_self_reference(self, dialect: str) -> None:
        s = q(name="s", population="a", dimensions=["a.x_id"], metrics=[m("max(a.s.m)", "m")])
        queries: list[SlayerQuery | dict] = [s, q(population="s", metrics=[m("max(s.m)", "t")])]
        async with hop_engine(dialect) as engine:
            with pytest.raises(ValueError, match="Stage 's' references itself"):
                await engine.execute(queries)

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_hop_into_the_root_is_refused(self, dialect: str) -> None:
        c = q(name="c", population="a", dimensions=["a.x_id"], metrics=[m("max(a.fin.t)", "mm")])
        root = q(name="fin", population="c", dimensions=["c.x_id"], metrics=[m("max(c.mm)", "t")])
        async with hop_engine(dialect) as engine:
            with pytest.raises(ValueError, match=r"'fin' is the DAG root.*Referenced by: \['c'\]"):
                await engine.execute([c, root])

    @pytest.mark.parametrize("dialect", DIALECTS)
    @pytest.mark.parametrize("totals_first", [True, False], ids=["totals-first", "keyed-first"])
    async def test_a_hop_leaving_a_stage_reads_the_sibling_it_names(self, dialect: str, totals_first: bool) -> None:
        stages = _keyed_and_totals()
        root = q(population="totals", dimensions=["totals.x_id", "totals.keyed.my"],
                 metrics=[m("sum(totals.total)", "t")])
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [*(stages if totals_first else reversed(stages)), root])
        assert table(resp, "totals.x_id", "totals.keyed.my", "t") == {(1, 2, 2), (2, 1, 1), (3, 1, 1)}

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_second_hop_is_found_once_the_first_stage_is_planned(self, dialect: str) -> None:
        stages = [sx(), _linked_to_sx()]
        root = over_a(metrics=[m("max(a.sx.t2.k)")])
        async with hop_engine(dialect) as engine:
            results = [table(await run(engine, [*supplied, root]), "v") for supplied in itertools.permutations(stages)]
        assert results == [{(30,)}, {(30,)}]

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_named_stage_follows_the_sibling_its_second_hop_reaches(self, dialect: str) -> None:
        # `r` sorts before `t2`, a read it shows only once `sx` is planned.
        stages = [sx(), _linked_to_sx(), by_y("max(a.sx.t2.k)", name="r")]
        async with hop_engine(dialect) as engine:
            results = [table(await run(engine, [*supplied, _over_r()]), "r.y_id", "t")
                       for supplied in itertools.permutations(stages)]
        assert results == [MV_BY_Y] * 6

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_every_stage_a_plan_reads_is_planned_before_it(
            self, dialect: str, monkeypatch: pytest.MonkeyPatch) -> None:
        planned: list[Any] = []
        real = query_engine_module.plan_stages

        def spy(*, queries, bundle):
            planned[:] = real(queries=queries, bundle=bundle)
            return planned

        monkeypatch.setattr(query_engine_module, "plan_stages", spy)
        async with hop_engine(dialect) as engine:
            await engine.execute([_linked_to_sx(), sx(), over_a(metrics=[m("max(a.sx.t2.k)")])], dry_run=True)
        relations = [p.stage_schema.relation_name if p.stage_schema is not None else None for p in planned]
        for position, plan in enumerate(planned):
            assert set(plan.stage_reads) <= set(relations[:position]), (relations, position, plan.stage_reads)
        assert {r.rpartition("_")[2] for r in planned[-1].stage_reads} == {"sx", "t2"}


class TestStoredQueryBackedDataset:
    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_final_stage_reads_a_private_stage_by_a_hop_alone(self, dialect: str) -> None:
        stages = [sx(), by_y()]
        stored = SlayerDataset(name="mv_by_y", data_source=DS, source_queries=stages)
        async with hop_engine(dialect, stored) as engine:
            runtime = await run(engine, stages)
            saved = await run(engine, q(population="mv_by_y", dimensions=["mv_by_y.y_id", "mv_by_y.mx"]))
        assert table(runtime, "a.y_id", "mx") == MV_BY_Y
        assert table(saved, "mv_by_y.y_id", "mv_by_y.mx") == MV_BY_Y

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_private_stage_follows_the_sibling_its_second_hop_reaches(self, dialect: str) -> None:
        stages = [sx(), _linked_to_sx(), by_y("max(a.sx.t2.k)", name="r"), _over_r()]
        stored = SlayerDataset(name="t_by_y", data_source=DS, source_queries=stages)
        async with hop_engine(dialect, stored) as engine:
            saved = await run(engine, q(population="t_by_y", dimensions=["t_by_y.y_id", "t_by_y.t"]))
        assert table(saved, "t_by_y.y_id", "t_by_y.t") == MV_BY_Y


def _a_with_relationship_sx() -> SlayerDataset:
    """``a`` with a second relationship to ``y``, named ``SX``."""
    a = next(d for d in _datasets() if d.name == "a")
    named = DatasetRelationship(name="SX", to="y", from_columns=["y_id"], to_columns=["id"],
                                cardinality=RelationshipCardinality.MANY_TO_ONE)
    return a.model_copy(update={"relationships": [*a.relationships, named]})


@asynccontextmanager
async def quoted_hop_engine(dialect: str) -> AsyncGenerator[SlayerQueryEngine]:
    datasets = [*(d for d in _datasets() if d.name != "a"), _a_with_relationship_sx()]
    async with seeded_exec_engine(dialect=dialect, seed=_seed, datasets=datasets) as (engine, _db):
        yield engine


@pytest.mark.parametrize("dialect", DIALECTS)
class TestQuotedHop:
    """A relationship ``SX`` of ``a`` beside the sibling stage ``sx``."""

    async def test_a_quoted_hop_reads_the_stage_it_spells(self, dialect: str) -> None:
        async with quoted_hop_engine(dialect) as engine:
            resp = await run(engine, [sx(), over_a(metrics=[m('max(a."sx".mv)')])])
        assert table(resp, "v") == {(30,)}

    @pytest.mark.parametrize("hop", ["a.sx.w", 'a."SX".w'])
    async def test_the_relationship_keeps_the_hop_it_spells(self, dialect: str, hop: str) -> None:
        async with quoted_hop_engine(dialect) as engine:
            resp = await run(engine, [sx(), over_a(metrics=[m(f"max({hop})")])])
        assert table(resp, "v") == {("w",)}

    async def test_a_quoted_hop_without_a_population_is_inferred(self, dialect: str) -> None:
        stage = {"dimensions": ['a."sx".mv']}
        async with quoted_hop_engine(dialect) as engine:
            inferred = await run(engine, [sx(), q(**stage)])
            named = await run(engine, [sx(), over_a(**stage)])
        assert inferred.population == named.population == "a"
        assert inferred.data == named.data

    async def test_a_quoted_dimension_hop_reads_the_stage(self, dialect: str) -> None:
        async with quoted_hop_engine(dialect) as engine:
            resp = await run(engine, [sx(), over_a(dimensions=['a."sx".mv'], metrics=[m("count(a.*)")])])
        assert {row["v"] for row in resp.data} == {2, 1}


def test_a_quoted_first_segment_anchors_at_the_dataset_it_spells() -> None:
    # Dataset `sx` has a relationship `t`; the planned stage `SX` has none, and `t` is a sibling too.
    to_y = DatasetRelationship(name="t", to="y", from_columns=["y_id"], to_columns=["id"],
                               cardinality=RelationshipCardinality.MANY_TO_ONE)
    lower = _dataset("sx", [("id", _INT), ("y_id", _INT)]).model_copy(update={"relationships": [to_y]})
    reads = stage_sibling_reads(
        query=over_a(metrics=[m('max("sx".t.w)')]), siblings={"SX", "t"},
        datasets={d.name: d for d in [*_datasets(), lower]}, stages={"SX": _dataset("SX", [("id", _INT)])},
    )
    assert "t" not in reads


@pytest.mark.parametrize("dialect", DIALECTS)
class TestPopulationLessStage:
    @pytest.mark.parametrize("stage", [
        pytest.param({"dimensions": ["a.sx.mv"]}, id="dimension"),
        pytest.param({"time_dimensions": [{"field": "a.sx.mv", "granularity": "month"}]}, id="time-dimension"),
        pytest.param({"dimensions": [{"field": "max(a.id, partition_by=[a.sx.mv])", "alias": "s"}]},
                     id="partition-key"),
    ])
    async def test_a_dimension_hop_into_a_sibling_is_inferred(self, dialect: str, stage: dict) -> None:
        # The time-dimension case fails as its twin does: `mv` is no temporal field.
        async with hop_engine(dialect) as engine:
            inferred = await _outcome(engine, [sx(), q(**stage)])
            named = await _outcome(engine, [sx(), over_a(**stage)])
        assert inferred == named

    @pytest.mark.parametrize("stage", [
        pytest.param({"dimensions": ["a.sx.mv"]}, id="hop"),
        pytest.param({"dimensions": ["a.y_id", "a.sx.mv"]}, id="hop-beside-a-field"),
        pytest.param({"dimensions": ["sx.mv", "a.y_id"]}, id="first-segment"),
    ])
    async def test_a_sibling_without_a_population_lends_its_inferred_edges(self, dialect: str, stage: dict) -> None:
        rootless = q(name="sx", dimensions=["x.id"], metrics=[m("max(x.v)", "mv")])
        async with hop_engine(dialect) as engine:
            inferred = await _outcome(engine, [rootless, q(**stage)])
            named = await _outcome(engine, [rootless, over_a(**stage)])
        assert inferred == named

    async def test_a_metric_hop_reads_the_sibling(self, dialect: str) -> None:
        async with hop_engine(dialect) as engine:
            alone = await run(engine, [sx(), q(metrics=[m("max(a.sx.mv)")])])
            grouped = await run(engine, [sx(), q(dimensions=["a.y_id"], metrics=[m("max(a.sx.mv)", "mx")])])
        assert table(alone, "v") == {(30,)}
        assert table(grouped, "a.y_id", "mx") == MV_BY_Y

    async def test_a_filter_hop_reads_the_sibling(self, dialect: str) -> None:
        stage = {"dimensions": ["a.y_id"], "filter": ["a.sx.mv > 10"]}
        async with hop_engine(dialect) as engine:
            inferred = await run(engine, [sx(), q(**stage)])
            named = await run(engine, [sx(), over_a(**stage)])
        assert table(inferred, "a.y_id") == table(named, "a.y_id") == {(1,)}

    async def test_a_named_stage_reads_the_sibling(self, dialect: str) -> None:
        reader = q(name="r", dimensions=["a.y_id"], metrics=[m("max(a.sx.mv)", "mx")])
        async with hop_engine(dialect) as engine:
            resp = await run(engine, [sx(), reader, _over_r()])
        assert table(resp, "r.y_id", "t") == MV_BY_Y
