"""A dataset filter reading a query-backed dataset reads its rows: the dataset is spliced, declared and joined."""

from __future__ import annotations

import warnings
from collections.abc import AsyncIterator, Sequence
from typing import Any

import pytest
import sqlglot
from pytest_postgresql import factories
from sqlglot import exp

import slayer.engine.query_engine as query_engine_module
from slayer.core.enums import DataType
from slayer.core.errors import (
    DatasetFilterCycleError, QueryBackedCycleError, UnresolvableDimensionRelationshipError,
)
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.sql.dialects import dialect_for_ds_type, tier1_dialects
from slayer.sql.generator import SQLGenerator
from slayer.sql.scope_check import ScopeLeakError
from tests._dev2210_fixtures import (
    BACKENDS, broken_datasets, bundle, by_id, filtered_engine, ids, loop_datasets, probe_datasets, render,
)

postgresql_proc = factories.postgresql_proc(port=None)

TIER1_DS_TYPES = tuple(min(d.ds_type_aliases) for d in tier1_dialects())
PROBES = ("probe", "probe_unproven", "probe_trusted")


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with filtered_engine(request.param, request) as eng:
        yield eng


@pytest.fixture
async def sqlite_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with filtered_engine("sqlite", request) as eng:
        yield eng


async def _run(engine: SlayerQueryEngine, body: Any) -> SlayerResponse:
    return await engine.execute(body if isinstance(body, list) else SlayerQuery.model_validate(body))


async def _ids(engine: SlayerQueryEngine, source: str) -> set[int]:
    return ids(await _run(engine, {"population": source, "dimensions": [f"{source}.id"]}), source)


def _ctes(sql: str | None, name: str) -> int:
    assert sql is not None
    return sum(1 for cte in sqlglot.parse_one(sql).find_all(exp.CTE) if cte.alias == name)


class TestFilterReadsQueryBacked:
    @pytest.mark.parametrize("source", PROBES)
    async def test_filtered_population_dimension(self, engine, source):
        assert await _ids(engine, source) == {10, 11, 12}

    @pytest.mark.parametrize("source", PROBES)
    async def test_filtered_population_measure(self, engine, source):
        resp = await _run(engine, {"population": source, "metrics": [{"metric": f"count({source}.id)", "alias": "n"}]})
        assert [int(r["n"]) for r in resp.data] == [3]

    async def test_inlined_and_association_forms(self, engine):
        inlined = await _run(engine, {"population": "probe_trusted", "dimensions": ["probe_trusted.id"]})
        association = await _run(engine, {"population": "probe_unproven", "dimensions": ["probe_unproven.id"]})
        assert ids(inlined, "probe_trusted") == ids(association, "probe_unproven") == {10, 11, 12}
        assert inlined.sql is not None
        assert association.sql is not None
        assert not list(sqlglot.parse_one(inlined.sql).find_all(exp.Exists)), inlined.sql
        assert list(sqlglot.parse_one(association.sql).find_all(exp.Exists)), association.sql

    async def test_inferred_population(self, engine):
        resp = await _run(engine, {"dimensions": ["probe.id"]})
        assert resp.population == "probe"
        assert ids(resp, "probe") == {10, 11, 12}

    async def test_stage_population(self, engine):
        resp = await _run(engine, [
            {"name": "s", "population": "probe", "dimensions": ["probe.id"]},
            {"population": "s", "metrics": [{"metric": "count(s.*)", "alias": "n"}]},
        ])
        assert [int(r["n"]) for r in resp.data] == [3]

    async def test_filtered_join_target(self, engine):
        resp = await _run(engine, {"population": "probe_parent", "dimensions": ["probe_parent.id", "probe.reason"]})
        assert by_id(resp, "probe_parent", "probe.reason") == {10: "damaged", 11: "late", 12: "damaged", 13: None}

    async def test_filtered_aggregate_home(self, engine):
        resp = await _run(engine, {"population": "orders", "dimensions": ["orders.id"], "metrics": ["count(probe.*)"]})
        assert {k: int(v) for k, v in by_id(resp, "orders", "probe._count").items()} == {1: 2, 2: 1, 3: 0, 4: 0}

    @pytest.mark.parametrize("source", ["probe_own_derived", "probe_joined_derived"])
    async def test_through_a_derived_column(self, engine, source):
        assert await _ids(engine, source) == {10, 11, 12}

    async def test_through_a_windowed_column(self, engine):
        assert await _ids(engine, "probe_win") == {10, 13}

    async def test_any_depth(self, engine):
        assert await _ids(engine, "done_big_qb") == {2, 3}
        resp = await _run(engine, {"population": "probe_deep", "dimensions": ["probe_deep.id"]})
        assert ids(resp, "probe_deep") == {12}
        assert _ctes(resp.sql, "done_big_qb") == 1
        assert _ctes(resp.sql, "big_orders_qb") == 1

    async def test_a_reachable_unread_dataset_splices_nothing(self, engine):
        resp = await _run(engine, {"population": "orders", "dimensions": ["orders.id"]})
        assert ids(resp, "orders") == {1, 2, 3, 4}
        assert _ctes(resp.sql, "done_orders_qb") == 0

    async def test_read_by_the_filter_and_the_query_is_one_relation(self, engine):
        resp = await _run(engine, {"population": "probe", "dimensions": ["probe.id", "done_orders_qb.status"]})
        assert by_id(resp, "probe", "done_orders_qb.status") == {10: "done", 11: "done", 12: "done"}
        assert _ctes(resp.sql, "done_orders_qb") == 1


class TestUnplannableQueryBacked:
    @pytest.fixture
    async def broken(self, engine) -> SlayerQueryEngine:
        for dataset in broken_datasets():
            await engine.storage.save_dataset(dataset, _validate=False)
        return engine

    async def test_an_unread_filtered_dataset_stays_inert(self, broken):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            resp = await _run(broken, {"population": "orders", "dimensions": ["orders.id"]})
        assert ids(resp, "orders") == {1, 2, 3, 4}
        assert resp.warnings == []
        assert resp.sql is not None
        assert "broken" not in resp.sql

    async def test_a_read_fails_with_the_query_backed_datasets_own_error(self, broken):
        with pytest.raises(Exception, match="no_such_dataset") as direct:
            await _ids(broken, "broken_qb")
        with pytest.raises(Exception, match="no_such_dataset") as via_filter:
            await _ids(broken, "probe_broken")
        assert type(via_filter.value) is type(direct.value)


_SHAPES: dict[str, Any] = {
    "population": {"population": "probe", "dimensions": ["probe.id"]},
    "unproven": {"population": "probe_unproven", "dimensions": ["probe_unproven.id"]},
    "trusted": {"population": "probe_trusted", "dimensions": ["probe_trusted.id"]},
    "inferred": {"dimensions": ["probe.id"]},
    "stage": [{"name": "s", "population": "probe", "dimensions": ["probe.id"]},
              {"population": "s", "metrics": [{"metric": "count(s.*)", "alias": "n"}]}],
    "join_target": {"population": "probe_parent", "dimensions": ["probe_parent.id", "probe.reason"]},
    "aggregate_home": {"population": "orders", "dimensions": ["orders.id"], "metrics": ["count(probe.*)"]},
    "own_derived": {"population": "probe_own_derived", "dimensions": ["probe_own_derived.id"]},
    "joined_derived": {"population": "probe_joined_derived", "dimensions": ["probe_joined_derived.id"]},
    "windowed": {"population": "probe_win", "dimensions": ["probe_win.id"]},
    "deep": {"population": "probe_deep", "dimensions": ["probe_deep.id"]},
    "named_too": {"population": "probe", "dimensions": ["probe.id", "done_orders_qb.status"]},
    "named_only": {"population": "returns_qb", "dimensions": ["returns_qb.id", "done_orders_qb.status"]},
}


@pytest.mark.parametrize("shape", sorted(_SHAPES))
async def test_every_declared_stage_read_is_emitted(sqlite_engine, shape, monkeypatch: pytest.MonkeyPatch) -> None:
    planned: list[Any] = []
    emitted: list[tuple[str | None, frozenset[str]]] = []
    real_plan, real_emit = query_engine_module.plan_stages, SQLGenerator._emit_relation

    def plan_spy(*, queries, bundle):
        out = real_plan(queries=queries, bundle=bundle)
        planned[:] = out
        return out

    def emit_spy(self, *, dataset, alias, bundle, windows=None):
        emitted.append((dataset.sql_table, frozenset(self._gen_stage_reads)))
        return real_emit(self, dataset=dataset, alias=alias, bundle=bundle, windows=windows)

    monkeypatch.setattr(query_engine_module, "plan_stages", plan_spy)
    monkeypatch.setattr(SQLGenerator, "_emit_relation", emit_spy)
    await _run(sqlite_engine, _SHAPES[shape])
    declared = {name for p in planned for name in p.stage_reads}
    assert declared & {"done_orders_qb", "done_big_qb"}, declared
    for p in planned:
        reads = frozenset(p.stage_reads)
        assert reads <= {t for t, under in emitted if under == reads}, (p.stage_reads, emitted)


@pytest.mark.parametrize("ds_type", TIER1_DS_TYPES)
class TestUnloadedRelationshipTarget:
    def test_refused(self, ds_type):
        with pytest.raises(UnresolvableDimensionRelationshipError) as exc:
            render({"population": "probe", "dimensions": ["probe.id"]}, dialect=ds_type)
        assert "done_orders_qb.status" in str(exc.value)

    def test_refused_by_edge_name(self, ds_type):
        named = SlayerDataset(name="named", data_source="test", source="returns", primary_key=["id"],
                              fields=[DatasetField(name=c, datatype=DataType.INTEGER) for c in ("id", "order_id")],
                              relationships=[DatasetRelationship(to="done_orders_qb", name="to_qb", from_columns=["order_id"],
                                                                 to_columns=["id"])],
                              filters=["to_qb.status = 'done'"])
        with pytest.raises(UnresolvableDimensionRelationshipError) as exc:
            _render_over(named, ds_type=ds_type)
        assert "to_qb.status" in str(exc.value)

    def test_a_qualifier_naming_no_relationship_is_unchanged(self, ds_type):
        opaque = SlayerDataset(name="opaque", data_source="test", source="returns", primary_key=["id"],
                               fields=[DatasetField(name="id", datatype=DataType.INTEGER)],
                               filters=["nonexistent.status = 'done'"])
        if ds_type == "bigquery":
            # Backticks read it as a table-qualified column; DEV-2826 will refuse it at save.
            with pytest.raises(ScopeLeakError):
                _render_over(opaque, ds_type=ds_type)
            return
        sql = _render_over(opaque, ds_type=ds_type)
        columns = [c.sql() for c in sqlglot.parse_one(sql, read=dialect_for_ds_type(ds_type).sqlglot_name).find_all(exp.Column)]
        assert any("nonexistent" in c and "status" in c for c in columns), sql


def _render_over(dataset: SlayerDataset, *, ds_type: str) -> str:
    """``dataset``'s ids rendered from a bundle holding only ``dataset``."""
    b = bundle(dataset.name, dialect=ds_type, datasets=[dataset])
    q = SlayerQuery.model_validate({"population": dataset.name, "dimensions": [f"{dataset.name}.id"]})
    return SQLGenerator(dialect=dialect_for_ds_type(ds_type)).generate_from_planned(plan_query(query=q, bundle=b), bundle=b)


async def _save(engine: SlayerQueryEngine, dataset: SlayerDataset, *, door: str) -> None:
    if door == "engine":
        await engine.save_dataset(dataset)
    else:
        await engine.storage.save_dataset(dataset)


async def _filters(engine: SlayerQueryEngine, name: str) -> list[str]:
    stored = await engine.storage.get_dataset(name, data_source="test")
    assert stored is not None
    return list(stored.filters)


@pytest.mark.parametrize("door", ["engine", "storage"])
class TestFilterCyclesThroughQueryBacked:
    async def test_a_cycle_through_a_query_backed_stage_is_refused(self, engine, door):
        unfiltered, loop_qb = loop_datasets(filters=())
        await engine.save_dataset(unfiltered)
        await engine.save_dataset(loop_qb)
        probe_loop, _ = loop_datasets()
        with pytest.raises(DatasetFilterCycleError) as exc:
            await _save(engine, probe_loop, door=door)
        assert exc.value.cycle == ["probe_loop", "loop_qb", "probe_loop"]
        assert await _filters(engine, "probe_loop") == []

    async def test_a_filterless_query_backed_dataset_closing_a_cycle_is_refused(self, engine, door):
        await engine.save_dataset(SlayerDataset(name="loop_qb", data_source="test", source_queries=[
            SlayerQuery.model_validate({"population": "returns", "dimensions": ["returns.order_id"],
                                        "metrics": [{"metric": "count(returns.id)", "alias": "n"}]})]))
        before = await engine.storage.get_dataset("loop_qb", data_source="test")
        assert before is not None
        probe_loop, loop_qb = loop_datasets()
        await engine.save_dataset(probe_loop)
        if door == "storage":  # the storage door takes a query-backed dataset with its fields inferred
            loop_qb = loop_qb.model_copy(update={"fields": before.fields})
        with pytest.raises(DatasetFilterCycleError) as exc:
            await _save(engine, loop_qb, door=door)
        assert exc.value.cycle == ["loop_qb", "probe_loop", "loop_qb"]
        assert await engine.storage.get_dataset("loop_qb", data_source="test") == before

    async def test_a_query_backed_dataset_not_reading_back_is_accepted(self, engine, door):
        (probe,) = [d for d in probe_datasets() if d.name == "probe"]
        await _save(engine, probe, door=door)
        assert await _filters(engine, "probe") == ["done_orders_qb.status = 'done'"]
        assert await _ids(engine, "probe") == {10, 11, 12}


@pytest.mark.parametrize("source", ["probe_loop", "loop_qb"])
async def test_a_stored_cycle_through_a_query_backed_dataset_fails_the_query(engine, source):
    for dataset in loop_datasets():
        await engine.storage.save_dataset(dataset, _validate=False)
    column = "order_id" if source == "loop_qb" else "id"
    with pytest.raises(DatasetFilterCycleError):
        await _run(engine, {"population": source, "dimensions": [f"{source}.{column}"]})


def _cyc(name: str, other: str, *, filters: Sequence[str] = ()) -> SlayerDataset:
    return SlayerDataset(name=name, data_source="test", filters=list(filters), source_queries=[
        SlayerQuery.model_validate({"population": other, "dimensions": [f"{other}.id"]})])


async def test_a_cycle_of_stage_reads_alone_keeps_the_query_backed_cycle_error(sqlite_engine):
    for name, other in (("cyc_a", "cyc_b"), ("cyc_b", "cyc_a")):
        await sqlite_engine.storage.save_dataset(_cyc(name, other), _validate=False)
    with pytest.raises(QueryBackedCycleError):
        await _ids(sqlite_engine, "cyc_a")


async def test_a_local_filter_on_a_cycle_of_stage_reads_keeps_the_query_backed_cycle_error(sqlite_engine):
    await sqlite_engine.storage.save_dataset(_cyc("cyc_b", "cyc_a"), _validate=False)
    await sqlite_engine.storage.save_dataset(_cyc("cyc_a", "cyc_b", filters=["id > 0"]))
    with pytest.raises(QueryBackedCycleError):
        await _ids(sqlite_engine, "cyc_a")
