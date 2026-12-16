"""A dataset's ``filters`` define its rows: every read of the dataset sees only its passing rows, restricted before any join."""

from __future__ import annotations

import gc
from collections.abc import AsyncIterator
from typing import Any

import pytest
import sqlglot
from pytest_postgresql import factories
from sqlglot import exp

from slayer.core.query import SlayerQuery
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.sql.generator import SQLGenerator
from tests._dev2120_fixtures import contractors_engine, contractors_dataset
from tests._dev2210_fixtures import BACKENDS, bundle, by_id, filtered_engine, ids, seeded_file, table_datasets
from tests._law_harness import raw_rows
from tests._trusted import trusting_all

postgresql_proc = factories.postgresql_proc(port=None)

JAN_MAR = ["2024-01-01", "2024-03-31"]


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with filtered_engine(request.param, request) as eng:
        yield eng


@pytest.mark.filterwarnings("error::ResourceWarning", "error::pytest.PytestUnraisableExceptionWarning")
async def test_postgres_engine_closes_its_connections(request: pytest.FixtureRequest) -> None:
    async with filtered_engine("postgres", request) as eng:
        assert await _ids(eng, source="orders") == {1, 2, 3, 4}
    gc.collect()


async def _run(engine: SlayerQueryEngine, **body: Any) -> SlayerResponse:
    return await engine.execute(SlayerQuery.model_validate(body))


async def _ids(engine: SlayerQueryEngine, *, source: str, filters: list[str] | None = None) -> set[int]:
    return ids(await _run(engine, population=source, dimensions=[f"{source}.id"], filters=filters or []), source)


def _month(value: Any) -> str:
    return str(value)[:7]


def _per_month(resp: SlayerResponse, *names: str, source: str = "done_orders") -> dict[str, tuple]:
    got = {_month(r[f"{source}.ordered_at"]): tuple(r[n] for n in names) for r in resp.data}
    assert len(got) == len(resp.data), resp.data
    return got


class TestJoinTargetReadsFilteredRows:
    async def test_pushed_down_filter(self, engine):
        assert await _ids(engine, source="orders", filters=["late_returns.id is not null"]) == {1}

    async def test_pushed_down_anti_join(self, engine):
        assert await _ids(engine, source="orders", filters=["late_returns.id is null"]) == {2, 3, 4}

    async def test_null_extended_pushdown(self, engine):
        assert await _ids(engine, source="orders", filters=["late_returns.id is null or orders.amount > 350"]) == {2, 3, 4}

    async def test_pushdown_under_aggregation(self, engine):
        resp = await _run(engine, population="orders", dimensions=["orders.status"],
                          metrics=[{"metric": "count(orders.*)", "alias": "n"}], filters=["late_returns.id is null"])
        assert {r["orders.status"]: int(r["n"]) for r in resp.data} == {"done": 2, "open": 1}

    async def test_stage_source(self, engine):
        resp = await engine.execute([
            {"name": "s", "population": "done_orders", "dimensions": ["done_orders.id"]},
            {"population": "s", "dimensions": ["s.id"]},
        ])
        assert ids(resp, "s") == {1, 2, 3}

    async def test_to_one_dimension_null_extends(self, engine):
        resp = await _run(engine, population="returns", dimensions=["returns.id", "done_orders.status"])
        assert by_id(resp, "returns", "done_orders.status") == {10: "done", 11: "done", 12: "done", 13: None}

    async def test_to_one_null_test_keeps_outer_rows(self, engine):
        assert await _ids(engine, source="returns", filters=["done_orders.id is null"]) == {13}

    async def test_cross_model_aggregate(self, engine):
        resp = await _run(engine, population="orders", dimensions=["orders.id"], metrics=["count(late_returns.*)"])
        assert {k: int(v) for k, v in by_id(resp, "orders", "late_returns._count").items()} == {1: 1, 2: 0, 3: 0, 4: 0}

    async def test_inner_join_drops_filtered_out_target(self, engine):
        resp = await _run(engine, population="returns_inner", dimensions=["returns_inner.id", "done_orders.status"])
        assert by_id(resp, "returns_inner", "done_orders.status") == {10: "done", 11: "done", 12: "done"}

    @pytest.mark.parametrize("target", ["done_orders_sql", "done_orders_qb"])
    async def test_sql_and_query_backed_targets(self, engine, target):
        source = {"done_orders_sql": "returns_sql", "done_orders_qb": "returns_qb"}[target]
        resp = await _run(engine, population=source, dimensions=[f"{source}.id", f"{target}.status"])
        assert by_id(resp, source, f"{target}.status") == {10: "done", 11: "done", 12: "done", 13: None}

    async def test_filter_reads_joined_models_filtered_rows(self, engine):
        assert await _ids(engine, source="returns_of_done") == {10, 11, 12}

    async def test_derived_column_reads_joined_models_filtered_rows(self, engine):
        resp = await _run(engine, population="returns", dimensions=["returns.id", "returns.done_status"])
        assert by_id(resp, "returns", "done_status") == {10: "done", 11: "done", 12: "done", 13: None}


class TestUnrelatedDatasetReadsFilteredRows:
    async def test_filtered_model_as_the_unrelated_side(self, engine):
        resp = await _run(engine, population="carriers", metrics=[{"metric": "count(done_orders.id)", "alias": "n"}])
        assert [int(r["n"]) for r in resp.data] == [3]

    async def test_filtered_model_as_the_population_side(self, engine):
        resp = await _run(engine, population="done_orders", metrics=[
            {"metric": "count(done_orders.*)", "alias": "n"}, {"metric": "count(carriers.id)", "alias": "s"},
        ])
        assert [(int(r["n"]), int(r["s"])) for r in resp.data] == [(3, 2)]


class TestFilteredRoot:
    async def test_dimension(self, engine):
        assert await _ids(engine, source="done_orders") == {1, 2, 3}

    async def test_measure(self, engine):
        resp = await _run(engine, population="done_orders", metrics=[{"metric": "sum(done_orders.amount)", "alias": "s"}])
        assert [int(r["s"]) for r in resp.data] == [600]

    async def test_isolated_aggregate(self, engine):
        # The returns home reads no done_orders row: every return counts.
        resp = await _run(engine, population="done_orders", metrics=[{"metric": "count(returns.*)", "alias": "n"}])
        assert [int(r["n"]) for r in resp.data] == [4]

    async def test_isolated_aggregate_grouped_by_the_root_reads_its_filtered_rows(self, engine):
        resp = await _run(engine, population="done_orders", dimensions=["done_orders.id"],
                          metrics=[{"metric": "count(returns.*)", "alias": "n"}])
        assert {int(r["done_orders.id"]): int(r["n"]) for r in resp.data} == {1: 2, 2: 1, 3: 0}

    async def test_aggregate_off_the_roots_paths_counts_every_home_row(self, engine):
        resp = await _run(engine, population="done_orders", metrics=[{"metric": "count(shipments.id)", "alias": "n"}])
        assert [int(r["n"]) for r in resp.data] == [4]

    async def test_windowed_aggregate(self, engine):
        resp = await _run(
            engine, population="done_orders",
            time_dimensions=[{"field": "done_orders.ordered_at", "granularity": "month"}],
            metrics=[{"metric": "sum(done_orders.amount, window='366d')", "alias": "w"}],
        )
        assert {k: int(v) for (k, (v,)) in _per_month(resp, "w").items()} == {
            "2024-01": 100, "2024-02": 300, "2024-03": 600,
        }

    async def test_time_shifted_aggregate(self, engine):
        resp = await _run(
            engine, population="done_orders",
            time_dimensions=[{"field": "done_orders.ordered_at", "granularity": "month"}],
            metrics=[{"metric": "sum(done_orders.amount)", "alias": "s"}, {"metric": "time_shift(sum(done_orders.amount), -1)", "alias": "p"}],
        )
        got = {k: tuple(None if x is None else int(x) for x in v) for k, v in _per_month(resp, "s", "p").items()}
        assert got == {"2024-01": (100, None), "2024-02": (200, 100), "2024-03": (300, 200)}

    async def test_date_range(self, engine):
        resp = await _run(
            engine, population="done_orders",
            time_dimensions=[{"field": "done_orders.ordered_at", "granularity": "month", "date_range": ["2024-02-01", "2024-02-29"]}],
            metrics=[{"metric": "sum(done_orders.amount)", "alias": "s"}],
        )
        assert {k: int(v) for (k, (v,)) in _per_month(resp, "s").items()} == {"2024-02": 200}

    async def test_spine_cells_are_filtered_rows_only(self, engine):
        resp = await _run(
            engine, population="done_orders", dimensions=["done_orders.id"],
            time_dimensions=[{"field": "time_spine.timestamp", "granularity": "month", "date_range": JAN_MAR}],
            metrics=[{"metric": "count(done_orders.*)", "alias": "n"}],
        )
        cells = {(int(r["done_orders.id"]), _month(r["time_spine.timestamp"])): int(r["n"])
                 for r in resp.data}
        assert {i for i, _ in cells} == {1, 2, 3}
        assert {k for k, n in cells.items() if n} == {(1, "2024-01"), (2, "2024-02"), (3, "2024-03")}


class TestListParentReadsFilteredRows:
    @pytest.fixture
    async def team_a(self) -> AsyncIterator[SlayerQueryEngine]:
        model = contractors_dataset().model_copy(update={"filters": ["team = 'A'"]})
        async with contractors_engine("duckdb", datasets=[model]) as eng:
            yield eng

    async def test_element_count(self, team_a):
        resp = await team_a.execute(SlayerQuery.model_validate({
            "population": "contractors", "metrics": [{"metric": "count(contractors.skills.*)", "alias": "n"}],
        }))
        assert [int(r["n"]) for r in resp.data] == [4]

    async def test_element_values(self, team_a):
        resp = await team_a.execute(SlayerQuery.model_validate({
            "population": "contractors", "dimensions": ["contractors.skills.value"],
            "metrics": [{"metric": "count(contractors.skills.*)", "alias": "n"}],
        }))
        assert {r["contractors.skills.value"]: int(r["n"]) for r in resp.data} == {"go": 2, "sql": 2}


class TestAssociation:
    async def test_unproven_hop_counts_each_row_once(self, engine):
        resp = await _run(engine, population="ups_orders", metrics=[{"metric": "count(ups_orders.*)", "alias": "n"}])
        assert [int(r["n"]) for r in resp.data] == [2]

    async def test_join_target_across_unproven_hop_never_multiplies(self, engine):
        resp = await _run(engine, population="returns", dimensions=["returns.id", "ups_orders.id"])
        assert len(resp.data) == 4
        assert by_id(resp, "returns", "ups_orders.id") == {10: 1, 11: 1, 12: None, 13: None}

    async def test_missing_joined_row_reads_as_null(self, engine):
        assert await _ids(engine, source="ups_or_big_orders") == {1, 3, 4}

    async def test_filter_entries_read_the_same_associated_rows(self, engine):
        assert await _ids(engine, source="split_entry_orders") == set()

    async def test_filter_entries_match_one_anded_entry(self, engine):
        assert await _ids(engine, source="split_entry_orders") == await _ids(engine, source="joint_entry_orders")


def _render(query: dict[str, Any], *, dialect: str, force_association: bool = False) -> str:
    """``render`` over trusted fixture datasets: these pins describe the inline-join lowering of trusted hops."""
    q = SlayerQuery.model_validate(query)
    assert isinstance(q.population, str)
    b = bundle(q.population, dialect=dialect, datasets=trusting_all(table_datasets()))
    gen = SQLGenerator(dialect=dialect, force_association_filters=force_association)
    return gen.generate_from_planned(plan_query(query=q, bundle=b), bundle=b)


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
class TestInlinedAndAssociationFormsAgree:
    """Lowering soundness: inlining a proven to-one filter read equals its association form."""

    QUERY = {"population": "returns_of_done", "dimensions": ["returns_of_done.id"]}

    def test_same_rows(self, backend, tmp_path):
        if backend == "duckdb":
            pytest.importorskip("duckdb")
        inlined = _render(self.QUERY, dialect=backend)
        association = _render(self.QUERY, dialect=backend, force_association=True)
        assert not list(sqlglot.parse_one(inlined, read=backend).find_all(exp.Exists)), inlined
        assert list(sqlglot.parse_one(association, read=backend).find_all(exp.Exists)), association
        db = seeded_file(backend, str(tmp_path))
        inlined_rows = sorted(raw_rows(dialect=backend, db_path=db, sql=inlined))
        association_rows = sorted(raw_rows(dialect=backend, db_path=db, sql=association))
        assert inlined_rows == association_rows == [(10,), (11,), (12,)]
