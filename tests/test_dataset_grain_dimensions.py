"""A dataset written as a query dimension groups by its row identity and shows no column.

Spec: queries/dataset-dimensions. Seeds: ``tests/_dataset_dimension_fixtures.py`` (twins) and
``tests/_query_namespace_fixtures.py`` (TPC-H-shaped, for composite keys).
"""

from __future__ import annotations

import warnings
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import DistinctDimensionValuesError, PartitionKeyWithoutPrimaryKeyError, UnknownReferenceError
from slayer.core.query import SlayerQuery, query_stages
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.source_bundle import ResolvedSourceBundle, dataset_from_stage_schema
from tests._dataset_dimension_fixtures import BACKENDS, TWIN_ROWS, TWINS, twins_datasets, twins_engine
from tests._dev2420_fixtures import Outcome, assert_same_outcome, outcome
from tests._module_engines import MODULE_LOOP, checked
from tests._query_namespace_fixtures import error, rule_warnings, tpch_engine
from tests._slayer_sql_fixtures import seal_database

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
RULE = "DATASET_PARTITION_KEY"
SPEND = {"metric": "sum(orders.amount)", "alias": "spend"}
#: Stage ``s1``: orders grouped by their customer, ``spend`` per customer.
S1: dict[str, Any] = {"name": "s1", "population": "orders", "dimensions": ["orders.customers.*"], "metrics": [SPEND]}


@SHARED
async def twins(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(twins_engine(request.param)) as engine:
        yield engine


@SHARED
async def tpch(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(tpch_engine(request.param)) as engine:
        yield engine


def parsed(query: dict[str, Any] | list[dict[str, Any]]) -> SlayerQuery | list[SlayerQuery | dict[Any, Any]]:
    if isinstance(query, list):
        return [SlayerQuery.model_validate(s) for s in query]
    return SlayerQuery.model_validate(query)


async def execute(engine: SlayerQueryEngine, query: dict[str, Any] | list[dict[str, Any]]) -> SlayerResponse:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return await engine.execute(parsed(query))


async def refused(engine: SlayerQueryEngine, query: dict[str, Any], exc: type[Exception]) -> str:
    """``query`` fails with ``exc`` before any SQL runs; returns the message."""
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(exc) as err:
            await execute(engine, query)
    return str(err.value)


def rows(resp: SlayerResponse) -> list[tuple[Any, ...]]:
    return sorted((tuple(r[c] for c in resp.columns) for r in resp.data), key=repr)


def shown(o: Outcome, columns: list[str]) -> list[tuple[Any, ...]]:
    """``o``'s rows restricted to ``columns``."""
    idx = [o.columns.index(c) for c in columns]
    return sorted((tuple(r[i] for i in idx) for r in o.rows), key=repr)


def with_dims(query: dict[str, Any], *dims: str) -> dict[str, Any]:
    return {**query, "dimensions": list(dims)}


@MODULE_LOOP
class TestGroupsByRowIdentity:
    async def test_rows_alike_in_every_shown_column_stay_apart(self, twins: SlayerQueryEngine) -> None:
        resp = await execute(twins, TWINS)
        assert resp.columns == ["orders.customers.name", "orders.amount_sum"]
        assert rows(resp) == sorted(TWIN_ROWS, key=repr)

    async def test_a_dataset_dimension_equals_its_key_fields_minus_their_columns(
            self, twins: SlayerQueryEngine) -> None:
        star = await outcome(twins, TWINS)
        fields = await outcome(twins, with_dims(TWINS, "orders.customers.id", "orders.customers.name"))
        assert star.error is None, star
        assert fields.error is None, fields
        assert shown(fields, star.columns) == shown(star, star.columns)

    async def test_a_composite_key_stands_for_all_its_fields(self, tpch: SlayerQueryEngine) -> None:
        query = {"population": "lineitem", "dimensions": ["lineitem.partsupp.*"], "metrics": ["count(lineitem.*)"]}
        star = await outcome(tpch, query)
        fields = await outcome(tpch, with_dims(query, "lineitem.partsupp.part_key", "lineitem.partsupp.supp_key"))
        assert star.error is None, star
        assert len(star.columns) == 1
        assert shown(fields, star.columns) == shown(star, star.columns)
        assert len(star.rows) == len(fields.rows) == 6

    @pytest.mark.parametrize("dialect", BACKENDS)
    async def test_a_hidden_key_field_serves(self, dialect: str) -> None:
        async with twins_engine(dialect, hidden_key=True) as engine:
            resp = await execute(engine, TWINS)
        assert resp.columns == ["orders.customers.name", "orders.amount_sum"]
        assert rows(resp) == sorted(TWIN_ROWS, key=repr)

    async def test_a_key_field_also_written_is_one_grain_member(self, twins: SlayerQueryEngine) -> None:
        query = {"population": "orders", "metrics": ["sum(orders.amount)"]}
        both = await outcome(twins, with_dims(query, "orders.customers.id", "orders.customers.*"))
        alone = await outcome(twins, with_dims(query, "orders.customers.id"))
        assert both.error is None, both
        assert_same_outcome(both, alone, same_sql=False)

    async def test_a_relative_grain_removes_a_dataset_dimension(self, twins: SlayerQueryEngine) -> None:
        resp = await execute(twins, {
            "population": "orders", "dimensions": ["orders.customers.*", "orders.customers.region"],
            "metrics": ["sum(orders.amount, partition_by=except(orders.customers.*))"]})
        assert resp.columns[0] == "orders.customers.region"
        assert len(resp.columns) == 2
        assert rows(resp) == [("N", 35.0), ("N", 35.0), ("S", 7.0)]

    async def test_the_grain_determines_what_the_dataset_determines(self, twins: SlayerQueryEngine) -> None:
        resp = await execute(twins, {
            "population": "orders", "dimensions": ["orders.customers.*"],
            "metrics": ["sum(orders.amount, partition_by=orders.customers.region)"]})
        assert rows(resp) == [(35.0,), (35.0,), (7.0,)]

    async def test_a_dataset_dimension_anchors_a_query_without_metrics(self, twins: SlayerQueryEngine) -> None:
        resp = await execute(twins, {"dimensions": ["customers.*", "customers.name"]})
        assert resp.columns == ["customers.name"]
        assert rows(resp) == [("Ann",), ("Ann",), ("Bob",)]


@MODULE_LOOP
class TestBareDataset:
    @pytest.mark.parametrize(("query", "written", "star"), [
        (TWINS, "orders.customers", "orders.customers.*"),
        ({"dimensions": ["customers.*", "customers.name"]}, "customers", "customers.*"),
    ], ids=["path", "dataset"])
    async def test_a_bare_dataset_is_read_as_its_star_form(self, twins: SlayerQueryEngine, query: dict[str, Any],
                                                           written: str, star: str) -> None:
        bare = {**query, "dimensions": [written if d == star else d for d in query["dimensions"]]}
        resp = await execute(twins, bare)
        twin = await execute(twins, query)
        assert (resp.columns, rows(resp)) == (twin.columns, rows(twin))
        assert [(w.original, w.normalized) for w in rule_warnings(resp, RULE)] == [(written, star)]

    async def test_the_star_form_carries_no_warning(self, twins: SlayerQueryEngine) -> None:
        assert not rule_warnings(await execute(twins, TWINS), RULE)


@MODULE_LOOP
class TestRefusals:
    @pytest.mark.parametrize("dim", ["orders.notes.*", "orders.notes"])
    async def test_a_keyless_dataset_is_refused_as_a_dimension(self, twins: SlayerQueryEngine, dim: str) -> None:
        message = await refused(twins, {"population": "orders", "dimensions": [dim, "orders.customers.name"],
                                        "metrics": ["sum(orders.amount)"]}, PartitionKeyWithoutPrimaryKeyError)
        assert "notes" in message
        assert "primary_key" in message

    @pytest.mark.parametrize("entry", [{"field": "orders.customers.*", "alias": "c"},
                                       {"field": "orders.customers.*", "label": "Customer"}], ids=["alias", "label"])
    def test_an_alias_or_a_label_is_refused(self, entry: dict[str, str]) -> None:
        with pytest.raises(ValueError, match=r"(?i)no column") as err:
            SlayerQuery.model_validate({"population": "orders", "dimensions": [entry, "orders.customers.name"],
                                        "metrics": ["sum(orders.amount)"]})
        assert "orders.customers.*" in str(err.value)

    async def test_raw_rows_refuse_a_dataset_dimension(self, twins: SlayerQueryEngine) -> None:
        message = await refused(twins, {"population": "orders", "distinct_dimension_values": False,
                                        "dimensions": ["orders.customers.*", "orders.amount"]},
                                DistinctDimensionValuesError)
        assert "orders.customers.*" in message
        assert "distinct_dimension_values" in message

    async def test_a_result_with_no_column_is_refused(self, twins: SlayerQueryEngine) -> None:
        message = await refused(twins, {"dimensions": ["customers.*"]}, error("NoResultColumnError"))
        assert "no column" in message.lower()
        assert "metric" in message

    @pytest.mark.parametrize("position", [
        {"order": [{"field": "orders.customers.*", "direction": "asc"}]},
        {"filters": ["orders.customers.*"]},
        {"time_dimensions": [{"field": "orders.customers.*", "granularity": "month"}]},
    ], ids=["order", "filter", "time_dimension"])
    async def test_other_positions_stay_refused(self, twins: SlayerQueryEngine, position: dict[str, Any]) -> None:
        with pytest.raises(ValueError):
            await execute(twins, {"population": "orders", "dimensions": ["orders.customers.name"],
                                  "metrics": ["sum(orders.amount)"], **position})


@MODULE_LOOP
class TestStageKeyedByADataset:
    async def test_a_later_stage_reaches_the_dataset_through_the_stage(self, twins: SlayerQueryEngine) -> None:
        resp = await execute(twins, [S1, {"population": "s1", "dimensions": ["s1.customers.region"],
                                          "metrics": ["sum(s1.spend)", "count(s1.*)"]}])
        assert rows(resp) == [("N", 35.0, 2), ("S", 7.0, 1)]

    async def test_the_stages_own_rows_are_a_dataset_dimension(self, twins: SlayerQueryEngine) -> None:
        resp = await execute(twins, [S1, {"population": "s1", "dimensions": ["s1.*", "s1.customers.name"],
                                          "metrics": ["sum(s1.spend)"]}])
        assert len(resp.columns) == 2
        assert rows(resp) == sorted(TWIN_ROWS, key=repr)

    async def test_a_stage_may_show_no_column(self, twins: SlayerQueryEngine) -> None:
        big = {"name": "big", "population": "orders", "dimensions": ["orders.customers.*"],
               "filters": ["sum(orders.amount) > 6"]}
        resp = await execute(twins, [big, {"population": "big", "dimensions": ["big.customers.region"],
                                           "metrics": ["count(big.*)"]}])
        assert rows(resp) == [("N", 1), ("S", 1)]

    async def test_a_user_alias_never_collides_with_the_stage_key(self, twins: SlayerQueryEngine) -> None:
        stage = {**S1, "metrics": [{"metric": "sum(orders.amount)", "alias": "customers__id"}]}
        resp = await execute(twins, [stage, {"population": "s1", "dimensions": ["s1.customers.region"],
                                             "metrics": ["sum(s1.customers__id)"]}])
        assert rows(resp) == [("N", 35.0), ("S", 7.0)]

    @pytest.mark.parametrize("ref", ["s1.id", "s1.customer_id", "s1.customers__id"])
    async def test_the_key_is_no_field_of_the_stage(self, twins: SlayerQueryEngine, ref: str) -> None:
        with pytest.raises(UnknownReferenceError):
            await execute(twins, [S1, {"population": "s1", "dimensions": [ref], "metrics": ["sum(s1.spend)"]}])

    def test_the_stage_lists_its_metric_alone(self) -> None:
        datasets = twins_datasets()
        orders = next(d for d in datasets if d.name == "orders")
        bundle = ResolvedSourceBundle(population=orders, referenced_datasets=datasets, dialect="duckdb")
        schema = plan_query(query=SlayerQuery.model_validate(S1), bundle=bundle).stage_schema
        assert schema is not None
        stage = dataset_from_stage_schema(name="s1", schema=schema, data_source="test")
        assert [f.name for f in stage.listed_fields] == ["spend"]

    @pytest.mark.parametrize("dialect", BACKENDS)
    async def test_a_saved_query_grouped_by_a_dataset_reads_the_same(self, dialect: str) -> None:
        stage = {k: v for k, v in S1.items() if k != "name"}
        async with twins_engine(dialect) as engine:
            await engine.create_dataset_from_query(query=stage, name="per_customer")
            saved = await engine.storage.get_dataset("per_customer")
            assert saved is not None
            (stored,) = query_stages(saved.source_queries or [])
            resp = await execute(engine, {"population": "per_customer",
                                          "dimensions": ["per_customer.customers.region"],
                                          "metrics": ["sum(per_customer.spend)", "count(per_customer.*)"]})
        assert [d.field for d in stored.dimensions or []] == ["orders.customers.*"]
        assert rows(resp) == [("N", 35.0, 2), ("S", 7.0, 1)]
