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

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import DistinctDimensionValuesError, PartitionKeyWithoutPrimaryKeyError, UnknownReferenceError
from slayer.core.keys import FieldKey
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery, query_stages
from slayer.engine.compile.projection import ReadPosition, ValueRegistry
from slayer.engine.plan import plan_query
from slayer.engine.population.inference import determination_items
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.core.scope import StageField
from slayer.ir.source_bundle import ResolvedSourceBundle, dataset_from_stage_schema
from tests._dataset_dimension_fixtures import BACKENDS, TWIN_ROWS, TWINS, twins_datasets, twins_engine, twins_seed
from tests._dev2420_fixtures import Outcome, assert_same_outcome, outcome
from tests._engine_helpers import seeded_exec_engine
from tests._module_engines import MODULE_LOOP, checked
from tests._query_namespace_fixtures import error, rule_warnings, tpch_engine
from tests._slayer_sql_fixtures import seal_database
from tests._slot_typing_fixtures import SHOP_TYPING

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

    async def test_a_statement_emitted_from_another_base_groups_by_the_dataset(
            self, twins: SlayerQueryEngine) -> None:
        resp = await execute(twins, {"dimensions": ["customers.*", "customers.region"],
                                     "metrics": ["count(orders.*)"]})
        assert rows(resp) == [("N", 1), ("N", 2), ("S", 1)]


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

    async def test_a_bare_dataset_alone_is_refused_as_no_column(self, twins: SlayerQueryEngine) -> None:
        await refused(twins, {"population": "orders", "dimensions": ["orders.customers"]},
                      error("NoResultColumnError"))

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


def _quoted_datasets() -> list[SlayerDataset]:
    """The twins seed's customers and orders under names that need quoting, the customer key ``cust id``."""
    customers = SlayerDataset(name="my customers", data_source="test", source="customers", primary_key=["cust id"],
                              fields=[DatasetField(name="cust id", expression="id", datatype=DataType.INTEGER),
                                      DatasetField(name="name", datatype=DataType.STRING)])
    orders = SlayerDataset(name="my orders", data_source="test", source="orders", primary_key=["id"],
                           fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                   DatasetField(name="customer_id", datatype=DataType.INTEGER),
                                   DatasetField(name="amount", datatype=DataType.FLOAT)],
                           relationships=[DatasetRelationship(to="my customers", from_columns=["customer_id"],
                                                              to_columns=["cust id"],
                                                              cardinality=RelationshipCardinality.MANY_TO_ONE)])
    return [customers, orders]


@MODULE_LOOP
class TestSpellingsAndPaths:
    async def test_a_star_written_with_a_space_orders_by_default(self, twins: SlayerQueryEngine) -> None:
        resp = await execute(twins, with_dims(TWINS, "orders.customers. *", "orders.customers.name"))
        assert rows(resp) == sorted(TWIN_ROWS, key=repr)

    async def test_a_dataset_needing_quotes_anchors_a_rootless_query(self) -> None:
        async with seeded_exec_engine(dialect="duckdb", seed=twins_seed, datasets=_quoted_datasets()) as (engine, _):
            resp = await execute(engine, {"dimensions": ['"my customers".*', '"my customers".name']})
        assert rows(resp) == [("Ann",), ("Ann",), ("Bob",)]

    async def test_a_hidden_key_serves_rows_several_datasets_supply(self) -> None:
        async with twins_engine("duckdb", hidden_key=True) as engine:
            resp = await execute(engine, {"dimensions": ["customers.*", "customers.name"],
                                          "metrics": ["sum(orders.amount)", "count(customers.*)"]})
        assert rows(resp) == [("Ann", 30.0, 1), ("Ann", 5.0, 1), ("Bob", 7.0, 1)]

    @pytest.mark.parametrize(("body", "missing"), [("sum(nonexistent)", "nonexistent"),
                                                   ("sum(notes.customers)", "notes.customers")],
                             ids=["other-name", "same-leaf"])
    async def test_a_broken_member_keeps_its_error(self, body: str, missing: str) -> None:
        datasets = twins_datasets()
        datasets[1] = datasets[1].model_copy(update={"metrics": [DatasetMetric(name="customers", expression=body)]})
        async with seeded_exec_engine(dialect="duckdb", seed=twins_seed, datasets=datasets, cache=False) as (e, _):
            with pytest.raises(UnknownReferenceError, match=missing):
                await execute(e, {"population": "orders", "dimensions": ["orders.customers"],
                                  "metrics": ["sum(orders.amount)"]})

    async def test_a_supplied_hidden_key_survives_an_alias_taking_its_name(self) -> None:
        async with twins_engine("duckdb", hidden_key=True) as engine:
            resp = await execute(engine, {"dimensions": ["customers.*", "customers.name"], "metrics": [
                {"metric": "sum(orders.amount)", "alias": "id"}, "count(customers.*)"]})
        assert rows(resp) == [("Ann", 30.0, 1), ("Ann", 5.0, 1), ("Bob", 7.0, 1)]

    async def test_a_transform_reads_a_dataset_dimensions_key(self, twins: SlayerQueryEngine) -> None:
        metrics = ["sum(orders.amount)", "percent_rank(orders.customers.id)"]
        star = await execute(twins, {"population": "orders", "metrics": metrics,
                                     "dimensions": ["orders.customers.*", "orders.customers.name"]})
        keyed = await outcome(twins, {"population": "orders", "metrics": metrics,
                                      "dimensions": ["orders.customers.id", "orders.customers.name"]})
        assert rows(star) == shown(keyed, star.columns)

    async def test_a_stages_null_group_counts_across_a_fanning_hop(self, twins: SlayerQueryEngine) -> None:
        by_note = {"name": "s1", "population": "orders", "dimensions": ["orders.note_id"],
                   "metrics": [{"metric": "sum(orders.amount)", "alias": "spend"}]}
        back = {"dataset": "s1", "relationships": [{"to": "orders", "from_columns": ["note_id"],
                                                    "to_columns": ["note_id"]}]}
        resp = await execute(twins, [by_note, {"population": "s1", "extensions": [back],
                                               "dimensions": ["s1.orders.customer_id"],
                                               "metrics": ["sum(s1.spend)", "count(s1.*)"]}])
        assert rows(resp) == [(1, 30.0, 1), (2, 5.0, 1), (None, 7.0, 1)]


def test_a_published_slot_keeps_its_dimension_flag() -> None:
    key = FieldKey(leaf="status")
    registry = ValueRegistry(typing=SHOP_TYPING)
    registry.intern(key=key, declared_name="status", position=ReadPosition.PER_ROW, hidden=True)
    sid = registry.intern(key=key, declared_name="status", public_name="status", position=ReadPosition.PER_ROW,
                          is_dimension=True)
    assert registry.get(sid).is_dimension


def test_a_key_needing_quotes_stays_in_the_grain() -> None:
    query = SlayerQuery.model_validate({"dimensions": ['"my orders"."my customers".*']})
    items = determination_items(query, datasets_by_name={d.name: d for d in _quoted_datasets()})
    assert items == ['"my orders"."my customers"."cust id"']


def test_a_hidden_timestamp_key_carries_its_zone() -> None:
    events = SlayerDataset(name="events", data_source="test", source="events", primary_key=["at"],
                           fields=[DatasetField(name="at", datatype=DataType.DATETIME)])
    logs = SlayerDataset(name="logs", data_source="test", source="logs", primary_key=["id"],
                         fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                 DatasetField(name="event_at", datatype=DataType.DATETIME),
                                 DatasetField(name="n", datatype=DataType.FLOAT)],
                         relationships=[DatasetRelationship(to="events", from_columns=["event_at"],
                                                            to_columns=["at"],
                                                            cardinality=RelationshipCardinality.MANY_TO_ONE)])

    def key_field(dim: str) -> StageField:
        bundle = ResolvedSourceBundle(population=logs, referenced_datasets=[events, logs], dialect="duckdb",
                                      time_zone="America/New_York", datasource_time_zone="UTC")
        query = SlayerQuery.model_validate({"name": "s", "population": "logs", "dimensions": [dim],
                                            "metrics": [{"metric": "sum(logs.n)", "alias": "tot"}]})
        schema = plan_query(query=query, bundle=bundle).stage_schema
        assert schema is not None
        return next(f for f in schema.fields if f.name != "tot")

    hidden, shown_key = key_field("logs.events.*"), key_field("logs.events.at")
    assert hidden.hidden
    assert (hidden.datatype, hidden.time_zone) == (shown_key.datatype, shown_key.time_zone) != (
        DataType.DATETIME, None)
