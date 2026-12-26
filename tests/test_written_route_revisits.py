"""A query's written route is taken as written; a route straight back over one relationship is announced."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import (
    AmbiguousHopError,
    AmbiguousRelationshipPathError,
    CircularRelationshipPathError,
    SlayerError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.relationship_walker import walk, walk_miss, walk_terminal
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import seed_tables, seeded_exec_engine

DS = "ds"
M2O = RelationshipCardinality.MANY_TO_ONE
INT = DataType.INTEGER


def _field(name: str, datatype: DataType = INT, **kw: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **kw)


def _rel(to: str, col: str, key: str, name: str | None = None) -> DatasetRelationship:
    return DatasetRelationship(to=to, name=name, from_columns=[col], to_columns=[key], cardinality=M2O)


# --------------------------------------------------------------------------- #
# The payer seed; ``twin`` is a second dataset over the ``orders`` table.
# --------------------------------------------------------------------------- #
def seed_payer(db_path: str) -> None:
    seed_tables(db_path, {
        "customers": ("customer_id INTEGER", [(1,), (2,), (3,)]),
        "orders": ("order_id INTEGER, customer_id INTEGER, payer_id INTEGER, amount DOUBLE",
                   [(10, 1, 1, 50.0), (11, 2, 2, 170.0), (12, None, 3, 5.0), (13, 1, 4, 7.0)]),
    })


def _payer_orders(name: str, metrics: list[DatasetMetric] | None = None) -> SlayerDataset:
    return SlayerDataset(
        name=name, source="orders", data_source=DS, primary_key=["order_id"],
        fields=[_field("order_id"), _field("customer_id"), _field("payer_id"), _field("amount", DataType.FLOAT)],
        relationships=[_rel("customers", "customer_id", "customer_id")], metrics=metrics or [])


def _payer_customers(extra: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name="customers", source="customers", data_source=DS, primary_key=["customer_id"],
                         fields=[_field("customer_id"), *(extra or [])])


def payer_datasets() -> list[SlayerDataset]:
    return [_payer_customers(), _payer_orders("orders"), _payer_orders("twin")]


def metric_datasets() -> list[SlayerDataset]:
    return [_payer_customers(), _payer_orders("orders", metrics=[
        DatasetMetric(name="revenue", expression="sum(amount)"),
        DatasetMetric(name="looped", expression="sum(customers.orders.amount)"),
        DatasetMetric(name="payer_copy", expression="payer_id"),
    ])]


def revisiting_definition_datasets() -> list[SlayerDataset]:
    back = _field("back", expression="orders.customers.customer_id")
    return [_payer_customers([back]), _payer_orders("orders")]


# --------------------------------------------------------------------------- #
# Roles: orders.customer and customers.last_order are different relationships.
# --------------------------------------------------------------------------- #
def seed_roles(db_path: str) -> None:
    seed_tables(db_path, {
        "orders": ("id INTEGER, customer_id INTEGER, amount DOUBLE", [(11, 1, 10.0), (12, 1, 20.0), (21, 2, 5.0)]),
        "customers": ("id INTEGER, last_order_id INTEGER", [(1, 12), (2, 21)]),
    })


def roles_datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(name="orders", source="orders", data_source=DS, primary_key=["id"],
                      fields=[_field("id"), _field("customer_id"), _field("amount", DataType.FLOAT)],
                      relationships=[_rel("customers", "customer_id", "id", name="customer")]),
        SlayerDataset(name="customers", source="customers", data_source=DS, primary_key=["id"],
                      fields=[_field("id"), _field("last_order_id")],
                      relationships=[_rel("orders", "last_order_id", "id", name="last_order")]),
    ]


# --------------------------------------------------------------------------- #
# Parallel: orders joins customers as ``customer`` and as ``payer``.
# --------------------------------------------------------------------------- #
def parallel_datasets() -> list[SlayerDataset]:
    return [
        _payer_customers(),
        SlayerDataset(
            name="orders", source="orders", data_source=DS, primary_key=["order_id"],
            fields=[_field("order_id"), _field("customer_id"), _field("payer_id"), _field("amount", DataType.FLOAT)],
            relationships=[_rel("customers", "customer_id", "customer_id", name="customer"),
                           _rel("customers", "payer_id", "customer_id", name="payer")]),
    ]


# --------------------------------------------------------------------------- #
# Regions: orders → customers → regions, all many-to-one.
# --------------------------------------------------------------------------- #
def seed_regions(db_path: str) -> None:
    seed_tables(db_path, {
        "orders": ("order_id INTEGER, customer_id INTEGER", [(10, 1), (11, 2)]),
        "customers": ("customer_id INTEGER, region_id INTEGER, name VARCHAR", [(1, 1, "ann"), (2, 1, "bob")]),
        "regions": ("region_id INTEGER", [(1,)]),
    })


def regions_datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(name="orders", source="orders", data_source=DS, primary_key=["order_id"],
                      fields=[_field("order_id"), _field("customer_id")],
                      relationships=[_rel("customers", "customer_id", "customer_id")]),
        SlayerDataset(name="customers", source="customers", data_source=DS, primary_key=["customer_id"],
                      fields=[_field("customer_id"), _field("region_id"), _field("name", DataType.STRING)],
                      relationships=[_rel("regions", "region_id", "region_id")]),
        SlayerDataset(name="regions", source="regions", data_source=DS, primary_key=["region_id"],
                      fields=[_field("region_id")]),
    ]


# --------------------------------------------------------------------------- #
# Fixtures and helpers
# --------------------------------------------------------------------------- #
@pytest.fixture(params=["sqlite", "duckdb"])
def dialect(request) -> str:
    if request.param == "duckdb":
        pytest.importorskip("duckdb")
        pytest.importorskip("duckdb_engine")
    return request.param


def _engine(*, seed: Callable[[str], None], datasets: Callable[[], list[SlayerDataset]]):
    @pytest.fixture
    async def fixture(dialect: str) -> AsyncIterator[SlayerQueryEngine]:
        async with seeded_exec_engine(dialect=dialect, seed=seed, datasets=datasets(), datasource=DS) as (eng, _):
            yield eng
    return fixture


payer = _engine(seed=seed_payer, datasets=payer_datasets)
metric_payer = _engine(seed=seed_payer, datasets=metric_datasets)
definition_payer = _engine(seed=seed_payer, datasets=revisiting_definition_datasets)
roles = _engine(seed=seed_roles, datasets=roles_datasets)
parallel = _engine(seed=seed_payer, datasets=parallel_datasets)
regions = _engine(seed=seed_regions, datasets=regions_datasets)


def _value(v: Any) -> Any:
    return round(float(v), 9) if isinstance(v, (int, float)) and not isinstance(v, bool) else v


def rows(resp: SlayerResponse) -> list[tuple[Any, ...]]:
    """Every row's values in column order, sorted, numbers as floats."""
    return sorted((tuple(_value(v) for v in row) for row in resp.positional_rows()), key=repr)


def _sorted(values: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    return sorted((tuple(_value(v) for v in row) for row in values), key=repr)


async def run(engine: SlayerQueryEngine, **query: Any) -> SlayerResponse:
    return await engine.execute(SlayerQuery.model_validate(query))


def notices(resp: SlayerResponse) -> list[Any]:
    return [w for w in resp.warnings if w.kind == "returning_reference"]


ISSUE_QUERY = {"dimensions": ["customers.orders.payer_id"],
               "metrics": [{"metric": "sum(customers.orders.amount)", "alias": "m"}]}
ISSUE_ROWS = _sorted([(1, 50), (2, 170), (4, 7), (None, None)])
SIBLING_ROWS = _sorted([(10, 1), (10, 4), (11, 2), (12, None), (13, 1), (13, 4)])


# --------------------------------------------------------------------------- #
# queries/references › A written route is taken as written
# --------------------------------------------------------------------------- #
class TestAWrittenRouteIsTakenAsWritten:
    async def test_route_back_through_the_anchor_runs_under_the_population_it_returns_to(self, payer) -> None:
        assert rows(await run(payer, population="orders", **ISSUE_QUERY)) == ISSUE_ROWS

    async def test_inferred_population_reads_the_dimension_from_its_anchor(self, payer) -> None:
        assert rows(await run(payer, **ISSUE_QUERY)) == _sorted([(1, 50), (2, 170), (3, 5), (4, 7)])

    async def test_twin_dataset_gives_the_same_rows(self, payer) -> None:
        assert rows(await run(payer, population="twin", **ISSUE_QUERY)) == ISSUE_ROWS

    async def test_dimension_over_the_route_reads_sibling_rows(self, payer) -> None:
        got = rows(await run(payer, population="orders",
                             dimensions=["orders.order_id", "customers.orders.payer_id"]))
        twin = rows(await run(payer, population="twin", dimensions=["twin.order_id", "customers.orders.payer_id"]))
        assert got == SIBLING_ROWS
        assert twin == SIBLING_ROWS

    async def test_route_spelled_from_the_population_reads_the_same_rows(self, payer) -> None:
        got = rows(await run(payer, population="orders",
                             dimensions=["orders.order_id", "orders.customers.orders.payer_id"]))
        assert got == SIBLING_ROWS

    async def test_route_returning_over_another_relationship_runs(self, roles) -> None:
        got = rows(await run(roles, population="orders", dimensions=["orders.id", "orders.customer.last_order.amount"]))
        assert got == _sorted([(11, 20), (12, 20), (21, 5)])

    async def test_filter_over_the_route_does_not_depend_on_the_metric_list(self, payer) -> None:
        flt = ["customers.orders.payer_id = 1"]
        alone = await run(payer, metrics=[{"metric": "sum(orders.amount)", "alias": "s"}], filters=flt)
        beside = await run(payer, metrics=[{"metric": "count(customers.*)", "alias": "n"},
                                           {"metric": "sum(orders.amount)", "alias": "s"}], filters=flt)
        assert [_value(r["s"]) for r in alone.data] == [57.0]
        assert [_value(r["s"]) for r in beside.data] == [57.0]

    async def test_filter_over_the_route_keeps_the_rows_with_a_matching_sibling(self, payer) -> None:
        got = rows(await run(payer, dimensions=["orders.order_id"],
                             metrics=[{"metric": "count(orders.*)", "alias": "n"}],
                             filters=["customers.orders.payer_id = 1"]))
        assert got == _sorted([(10, 1), (13, 1)])

    async def test_partition_key_over_the_route_is_judged_like_any_other_key(self, payer) -> None:
        def query(population: str) -> dict[str, Any]:
            return {"population": population, "dimensions": [f"{population}.order_id"],
                    "metrics": [{"metric": "sum(amount, partition_by=[customers.orders.payer_id])", "alias": "p"}]}

        twin = query("twin")
        with pytest.raises(SlayerError) as on_twin:
            await run(payer, **twin)
        with pytest.raises(SlayerError) as inferred:
            await run(payer, dimensions=["orders.order_id"],
                      metrics=[{"metric": "sum(orders.amount, partition_by=[customers.orders.payer_id])",
                                "alias": "p"}])
        assert not isinstance(on_twin.value, CircularRelationshipPathError)
        assert type(inferred.value) is type(on_twin.value)

    async def test_population_and_home_each_read_a_filter_over_the_route(self, payer) -> None:
        got = rows(await run(payer, dimensions=["orders.payer_id"],
                             metrics=[{"metric": "sum(customers.orders.amount)", "alias": "m"}],
                             filters=["customers.orders.amount > 10"]))
        assert got == _sorted([(1, 50), (2, 170), (4, None)])

    async def test_every_spelling_an_ambiguous_anchor_suggests_runs(self, parallel) -> None:
        with pytest.raises(UnresolvableDimensionRelationshipError) as ei:
            await run(parallel, population="orders", dimensions=["customers.payer.order_id"])
        message = str(ei.value)
        suggested = {"orders.customer.payer.order_id": [(10,), (11,), (None,)],
                     "orders.payer.payer.order_id": [(10,), (11,), (12,), (None,)]}
        for spelling in suggested:
            assert spelling in message
        for spelling, expected in suggested.items():
            assert rows(await run(parallel, population="orders", dimensions=[spelling])) == _sorted(expected)

    async def test_row_count_over_the_route_counts_the_terminal_datasets_rows(self, payer) -> None:
        got = rows(await run(payer, population="orders", dimensions=["orders.order_id"],
                             metrics=[{"metric": "count(orders.customers.orders.*)", "alias": "n"}]))
        assert got == _sorted([(10, 1), (11, 1), (12, 1), (13, 1)])

    async def test_saved_metric_reached_over_the_route_is_the_terminal_datasets_metric(self, metric_payer) -> None:
        own = rows(await run(metric_payer, population="orders", dimensions=["orders.order_id"],
                             metrics=["orders.revenue"]))
        routed = rows(await run(metric_payer, population="orders", dimensions=["orders.order_id"],
                                metrics=["customers.orders.revenue"]))
        assert routed == own
        with pytest.raises(CircularRelationshipPathError):
            await run(metric_payer, population="orders", dimensions=["orders.order_id"], metrics=["orders.looped"])

    @pytest.mark.parametrize("route", ["customers.orders", "customers.orders.customers.orders"])
    async def test_row_valued_saved_metric_over_the_route_reads_as_its_field(self, metric_payer, route) -> None:
        def query(leaf: str) -> dict[str, Any]:
            return {"population": "orders", "dimensions": ["orders.order_id", f"{route}.{leaf}"],
                    "filters": [f"{route}.{leaf} = 4"]}

        saved = rows(await run(metric_payer, **query("payer_copy")))
        assert saved == rows(await run(metric_payer, **query("payer_id")))
        assert saved == _sorted([(10, 4), (13, 4)])

    async def test_definition_that_revisits_is_refused_at_save(self, tmp_path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite"))
        engine = SlayerQueryEngine(storage=storage)
        customers, orders = revisiting_definition_datasets()
        await engine.save_dataset(_payer_customers())
        await engine.save_dataset(orders)
        with pytest.raises(CircularRelationshipPathError):
            await engine.save_dataset(customers)

    async def test_definition_that_revisits_stored_unchecked_is_refused_at_query(self, definition_payer) -> None:
        with pytest.raises(CircularRelationshipPathError):
            await run(definition_payer, population="customers", dimensions=["customers.back"])


# --------------------------------------------------------------------------- #
# queries/references › A route straight back over one relationship is announced
# --------------------------------------------------------------------------- #
class TestARouteStraightBackIsAnnounced:
    async def test_route_back_through_the_anchor_is_announced(self, payer) -> None:
        resp = await run(payer, population="orders", dimensions=["customers.orders.payer_id"])
        (notice,) = notices(resp)
        assert notice.reference == "customers.orders.payer_id"
        assert notice.spelling == "orders.payer_id"
        assert "'orders'" in notice.message
        assert "'customers'" in notice.message
        assert getattr(notice, "removal", None) is None

    async def test_route_spelled_in_full_is_announced_alike(self, payer) -> None:
        resp = await run(payer, population="orders", dimensions=["orders.customers.orders.payer_id"])
        (notice,) = notices(resp)
        assert notice.reference == "orders.customers.orders.payer_id"
        assert notice.spelling == "orders.payer_id"

    async def test_pair_inside_a_longer_route_keeps_the_rest_of_the_route(self, regions) -> None:
        resp = await run(regions, population="orders", dimensions=["orders.customers.regions.customers.name"])
        (notice,) = notices(resp)
        assert notice.spelling == "orders.customers.name"

    async def test_to_many_hop_and_back_is_announced(self, payer) -> None:
        resp = await run(payer, population="customers",
                         dimensions=["customers.customer_id", "customers.orders.customers.customer_id"])
        assert resp.data
        (notice,) = notices(resp)
        assert notice.spelling == "customers.customer_id"

    async def test_filter_is_announced_once(self, payer) -> None:
        resp = await run(payer, population="orders", dimensions=["orders.order_id"],
                         filters=["customers.orders.payer_id = 1"],
                         order=[{"field": "customers.orders.payer_id", "direction": "asc"}])
        assert [n.reference for n in notices(resp)] == ["customers.orders.payer_id"]

    async def test_return_over_another_relationship_is_silent(self, roles) -> None:
        resp = await run(roles, population="orders", dimensions=["orders.customer.last_order.amount"])
        assert notices(resp) == []

    async def test_aggregation_source_is_silent(self, payer) -> None:
        resp = await run(payer, population="orders", dimensions=["orders.order_id"],
                         metrics=[{"metric": "sum(customers.orders.amount)", "alias": "m"}])
        assert notices(resp) == []

    async def test_reference_that_does_not_return_is_silent(self, payer) -> None:
        resp = await run(payer, population="orders", dimensions=["customers.customer_id"])
        assert notices(resp) == []


# --------------------------------------------------------------------------- #
# The walker: the revisit judgement is separate from token resolution.
# --------------------------------------------------------------------------- #
def _by_name(datasets: list[SlayerDataset]) -> dict[str, SlayerDataset]:
    return {d.name: d for d in datasets}


def _clashing_roles() -> dict[str, SlayerDataset]:
    """``customers`` has an edge named ``orders`` into ``notes`` while ``last_order`` targets ``orders``."""
    notes = SlayerDataset(name="notes", source="notes", data_source=DS, primary_key=["id"], fields=[_field("id")])
    orders, customers = roles_datasets()
    customers = customers.model_copy(update={
        "fields": [*customers.fields, _field("note_id")],
        "relationships": [*customers.relationships, _rel("notes", "note_id", "id", name="orders")]})
    return _by_name([orders, customers, notes])


class TestWalkAsWritten:
    def test_a_revisit_is_followed_as_written(self) -> None:
        models = _by_name(payer_datasets())
        chain = walk(root=models["orders"], path=("customers", "orders"), datasets_by_name=models,
                     judge_revisits=False)
        assert chain is not None
        assert [e.to for e in chain] == ["customers", "orders"]
        found = walk_terminal(root=models["orders"], path=("customers", "orders"), datasets_by_name=models,
                              judge_revisits=False)
        assert found is not None
        assert found[0].name == "orders"
        assert walk_miss(root=models["orders"], path=("customers", "orders"), datasets_by_name=models,
                         judge_revisits=False) is None

    def test_the_judged_walk_still_refuses_a_revisit(self) -> None:
        models = _by_name(payer_datasets())
        for fn in (walk, walk_miss, walk_terminal):
            with pytest.raises(CircularRelationshipPathError):
                fn(root=models["orders"], path=("customers", "orders"), datasets_by_name=models, judge_revisits=True)

    def test_quoted_flags_still_apply(self) -> None:
        models = _by_name(payer_datasets())
        path = ("Customers", "orders")
        assert walk(root=models["orders"], path=path, quoted=(True, False), datasets_by_name=models,
                    judge_revisits=False) is None
        assert walk(root=models["orders"], path=path, quoted=(False, False), datasets_by_name=models,
                    judge_revisits=False) is not None

    def test_an_edge_name_clashing_with_a_target_is_still_refused(self) -> None:
        models = _clashing_roles()
        with pytest.raises(AmbiguousHopError):
            walk(root=models["orders"], path=("customer", "orders"), datasets_by_name=models, judge_revisits=False)

    def test_ambiguity_is_raised_in_path_order(self) -> None:
        models = _by_name(parallel_datasets())
        path = ("customer", "payer", "customers")
        with pytest.raises(AmbiguousRelationshipPathError):
            walk(root=models["orders"], path=path, datasets_by_name=models, judge_revisits=False)
        with pytest.raises(CircularRelationshipPathError):
            walk(root=models["orders"], path=path, datasets_by_name=models, judge_revisits=True)
