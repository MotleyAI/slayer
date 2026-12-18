"""SLayer → Ossie → SLayer: same results grouped and ungrouped, and SLayer structure restored, on DuckDB and SQLite."""

import contextlib
import importlib.util
from collections.abc import AsyncGenerator, Awaitable, Callable
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import pytest_asyncio
import yaml
from pydantic import BaseModel

from slayer.core.enums import DataType, RelationshipCardinality, JoinType
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database import engine_factory
from slayer.storage.yaml_storage import YAMLStorage
from tests._checked_setup import checked_setup
from tests._failure_accumulator import FailureAccumulator
from tests._osi_export_fixtures import (
    BASIC_METRICS, DATASOURCE, col, customers, slayer_metric, monthly_revenue, orders, orders_fields, rich_orders, visits,
)
from tests._osi_export_helpers import (
    Env, coverage_gaps, doc_text, export, export_text, fresh_store, make_env, normalized, reimport, rows, save, stored,
    validate,
)
from tests._osi_helpers import ds, f, flat
from tests._osi_helpers import m as osi_metric

EXAMPLE_DIR = Path(__file__).parent.parent / "docs" / "examples" / "13_osi_import"

#: The round trip's stores live for the module, on one loop.
MODULE_LOOP = pytest.mark.asyncio(loop_scope="module")

Run = Callable[[dict[str, Any]], Awaitable[list[dict[str, Any]]]]
Payload = dict[str, Any]

_MONTH = [{"field": "orders.ordered_on", "granularity": "month"}]
# A cross-dataset measure on ``orders``; it re-imports as a model-scoped metric.
_MODEL_SCOPED = "aov_per_customer"
# Need a time dimension, or their partition key, so never run ungrouped.
_NEEDS_TIME = {"revenue_growth", "running", "rev_30d"}
_NEEDS_PARTITION = {"region_total"}
_TIME_TRANSFORMS = {*_NEEDS_TIME, "latest_amount"}
_UNGROUPABLE = sorted(f"metric orders.{m} ungrouped" for m in _NEEDS_TIME | _NEEDS_PARTITION)
# Per dataset: relationship-path dimensions, and the metrics run by them.
_ACROSS = {"orders": (["customers.segment"], ["discounted", "customer_discount", _MODEL_SCOPED]),
           "customers": (["customer_profiles.email"], ["active_revenue", "n_emails"]),
           "visits": (["visitor.segment"], ["n_visits"])}
_EMPTY = {"orders": "amount < 0", "customers": "customers.discount < 0"}


@contextlib.asynccontextmanager
async def _session(env: Env) -> AsyncGenerator[Run]:
    engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(env.store)))

    async def run(payload: Payload) -> list[dict[str, Any]]:
        return (await engine.execute(payload)).data
    try:
        yield run
    finally:
        engine.close()
        engine_factory.invalidate_engine(env.config)


class _Comparison:
    """Runs a payload on both stores and compares; records each payload the original ran."""

    def __init__(self, *, before: Run, after: Run) -> None:
        self.before = before
        self.after = after
        self.executed: list[Payload] = []

    async def check(self, payload: Payload) -> None:
        # The model-scoped re-import keys by the bare name.
        expected = normalized([{(_MODEL_SCOPED if k == f"orders.{_MODEL_SCOPED}" else k): v for k, v in row.items()}
                               for row in await self.before(payload)])
        self.executed.append(payload)
        actual = normalized(await self.after(payload))
        assert actual == expected, f"{expected} != {actual}"


def _cases(payload: Payload) -> dict[str, Payload]:
    """``payload`` split per metric, or per dimension when it has none."""
    if payload.get("metrics"):
        return {m: {**payload, "metrics": [m]} for m in payload["metrics"]}
    return {d: {**payload, "dimensions": [d]} for d in payload["dimensions"]}


async def _compare(*, original: Env, imported: Env, batches: dict[str, Payload]) -> tuple[FailureAccumulator, list[Payload]]:
    """Every batch compared (each case alone when it fails); the failures and the payloads the original ran."""
    acc = FailureAccumulator()
    async with _session(original) as before, _session(imported) as after:
        comparison = _Comparison(before=before, after=after)
        for name, batch in batches.items():
            cases = {f"{name}: {case}": (lambda p=p: comparison.check(p)) for case, p in _cases(batch).items()}
            await acc.run_batch(batch=lambda b=batch: comparison.check(b), cases=cases)
    return acc, comparison.executed


def _dimensions(dataset: SlayerDataset) -> list[str]:
    return [c.name for c in dataset.fields if not c.hidden]


def _matrix(dataset: SlayerDataset, *, across: tuple[list[str], list[str]] | None = None,
            empty: str | None = None) -> dict[str, Payload]:
    """All fields; metrics ungrouped and by all dimensions; time transforms by month; across routes; empty filter."""
    name, dims = dataset.name, _dimensions(dataset)
    base: Payload = {"population": name}
    out = {f"{name} fields": {**base, "dimensions": dims}}
    metrics = [m.name for m in dataset.metrics if m.name]
    if not metrics:
        return out
    plain = [m for m in metrics if m not in _NEEDS_TIME | _NEEDS_PARTITION]
    out[f"{name} ungrouped"] = {**base, "metrics": plain}
    out[f"{name} grouped"] = {**base, "metrics": [m for m in metrics if m not in _NEEDS_TIME], "dimensions": dims}
    if timed := [m for m in metrics if m in _TIME_TRANSFORMS]:
        out[f"{name} by month"] = {**base, "metrics": timed, "time_dimensions": _MONTH}
    if across is not None:
        out[f"{name} across"] = {**base, "dimensions": across[0], "metrics": across[1]}
    if empty is not None:
        out[f"{name} empty"] = {**base, "metrics": plain, "filter": [empty]}
    return out


def _datasets() -> list[SlayerDataset]:
    to_active = DatasetRelationship(to="active_orders", from_columns=["id"], to_columns=["customer_id"],
                          cardinality=RelationshipCardinality.ONE_TO_MANY)
    visitor = DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"], name="visitor",
                        join_type=JoinType.INNER, cardinality=RelationshipCardinality.MANY_TO_ONE)
    to_profile = DatasetRelationship(to="customer_profiles", from_columns=["id"], to_columns=["id"],
                           cardinality=RelationshipCardinality.ONE_TO_ONE)
    profiles = SlayerDataset(name="customer_profiles", source="customers", data_source=DATASOURCE,
                           fields=[col("id", DataType.INTEGER, "c_custkey", primary_key=True),
                                    col("email", DataType.STRING)],
                           metrics=[slayer_metric("n_profiles", "count(*)")])
    rich = rich_orders()
    rich.fields.append(col("LegalType", DataType.STRING, '"LegalType"'))
    rich.metrics += [slayer_metric("n_types", "count_distinct(LegalType)"),
                      slayer_metric("approx", "count_distinct_approx(customer_id)")]
    return [
        customers(relationships=[to_active, to_profile], metrics=[
            slayer_metric("n_customers", "count(*)"), slayer_metric("total_discount", "sum(discount)"),
            slayer_metric("active_revenue", "sum(active_orders.amount)"),
            slayer_metric("n_emails", "count_distinct(customer_profiles.email)")]),
        profiles,
        rich,
        orders(name="active_orders", fields=[*orders_fields(), col("deleted_at", DataType.DATETIME)], relationships=[],
               filters=["deleted_at IS NULL", "status <> 'test'"], metrics=BASIC_METRICS, hidden=True),
        visits(relationships=[visitor], metrics=[slayer_metric("n_visits", "count(*)")], access_tags=["ops"]),
        monthly_revenue(),
    ]


class Trip(BaseModel):
    """The exported datasets and their re-import into a fresh store."""

    original: Env
    imported: Env
    document: dict[str, Any]


@pytest.fixture(scope="module", params=["duckdb", "sqlite"])
def dialect(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def trip(dialect: str, tmp_path_factory: pytest.TempPathFactory) -> Trip:
    """Read-only for the tests: shared by the module."""
    with checked_setup():
        env = await make_env(tmp_path_factory.mktemp(f"trip_{dialect}"), dialect=dialect)
        await save(env, *_datasets())
        document = (await export(env)).document
        imported, _ = await reimport(env, document)
    return Trip(original=env, imported=imported, document=document)


@MODULE_LOOP
async def test_same_results_after_round_trip(trip: Trip) -> None:
    batches: dict[str, Payload] = {}
    for model in _datasets():
        # Stored, so the query-backed dataset carries its derived fields.
        batches |= _matrix(await stored(trip.original, model.name), across=_ACROSS.get(model.name),
                           empty=_EMPTY.get(model.name))
    acc, executed = await _compare(original=trip.original, imported=trip.imported, batches=batches)
    acc.assert_none()
    assert coverage_gaps(document=trip.document, payloads=executed) == _UNGROUPABLE


def _masked_orders() -> SlayerDataset:
    """Masked operands in every aggregate position; ``open``/``test`` groups are all-NULL under the mask."""
    keep = {"id", "amount", "price", "status", "region", "ordered_on"}
    return orders(
        name="masked_orders", relationships=[],
        fields=[*(c for c in orders_fields() if c.name in keep),
                 col("m_amount", expression="amount", filter="status = 'completed'"),
                 col("m_qty", DataType.INTEGER, expression="quantity", filter="region = 'US'"),
                 col("m_paid", DataType.BOOLEAN, expression="is_paid", filter="status <> 'test'")],
        metrics=[slayer_metric("n", "count(*)"), slayer_metric("s", "sum(m_amount)"), slayer_metric("c", "count(m_amount)"),
                  slayer_metric("cd", "count_distinct(m_amount)"), slayer_metric("a", "avg(m_amount)"),
                  slayer_metric("mx", "max(m_amount)"), slayer_metric("r", "corr(m_amount, other=m_qty)"),
                  slayer_metric("cv", "covar_pop(m_amount, other=m_qty)"), slayer_metric("w", "weighted_avg(price, weight=m_qty)"),
                  slayer_metric("p", "sum(m_paid)")],
    )


@pytest.mark.parametrize("dialect", ["duckdb", "sqlite"])
@pytest.mark.parametrize("extensions", [True, False])
async def test_masked_operands_round_trip(tmp_path: Path, dialect: str, extensions: bool) -> None:
    env = await make_env(tmp_path, dialect=dialect)
    model = _masked_orders()
    if not extensions:
        model.metrics = [m for m in model.metrics if m.name != "w"]
    await save(env, model)
    document = (await export(env, extensions=extensions)).document
    imported, _ = await reimport(env, document)
    metrics, dims = [m.name for m in model.metrics], _dimensions(model)
    base: Payload = {"population": model.name, "metrics": metrics}
    empty: Payload = {**base, "filter": ["amount < 0"]}
    batches = {"ungrouped": base, "grouped": {**base, "dimensions": dims}, "empty": empty,
               "empty grouped": {**empty, "dimensions": dims[:2]}}
    acc, executed = await _compare(original=env, imported=imported, batches=batches)
    acc.assert_none()
    assert coverage_gaps(document=document, payloads=executed) == []


def _meta(meta: dict[str, Any] | None) -> dict[str, Any]:
    return {k: v for k, v in (meta or {}).items() if not k.startswith("osi_")}


def _field_shape(dataset: SlayerDataset) -> dict[str, tuple]:
    return {c.name: (c.expression, c.datatype, c.name in dataset.primary_key, [c.name] in dataset.unique_keys,
                     c.label, c.description, c.hidden, c.format, c.granularity, c.time_zone, c.allowed_aggregations,
                     c.filter, _meta(c.meta))
            for c in dataset.fields}


def _metric_shape(dataset: SlayerDataset) -> dict[str, tuple]:
    return {m.name or m.text: (m.expression, m.label, m.datatype, _meta(m.meta)) for m in dataset.metrics}


def _relationship_shape(dataset: SlayerDataset) -> set[tuple]:
    return {(j.to, tuple(map(tuple, j.column_pairs)), j.join_type, j.cardinality, j.name)
            for j in dataset.relationships}


def _dataset_shape(dataset: SlayerDataset) -> tuple:
    queries = [q.model_dump(exclude_none=True) for q in dataset.source_queries or []]
    return (dataset.source_table(), dataset.source_query(), queries, dataset.query_variables, dataset.filters, dataset.hidden,
            dataset.access_tags, dataset.default_time_dimension, [a.model_dump() for a in dataset.aggregations],
            _meta(dataset.meta))


@MODULE_LOOP
async def test_slayer_structure_restored(trip: Trip) -> None:
    env, imported = trip.original, trip.imported
    for original in _datasets():
        restored = await stored(imported, original.name)
        assert _dataset_shape(restored) == _dataset_shape(original), original.name
        assert _relationship_shape(restored) == _relationship_shape(original), original.name
        expected = _metric_shape(original)
        expected.pop(_MODEL_SCOPED, None)
        assert _metric_shape(restored) == expected, original.name
        if not original.source_queries:
            assert _field_shape(restored) == _field_shape(original), original.name
    scoped = await getattr(YAMLStorage(base_dir=str(imported.store)), "list_model_scoped_metrics")(imported.datasource)
    assert _MODEL_SCOPED in {m.name for m in scoped}
    (before,) = await rows(env, {"population": "orders", "metrics": [f"orders.{_MODEL_SCOPED}"]})
    (after,) = await rows(imported, {"metrics": [_MODEL_SCOPED]})
    assert normalized([{"v": after[_MODEL_SCOPED]}]) == normalized([{"v": before[f"orders.{_MODEL_SCOPED}"]}])


@MODULE_LOOP
async def test_filtered_column_split_restored(trip: Trip) -> None:
    completed = (await stored(trip.imported, "orders")).get_field("completed_amount")
    assert completed is not None
    assert (completed.expression, completed.filter) == ("amount", "status = 'completed'")


@MODULE_LOOP
async def test_formula_restored(trip: Trip) -> None:
    aov = (await stored(trip.imported, "orders")).get_metric("aov")
    assert aov is not None
    assert aov.expression == "revenue / n"


@MODULE_LOOP
async def test_second_round_trip_is_stable(trip: Trip) -> None:
    second = (await export(trip.imported)).document
    assert yaml.safe_dump(trip.document, sort_keys=False) == yaml.safe_dump(second, sort_keys=False)


# ───────────────────────────── worked example ──────────────────────────────

def _example_setup() -> ModuleType:
    spec = importlib.util.spec_from_file_location("setup_osi", EXAMPLE_DIR / "setup_osi.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def test_worked_example_round_trip(tmp_path: Path) -> None:
    db = _example_setup().build_shop_duckdb(tmp_path / "shop.duckdb")
    base = Env(db=db, store=tmp_path / "base", dialect="duckdb", datasource="shop_osi")
    base = await fresh_store(base, "base")
    document = yaml.safe_load((EXAMPLE_DIR / "shop.osi.yaml").read_text(encoding="utf-8"))
    first, _ = await reimport(base, document, name="first")
    exported = await export(first)
    second, _ = await reimport(base, exported, name="second")
    scoped: Payload = {"metrics": ["cust_reach", "rev_plus_pop"]}
    batches = {"model-scoped": scoped, "model-scoped grouped": {**scoped, "dimensions": ["orders.status"]}}
    routes = ["orders_to_customers.segment", "orders_to_products.category",
              "orders_to_customers.customers_to_regions.name"]
    for name in ("orders", "customers", "products", "regions"):
        batches |= _matrix(await stored(first, name), across=(routes, ["total_amount"]) if name == "orders" else None)
    acc, executed = await _compare(original=first, imported=second, batches=batches)
    acc.assert_none()
    assert coverage_gaps(document=exported.document, payloads=executed) == []
    storage = YAMLStorage(base_dir=str(second.store))
    assert await getattr(storage, "get_semantic_model_text")("shop", data_source=second.datasource) == doc_text(document)


async def test_source_columns_round_trip(tmp_path: Path) -> None:
    env = await make_env(tmp_path)
    document = flat([ds("orders", fields=[f("order_id", "o_orderkey"), f("amount")], primary_key=["order_id"],
                        metrics=[osi_metric("units", "SUM(source.quantity)"),
                                 osi_metric("total", "SUM(source.amount)")])])
    first, _ = await reimport(env, document, name="first")
    first_export = await export(first)
    assert export_text(first_export) == doc_text(document)
    exported = first_export.document
    validate(exported)
    second, _ = await reimport(env, exported, name="second")
    assert doc_text((await export(second)).document) == doc_text(exported)
    orders_model = await stored(second, "orders")
    assert {c.name for c in orders_model.fields if not c.hidden} == {"order_id", "amount"}
    payload = {"population": "orders", "metrics": ["orders.units", "orders.total"]}
    assert normalized(await rows(second, payload)) == normalized(await rows(first, payload))
    assert normalized(await rows(first, payload)) == normalized([{"orders.units": 11, "orders.total": 46}])
