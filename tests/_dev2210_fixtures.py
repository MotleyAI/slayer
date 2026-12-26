"""Shared fixtures for dataset filters as filtered datasets: the ``orders`` / ``returns`` / ``shipments`` tables and their datasets.

orders    (id, status, amount, ordered_at): 1 done 100 2024-01-10 | 2 done 200 2024-02-10 | 3 done 300 2024-03-10
                                            | 4 open 400 2024-02-20
returns   (id, order_id, reason):           10 1 damaged | 11 1 late | 12 2 damaged | 13 4 damaged
shipments (id, order_ref, carrier):         20 1 ups | 21 1 ups | 22 2 dhl | 23 3 ups  (order_ref not unique)
carriers  (id, name):                       1 ups | 2 dhl  (related to nothing)
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import AsyncGenerator, Sequence
from typing import Any

import pytest

from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.generator import SQLGenerator
from slayer.storage.sqlite_conn import transaction
from tests._engine_helpers import seeded_exec_engine
from tests._pg_helpers import pg_database, pg_query_engine

DDL = (
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, status VARCHAR(10), amount INTEGER, ordered_at DATE)",
    "INSERT INTO orders VALUES (1, 'done', 100, '2024-01-10'), (2, 'done', 200, '2024-02-10'), "
    "(3, 'done', 300, '2024-03-10'), (4, 'open', 400, '2024-02-20')",
    "CREATE TABLE returns (id INTEGER PRIMARY KEY, order_id INTEGER, reason VARCHAR(10))",
    "INSERT INTO returns VALUES (10, 1, 'damaged'), (11, 1, 'late'), (12, 2, 'damaged'), (13, 4, 'damaged')",
    "CREATE TABLE shipments (id INTEGER PRIMARY KEY, order_ref INTEGER, carrier VARCHAR(10))",
    "INSERT INTO shipments VALUES (20, 1, 'ups'), (21, 1, 'ups'), (22, 2, 'dhl'), (23, 3, 'ups')",
    "CREATE TABLE carriers (id INTEGER PRIMARY KEY, name VARCHAR(10))",
    "INSERT INTO carriers VALUES (1, 'ups'), (2, 'dhl')",
)

BACKENDS = ("sqlite", "duckdb", "postgres")


def seed(dialect: str, db_path: str, statements: Sequence[str] = DDL) -> None:
    if dialect == "sqlite":
        with transaction(db_path) as con:
            for statement in statements:
                con.execute(statement)
        return
    duckdb = pytest.importorskip("duckdb")
    with contextlib.closing(duckdb.connect(db_path)) as con:
        for statement in statements:
            con.execute(statement)


def _id(**kw: Any) -> DatasetField:
    return DatasetField(name="id", datatype=DataType.INTEGER, **kw)


def _order_fields() -> list[DatasetField]:
    return [
        _id(), DatasetField(name="status", datatype=DataType.STRING), DatasetField(name="amount", datatype=DataType.INTEGER),
        DatasetField(name="ordered_at", datatype=DataType.DATE),
    ]


def _returns(name: str, *, relationships: list[DatasetRelationship], extra: Sequence[DatasetField] = (), **kw: Any) -> SlayerDataset:
    return SlayerDataset(
        name=name, data_source="test", source="returns", primary_key=["id"],
        fields=[_id(), DatasetField(name="order_id", datatype=DataType.INTEGER), DatasetField(name="reason", datatype=DataType.STRING), *extra],
        relationships=relationships, **kw,
    )


def _to(target: str, *, pairs: tuple[str, str] = ("order_id", "id"), **kw: Any) -> DatasetRelationship:
    return DatasetRelationship(to=target, from_columns=[pairs[0]], to_columns=[pairs[1]], **kw)


def _orders(name: str, **kw: Any) -> SlayerDataset:
    return SlayerDataset(name=name, data_source="test", source="orders", primary_key=["id"], fields=_order_fields(), **kw)


M2O = RelationshipCardinality.MANY_TO_ONE


def native(name: str, text: str, *, datatype: DataType = DataType.STRING) -> DatasetField:
    """A field whose definition is the dialect entry ``text`` on every fixture dialect."""
    return DatasetField(name=name, datatype=datatype, expression=ExpressionObject(nonportable_dialects=[
        DialectEntry(dialect=d, expression=text) for d in ("CLICKHOUSE", "DUCKDB", "POSTGRES", "SQLITE")]))


def probe_datasets() -> list[SlayerDataset]:
    """Datasets on ``returns`` whose filters read a query-backed dataset."""
    to_qb = _to("done_orders_qb", cardinality=M2O)
    qb_status = native("qb_status", "done_orders_qb.status")
    return [
        _returns("probe", relationships=[to_qb, _to("orders", cardinality=M2O)], filters=["done_orders_qb.status = 'done'"]),
        _returns("probe_unproven", relationships=[_to("done_orders_qb")], filters=["done_orders_qb.status = 'done'"]),
        _returns("probe_trusted", relationships=[_to("done_orders_qb", cardinality=M2O, trusted=True)],
                 filters=["done_orders_qb.status = 'done'"]),
        _returns("probe_parent", relationships=[_to("probe", pairs=("id", "id"), cardinality=M2O)]),
        _returns("probe_own_derived", relationships=[to_qb], extra=[qb_status], filters=["probe_own_derived.qb_status = 'done'"]),
        _returns("probe_status", relationships=[to_qb], extra=[qb_status]),
        _returns("probe_joined_derived", relationships=[_to("probe_status", pairs=("id", "id"), cardinality=M2O)],
                 filters=["probe_status.qb_status = 'done'"]),
        _returns("win", relationships=[to_qb], extra=[
            native("rn", "row_number() over (partition by done_orders_qb.status order by id)", datatype=DataType.INTEGER)]),
        _returns("probe_win", relationships=[_to("win", pairs=("id", "id"), cardinality=M2O)], filters=["win.rn = 1"]),
        _returns("probe_deep", relationships=[_to("done_big_qb", cardinality=M2O)], filters=["done_big_qb.id is not null"]),
    ]


def table_datasets() -> list[SlayerDataset]:
    """Every table- and SQL-backed dataset of the fixture."""
    to_shipments = [_to("shipments", pairs=("id", "order_ref"))]
    return [
        _orders("orders"),
        _orders("done_orders", filters=["status = 'done'"]),
        _orders("ups_orders", relationships=to_shipments, filters=["shipments.carrier = 'ups'"]),
        _orders("ups_or_big_orders", relationships=to_shipments, filters=["shipments.carrier = 'ups' or amount > 350"]),
        _orders("split_entry_orders", relationships=to_shipments, filters=["shipments.id = 20", "shipments.id = 21"]),
        _orders("joint_entry_orders", relationships=to_shipments, filters=["shipments.id = 20 and shipments.id = 21"]),
        SlayerDataset(name="shipments", data_source="test", source="shipments", primary_key=["id"], fields=[
            _id(), DatasetField(name="order_ref", datatype=DataType.INTEGER), DatasetField(name="carrier", datatype=DataType.STRING),
        ]),
        SlayerDataset(name="carriers", data_source="test", source="carriers", primary_key=["id"], fields=[
            _id(), DatasetField(name="name", datatype=DataType.STRING),
        ]),
        _returns("returns", relationships=[_to("done_orders"), _to("ups_orders")],
                 extra=[DatasetField(name="done_status", datatype=DataType.STRING, expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="done_orders.status") for d in ("CLICKHOUSE", "DUCKDB", "POSTGRES", "SQLITE")]))]),
        _returns("late_returns", relationships=[_to("orders")], filters=["reason = 'late'"]),
        _returns("returns_of_done", relationships=[_to("done_orders")], filters=["done_orders.id is not null"]),
        _returns("returns_inner", relationships=[_to("done_orders", join_type=JoinType.INNER)]),
        SlayerDataset(name="done_orders_sql", data_source="test", source="SELECT id, status FROM orders", primary_key=["id"],
                    fields=[_id(), DatasetField(name="status", datatype=DataType.STRING)], filters=["status = 'done'"]),
        _returns("returns_sql", relationships=[_to("done_orders_sql")]),
        _returns("returns_qb", relationships=[_to("done_orders_qb")]),
        *probe_datasets(),
    ]


def _qb(name: str, *, dimensions: list[str], population: str = "orders", **kw: Any) -> SlayerDataset:
    return SlayerDataset(name=name, data_source="test", source_queries=[
        SlayerQuery.model_validate({"population": population, "dimensions": dimensions})], **kw)


def query_backed_dataset() -> SlayerDataset:
    """``done_orders_qb``: a query-backed dataset over ``orders``, filtered to done orders."""
    return _qb("done_orders_qb", dimensions=["orders.id", "orders.status"], filters=["status = 'done'"])


def query_backed_datasets() -> list[SlayerDataset]:
    """Every query-backed dataset of the fixture, in save order; ``done_big_qb``'s filter reads ``big_orders_qb``."""
    return [
        query_backed_dataset(),
        _qb("big_orders_qb", dimensions=["orders.id", "orders.amount"], filters=["amount >= 200"]),
        _qb("done_big_qb", dimensions=["orders.id", "orders.status"],
            filters=["status = 'done'", "big_orders_qb.amount >= 200"],
            relationships=[DatasetRelationship(to="big_orders_qb", from_columns=["id"], to_columns=["id"], cardinality=M2O)]),
    ]


def broken_datasets() -> list[SlayerDataset]:
    """``broken_qb`` cannot be planned (its population does not exist); ``probe_broken``'s filter reads it."""
    return [
        _qb("broken_qb", population="no_such_dataset", dimensions=["no_such_dataset.id"]),
        _returns("probe_broken", relationships=[_to("broken_qb", cardinality=M2O), _to("orders", cardinality=M2O)],
                 filters=["broken_qb.id is not null"]),
    ]


def loop_datasets(*, filters: Sequence[str] = ("loop_qb.n > 0",)) -> tuple[SlayerDataset, SlayerDataset]:
    """``probe_loop``, whose filter reads ``loop_qb``, a query-backed dataset computed from ``probe_loop``."""
    loop_qb = SlayerDataset(name="loop_qb", data_source="test", source_queries=[SlayerQuery.model_validate({
        "population": "probe_loop", "dimensions": ["probe_loop.order_id"],
        "metrics": [{"metric": "count(probe_loop.id)", "alias": "n"}]})])
    probe_loop = _returns("probe_loop", relationships=[_to("loop_qb", pairs=("order_id", "order_id"), cardinality=M2O)],
                          filters=list(filters))
    return probe_loop, loop_qb


@contextlib.asynccontextmanager
async def filtered_engine(backend: str, request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over the fixture tables on ``backend`` holding every fixture dataset."""
    if backend == "postgres":
        info = request.getfixturevalue("postgresql_proc")
        base_dir = str(request.getfixturevalue("tmp_path") / "store")
        with pg_database(info, statements=DDL, name="test") as ds:
            async with pg_query_engine(ds, base_dir=base_dir, datasets=table_datasets(), validate=False) as engine:
                await _save_query_backed(engine)
                yield engine
        return
    if backend == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(
        dialect=backend, seed=lambda p: seed(backend, p), datasets=table_datasets(),
    ) as (engine, _db):
        await _save_query_backed(engine)
        yield engine


async def _save_query_backed(engine: SlayerQueryEngine) -> None:
    for dataset in query_backed_datasets():
        await engine.save_dataset(dataset)


def seeded_file(backend: str, tmp_dir: str) -> str:
    """A seeded sqlite/duckdb file for raw-SQL execution."""
    path = os.path.join(tmp_dir, f"raw.{backend}")
    seed(backend, path)
    return path


def bundle(source: str, *, dialect: str, datasets: Sequence[SlayerDataset] | None = None) -> ResolvedSourceBundle:
    by_name = {m.name: m for m in (datasets if datasets is not None else table_datasets())}
    return ResolvedSourceBundle(
        dialect=dialect_for_ds_type(dialect).sqlglot_name, datasource_type=dialect, population=by_name[source],
        referenced_datasets=[m for n, m in by_name.items() if n != source],
    )


def render(query: dict[str, Any], *, dialect: str, force_association: bool = False) -> str:
    """The SQL ``query`` renders to on ``dialect`` straight from the planner (no engine-level gating);
    ``force_association`` renders every filter read as its association, never inlined."""
    q = SlayerQuery.model_validate(query)
    assert isinstance(q.population, str)
    b = bundle(q.population, dialect=dialect)
    gen = SQLGenerator(dialect=dialect_for_ds_type(dialect), force_association_filters=force_association)
    return gen.generate_from_planned(plan_query(query=q, bundle=b), bundle=b)


def ids(resp: SlayerResponse, source: str) -> set[int]:
    return {int(row[f"{source}.id"]) for row in resp.data}


def by_id(resp: SlayerResponse, source: str, column: str) -> dict[int, Any]:
    key = column if "." in column else f"{source}.{column}"
    got = {int(row[f"{source}.id"]): row[key] for row in resp.data}
    assert len(got) == len(resp.data), f"duplicate {source}.id rows: {resp.data}"
    return got
