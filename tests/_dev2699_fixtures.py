"""Seed and engine for the tests whose declared names start with ``__slayer_`` (spec: queries/identifier-case).

Datasource ``test``; both backends::

    orders (order_id, customer_id, amount, qty, ordered_at, status):
        O1 C1 100 1 2025-01-05 paid | O2 C1 200 2 2025-01-20 open | O3 C2 50 3 2025-02-10 paid
        O4 C3 300 4 2025-03-15 open
    customers (customer_id, region, spend, row_ref), no key:
        C1 EAST 10 7 | C2 EAST 20 7 | C3 WEST 30 8 | C4 NORTH 40 9
    labels (customer_id, label): C1 l1 | C2 l2 | C3 l3 | C4 l4
    regions (name): N | S
    facts (id, grp, amount, qty, ordered_at): 1 a 100 1 2025-01-05 | 2 a 200 2 2025-01-20 | 3 b 50 3 2025-02-10
    links (id, fact_id): 10 1 | 11 1 | 12 3

``customers_named`` is ``customers`` with ``row_ref`` spelled ``__slayer_row_id``; ``facts_named`` is ``facts`` plus
one column per ``GENERATED_COLUMNS`` entry. A reference run reads the plain table: an undeclared physical column
spelled like a generated one is out of scope. DuckDB adds ``tags`` to both facts tables:
['x', 'y', 'x'] | ['y'] | [].
"""

from __future__ import annotations

import contextlib
import os
import sys
import tempfile
import threading
from collections.abc import AsyncGenerator, Callable, Generator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from types import FrameType
from typing import Any

import duckdb

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.storage.sqlite_conn import transaction
from tests._dev2243_fixtures import make_storage, store_document
from tests._engine_helpers import owned_query_engine, seeded_exec_engine

BACKENDS = ("duckdb", "sqlite")
DS = "test"
#: The module holding the one minting door, and the door itself.
DOOR_MODULE = "slayer.core.minting"
DOOR = "mint"

#: Columns of ``facts`` named as SLayer names its own today, each with its values per fact row.
GENERATED_COLUMNS: dict[str, list[float]] = {
    "__slayer_w_running": [11.0, 12.0, 13.0],
    "__slayer_position": [41.0, 42.0, 43.0],
    "__slayer_source_amount": [21.0, 22.0, 23.0],
    "__slayer_column_0": [31.0, 32.0, 33.0],
}
ROW_IDS = [7, 7, 8, 9]


def _q(name: str) -> str:
    return '"' + name + '"'


def _facts_statements(backend: str, *, table: str, generated: bool) -> list[str]:
    real = "DOUBLE" if backend == "duckdb" else "REAL"
    columns = ["id INTEGER", "grp TEXT", f"amount {real}", f"qty {real}", "ordered_at DATE"]
    columns += [f"{_q(c)} {real}" for c in GENERATED_COLUMNS] if generated else []
    columns += ["tags VARCHAR[]"] if backend == "duckdb" else []
    tag_values = ["['x', 'y', 'x']", "['y']", "[]"]
    facts = [(1, "a", 100.0, 1.0, "2025-01-05"), (2, "a", 200.0, 2.0, "2025-01-20"), (3, "b", 50.0, 3.0, "2025-02-10")]
    out = []
    for i, (fid, grp, amount, qty, day) in enumerate(facts):
        cells = [str(fid), f"'{grp}'", str(amount), str(qty), f"'{day}'"]
        cells += [str(v[i]) for v in GENERATED_COLUMNS.values()] if generated else []
        cells += [tag_values[i]] if backend == "duckdb" else []
        out.append(f"({', '.join(cells)})")
    return [f"CREATE TABLE {table} ({', '.join(columns)})", f"INSERT INTO {table} VALUES " + ", ".join(out)]


def _customers_statements(backend: str, *, table: str, row_column: str) -> list[str]:
    real = "DOUBLE" if backend == "duckdb" else "REAL"
    values = ", ".join(f"('{c}', '{r}', {s}, {i})" for c, r, s, i in zip(
        ["C1", "C2", "C3", "C4"], ["EAST", "EAST", "WEST", "NORTH"], [10, 20, 30, 40], ROW_IDS))
    return [f"CREATE TABLE {table} (customer_id TEXT, region TEXT, spend {real}, {_q(row_column)} INTEGER)",
            f"INSERT INTO {table} VALUES {values}"]


def _statements(backend: str) -> list[str]:
    real = "DOUBLE" if backend == "duckdb" else "REAL"
    return [
        f"CREATE TABLE orders (order_id TEXT, customer_id TEXT, amount {real}, qty {real}, ordered_at DATE, "
        "status TEXT)",
        "INSERT INTO orders VALUES ('O1', 'C1', 100, 1, '2025-01-05', 'paid'), ('O2', 'C1', 200, 2, '2025-01-20', "
        "'open'), ('O3', 'C2', 50, 3, '2025-02-10', 'paid'), ('O4', 'C3', 300, 4, '2025-03-15', 'open')",
        *_customers_statements(backend, table="customers", row_column="row_ref"),
        *_customers_statements(backend, table="customers_named", row_column="__slayer_row_id"),
        "CREATE TABLE labels (customer_id TEXT, label TEXT)",
        "INSERT INTO labels VALUES ('C1', 'l1'), ('C2', 'l2'), ('C3', 'l3'), ('C4', 'l4')",
        "CREATE TABLE regions (name TEXT)",
        "INSERT INTO regions VALUES ('N'), ('S')",
        *_facts_statements(backend, table="facts", generated=False),
        *_facts_statements(backend, table="facts_named", generated=True),
        "CREATE TABLE links (id INTEGER, fact_id INTEGER)",
        "INSERT INTO links VALUES (10, 1), (11, 1), (12, 3)",
    ]


def seed(backend: str) -> Callable[[str], None]:
    def run(db_path: str) -> None:
        if backend == "duckdb":
            with contextlib.closing(duckdb.connect(db_path)) as con:
                for stmt in _statements(backend):
                    con.execute(stmt)
            return
        with transaction(db_path) as con:
            for stmt in _statements(backend):
                con.execute(stmt)
    return run


def f(name: str, datatype: DataType = DataType.STRING, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **extra)


def to(target: str, *, name: str | None = None, src: str = "customer_id", dst: str = "customer_id"
       ) -> DatasetRelationship:
    return DatasetRelationship(to=target, name=name, from_columns=[src], to_columns=[dst])


def orders_dataset(*, relationships: list[DatasetRelationship] | None = None,
                   fields: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="orders", data_source=DS, primary_key=["order_id"],
        default_time_dimension="ordered_at",
        fields=[f("order_id"), f("customer_id"), f("amount", DataType.FLOAT), f("qty", DataType.FLOAT),
                f("ordered_at", DataType.DATE), f("status"), *(fields or [])],
        relationships=[to("customers")] if relationships is None else relationships,
    )


def customers_dataset(*, row_field: str | None = None, relationships: list[DatasetRelationship] | None = None,
                      fields: list[DatasetField] | None = None) -> SlayerDataset:
    """Keyless; ``row_field`` names a field reading its column: ``row_ref`` (table ``customers``) or
    ``__slayer_row_id`` (table ``customers_named``)."""
    extra = [f(row_field, DataType.INTEGER)] if row_field else []
    return SlayerDataset(
        name="customers", source="customers" if row_field in (None, "row_ref") else "customers_named", data_source=DS,
        fields=[f("customer_id"), f("region"), f("spend", DataType.FLOAT), *extra, *(fields or [])],
        relationships=relationships or [],
    )


def labels_dataset(name: str = "labels", *, fields: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name=name, source="labels", data_source=DS, primary_key=["customer_id"],
                         fields=[f("customer_id"), f("label"), *(fields or [])])


def regions_dataset(name: str = "regions", *, fields: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name=name, source="regions", data_source=DS, primary_key=["name"],
                         fields=[f("name"), *(fields or [])])


def facts_dataset(*, declared: bool, backend: str, fields: list[DatasetField] | None = None) -> SlayerDataset:
    """``running`` (windowed), ``doubled`` (portable, reads the undeclared ``qty``), ``src_total`` (reads
    ``source.amount``) and, on DuckDB, the list ``tags``; ``declared`` reads ``facts_named`` and adds a field per
    ``GENERATED_COLUMNS``."""
    own = [f("id", DataType.INTEGER), f("grp"), f("ordered_at", DataType.DATE),
           f("running", DataType.FLOAT, expression="SUM(qty) OVER (ORDER BY id)"),
           f("doubled", DataType.FLOAT, expression="qty * 2")]
    if backend == "duckdb":
        own.append(f("tags", DataType.ARRAY, element_type=DataType.STRING))
    if declared:
        own += [f(c, DataType.FLOAT) for c in GENERATED_COLUMNS]
    return SlayerDataset(name="facts", source="facts_named" if declared else "facts", data_source=DS, primary_key=["id"],
                         fields=[*own, *(fields or [])],
                         metrics=[DatasetMetric(name="src_total", expression="sum(source.amount)")])


def links_dataset(*, fields: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name="links", source="links", data_source=DS, primary_key=["id"],
                         fields=[f("id", DataType.INTEGER), f("fact_id", DataType.INTEGER), *(fields or [])],
                         relationships=[to("facts", src="fact_id", dst="id")])


@contextlib.asynccontextmanager
async def engine_over(backend: str, datasets: list[SlayerDataset]) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=seed(backend), datasets=datasets, cache=False) as (eng, _db):
        yield eng


@contextlib.asynccontextmanager
async def document_engine_over(backend: str, documents: tuple[str, ...], *, kind: str = "yaml",
                               ) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over the seed with ``documents`` stored as Ossie documents in datasource ``test``."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, f"seed.{'duckdb' if backend == 'duckdb' else 'db'}")
        seed(backend)(db_path)
        storage = make_storage(kind, Path(tmp))
        datasource = DatasourceConfig(name=DS, type=backend, database=db_path)
        async with owned_query_engine(storage=storage, datasources=[datasource]) as eng:
            for text in documents:
                await store_document(storage, text, data_source=DS)
            yield eng


def _plain(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float, Decimal)):
        return round(float(value), 6)
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:10]
    if isinstance(value, (list, tuple)):
        return tuple(_plain(v) for v in value)
    return value


def rows(response: SlayerResponse) -> list[tuple[tuple[str, Any], ...]]:
    """The response's rows as sorted ``(key, value)`` tuples, order-free and type-normalised."""
    return sorted((tuple(sorted((k, _plain(v)) for k, v in r.items())) for r in response.data), key=repr)


def values(response: SlayerResponse) -> list[tuple[Any, ...]]:
    """The response's rows as value tuples in column order, order-free."""
    return sorted((tuple(_plain(r[c]) for c in response.columns) for r in response.data), key=repr)


@contextlib.contextmanager
def recorded_mints(door: Callable[..., str]) -> Generator[list[str]]:
    """Every name ``door`` returns, on any thread, while the block runs; a profiler, so a caller that imported the
    door by name is recorded too. Prior profile hooks are restored."""
    found: list[str] = []
    code = door.__code__
    prior_sys, prior_threads = sys.getprofile(), threading.getprofile()

    def profile(frame: FrameType, event: str, arg: Any) -> None:
        if event == "return" and frame.f_code is code and isinstance(arg, str):
            found.append(arg)

    # Python 3.12+ reaches running threads too; 3.11 only those started in the block.
    set_threads = getattr(threading, "setprofile_all_threads", threading.setprofile)
    sys.setprofile(profile)
    set_threads(profile)
    try:
        yield found
    finally:
        set_threads(prior_threads)
        sys.setprofile(prior_sys)
