"""``ARRAY_AGG`` with SQL's meaning: the spec's ``orders`` table, its value matrix and the live-backend check
(spec: aggregations/array-agg).

orders (id, region, status, amount, placed):
  1 N paid 10 1 | 2 N paid 20 2 | 3 N NULL 30 3 | 4 N open 40 4 | 5 S zzz 50 5
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import AsyncGenerator, Callable
from pathlib import Path
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.osi.importer import OsiImportResult, import_osi
from tests._dev1737_fixtures import TableSpec, seed_backend, server_table_statements
from tests._dev2243_fixtures import DS, dataset, document_text, field, make_storage, relationship
from tests._engine_helpers import owned_query_engine, seeded_exec_engine

ORDERS = TableSpec(
    name="orders",
    columns=[("id", "INT"), ("region", "TEXT"), ("status", "TEXT"), ("amount", "INT"), ("placed", "INT")],
    rows=[(1, "N", "paid", 10, 1), (2, "N", "paid", 20, 2), (3, "N", None, 30, 3), (4, "N", "open", 40, 4),
          (5, "S", "zzz", 50, 5)],
)

#: The stored-upgrade ``orders``: statuses paid, paid, NULL, open; regions N, N, NULL, S.
UPGRADE_ORDERS = TableSpec(
    name="orders", columns=[("id", "INT"), ("region", "TEXT"), ("status", "TEXT")],
    rows=[(1, "N", "paid"), (2, "N", "paid"), (3, None, None), (4, "S", "open")],
)

#: Databases that refuse ``ARRAY_AGG`` at plan time → the database name their refusal carries.
REFUSING_DATABASES = {"clickhouse": "ClickHouse", "bigquery": "BigQuery", "sqlite": "SQLite", "mysql": "MySQL",
                      "mariadb": "MariaDB", "tsql": "SQL Server", "oracle": "Oracle", "redshift": "Redshift",
                      "databricks": "Databricks", "spark": "Spark"}
#: Databases that run ``ARRAY_AGG`` with SQL's meaning.
SUPPORTING_DIALECTS = ("duckdb", "postgres", "trino", "presto", "snowflake")


def orders_dataset(*, data_source: str = "test", sql_table: str = "orders", **kw: Any) -> SlayerDataset:
    return SlayerDataset(name="orders", source=sql_table, data_source=data_source, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="region", datatype=DataType.STRING),
        DatasetField(name="status", datatype=DataType.STRING),
        DatasetField(name="amount", datatype=DataType.INTEGER),
        DatasetField(name="placed", datatype=DataType.INTEGER),
    ], primary_key=['id'], **kw)


def orders_statements(*, dialect: str, table: str = "orders") -> list[str]:
    """CREATE + INSERT of ``orders`` (named ``table``) on a server backend."""
    return server_table_statements(ORDERS.model_copy(update={"name": table}), backend=dialect)


def seed_orders_duckdb(db_path: str) -> None:
    seed_backend("duckdb", db_path, [ORDERS])


def seed_orders_sqlite(db_path: str) -> None:
    seed_backend("sqlite", db_path, [ORDERS])


_SEEDS: dict[str, Callable[[str], None]] = {"duckdb": seed_orders_duckdb, "sqlite": seed_orders_sqlite}


@contextlib.asynccontextmanager
async def orders_engine(backend: str = "duckdb", *, datasets: Optional[list[SlayerDataset]] = None,
                        ) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing DuckDB (default) or SQLite engine over ``orders``."""
    async with seeded_exec_engine(dialect=backend, seed=_SEEDS[backend],
                                  datasets=datasets or [orders_dataset()]) as (engine, _):
        yield engine


def body(*metrics: str, grouped: bool = True, filters: tuple[str, ...] = (), **extra: Any) -> dict[str, Any]:
    """A query on ``orders`` measuring each expression as ``v0``, ``v1``, …; ``grouped`` by ``region`` as ``r``."""
    return {"population": "orders",
            **({"dimensions": [{"field": "orders.region", "alias": "r"}]} if grouped else {}),
            "metrics": [{"metric": e, "alias": f"v{i}"} for i, e in enumerate(metrics)],
            **({"filters": list(filters)} if filters else {}), **extra}


async def run(engine: SlayerQueryEngine, query: dict[str, Any]) -> SlayerResponse:
    return await engine.execute(SlayerQuery.model_validate(query))


def as_list(value: Any) -> Optional[list[Any]]:
    """A list cell as a Python list; NULL stays ``None``."""
    return None if value is None else list(value)


def multiset(value: Any) -> Optional[list[Any]]:
    """An unordered list cell, sorted for comparison with NULLs last."""
    items = as_list(value)
    return None if items is None else sorted(items, key=lambda x: (x is None, str(x)))


def per_region(resp: SlayerResponse, key: str = "v0", *, ordered: bool = True) -> dict[str, Any]:
    read = as_list if ordered else multiset
    return {r["r"]: read(r[key]) for r in resp.data}


class Case(BaseModel):
    """One ``ARRAY_AGG`` value of the spec: ``expected`` per region (``ordered=False`` compares multisets)."""

    model_config = ConfigDict(frozen=True)
    name: str
    expression: str
    expected: dict[str, Optional[list[Any]]]
    ordered: bool = True


#: The spec's per-region values (aggregations/array-agg).
CASES: tuple[Case, ...] = (
    Case(name="distinct", expression="ARRAY_AGG(DISTINCT orders.status)", ordered=False,
         expected={"N": ["open", "paid", None], "S": ["zzz"]}),
    Case(name="distinct-lowercase", expression="array_agg(distinct orders.status)", ordered=False,
         expected={"N": ["open", "paid", None], "S": ["zzz"]}),
    Case(name="plain", expression="ARRAY_AGG(orders.status)", ordered=False,
         expected={"N": ["open", "paid", "paid", None], "S": ["zzz"]}),
    Case(name="order-by-another-key", expression="ARRAY_AGG(orders.status ORDER BY orders.placed DESC)",
         expected={"N": ["open", None, "paid", "paid"], "S": ["zzz"]}),
    Case(name="distinct-asc", expression="ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status)",
         expected={"N": ["open", "paid", None], "S": ["zzz"]}),
    Case(name="distinct-desc", expression="ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status DESC)",
         expected={"N": [None, "paid", "open"], "S": ["zzz"]}),
    Case(name="nulls-first", expression="ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status NULLS FIRST)",
         expected={"N": [None, "open", "paid"], "S": ["zzz"]}),
    Case(name="desc-nulls-last",
         expression="ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status DESC NULLS LAST)",
         expected={"N": ["paid", "open", None], "S": ["zzz"]}),
    Case(name="filter-excludes-rows", expression="ARRAY_AGG(orders.status) FILTER (WHERE orders.amount >= 30)",
         ordered=False, expected={"N": ["open", None], "S": ["zzz"]}),
    Case(name="filter-no-rows-keeps-the-row", expression="ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45)",
         expected={"N": None, "S": ["zzz"]}),
    Case(name="integers", expression="ARRAY_AGG(orders.amount ORDER BY orders.amount DESC)",
         expected={"N": [40, 30, 20, 10], "S": [50]}),
    Case(name="only-a-null", expression="ARRAY_AGG(orders.status) FILTER (WHERE orders.id = 3)",
         expected={"N": [None], "S": None}),
    Case(name="integer-and-null",
         expression="ARRAY_AGG(nullif(orders.amount, 30) ORDER BY orders.placed) FILTER (WHERE orders.id IN (1, 3))",
         expected={"N": [10, None], "S": None}),
)
CASE_IDS = [c.name for c in CASES]

#: ``ORDER BY`` over two keys, whole table: region DESC, then placed.
TWO_KEYS = "ARRAY_AGG(orders.status ORDER BY orders.region DESC, orders.placed)"
TWO_KEYS_VALUE = ["zzz", "paid", "paid", None, "open"]
#: A filter no row passes.
NO_ROWS = "orders.amount > 1000"


def _ints(value: Optional[list[Any]]) -> Optional[list[Any]]:
    return None if value is None else [int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v
                                       for v in value]


async def check_array_agg(engine: SlayerQueryEngine) -> None:
    """Every ``CASES`` value, the two-key order and the no-rows NULL on a live engine; failures reported together."""
    failures: list[str] = []
    for case in CASES:
        try:
            resp = await run(engine, body(case.expression))
            got = {k: _ints(v) for k, v in per_region(resp, ordered=case.ordered).items()}
            want = {k: (v if case.ordered or v is None else multiset(v)) for k, v in case.expected.items()}
            if got != want:
                failures.append(f"{case.name}: got {got!r}, expected {want!r}\nSQL:\n{resp.sql}")
        except Exception as exc:  # noqa: BLE001 — report every failing case, not the first
            failures.append(f"{case.name}: {type(exc).__name__}: {exc}")
    try:
        resp = await run(engine, body(TWO_KEYS, grouped=False))
        if as_list(resp.data[0]["v0"]) != TWO_KEYS_VALUE:
            failures.append(f"two-keys: got {resp.data!r}\nSQL:\n{resp.sql}")
    except Exception as exc:  # noqa: BLE001
        failures.append(f"two-keys: {type(exc).__name__}: {exc}")
    for name, expression in (("no-rows", "ARRAY_AGG(orders.status)"),
                             ("no-rows-filtered", "ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 1)")):
        try:
            resp = await run(engine, body(expression, grouped=False, filters=(NO_ROWS,)))
            if [r["v0"] for r in resp.data] != [None]:
                failures.append(f"{name}: got {resp.data!r}\nSQL:\n{resp.sql}")
        except Exception as exc:  # noqa: BLE001
            failures.append(f"{name}: {type(exc).__name__}: {exc}")
    assert not failures, "\n\n".join(failures)


def refusal_pattern(database: str) -> str:
    """A refusal naming ``ARRAY_AGG``, ``database`` and the ``collect`` of its argument."""
    return rf"(?is)(?=.*array_agg)(?=.*{re.escape(database)})(?=.*collect\(.+\))"


async def check_array_agg_refused(engine: SlayerQueryEngine, *, database: str) -> None:
    """Every ``CASES`` expression is refused at plan time naming ``ARRAY_AGG``, ``database`` and ``collect(x)``."""
    failures: list[str] = []
    for case in CASES:
        try:
            await run(engine, body(case.expression))
            failures.append(f"{case.name}: ran, expected a refusal naming {database!r}")
        except SlayerError as exc:
            if not re.search(refusal_pattern(database), str(exc)):
                failures.append(f"{case.name}: refusal does not name ARRAY_AGG, {database} and collect(x): {exc}")
    assert not failures, "\n\n".join(failures)


# --------------------------------------------------------------------------- #
# Ossie documents over ``orders``
# --------------------------------------------------------------------------- #
#: ``regions`` (code): N, S and W — W has no orders.
REGIONS = TableSpec(name="regions", columns=[("code", "TEXT")], rows=[("N",), ("S",), ("W",)])

DOCUMENT = "orders_doc"


def ansi_metric(name: str, sql: str) -> dict[str, Any]:
    """A metric whose only expression is an ``ANSI_SQL`` entry."""
    return {"name": name, "expression": {"nonportable_dialects": [{"dialect": "ANSI_SQL", "expression": sql}]}}


def orders_document(*metrics: dict[str, Any], with_regions: bool = False) -> str:
    """A document declaring ``orders`` with ``metrics``; ``with_regions`` adds ``regions`` and ``orders → regions``."""
    orders = dataset("orders", primary_key=["id"], fields=[
        field("id", datatype="Integer"), field("region"), field("status"), field("amount", datatype="Integer"),
        field("placed", datatype="Integer"),
    ], metrics=list(metrics))
    if not with_regions:
        return document_text(name=DOCUMENT, datasets=[orders])
    regions = dataset("regions", primary_key=["code"], fields=[field("code")])
    return document_text(name=DOCUMENT, datasets=[orders, regions], relationships=[
        relationship("orders_to_regions", src="orders", to="regions", from_columns=["region"], to_columns=["code"])])


@contextlib.asynccontextmanager
async def imported_orders(tmp: Path, *, backend: str, text: str,
                          ) -> AsyncGenerator[tuple[SlayerQueryEngine, OsiImportResult]]:
    """``text`` freshly imported through ``import_osi`` into an engine over seeded ``orders`` and ``regions``."""
    db = tmp / f"seed.{'duckdb' if backend == 'duckdb' else 'db'}"
    seed_backend(backend, str(db), [ORDERS, REGIONS])
    path = tmp / "doc" / f"{DOCUMENT}.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    config = DatasourceConfig(name=DS, type=backend, database=str(db))
    async with owned_query_engine(storage=make_storage("yaml", tmp), datasources=[config]) as engine:
        result = await import_osi(storage=engine.storage, path=path, data_source=DS, engine=engine)
        yield engine, result


def import_problems(result: OsiImportResult) -> list[str]:
    """Every refusal and report entry of an import."""
    return [*(f"refused {r.file}: {r.reasons}" for r in result.refused),
            *(f"[{e.kind}] {e.entity}: {e.message}" for e in result.entries)]
