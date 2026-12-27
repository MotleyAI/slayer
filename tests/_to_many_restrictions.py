"""The to-many restriction scenarios every database runs (spec: sql/statement-assembly › A restriction across a to-many
relationship runs on every database).

    customers (id, tier):                         1 gold | 2 silver | 3 silver | 4 silver
    orders    (id, customer_id, status, amount):  10 2 ok 5 | 11 2 bad 0 | 12 3 bad 7
    accounts  (code, tier), keyless:              NULL gold | NULL silver | 5 gold | 5 silver | 6 silver | 6 silver
    entries   (account_code, status), keyless:    5 bad

Tables are named ``tm_<name>``; ``customers → orders`` and ``accounts → entries`` are one-to-many.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Mapping, Sequence
from decimal import Decimal
from typing import Any, Optional

import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.optimizer.scope import Scope, ScopeType, traverse_scope

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev1737_fixtures import SERVER_TYPES, SPARK_TABLE, TableSpec, seed_backend, seed_statements
from tests._engine_helpers import seeded_exec_engine

TABLE_PREFIX = "tm_"
_TYPES_OF = {"mariadb": "mysql", "motherduck": "duckdb"}
_SUFFIX = {"clickhouse": " ENGINE = MergeTree ORDER BY tuple()", "spark": SPARK_TABLE}

TABLES = (
    TableSpec(name="customers", columns=[("id", "INT"), ("tier", "TEXT")],
              rows=[(1, "gold"), (2, "silver"), (3, "silver"), (4, "silver")]),
    TableSpec(name="orders", columns=[("id", "INT"), ("customer_id", "INT"), ("status", "TEXT"), ("amount", "DOUBLE")],
              rows=[(10, 2, "ok", 5.0), (11, 2, "bad", 0.0), (12, 3, "bad", 7.0)]),
    TableSpec(name="accounts", columns=[("code", "INT"), ("tier", "TEXT")],
              rows=[(None, "gold"), (None, "silver"), (5, "gold"), (5, "silver"), (6, "silver"), (6, "silver")]),
    TableSpec(name="entries", columns=[("account_code", "INT"), ("status", "TEXT")], rows=[(5, "bad")]),
)

NULL_EXTENDED = "customers.tier = 'gold' or orders.status = 'ok'"
NULL_REJECTING = "orders.status = 'ok'"


class Scenario(BaseModel):
    """A query and the exact rows (projected on ``keys``, sorted) it returns."""

    model_config = ConfigDict(frozen=True)

    query: dict[str, Any]
    keys: tuple[str, ...]
    expected: tuple[tuple[Any, ...], ...]


def _count(dataset: str, **extra: Any) -> dict[str, Any]:
    return {"metrics": [{"metric": f"count({dataset}.*)", "alias": "n"}], **extra}


def _accounts(predicate: str) -> dict[str, Any]:
    return {"population": "accounts", "dimensions": ["accounts.code", "accounts.tier"], "filters": [predicate],
            "distinct_dimension_values": False}


#: The four shared scenarios, by spec scenario.
SCENARIOS: dict[str, Scenario] = {
    "dataset-filter": Scenario(query=_count("buying_customers"), keys=("n",), expected=((2,),)),
    "dataset-filter-absence": Scenario(
        query={"population": "idle_customers", "dimensions": ["idle_customers.id"]}, keys=("idle_customers.id",),
        expected=((1,), (4,))),
    "null-extended": Scenario(query=_count("customers", population="customers", filters=[NULL_EXTENDED]), keys=("n",),
                              expected=((2,),)),
    "keys-null-extended": Scenario(
        query=_accounts("accounts.tier = 'gold' or entries.status = 'ok'"), keys=("accounts.code", "accounts.tier"),
        expected=((5, "gold"), (None, "gold"))),
    "keys-absence": Scenario(
        query=_accounts("entries.account_code is null"), keys=("accounts.code", "accounts.tier"),
        expected=((6, "silver"), (6, "silver"), (None, "gold"), (None, "silver"))),
}

#: A filter pushed across a to-many hop inside an expanded query-backed stage.
STAGE_SCENARIO = Scenario(query=_count("ok_customers"), keys=("n",), expected=((1,),))


def _field(name: str, datatype: DataType) -> DatasetField:
    return DatasetField(name=name, datatype=datatype)


def _to_many(target: str, *, pairs: tuple[str, str]) -> DatasetRelationship:
    return DatasetRelationship(to=target, from_columns=[pairs[0]], to_columns=[pairs[1]],
                               cardinality=RelationshipCardinality.ONE_TO_MANY)


def _customers(name: str, *, data_source: str, prefix: str, filters: Optional[list[str]] = None) -> SlayerDataset:
    return SlayerDataset(
        name=name, data_source=data_source, source=f"{prefix}{TABLE_PREFIX}customers", primary_key=["id"],
        fields=[_field("id", DataType.INTEGER), _field("tier", DataType.STRING)],
        relationships=[_to_many("orders", pairs=("id", "customer_id"))], filters=filters or [],
    )


def suite_datasets(*, data_source: str, prefix: str = "") -> list[SlayerDataset]:
    """The datasets over ``TABLES`` on datasource ``data_source``; ``prefix`` qualifies each table."""
    def table(name: str) -> str:
        return f"{prefix}{TABLE_PREFIX}{name}"

    return [
        _customers("customers", data_source=data_source, prefix=prefix),
        _customers("buying_customers", data_source=data_source, prefix=prefix, filters=["orders.amount > 0"]),
        _customers("idle_customers", data_source=data_source, prefix=prefix, filters=["orders.id is null"]),
        SlayerDataset(name="orders", data_source=data_source, source=table("orders"), primary_key=["id"], fields=[
            _field("id", DataType.INTEGER), _field("customer_id", DataType.INTEGER), _field("status", DataType.STRING),
            _field("amount", DataType.FLOAT)]),
        SlayerDataset(name="accounts", data_source=data_source, source=table("accounts"),
                      fields=[_field("code", DataType.INTEGER), _field("tier", DataType.STRING)],
                      relationships=[_to_many("entries", pairs=("code", "account_code"))]),
        SlayerDataset(name="entries", data_source=data_source, source=table("entries"),
                      fields=[_field("account_code", DataType.INTEGER), _field("status", DataType.STRING)]),
        SlayerDataset(name="ok_customers", data_source=data_source, source_queries=[SlayerQuery.model_validate({
            "population": "customers", "dimensions": ["customers.id", "customers.tier"],
            "filters": [NULL_REJECTING]})]),
    ]


def server_statements(dialect: str, *, prefix: str = "", tables: Sequence[TableSpec] = TABLES,
                      types: Optional[Mapping[str, str]] = None) -> list[str]:
    """CREATE + INSERT of ``tables`` on ``dialect``; ``prefix`` qualifies each name, ``types`` overrides its types."""
    types = dict(types or SERVER_TYPES[_TYPES_OF.get(dialect, dialect)])
    out: list[str] = []
    for spec in tables:
        named = spec.model_copy(update={"name": f"{prefix}{TABLE_PREFIX}{spec.name}"})
        out += seed_statements(named, types=types, suffix=_SUFFIX.get(dialect, ""), bits=dialect in ("tsql", "oracle"),
                               backslashes=dialect == "spark", dialect=dialect)
    return out


def seed_local(backend: str, db_path: str) -> None:
    """Seed ``TABLES`` into a SQLite or DuckDB file."""
    seed_backend(backend=backend, db_path=db_path,
                 tables=[t.model_copy(update={"name": f"{TABLE_PREFIX}{t.name}"}) for t in TABLES])


def seed_sqlite(db_path: str) -> None:
    seed_local("sqlite", db_path)


def seed_duckdb(db_path: str) -> None:
    seed_local("duckdb", db_path)


LOCAL_SEEDS = {"sqlite": seed_sqlite, "duckdb": seed_duckdb}


@contextlib.asynccontextmanager
async def local_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over ``TABLES`` on the in-process ``backend`` (``sqlite`` / ``duckdb``)."""
    async with seeded_exec_engine(dialect=backend, seed=LOCAL_SEEDS[backend],
                                  datasets=suite_datasets(data_source="test")) as (engine, _db):
        yield engine


def _norm(value: Any) -> Any:
    if isinstance(value, (Decimal, float)) and value == int(value):
        return int(value)
    return value


def projected(resp: SlayerResponse, keys: tuple[str, ...]) -> tuple[tuple[Any, ...], ...]:
    """``resp``'s rows on ``keys``, sorted with NULLs last."""
    got = [tuple(_norm(row[k]) for k in keys) for row in resp.data]
    return tuple(sorted(got, key=lambda r: tuple((v is None, "" if v is None else v) for v in r)))


async def run_scenario(engine: SlayerQueryEngine, name: str) -> SlayerResponse:
    """Run scenario ``name`` (a ``SCENARIOS`` key, or ``stage``) and assert its exact rows."""
    scenario = STAGE_SCENARIO if name == "stage" else SCENARIOS[name]
    resp = await engine.execute(SlayerQuery.model_validate(scenario.query))
    assert projected(resp, scenario.keys) == scenario.expected, resp.sql
    return resp


def _place(column: exp.Column, scope: Scope) -> str:
    """Where ``column`` sits in ``scope``'s own SELECT: ``derived`` (a derived table), ``where``, ``on`` or ``other``."""
    if scope.scope_type is ScopeType.DERIVED_TABLE:
        return "derived"
    node: Optional[exp.Expr] = column
    while node is not None and node is not scope.expression:
        parent = node.parent
        if isinstance(node, exp.Where) and parent is scope.expression:
            return "where"
        if isinstance(parent, exp.Join) and parent.args.get("on") is node:
            return "on"
        node = parent
    return "other"


def outer_reads(sql: str, *, read: str) -> list[tuple[str, str]]:
    """Each read of an enclosing query's row, as ``(place, table)`` (see ``_place``)."""
    found = []
    for scope in traverse_scope(sqlglot.parse_one(sql, read=read)):
        for column in scope.external_columns:
            if column.table and column.find_ancestor(exp.Select) is scope.expression:
                found.append((_place(column, scope), column.table))
    return found
