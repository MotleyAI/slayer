"""Captured BI corpora: the loader, the jaffle demo frozen at the capture date, the wire replay, the differential
oracle and the regeneration helper (``python -m tests.facade._bi_corpus regenerate [--all]``)."""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import json
import math
import os
import re
import shutil
import sys
import tempfile
import types
from collections.abc import Generator, Iterable, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import duckdb
import psycopg
import sqlglot
from psycopg import generators, pq
from psycopg.adapt import Transformer
from pydantic import BaseModel, ConfigDict, Field
from sqlglot import exp
from sqlglot.errors import ParseError

from slayer.core.enums import RelationshipCardinality
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.time_points import SLAYER_NOW
from slayer.demo import jaffle_shop
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests.integration._demo_build import prepare_demo_storage

FIXTURES = Path(__file__).parent / "fixtures"
CORPORA = {"superset": FIXTURES / "superset_v6_1_corpus.jsonl", "tableau": FIXTURES / "tableau_v2023_1_corpus.jsonl"}
CAPTURE_DAY = dt.date(2026, 12, 10)
CAPTURE_NOW = "2026-12-10T12:00:00"
DATASOURCE = "jaffle_shop"
SCHEMA = "jaffle_shop"
NOT_PINNED = "not pinned yet: run the regeneration helper (poetry run python -m tests.facade._bi_corpus regenerate)"
#: A field expression that is no column of its own table → the same value over the demo's tables.
DERIVED_FIELDS = {
    ("customers", "customer.tier"):
        "(SELECT la.tier FROM main.loyalty_accounts la WHERE la.customer_id = t.id)",
}

Kind = Literal["probe", "catalog", "noop", "write", "data", "empty"]
Oracle = Literal["differential", "pinned", "refused-25006", "clock"]


class Entry(BaseModel):
    """One distinct captured statement."""

    model_config = ConfigDict(populate_by_name=True, extra="forbid")
    id: str
    sql: str
    protocol: Literal["simple", "extended"]
    param_oids: list[int] = Field(default_factory=list)
    kind: Kind = Field(alias="class")
    oracle: Oracle
    rows: list[list[str | None]] | None = None
    reason: str | None = None


def load(corpus: str) -> list[Entry]:
    with CORPORA[corpus].open(encoding="utf-8") as handle:
        return [Entry.model_validate(json.loads(line)) for line in handle if line.strip()]


def dump(corpus: str, entries: Sequence[Entry]) -> None:
    """``entries`` written back; an extended entry keeps its parameter OIDs, empty or not."""
    with CORPORA[corpus].open("w", encoding="utf-8") as handle:
        for entry in entries:
            written = entry.model_dump(by_alias=True, exclude_none=True)
            if entry.protocol == "simple" and not entry.param_oids:
                written.pop("param_oids")
            handle.write(json.dumps(written) + "\n")


# --------------------------------------------------------------------------- #
# The demo, frozen at the capture date
# --------------------------------------------------------------------------- #
class _FrozenDate(dt.date):
    @classmethod
    def today(cls) -> _FrozenDate:
        return cls(CAPTURE_DAY.year, CAPTURE_DAY.month, CAPTURE_DAY.day)


class Demo(BaseModel):
    """The served demo and the differential copy of its database."""

    model_config = ConfigDict(arbitrary_types_allowed=True)
    servers: Servers
    store: FacadeStore
    datasets: dict[str, SlayerDataset]
    differential_db: str


def build_store(base: Path) -> FacadeStore:
    """The jaffle demo with its dates shifted so the last order falls on the capture day."""
    with _frozen_today():
        _, storage = prepare_demo_storage(base_dir=str(base))
    assert isinstance(storage, YAMLStorage)
    datasource = asyncio.run(storage.get_datasource(DATASOURCE))
    assert datasource is not None
    return FacadeStore(storage=storage, datasource=datasource)


@contextlib.contextmanager
def _frozen_today() -> Generator[None]:
    held = jaffle_shop.dt
    jaffle_shop.dt = types.SimpleNamespace(date=_FrozenDate)  # pyright: ignore[reportAttributeAccessIssue]
    try:
        yield
    finally:
        jaffle_shop.dt = held


@contextlib.contextmanager
def frozen_clock() -> Generator[None]:
    held = os.environ.get(SLAYER_NOW)
    os.environ[SLAYER_NOW] = CAPTURE_NOW
    try:
        yield
    finally:
        if held is None:
            os.environ.pop(SLAYER_NOW, None)
        else:
            os.environ[SLAYER_NOW] = held


async def _datasets(storage: YAMLStorage) -> dict[str, SlayerDataset]:
    found = {}
    for name in await storage.list_datasets():
        dataset = await storage.get_dataset(name)
        if dataset is not None and dataset.data_source == DATASOURCE:
            found[dataset.name] = dataset
    return found


def differential_database(store: FacadeStore, *, datasets: dict[str, SlayerDataset], target: Path) -> str:
    """A copy of the demo database whose schema ``jaffle_shop`` holds one view per dataset, columns its fields."""
    assert store.datasource.database is not None
    shutil.copyfile(store.datasource.database, target)
    dataset_views(target, datasets=datasets)
    return str(target)


def dataset_views(database: Path, *, datasets: dict[str, SlayerDataset]) -> None:
    """In the demo database ``database``, schema ``jaffle_shop`` with one view per dataset, columns its fields."""
    with contextlib.closing(duckdb.connect(str(database))) as connection:
        connection.execute(f"CREATE SCHEMA {SCHEMA}")
        for dataset in datasets.values():
            assert not dataset.filters, f"{dataset.name}: a dataset filter the views do not apply"
            columns = ", ".join(f'{_field_sql(dataset, expression=_expression(f))} AS "{f.name}"'
                                for f in dataset.fields if not f.hidden)
            connection.execute(f'CREATE VIEW {SCHEMA}."{dataset.name}" AS SELECT {columns} '
                               f'FROM main."{dataset.sql_table}" t')


def _expression(field: DatasetField) -> str:
    if field.expression is None:
        return field.name
    return field.expression if isinstance(field.expression, str) else field.expression.sql or field.name


def _field_sql(dataset: SlayerDataset, *, expression: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", expression):
        return f't."{expression}"'
    derived = DERIVED_FIELDS.get((dataset.name, expression))
    assert derived is not None, f"{dataset.name}: no differential view for the field expression {expression!r}"
    return derived


@contextlib.contextmanager
def served_demo(base: Path) -> Generator[Demo]:
    """The demo behind in-process servers, the engine clock frozen at the capture date."""
    store = build_store(base / "store")
    datasets = asyncio.run(_datasets(store.storage))
    copy = differential_database(store, datasets=datasets, target=base / "differential.duckdb")
    with frozen_clock(), serve(store) as servers:
        yield Demo(servers=servers, store=store, datasets=datasets, differential_db=copy)


# --------------------------------------------------------------------------- #
# Replay over the Postgres wire
# --------------------------------------------------------------------------- #
class Reply(BaseModel):
    """What the server answered: ``rows`` (a row description), ``command``, ``empty`` or ``error``."""

    status: Literal["rows", "command", "empty", "error"]
    columns: list[str] = Field(default_factory=list)
    type_oids: list[int] = Field(default_factory=list)
    values: list[tuple[Any, ...]] = Field(default_factory=list)
    text: list[list[str | None]] = Field(default_factory=list)
    sqlstate: str | None = None
    message: str | None = None


@contextlib.contextmanager
def _connect(port: int) -> Generator[psycopg.Connection[tuple[Any, ...]]]:
    with psycopg.connect(host="127.0.0.1", port=port, user="u", dbname=DATASOURCE, autocommit=True) as connection:
        yield connection


def _reply(connection: psycopg.Connection[tuple[Any, ...]], results: Sequence[pq.abc.PGresult]) -> Reply:
    *_, result = results
    if result.status == pq.ExecStatus.FATAL_ERROR:
        return Reply(status="error", sqlstate=(result.error_field(pq.DiagnosticField.SQLSTATE) or b"").decode(),
                     message=(result.error_field(pq.DiagnosticField.MESSAGE_PRIMARY) or b"").decode())
    if result.status == pq.ExecStatus.EMPTY_QUERY:
        return Reply(status="empty")
    if result.status != pq.ExecStatus.TUPLES_OK:
        return Reply(status="command")
    transformer = Transformer(connection)
    transformer.set_pgresult(result)
    text = [[None if (raw := result.get_value(r, c)) is None else bytes(raw).decode()
             for c in range(result.nfields)] for r in range(result.ntuples)]
    return Reply(status="rows", columns=[(result.fname(c) or b"").decode() for c in range(result.nfields)],
                 type_oids=[result.ftype(c) for c in range(result.nfields)],
                 values=transformer.load_rows(0, result.ntuples, tuple), text=text)


def _wait(connection: psycopg.Connection[tuple[Any, ...]]) -> list[pq.abc.PGresult]:
    return list(connection.wait(generators.execute(connection.pgconn)))


def replay(port: int, entry: Entry) -> Reply:
    """``entry`` on a fresh connection, with the protocol it was captured with."""
    with _connect(port) as connection:
        pgconn = connection.pgconn
        if entry.protocol == "simple":
            pgconn.send_query(entry.sql.encode())
            return _reply(connection, _wait(connection))
        pgconn.send_prepare(b"", entry.sql.encode(), entry.param_oids or None)
        parsed = _reply(connection, _wait(connection))
        if parsed.status == "error":
            return parsed
        pgconn.send_query_prepared(b"", [])
        return _reply(connection, _wait(connection))


class Description(BaseModel):
    """A ``Describe`` of the statement: its columns and their type OIDs, or the error it raised."""

    columns: list[str] = Field(default_factory=list)
    type_oids: list[int] = Field(default_factory=list)
    sqlstate: str | None = None


def describe(port: int, entry: Entry) -> Description:
    with _connect(port) as connection:
        pgconn = connection.pgconn
        pgconn.send_prepare(b"", entry.sql.encode(), entry.param_oids or None)
        parsed = _reply(connection, _wait(connection))
        if parsed.status == "error":
            return Description(sqlstate=parsed.sqlstate)
        pgconn.send_describe_prepared(b"")
        (result,) = _wait(connection)
        if result.status == pq.ExecStatus.FATAL_ERROR:
            return Description(sqlstate=(result.error_field(pq.DiagnosticField.SQLSTATE) or b"").decode())
        return Description(columns=[(result.fname(c) or b"").decode() for c in range(result.nfields)],
                           type_oids=[result.ftype(c) for c in range(result.nfields)])


# --------------------------------------------------------------------------- #
# Oracles
# --------------------------------------------------------------------------- #
def _parsed(sql: str) -> exp.Expr | None:
    try:
        return sqlglot.parse_one(sql, read="postgres")
    except ParseError:
        return None


def is_ordered(sql: str) -> bool:
    tree = _parsed(sql)
    return tree is not None and tree.args.get("order") is not None


def same_pinned(entry: Entry, text: list[list[str | None]]) -> bool:
    assert entry.rows is not None
    if is_ordered(entry.sql):
        return text == entry.rows
    return sorted(text, key=_text_key) == sorted(entry.rows, key=_text_key)


def _text_key(row: Sequence[str | None]) -> tuple[tuple[bool, str], ...]:
    return tuple((value is None, value or "") for value in row)


def normalized(value: Any) -> Any:
    """One spelling per value across DuckDB and the wire: floats to nine significant digits, a midnight as its date."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, (float, Decimal)):
        return float(f"{float(value):.9g}") if math.isfinite(float(value)) else float(value)
    if isinstance(value, dt.datetime):
        plain = value.replace(tzinfo=None)
        return plain.date().isoformat() if plain.time() == dt.time(0) else plain.isoformat(sep=" ")
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return tuple(normalized(v) for v in value)
    return str(value)


def _row_key(row: Sequence[Any]) -> tuple[tuple[bool, str, str], ...]:
    return tuple((v is None, type(v).__name__, repr(v)) for v in row)


_LIMIT = re.compile(r"\bLIMIT\s+(\d+)\s*;?\s*$", re.IGNORECASE)


def differential_rows(database: str, sql: str) -> list[tuple[Any, ...]]:
    with contextlib.closing(duckdb.connect(database, read_only=True)) as connection:
        connection.execute("SET TimeZone = 'UTC'")
        return [tuple(normalized(v) for v in row) for row in connection.execute(sql).fetchall()]


def differential_holds(database: str, sql: str, wire: Sequence[Sequence[Any]]) -> tuple[bool, str]:
    """Whether ``wire`` holds the rows ``sql`` returns on the demo database. A ``LIMIT`` that cuts rows of no total
    order holds when the count matches and every row is one of the uncut result's."""
    got = [tuple(normalized(v) for v in row) for row in wire]
    want = differential_rows(database, sql)
    cut = _LIMIT.search(sql)
    if cut and len(want) == int(cut.group(1)):
        uncut = set(differential_rows(database, _LIMIT.sub("", sql)))
        missing = [row for row in got if row not in uncut]
        return len(got) == len(want) and not missing, f"{len(got)} rows vs {len(want)}; not in the uncut result: {missing[:3]}"
    same = got == want if is_ordered(sql) else sorted(got, key=_row_key) == sorted(want, key=_row_key)
    return same, f"wire-only {sorted(set(got) - set(want), key=_row_key)[:3]}, " \
                 f"duckdb-only {sorted(set(want) - set(got), key=_row_key)[:3]}"


def reads_measure(sql: str, *, measures: Iterable[str], relations_with_measures: Iterable[str]) -> bool:
    """Whether ``sql`` names a measure column, or stars a relation that has one."""
    tree = _parsed(sql)
    assert tree is not None, f"not read as Postgres SQL: {sql!r}"
    names, held = set(measures), set(relations_with_measures)
    if any(column.name in names for column in tree.find_all(exp.Column)):
        return True
    for select in tree.find_all(exp.Select):
        if not any(isinstance(e, exp.Star) or isinstance(e.this, exp.Star) for e in select.expressions):
            continue
        source = select.args.get("from_") or select.args.get("from")
        parts = [source, *(select.args.get("joins") or [])]
        if any(isinstance(p.this, exp.Table) and p.this.name in held for p in parts if p is not None):
            return True
    return False


# --------------------------------------------------------------------------- #
# Keys the model declares (facade/discovery › Primary and foreign keys)
# --------------------------------------------------------------------------- #
class ForeignKey(BaseModel):
    table: str
    columns: tuple[str, ...]
    target: str
    target_columns: tuple[str, ...]


def primary_key(dataset: SlayerDataset) -> list[str]:
    return [f.name for f in dataset.fields if f.primary_key]


def foreign_keys(datasets: dict[str, SlayerDataset]) -> list[ForeignKey]:
    """Each stored relationship that pairs exactly the referenced relation's key, held by its many side."""
    found = []
    for dataset in datasets.values():
        for relationship in dataset.relationships:
            target = datasets.get(relationship.to)
            if target is None:
                continue
            pairs = list(zip(relationship.from_columns, relationship.to_columns))
            cardinality = relationship.cardinality or RelationshipCardinality.MANY_TO_ONE
            if cardinality == RelationshipCardinality.MANY_TO_MANY:
                continue
            holder, referenced = (target, dataset) if cardinality == RelationshipCardinality.ONE_TO_MANY \
                else (dataset, target)
            if cardinality == RelationshipCardinality.ONE_TO_MANY:
                pairs = [(b, a) for a, b in pairs]
            key = primary_key(referenced)
            if not key or sorted(b for _, b in pairs) != sorted(key) or len(pairs) != len(key):
                continue
            by_key = {b: a for a, b in pairs}
            found.append(ForeignKey(table=holder.name, columns=tuple(by_key[k] for k in key),
                                    target=referenced.name, target_columns=tuple(key)))
    return found


# --------------------------------------------------------------------------- #
# Regeneration
# --------------------------------------------------------------------------- #
def regenerate(*, every_pin: bool) -> None:
    """Pin each pinned entry's rows (only those still unpinned unless ``every_pin``) from a live replay."""
    with tempfile.TemporaryDirectory() as base, served_demo(Path(base)) as demo:
        for corpus in CORPORA:
            entries = load(corpus)
            for entry in entries:
                if entry.oracle != "pinned" or entry.kind in ("noop", "empty"):
                    continue
                if entry.rows is not None and not every_pin:
                    continue
                reply = replay(demo.servers.pg_port, entry)
                if reply.status != "rows":
                    print(f"{entry.id}: left unpinned ({reply.status} {reply.sqlstate} {reply.message})")
                    continue
                entry.rows = reply.text
            dump(corpus, entries)


if __name__ == "__main__":
    if sys.argv[1:2] != ["regenerate"]:
        sys.exit("usage: python -m tests.facade._bi_corpus regenerate [--all]")
    regenerate(every_pin="--all" in sys.argv[2:])
