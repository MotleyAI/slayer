"""The gate's fixtures: one canonical form of every seeded table, emitted per engine, and the query engines over it.

Upstream's wide-table SQL is parsed into tables, column kinds and rows (any statement it cannot classify raises);
the Layer 1 seed and the mixed-case fixture are written in the same form. Each engine gets its own create / insert
statements; a wide-table model's ``source`` names the engine's table for it.
"""

from __future__ import annotations

import contextlib
import datetime
import functools
import re
import uuid
from collections.abc import AsyncGenerator, Generator, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, Optional, Protocol

import duckdb
import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.core.policy import SessionPolicy
from slayer.database import engine_factory
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction as sqlite_transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1737_fixtures import TableSpec
from tests._dev2215_fixtures import DS_FIELDS, NOW, TABLES, dev2215_datasets
from tests._dev2243_fixtures import dataset, document_text, field, metric, store_document
from tests._engine_helpers import owned_query_engine
from tests._ossie_case_scripts import cases, fixture_inventory, fixture_sql, model_entry
from tests._ossie_gate import dialect_of, sqlglot_name
from tests._time_points_fixtures import PinnedClock

Kind = Literal["INT", "DOUBLE", "TEXT", "BOOLEAN", "DATE", "TIMESTAMP", "DECIMAL"]
LAYER1_DS = "test"
WIDE_TABLE_DS = "wide_table"
MIXED_CASE_DS = "mixed"
ODD_NAMES_DS = "odd"
QUERY_DS = "query"
EXACT_DS = "exact"


class Table(BaseModel):
    """A table in canonical form: logical column kinds and Python values."""

    model_config = ConfigDict(frozen=True)

    schema_name: Optional[str] = None
    name: str
    columns: tuple[tuple[str, Kind], ...]
    rows: tuple[tuple[Any, ...], ...] = ()
    #: SQLite has no decimal type: its DECIMAL columns hold decimal text, keeping every digit.
    sqlite_decimal_text: bool = False

    def stored(self, kind: Kind, engine: str) -> Kind:
        """The kind ``engine`` stores a ``kind`` column of this table as."""
        return "TEXT" if kind == "DECIMAL" and dialect_of(engine) == "sqlite" and self.sqlite_decimal_text else kind


# --------------------------------------------------------------------------- #
# Canonical form
# --------------------------------------------------------------------------- #
_T = exp.DataType.Type
_KINDS: dict[Any, Kind] = {
    _T.VARCHAR: "TEXT", _T.TEXT: "TEXT", _T.CHAR: "TEXT", _T.NVARCHAR: "TEXT",
    _T.INT: "INT", _T.BIGINT: "INT", _T.SMALLINT: "INT",
    _T.DOUBLE: "DOUBLE", _T.FLOAT: "DOUBLE", _T.DECIMAL: "DECIMAL",
    _T.DATE: "DATE", _T.TIMESTAMP: "TIMESTAMP", _T.DATETIME: "TIMESTAMP", _T.BOOLEAN: "BOOLEAN",
}
_CONSTRAINTS = (exp.NotNullColumnConstraint, exp.PrimaryKeyColumnConstraint, exp.Reference)


def typed(value: Any, kind: Kind) -> Any:
    """``value`` as its kind's Python value (dates and timestamps from ISO text)."""
    if value is None or not isinstance(value, str):
        return Decimal(str(value)) if kind == "DECIMAL" and value is not None else value
    if kind == "DATE":
        return datetime.date.fromisoformat(value)
    if kind == "TIMESTAMP":
        return datetime.datetime.fromisoformat(value)
    return value


def _literal_value(node: exp.Expr, kind: Kind, where: str) -> Any:
    if isinstance(node, exp.Null):
        return None
    if isinstance(node, exp.Neg):
        return -_literal_value(node.this, kind, where)
    if isinstance(node, exp.Cast) and _KINDS.get(node.to.this) == kind:  # a typed literal: DATE '2024-01-31'
        return _literal_value(node.this, kind, where)
    if isinstance(node, exp.Boolean) and kind == "BOOLEAN":
        return bool(node.this)
    if isinstance(node, exp.Literal):
        text = node.this
        if node.is_string and kind in ("TEXT", "DATE", "TIMESTAMP"):
            return typed(text, kind)
        if not node.is_string and kind in ("INT", "DOUBLE", "DECIMAL"):
            return {"INT": int, "DOUBLE": float, "DECIMAL": Decimal}[kind](text)
    raise ValueError(f"unclassified fixture value {node.sql()} for a {kind} column in {where}")


def _table_name(node: exp.Expr, statement: exp.Expr) -> tuple[Optional[str], str]:
    if not isinstance(node, exp.Table):
        raise ValueError(f"unclassified fixture statement: {statement.sql()}")
    return node.db or None, node.name


def parse_fixture_sql(text: str) -> tuple[Table, ...]:
    """Upstream fixture SQL in canonical form; any statement other than a schema reset, a table and its rows raises."""
    columns: dict[tuple[Optional[str], str], tuple[tuple[str, Kind], ...]] = {}
    rows: dict[tuple[Optional[str], str], list[tuple[Any, ...]]] = {}
    for statement in sqlglot.parse(text, read="postgres"):
        if statement is None:
            continue
        if isinstance(statement, (exp.Drop, exp.Create)) and statement.args.get("kind") == "SCHEMA":
            continue
        if isinstance(statement, exp.Create) and statement.args.get("kind") == "TABLE":
            schema = statement.this
            if not isinstance(schema, exp.Schema) or statement.expression is not None:
                raise ValueError(f"unclassified fixture statement: {statement.sql()}")
            key = _table_name(schema.this, statement)
            defs: list[tuple[str, Kind]] = []
            for column in schema.expressions:
                if not isinstance(column, exp.ColumnDef) or column.args.get("kind") is None:
                    raise ValueError(f"unclassified column {column.sql()} in {statement.sql()}")
                kind = _KINDS.get(column.args["kind"].this)
                if kind is None:
                    raise ValueError(f"unclassified column type {column.sql()} in {statement.sql()}")
                if any(not isinstance(c.kind, _CONSTRAINTS) for c in column.args.get("constraints") or []):
                    raise ValueError(f"unclassified column constraint {column.sql()} in {statement.sql()}")
                defs.append((column.name, kind))
            columns[key] = tuple(defs)
            rows[key] = []
            continue
        if isinstance(statement, exp.Insert):
            key = _table_name(statement.this, statement)
            values = statement.expression
            if key not in columns or not isinstance(values, exp.Values):
                raise ValueError(f"unclassified fixture statement: {statement.sql()}")
            kinds: list[Kind] = [k for _, k in columns[key]]
            for row in values.expressions:
                cells = row.expressions if isinstance(row, exp.Tuple) else []
                if len(cells) != len(kinds):
                    raise ValueError(f"row {row.sql()} does not match {key} in {statement.sql()}")
                rows[key].append(tuple(_literal_value(c, k, statement.sql()) for c, k in zip(cells, kinds)))
            continue
        raise ValueError(f"unclassified fixture statement: {statement.sql()}")
    return tuple(Table(schema_name=s, name=n, columns=columns[(s, n)], rows=tuple(rows[(s, n)])) for s, n in columns)


def from_table_spec(spec: TableSpec) -> Table:
    table = Table.model_validate({"name": spec.name, "columns": spec.columns})
    return table.model_copy(update={"rows": tuple(tuple(typed(v, k) for v, (_, k) in zip(row, table.columns))
                                                   for row in spec.rows)})


#: A mixed-case table and columns, read through a relationship (synthetic data).
CUSTOMER = Table(name="Customer", columns=(("id", "TEXT"), ("externalId", "TEXT")),
                 rows=(("c1", "EXT-1"), ("c2", "EXT-2")))
INVOICE = Table(name="Invoice",
                columns=(("id", "TEXT"), ("invoiceNumber", "TEXT"), ("customerId", "TEXT"), ("totalAmount", "INT")),
                rows=(("i1", "INV-1", "c1", 10), ("i2", "INV-2", "c1", 5), ("i3", "INV-3", "c2", 7)))

#: Columns named with a space, a leading digit and an upper-case letter (synthetic data).
ODD_ORDERS = Table(name="odd_orders", columns=(("id", "TEXT"), ("Order Total", "INT"), ("1st", "INT"), ("Select", "TEXT")),
                   rows=(("o1", 10, 1, "a"), ("o2", 5, 0, "b"), ("o3", 7, 2, "a"), ("o4", 3, 5, "b")))
#: Dataset, field and metric names that are not regular identifiers, over ``ODD_ORDERS``.
ODD_NAMES_MODEL = """\
version: 0.3.0.dev0
name: odd names
datasets:
  - name: Odd Orders
    source: odd_orders
    primary_key: [id]
    fields:
      - {name: id, expression: {sql: id}, datatype: String}
      - {name: Order Total, expression: {sql: '"Order Total"'}, datatype: Integer}
      - {name: 1st, expression: {sql: '"1st"'}, datatype: Integer}
      - {name: select, expression: {sql: '"Select"'}, datatype: String}
      - {name: x.y, expression: {sql: '"Order Total" * 2'}, datatype: Integer}
    metrics:
      - {name: Total Revenue, expression: {sql: 'SUM("Order Total")'}}
"""

#: Layer 2 Appendix A's relations (synthetic data): order 1 has three items, order 5 no state, SOUTH sales and no
#: tickets, WEST tickets and no sales.
APPENDIX_SCHEMA = "appendix"
APPENDIX_TABLES = (
    Table(schema_name=APPENDIX_SCHEMA, name="orders",
          columns=(("order_id", "INT"), ("category", "TEXT"), ("state_id", "INT"), ("region_id", "INT"),
                   ("quantity", "INT"), ("revenue", "DOUBLE")),
          rows=((1, "toys", 1, 1, 2, 20.0), (2, "toys", 2, 1, 3, 30.0), (3, "books", 1, 3, 5, 50.0),
                (4, "books", 3, 3, 1, 15.0), (5, "games", None, 1, 4, 10.0))),
    Table(schema_name=APPENDIX_SCHEMA, name="order_items",
          columns=(("item_id", "INT"), ("order_id", "INT"), ("sku", "TEXT")),
          rows=((1, 1, "a"), (2, 1, "b"), (3, 1, "c"), (4, 2, "a"), (5, 3, "d"))),
    Table(schema_name=APPENDIX_SCHEMA, name="sales",
          columns=(("sale_id", "INT"), ("region", "TEXT"), ("region_id", "INT"), ("amount", "DOUBLE")),
          rows=((1, "NORTH", 1, 100.5), (2, "NORTH", 1, 49.5), (3, "SOUTH", 2, 30.25))),
    Table(schema_name=APPENDIX_SCHEMA, name="tickets",
          columns=(("ticket_id", "INT"), ("region", "TEXT"), ("region_id", "INT")),
          rows=((1, "NORTH", 1), (2, "NORTH", 1), (3, "NORTH", 1), (4, "WEST", 3))),
    Table(schema_name=APPENDIX_SCHEMA, name="regions",
          columns=(("region_id", "INT"), ("region_name", "TEXT")),
          rows=((1, "NORTH"), (2, "SOUTH"), (3, "WEST"))),
)

#: Amounts no double tells apart, for the exact-aggregates case (synthetic data).
EXACT_SCHEMA = "exact"
EXACT_AMOUNTS = (Decimal("12345678901234.5678"), Decimal("12345678901234.5679"), Decimal("12345678901234.5681"))
LEDGER = Table(schema_name=EXACT_SCHEMA, name="ledger", columns=(("id", "INT"), ("amount", "DECIMAL")),
               rows=tuple(enumerate(EXACT_AMOUNTS, start=1)), sqlite_decimal_text=True)
EXACT_MODEL_NAME = "exact_model"


def exact_model(datatype: str = "Decimal") -> str:
    """A plain Ossie document over ``LEDGER``: ``amount`` typed ``datatype`` with no database type."""
    return document_text(name=EXACT_MODEL_NAME, datasets=[
        dataset("ledger", source=f"{EXACT_SCHEMA}.ledger", primary_key=["id"],
                fields=[field("id", datatype="Integer"), field("amount", datatype=datatype)],
                metrics=[metric("total", "SUM(amount)")])])


@functools.cache
def fixture_tables(name: str) -> tuple[Table, ...]:
    """The tables of upstream's data a case script ``connect``s to as ``name``."""
    return parse_fixture_sql(fixture_sql(name).read_text(encoding="utf-8"))


def query_fixture(name: str = "scott") -> tuple[Table, ...]:
    return fixture_tables(name)


def model_text(name: str) -> str:
    """The text of upstream's model ``name``, as the case scripts load it."""
    return model_entry(name).model_path.read_text(encoding="utf-8")


def gate_tables() -> dict[str, tuple[Table, ...]]:
    """Every seeded fixture: Layer 1, every fixture the case scripts connect to, Appendix A, exact aggregates,
    mixed case."""
    connected = dict.fromkeys(e.connect for e in fixture_inventory())
    return {"layer1": tuple(from_table_spec(t) for t in TABLES), **{name: fixture_tables(name) for name in connected},
            "appendix": APPENDIX_TABLES, "exact": (LEDGER,), "mixed_case": (CUSTOMER, INVOICE), "odd_names": (ODD_ORDERS,)}


# --------------------------------------------------------------------------- #
# Emission per engine
# --------------------------------------------------------------------------- #
TYPES: dict[str, dict[Kind, str]] = {
    "sqlite": {"INT": "INTEGER", "DOUBLE": "REAL", "TEXT": "TEXT", "BOOLEAN": "INTEGER", "DATE": "TEXT",
               "TIMESTAMP": "TEXT", "DECIMAL": "DECIMAL(18,4)"},
    "duckdb": {"INT": "INTEGER", "DOUBLE": "DOUBLE", "TEXT": "VARCHAR", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
               "TIMESTAMP": "TIMESTAMP", "DECIMAL": "DECIMAL(18,4)"},
    "postgres": {"INT": "INTEGER", "DOUBLE": "DOUBLE PRECISION", "TEXT": "TEXT", "BOOLEAN": "BOOLEAN",
                 "DATE": "DATE", "TIMESTAMP": "TIMESTAMP", "DECIMAL": "NUMERIC(18,4)"},
    "mysql": {"INT": "INT", "DOUBLE": "DOUBLE", "TEXT": "VARCHAR(255)", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
              "TIMESTAMP": "DATETIME", "DECIMAL": "DECIMAL(18,4)"},
    "mariadb": {"INT": "INT", "DOUBLE": "DOUBLE", "TEXT": "VARCHAR(255)", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
                "TIMESTAMP": "DATETIME", "DECIMAL": "DECIMAL(18,4)"},
    "clickhouse": {"INT": "Nullable(Int64)", "DOUBLE": "Nullable(Float64)", "TEXT": "Nullable(String)",
                   "BOOLEAN": "Nullable(Bool)", "DATE": "Nullable(Date32)", "TIMESTAMP": "Nullable(DateTime64(0))",
                   "DECIMAL": "Nullable(Decimal(18,4))"},
    "tsql": {"INT": "INT", "DOUBLE": "FLOAT", "TEXT": "NVARCHAR(255)", "BOOLEAN": "BIT", "DATE": "DATE",
             "TIMESTAMP": "DATETIME2(0)", "DECIMAL": "DECIMAL(18,4)"},
    "trino": {"INT": "INTEGER", "DOUBLE": "DOUBLE", "TEXT": "VARCHAR", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
              "TIMESTAMP": "TIMESTAMP(0)", "DECIMAL": "DECIMAL(18,4)"},
    "presto": {"INT": "INTEGER", "DOUBLE": "DOUBLE", "TEXT": "VARCHAR", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
               "TIMESTAMP": "TIMESTAMP", "DECIMAL": "DECIMAL(18,4)"},
    "snowflake": {"INT": "INTEGER", "DOUBLE": "DOUBLE", "TEXT": "VARCHAR", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
                  "TIMESTAMP": "TIMESTAMP_NTZ", "DECIMAL": "NUMBER(18,4)"},
    "bigquery": {"INT": "INT64", "DOUBLE": "FLOAT64", "TEXT": "STRING", "BOOLEAN": "BOOL", "DATE": "DATE",
                 "TIMESTAMP": "DATETIME", "DECIMAL": "NUMERIC(18,4)"},
    "redshift": {"INT": "INTEGER", "DOUBLE": "DOUBLE PRECISION", "TEXT": "VARCHAR(65535)", "BOOLEAN": "BOOLEAN",
                 "DATE": "DATE", "TIMESTAMP": "TIMESTAMP", "DECIMAL": "NUMERIC(18,4)"},
    # Before 23ai a boolean is NUMBER(1): see ``column_type``.
    "oracle": {"INT": "NUMBER(19)", "DOUBLE": "BINARY_DOUBLE", "TEXT": "VARCHAR2(4000)", "BOOLEAN": "BOOLEAN",
               "DATE": "DATE", "TIMESTAMP": "TIMESTAMP", "DECIMAL": "NUMBER(18,4)"},
    "spark": {"INT": "INT", "DOUBLE": "DOUBLE", "TEXT": "STRING", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
              "TIMESTAMP": "TIMESTAMP_NTZ", "DECIMAL": "DECIMAL(18,4)"},
}
#: The first Oracle release with a BOOLEAN type.
ORACLE_BOOLEAN_RELEASE = 23
#: The password of each Oracle user the gate creates for a schema.
ORACLE_SCHEMA_PASSWORD = "Gate_schema_pw1"  # NOSONAR(S2068) — testcontainer credentials, not real secrets
#: Rows per Oracle ``INSERT ALL`` statement.
_ORACLE_INSERT_ROWS = 100
_PLAIN = re.compile(r"^[a-z_][a-z0-9_]*$")
_BACKSLASH_ESCAPES = frozenset({"mysql", "mariadb", "clickhouse", "snowflake", "bigquery", "redshift", "spark"})
#: Engines writing a quote as ``\'``: Spark 3.5 and 4.0 read ``'a''b'`` as ``ab``.
_BACKSLASH_QUOTES = frozenset({"bigquery", "spark"})
#: Engines reading a temporal column's ISO text without a typed literal.
_TEXT_TEMPORALS = frozenset({"sqlite", "mysql", "mariadb", "clickhouse", "snowflake"})
_TEMPORAL_LITERAL = {"bigquery": {"DATE": "DATE", "TIMESTAMP": "DATETIME"},
                     "spark": {"DATE": "DATE", "TIMESTAMP": "TIMESTAMP_NTZ"}}


class Placement(BaseModel):
    """Where an engine keeps the gate's tables; ``token`` keeps concurrent runs apart on shared servers."""

    model_config = ConfigDict(frozen=True)

    engine: str
    token: str = ""
    #: The server's major release, where it changes the emitted statements (Oracle).
    release: Optional[int] = None

    @property
    def integer_booleans(self) -> bool:
        """Oracle before 23ai holds a boolean as 1 / 0."""
        return self.engine == "oracle" and self.release is not None and self.release < ORACLE_BOOLEAN_RELEASE

    @property
    def dialect(self) -> str:
        return dialect_of(self.engine)

    def schema(self, name: str) -> str:
        return f"{name}_{self.token}" if self.token else name

    def ident(self, name: str) -> str:
        """A plain lower-case name bare (each engine folds it alike), any other quoted."""
        return name if _PLAIN.match(name) else exp.to_identifier(name, quoted=True).sql(dialect=sqlglot_name(self.engine))

    def ref(self, table: Table) -> str:
        if table.schema_name is None:
            return self.ident(table.name)
        if self.dialect == "sqlite":
            return self.ident(f"{table.schema_name}__{table.name}")
        return f"{self.ident(self.schema(table.schema_name))}.{self.ident(table.name)}"

    def source(self, schema: str, name: str) -> str:
        """A model's ``source`` for upstream's ``schema.name``."""
        return f"{schema}__{name}" if self.dialect == "sqlite" else f"{self.schema(schema)}.{name}"


def literal(value: Any, kind: Kind, engine: str, *, integer_booleans: bool = False) -> str:
    engine = dialect_of(engine)
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        if integer_booleans or engine in ("sqlite", "tsql"):
            return "1" if value else "0"
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, Decimal)):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, datetime.datetime):
        text = value.isoformat(sep=" ")
    elif isinstance(value, datetime.date):
        text = value.isoformat()
    else:
        text = str(value)
    if engine in _BACKSLASH_ESCAPES:
        text = text.replace("\\", "\\\\")
    quoted = "'" + (text.replace("'", "\\'") if engine in _BACKSLASH_QUOTES else text.replace("'", "''")) + "'"
    if kind in ("DATE", "TIMESTAMP") and engine not in _TEXT_TEMPORALS:
        if engine == "tsql":
            return f"CAST({quoted} AS {TYPES['tsql'][kind]})"
        return f"{_TEMPORAL_LITERAL.get(engine, {}).get(kind, kind)} {quoted}"
    return f"N{quoted}" if engine == "tsql" else quoted


def column_type(placement: Placement, kind: Kind) -> str:
    """The column type ``placement``'s engine and release store ``kind`` as."""
    return "NUMBER(1)" if kind == "BOOLEAN" and placement.integer_booleans else TYPES[placement.dialect][kind]


def _stored_literal(table: Table, value: Any, kind: Kind, placement: Placement) -> str:
    engine = placement.dialect
    stored = table.stored(kind, engine)
    return literal(str(value) if stored != kind and value is not None else value, stored, engine,
                   integer_booleans=placement.integer_booleans)


def read_back(table: Table, row: Sequence[Any], *, engine: str) -> tuple[Any, ...]:
    """A row as read from ``engine``, its decimal-text cells as decimals."""
    return tuple(Decimal(v) if isinstance(v, str) and table.stored(k, engine) != k else v
                 for v, (_, k) in zip(row, table.columns))


def schema_statements(placement: Placement, name: str) -> list[str]:
    ident = placement.ident(placement.schema(name))
    if placement.dialect == "sqlite":
        return []
    if placement.dialect in ("mysql", "mariadb", "clickhouse", "spark"):
        return [f"CREATE DATABASE {ident}"]
    if placement.dialect in ("trino", "presto"):
        return [f"CREATE SCHEMA memory.{ident}"]
    if placement.engine == "oracle":  # a schema is a user
        return [f'CREATE USER {ident} IDENTIFIED BY "{ORACLE_SCHEMA_PASSWORD}" DEFAULT TABLESPACE USERS '
                "QUOTA UNLIMITED ON USERS"]
    return [f"CREATE SCHEMA {ident}"]


def table_statements(placement: Placement, table: Table) -> list[str]:
    engine = placement.dialect
    columns = ", ".join(f"{placement.ident(c)} {column_type(placement, table.stored(k, engine))}"
                        for c, k in table.columns)
    suffix = {"clickhouse": " ENGINE = MergeTree ORDER BY tuple()", "spark": " USING parquet"}.get(engine, "")
    out = [f"CREATE TABLE {placement.ref(table)} ({columns}){suffix}"]
    rows = ["(" + ", ".join(_stored_literal(table, v, k, placement) for v, (_, k) in zip(row, table.columns)) + ")"
            for row in table.rows]
    if engine == "oracle":  # multi-row VALUES needs 23ai
        target = f"INTO {placement.ref(table)} VALUES "
        out += ["INSERT ALL " + " ".join(target + r for r in rows[i:i + _ORACLE_INSERT_ROWS]) + " SELECT 1 FROM dual"
                for i in range(0, len(rows), _ORACLE_INSERT_ROWS)]
    elif rows:
        out.append(f"INSERT INTO {placement.ref(table)} VALUES {', '.join(rows)}")
    return out


def _all_tables() -> list[Table]:
    return [t for group in gate_tables().values() for t in group]


def gate_schemas() -> list[str]:
    """The schemas the fixtures' tables live in, besides the gate's own."""
    return sorted({t.schema_name for t in _all_tables() if t.schema_name})


def seed_statements(placement: Placement, tables: Optional[Sequence[Table]] = None) -> list[str]:
    """``tables`` (every gate fixture when None): their schemas first, then each table."""
    seeded = _all_tables() if tables is None else list(tables)
    out: list[str] = []
    for schema in sorted({t.schema_name for t in seeded if t.schema_name}):
        out += schema_statements(placement, schema)
    for table in seeded:
        out += table_statements(placement, table)
    return out


def select_statement(placement: Placement, table: Table) -> str:
    return f"SELECT {', '.join(placement.ident(c) for c, _ in table.columns)} FROM {placement.ref(table)}"


# --------------------------------------------------------------------------- #
# Providers: a seeded database per engine
# --------------------------------------------------------------------------- #
class Provider(Protocol):
    @property
    def placement(self) -> Placement: ...

    def run(self, statements: Sequence[str]) -> None: ...

    def fetch(self, sql: str) -> list[tuple[Any, ...]]: ...

    def datasource(self, name: str) -> DatasourceConfig: ...


class FileProvider(BaseModel):
    """An in-process SQLite or DuckDB database file."""

    model_config = ConfigDict(frozen=True)

    engine: Literal["sqlite", "duckdb"]
    path: Path

    @property
    def placement(self) -> Placement:
        return Placement(engine=self.engine)

    @contextlib.contextmanager
    def _connection(self) -> Generator[Any]:
        if self.engine == "sqlite":
            with sqlite_transaction(self.path) as connection:
                yield connection
            return
        connection = duckdb.connect(str(self.path))
        try:
            yield connection
            connection.commit()
        finally:
            connection.close()

    def run(self, statements: Sequence[str]) -> None:
        with self._connection() as connection:
            for statement in statements:
                connection.execute(statement)

    def fetch(self, sql: str) -> list[tuple[Any, ...]]:
        """Read through SLayer's own engine factory: DuckDB refuses a second connection configured differently."""
        datasource = self.datasource("readback")
        try:
            with engine_factory.get_engine(datasource).connect() as connection:
                return [tuple(row) for row in connection.exec_driver_sql(sql).fetchall()]
        finally:
            engine_factory.invalidate_engine(datasource)

    def datasource(self, name: str) -> DatasourceConfig:
        return DatasourceConfig(name=name, type=self.engine, database=str(self.path))


def file_provider(engine: Literal["sqlite", "duckdb"], base: Path,
                  tables: Optional[Sequence[Table]] = None) -> FileProvider:
    """An in-process database under ``base`` seeded with ``tables`` (every gate fixture when None)."""
    base.mkdir(parents=True, exist_ok=True)
    provider = FileProvider(engine=engine, path=base / f"gate.{'duckdb' if engine == 'duckdb' else 'db'}")
    provider.run(seed_statements(provider.placement, tables))
    return provider


def run_token() -> str:
    return uuid.uuid4().hex[:8]


# --------------------------------------------------------------------------- #
# Query engines over a seeded database
# --------------------------------------------------------------------------- #
_SOURCE = re.compile(r"^([ \t]*source:[ \t]*)([A-Za-z_]\w*)\.([A-Za-z_]\w*)[ \t]*$", re.MULTILINE)


def placed_model(text: str, placement: Placement) -> str:
    """A wide-table model whose sources name ``placement``'s tables."""
    return _SOURCE.sub(lambda m: m.group(1) + placement.source(m.group(2), m.group(3)), text)


@contextlib.asynccontextmanager
async def gate_engine(provider: Provider, base: Path, *, data_source: str, datasets: Sequence[SlayerDataset] = (),
                      documents: Sequence[str] = (), clock: Optional[PinnedClock] = None,
                      datasource_fields: Optional[dict[str, Any]] = None,
                      policy: Optional[SessionPolicy] = None) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over ``provider``'s database with ``datasets`` (saved unvalidated) and ``documents`` stored."""
    datasource = provider.datasource(data_source)
    if datasource_fields:
        datasource = DatasourceConfig.model_validate({**datasource.model_dump(), **datasource_fields})
    storage = YAMLStorage(base_dir=str(base / "store"))
    async with owned_query_engine(storage=storage, datasources=[datasource], clock=clock, policy=policy) as engine:
        for dataset in datasets:
            await storage.save_dataset(dataset, _validate=False)
        for text in documents:
            await store_document(storage, text, data_source=data_source)
        yield engine


@contextlib.asynccontextmanager
async def layer1_engine(provider: Provider, base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with gate_engine(provider, base, data_source=LAYER1_DS, datasets=dev2215_datasets(data_source=LAYER1_DS),
                           clock=PinnedClock(NOW), datasource_fields=DS_FIELDS) as engine:
        yield engine


@contextlib.asynccontextmanager
async def wide_table_engines(provider: Provider, base: Path) -> AsyncGenerator[dict[str, SlayerQueryEngine]]:
    """One engine per model the wide-table cases load, keyed by its name."""
    async with contextlib.AsyncExitStack() as stack:
        engines = {}
        for name, path in {case.model: case.model_path for case in cases()}.items():
            model = placed_model(path.read_text(encoding="utf-8"), provider.placement)
            engines[name] = await stack.enter_async_context(
                gate_engine(provider, base / name, data_source=WIDE_TABLE_DS, documents=[model]))
        yield engines


@contextlib.asynccontextmanager
async def query_engine(provider: Provider, base: Path, *, name: str = "scott", documents: Sequence[str] = (),
                       datasets: Sequence[SlayerDataset] = (),
                       policy: Optional[SessionPolicy] = None) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over query fixture ``name``'s model, placed on ``provider``'s tables, plus ``documents`` and
    ``datasets``."""
    model = placed_model(model_text(f"{name}_model"), provider.placement)
    async with gate_engine(provider, base, data_source=QUERY_DS, documents=[model, *documents], datasets=datasets,
                           policy=policy) as engine:
        yield engine


def mixed_case_datasets(*, data_source: str = MIXED_CASE_DS) -> list[SlayerDataset]:
    def text(name: str, **extra: Any) -> DatasetField:
        return DatasetField.model_validate({"name": name, "datatype": DataType.STRING, **extra})

    customer = SlayerDataset(name="customer", source='"Customer"', data_source=data_source,
                             fields=[text("id", primary_key=True), text("externalId")])
    invoice = SlayerDataset(
        name="invoice", source='"Invoice"', data_source=data_source,
        fields=[text("id", primary_key=True), text("invoiceNumber"), text("customerId"),
                DatasetField(name="totalAmount", datatype=DataType.INTEGER)],
        relationships=[DatasetRelationship(to="customer", from_columns=["customerId"], to_columns=["id"])])
    return [customer, invoice]


@contextlib.asynccontextmanager
async def mixed_case_engine(provider: Provider, base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with gate_engine(provider, base, data_source=MIXED_CASE_DS, datasets=mixed_case_datasets()) as engine:
        yield engine


@contextlib.asynccontextmanager
async def odd_names_engine(provider: Provider, base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with gate_engine(provider, base, data_source=ODD_NAMES_DS, documents=[ODD_NAMES_MODEL]) as engine:
        yield engine


@contextlib.asynccontextmanager
async def exact_engine(provider: Provider, base: Path, *, datatype: str = "Decimal") -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over the exact-aggregates model, placed on ``provider``'s tables."""
    model = placed_model(exact_model(datatype), provider.placement)
    async with gate_engine(provider, base, data_source=EXACT_DS, documents=[model]) as engine:
        yield engine
