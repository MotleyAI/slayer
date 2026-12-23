"""Shared engine test helpers: seeded executing engines, dry-run SQL generation and SQL-shape assertions
(underscored so pytest skips the module)."""

from __future__ import annotations

import asyncio
import functools
import os
import re
import tempfile
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime
from typing import Any, Optional

import duckdb
import pytest
import sqlalchemy as sa
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.engine.bind_inputs import bind_query_inputs
from slayer.engine.compile import stages
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.source_bundle import ResolvedSourceBundle, resolve_scope
from slayer.database import client as sql_client
from slayer.database import engine_factory
from slayer.sql.dialects import SQLGLOT_NAMES, dialect_for_ds_type
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._seed_templates import fields_key, private_copy, seed_key, template
from tests._tier2_connect import minimal_fields

# Dialect → file extension for a seeded on-disk database (cosmetic; the
# datasource ``type`` is what selects the SQL dialect).
_DIALECT_DB_EXT = {"sqlite": ".db", "duckdb": ".duckdb"}


@contextmanager
def disposable_engine(url: str, **kwargs) -> Generator[sa.Engine]:
    """A ``create_engine`` that always disposes (the one test-side engine door).

    The resource-ownership ratchet allows bare ``create_engine`` only here, in
    the factory, and in the dialects' build hooks — so test fixtures that need a
    raw engine go through this and never leak a pool.
    """
    engine = sa.create_engine(url, **kwargs)
    try:
        yield engine
    finally:
        engine.dispose()


def plant_async_engine(monkeypatch: pytest.MonkeyPatch, client: sql_client.SlayerSQLClient, fake: Any) -> None:
    """Make ``fake`` the async engine ``client`` builds for the running loop."""
    monkeypatch.setattr(sql_client, "create_async_engine", lambda *_a, **_k: fake)
    assert client._get_async_engine() is fake


@asynccontextmanager
async def owned_query_engine(
    *, storage: StorageBackend, datasources: Sequence[DatasourceConfig] = (), **engine_kwargs: Any,
) -> AsyncGenerator[SlayerQueryEngine]:
    """The one owner of a test's query engine: saves ``datasources`` into ``storage``, yields the engine,
    and on exit releases it on this loop, closes it and invalidates those datasources' factory engines."""
    for ds in datasources:
        await storage.save_datasource(ds)
    engine = SlayerQueryEngine(storage=storage, **engine_kwargs)
    try:
        yield engine
    finally:
        try:
            release = asyncio.ensure_future(engine.aclose())
            try:
                await asyncio.shield(release)
            except asyncio.CancelledError:
                await release  # cancelled mid-release: still finish it on this loop before re-raising
                raise
        finally:
            try:
                engine.close()
            finally:
                for ds in datasources:
                    engine_factory.invalidate_engine(ds)


def _seeded_datasource(
    db_path: str, *, dialect: str, datasource: str, datasource_fields: Optional[Mapping[str, Any]],
) -> DatasourceConfig:
    return DatasourceConfig.model_validate(
        {"name": datasource, "type": dialect, "database": db_path, **(datasource_fields or {})},
    )


async def build_exec_engine(
    db_path: str,
    *,
    dialect: str,
    datasets: list[SlayerDataset],
    datasource: str = "test",
    validate: bool = False,
    clock: Optional[Callable[[], datetime]] = None,
    datasource_fields: Optional[Mapping[str, Any]] = None,
) -> SlayerQueryEngine:
    """Storage + query engine over an ALREADY-seeded ``db_path`` (the caller owns
    the file). The single builder the per-DEV fixture roots used to each copy;
    ``seeded_exec_engine`` is the disposing full-lifecycle wrapper around it. Use
    this directly only when you manage the tempdir / db yourself. ``datasource_fields``
    adds extra ``DatasourceConfig`` fields."""
    storage = YAMLStorage(base_dir=os.path.join(os.path.dirname(db_path), "store"))
    await storage.save_datasource(_seeded_datasource(
        db_path, dialect=dialect, datasource=datasource, datasource_fields=datasource_fields,
    ))
    for model in datasets:
        await storage.save_dataset(model, _validate=validate)
    if clock is None:
        return SlayerQueryEngine(storage=storage)
    return SlayerQueryEngine(storage=storage, clock=clock)


async def _seed_store(
    root: str, *, dialect: str, seed: Callable[[str], None], datasets: list[SlayerDataset], datasource: str,
    validate: bool, datasource_fields: Optional[Mapping[str, Any]], release: bool,
) -> None:
    """Seed ``root``'s database and save ``datasets`` into ``root/store``; ``release`` drops the datasource's factory
    engine afterwards (a template, copied once closed)."""
    db_path = _seed_db_path(root, dialect=dialect)
    seed(db_path)
    storage = YAMLStorage(base_dir=os.path.join(root, "store"))
    ds = _seeded_datasource(db_path, dialect=dialect, datasource=datasource, datasource_fields=datasource_fields)
    await storage.save_datasource(ds)
    try:
        for model in datasets:
            await storage.save_dataset(model, _validate=validate)
    finally:
        if release:
            engine_factory.invalidate_engine(ds)


def _seed_db_path(root: str, *, dialect: str) -> str:
    return os.path.join(root, f"seed{_DIALECT_DB_EXT.get(dialect, '.db')}")


@asynccontextmanager
async def seeded_exec_engine(
    *,
    dialect: str,
    seed: Callable[[str], None],
    datasets: list[SlayerDataset],
    datasource: str = "test",
    validate: bool = False,
    clock: Optional[Callable[[], datetime]] = None,
    datasource_fields: Optional[Mapping[str, Any]] = None,
    cache: bool = True,
) -> AsyncGenerator[tuple[SlayerQueryEngine, str]]:
    """The one seeded executing-engine context: a private copy of the seeded db (``seed(db_path)``) with
    ``datasets`` registered against a ``dialect``-typed datasource; yields ``(engine, db_path)``, owned by
    ``owned_query_engine`` so no engine outlives its file. A module-level ``seed`` builds once per process per
    content key; ``cache=False`` (or any other seed) builds per use."""
    build = functools.partial(
        _seed_store, dialect=dialect, seed=seed, datasets=datasets, datasource=datasource, validate=validate,
        datasource_fields=datasource_fields,
    )
    identity = seed_key(seed) if cache else None
    if identity is None:
        source = None
    else:
        key = ("seeded", dialect, identity, tuple(m.model_dump_json() for m in datasets), datasource, validate,
               fields_key(datasource_fields))
        source = await template(key, functools.partial(build, release=True))
    with private_copy(source) if source else tempfile.TemporaryDirectory() as tmp:
        if source is None:
            await build(tmp, release=False)
        db_path = _seed_db_path(tmp, dialect=dialect)
        storage = YAMLStorage(base_dir=os.path.join(tmp, "store"))
        ds = _seeded_datasource(db_path, dialect=dialect, datasource=datasource, datasource_fields=datasource_fields)
        async with owned_query_engine(storage=storage, datasources=[ds], clock=clock) as engine:
            yield engine, db_path


def seed_tables(db_path: str, tables: dict[str, tuple[str, list[tuple[Any, ...]]]]) -> None:
    """Create and fill ``{name: (column DDL, rows)}`` in the SQLite or DuckDB file at ``db_path``."""
    with duckdb.connect(db_path) if db_path.endswith(".duckdb") else transaction(db_path) as con:
        for name, (columns, rows) in tables.items():
            con.execute(f"CREATE TABLE {name} ({columns})")
            con.executemany(f"INSERT INTO {name} VALUES ({', '.join('?' * len(rows[0]))})", rows)


async def make_seeded_sqlite_engine(
    *, base_dir: str, db_path: str, datasets: list[SlayerDataset], datasource: str = "test"
) -> SlayerQueryEngine:
    """Storage + engine bound to a seeded SQLite file."""
    for model in datasets:
        if model.data_source != datasource:
            raise ValueError(
                f"Model {model.name!r} uses datasource {model.data_source!r}, "
                f"expected {datasource!r}"
            )
    storage = YAMLStorage(base_dir=base_dir)
    await storage.save_datasource(
        DatasourceConfig(name=datasource, type="sqlite", database=db_path),
    )
    for model in datasets:
        await storage.save_dataset(model)
    return SlayerQueryEngine(storage=storage)


def datasets_bundle(datasets_by_name: dict[str, SlayerDataset], *, dialect: str = "postgres") -> ResolvedSourceBundle:
    """A rootless bundle over a dataset map, for unit tests over plain keys."""
    return ResolvedSourceBundle(dialect=dialect, referenced_datasets=list(datasets_by_name.values()))


def _assert_valid_sql(sql: str, dialect: str = "postgres") -> None:
    """Assert generated SQL is structurally valid (parses, no nested WITH).

    The BigQuery ``TypeError`` carve-out is gone: finalised BigQuery
    naming/mangling no longer emits the dotted-alias shapes sqlglot choked on,
    so a ``TypeError`` here is now a real failure for every dialect.
    """
    try:
        statements = sqlglot.parse(sql, dialect=dialect)
        assert statements, f"SQL failed to parse:\n{sql}"
        assert len(statements) == 1, (
            f"Expected 1 SQL statement, got {len(statements)}:\n{sql}"
        )
    except TypeError as exc:
        raise AssertionError(
            f"sqlglot TypeError while validating {dialect} SQL:\n{sql}"
        ) from exc
    with_lines = [
        line for line in sql.split("\n")
        if line.strip().upper().startswith("WITH ")
    ]
    assert len(with_lines) <= 1, f"Nested WITH clauses detected:\n{sql}"


async def _engine_generate(
    *,
    query: SlayerQuery | list[SlayerQuery | dict],
    dataset: SlayerDataset,
    dialect: str = "postgres",
    extra_datasets: Optional[list] = None,
    validate: bool = True,
    clock: Optional[Callable[[], datetime]] = None,
    datasource_fields: Optional[Mapping[str, Any]] = None,
    cache: bool = True,
) -> str:
    """The SQL a dry run of ``query`` emits over ``dataset`` (plus ``extra_datasets``), on a fresh engine over a
    store built once per process per content (``cache=False``: a fresh temporary store); ``validate=False`` skips
    save-time cycle detection, ``datasource_fields`` adds datasource fields."""
    datasets = [dataset, *(extra_datasets or [])]
    ds = DatasourceConfig.model_validate(
        {"name": dataset.data_source, "type": dialect, **minimal_fields(dialect), **(datasource_fields or {})},
    )
    build = functools.partial(_save_dry_run_store, datasource=ds, datasets=datasets, validate=validate)
    if cache:
        key = ("dry-run", ds.model_dump_json(), tuple(m.model_dump_json() for m in datasets), validate)
        sql = await _dry_run_sql(store=await template(key, build), query=query, clock=clock)
    else:
        with tempfile.TemporaryDirectory() as d:
            await build(d)
            sql = await _dry_run_sql(store=d, query=query, clock=clock)
    # A datasource type that is not a sqlglot name (``mariadb``) parses as its dialect's.
    parse_dialect = dialect if dialect in SQLGLOT_NAMES else dialect_for_ds_type(dialect).sqlglot_name
    _assert_valid_sql(sql, dialect=parse_dialect)
    return sql


_dry_run_builds = 0


def dry_run_store_builds() -> int:
    """How many dry-run stores this process has built."""
    return _dry_run_builds


async def _save_dry_run_store(
    root: str, *, datasource: DatasourceConfig, datasets: list[SlayerDataset], validate: bool,
) -> None:
    global _dry_run_builds
    _dry_run_builds += 1
    storage = YAMLStorage(base_dir=root)
    await storage.save_datasource(datasource)
    for model in datasets:
        await storage.save_dataset(model, _validate=validate)


async def _dry_run_sql(
    *, store: str, query: SlayerQuery | list[SlayerQuery | dict], clock: Optional[Callable[[], datetime]],
) -> str:
    async with owned_query_engine(storage=YAMLStorage(base_dir=store), clock=clock) as engine:
        response = await engine.execute(query, dry_run=True)
    assert response.sql is not None, "engine.execute(dry_run=True) returned no SQL"
    return response.sql


def _outer_select(sql: str, *, dialect: str = "postgres") -> exp.Select:
    """Parse ``sql`` and return its outermost ``SELECT`` expression.

    Skips a leading ``WITH`` by descending into the CTE chain's final
    ``SELECT`` — the typed pipeline emits a single top-level statement, so
    this is the projection-and-filter-bearing query body.
    """
    parsed = sqlglot.parse_one(sql, dialect=dialect)
    select = parsed.find(exp.Select)
    assert select is not None, f"no SELECT found in SQL:\n{sql}"
    return select


def _where_text(sql: str, *, dialect: str = "postgres") -> str:
    """Rendered text of the outermost SELECT's WHERE predicate ('' if none)."""
    where = _outer_select(sql, dialect=dialect).args.get("where")
    return where.this.sql(dialect=dialect) if where is not None else ""


def _dataset_where_text(sql: str, *, dialect: str = "postgres") -> str:
    """Rendered WHERE of the outermost SELECT's FROM when it is a dataset's filtered subquery ('' if none)."""
    source = _outer_select(sql, dialect=dialect).args["from_"].this
    where = source.this.args.get("where") if isinstance(source, exp.Subquery) else None
    return where.this.sql(dialect=dialect) if where is not None else ""


def _having_text(sql: str, *, dialect: str = "postgres") -> str:
    """Rendered text of the outermost SELECT's HAVING predicate ('' if none)."""
    having = _outer_select(sql, dialect=dialect).args.get("having")
    return having.this.sql(dialect=dialect) if having is not None else ""


def _norm(s: str) -> str:
    """Collapse all runs of whitespace to single spaces."""
    return " ".join(s.split())


def _join_aliases(sql: str, *, dialect: str = "postgres") -> set[str]:
    """The alias (or bare name) of every joined table in ``sql``, e.g. ``customers__regions`` for
    ``LEFT JOIN regions AS customers__regions``."""
    tree = sqlglot.parse_one(sql, dialect=dialect)
    aliases: set[str] = set()
    for join in tree.find_all(exp.Join):
        target = join.this
        if isinstance(target, exp.Table):
            aliases.add(target.alias_or_name)
    return aliases


def _extract_src_body(sql: str) -> str:
    """The last ``_src`` subquery body of a window-metric SQL: anchors on the last ``\\n) AS _src`` (sibling
    closes, never nested) and reverse-searches for its ``LEFT JOIN (\\n``; a missing anchor fails loudly."""
    closes = list(re.finditer(r"\n[ \t]*\) AS _src", sql))
    assert closes, f"No `) AS _src` closing the _src subquery in:\n{sql}"
    end = closes[-1].start()
    opens = list(re.finditer(r"LEFT JOIN \(\n", sql[:end]))
    assert opens, f"No `LEFT JOIN (` opening the _src subquery in:\n{sql}"
    return sql[opens[-1].end():end]


def _extract_cte_body(sql: str, cte_name_pattern: str) -> str:
    """Extract one CTE body by matching ``<cte_name> AS (`` and walking balanced
    parentheses to its closing ``)``.

    Robust against nested subqueries inside the CTE body (e.g. the ranked
    ``FROM (SELECT ... ROW_NUMBER() …) AS …`` that first/last isolated CTEs
    contain). ``cte_name_pattern`` is a regex matched against the CTE name —
    typical use: ``r"_cm_\\w*loss_payment_amt\\w*"``. Raises ``AssertionError``
    if no matching CTE is found.
    """
    name_match = re.search(rf"({cte_name_pattern})\"?\s+AS\s*\(", sql)
    assert name_match, f"No CTE matching {cte_name_pattern!r} in:\n{sql}"
    # Position just after the opening paren of ``<name> AS (``.
    body_start = sql.index("(", name_match.start()) + 1
    depth = 1
    i = body_start
    while i < len(sql) and depth > 0:
        ch = sql[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return sql[body_start:i]
        i += 1
    raise AssertionError(
        f"Unbalanced parens — no closing ) for CTE {name_match.group(1)!r}:\n{sql}"
    )


def plan_as_producer(*, query: SlayerQuery, bundle):
    """Compile ``query`` through the producer entry (``compile_synthesized``), with no
    inherited population."""
    scope = resolve_scope(bundle=bundle)
    prebound = bind_query_inputs(query=query, bundle=bundle, scope=scope)
    return stages.compile_synthesized(
        prebound, source_dataset=query.population if isinstance(query.population, str) else None,
        bundle=bundle, scope=scope, stage_schemas={},
        population=stages.NoInheritedPopulation(reason="compiled as a producer by a test"),
    )


async def orders_agg_sql(
    expression: str, *, dialect: str = "postgres",
    aggregations: Optional[list[Aggregation]] = None,
) -> str:
    """Whitespace-normalised SQL for one ``expression`` metric over a flat ``orders`` dataset
    (``amount``, ``quantity``, ``status`` and the masked ``completed_amount``)."""
    model = SlayerDataset(
        name="orders", source="orders", data_source="test",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="quantity", datatype=DataType.FLOAT),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="completed_amount", datatype=DataType.FLOAT, expression="amount",
                   filter="orders.status = 'completed'"),
        ], primary_key=['id'],
        aggregations=aggregations or [],
    )
    sql = await _engine_generate(
        query=SlayerQuery(population="orders", metrics=[QueryMetric(metric=expression)]),
        dataset=model, dialect=dialect,
    )
    return " ".join(sql.split())
