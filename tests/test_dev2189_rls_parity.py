"""Forced filters rewrite the statement tree before its single render.

Spec: sql/forced-filters — "Forced filters rewrite the statement before its single render".
The reference is the previous rewrite: the unscoped SQL, parsed, scoped and rendered.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Iterator
from typing import Any, LiteralString, Optional, cast

import psycopg
import pytest
import pytest_asyncio
import sqlglot
from sqlglot import exp
from pytest_postgresql import factories
from pytest_postgresql.executor import PostgreSQLExecutor
from pytest_postgresql.janitor import DatabaseJanitor

from slayer.core.errors import ForcedFilterError
from slayer.core.models import DatasourceConfig
from slayer.core.policy import SessionPolicy
from slayer.engine.cache import CacheConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database.client import SlayerSQLClient
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2189_fixtures import (
    EMITTED_DIALECTS,
    ITEMS_RULE,
    ORDERS_RULE,
    POLICIES,
    SHAPES,
    ClientSpy,
    correlating_profile,
    emission_engine,
    file_engine,
    normalized,
    parsed_query,
    reference_scoped_sql,
    refusal,
    row_values,
    save_datasets,
    save_query_backed,
    seed_statements,
    shape_supported,
    stub_column_present,
    stub_has_column,
)
from tests._engine_helpers import owned_query_engine
from tests._ossie_gate import sqlglot_name
from tests._module_engines import MODULE_LOOP, checked
from tests._pg_helpers import client_datasource

postgresql_proc = factories.postgresql_proc(port=None)

CASES = [
    pytest.param(policy, shape, id=f"{policy}-{shape}")
    for policy in POLICIES
    for shape in SHAPES
]


async def _assert_parity(
    *, engine: SlayerQueryEngine, ds: DatasourceConfig, dialect: str, policy: str, shape: str,
    monkeypatch: pytest.MonkeyPatch, executed: bool,
) -> None:
    """The scoped SQL equals the reference rewrite of the unscoped SQL; on ``executed`` backends, so do the rows."""
    if not shape_supported(shape=shape, dialect=dialect):
        pytest.skip(f"{dialect} has no native lists")
    query = SHAPES[shape]
    unscoped = (await engine.execute(query, dry_run=True)).sql
    assert unscoped is not None
    async with owned_query_engine(storage=engine.storage, policy=POLICIES[policy]) as scoped:
        if executed:
            has_column = await scoped._has_column(
                statement=sqlglot.parse_one(unscoped, read=sqlglot_name(dialect)), datasource=ds, policy=POLICIES[policy],
            )
        else:
            monkeypatch.setattr(scoped, "_column_present", stub_column_present)
            has_column = stub_has_column
        try:
            expected = reference_scoped_sql(sql=unscoped, dialect=dialect, policy=POLICIES[policy],
                                            has_column=has_column)
        except ForcedFilterError as exc:
            with pytest.raises(ForcedFilterError) as got:
                await scoped.execute(query, dry_run=True)
            assert refusal(got.value) == refusal(exc)
            return
        response = await scoped.execute(query, dry_run=True)
        assert response.sql is not None
        assert normalized(response.sql, dialect=dialect) == normalized(expected, dialect=dialect)
        if executed:
            rows = (await scoped.execute(query)).data
            client = SlayerSQLClient(datasource=ds)
            try:
                reference_rows = (await client.execute(sql=expected)).rows
            finally:
                await client.aclose()
            assert row_values(rows) == row_values(reference_rows)


Shared = tuple[str, SlayerQueryEngine, DatasourceConfig]


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=["sqlite", "duckdb"])
async def file_backend(request: pytest.FixtureRequest) -> AsyncGenerator[Shared]:
    """Read-only ``(backend, engine, datasource)``, one per backend per module."""
    async with checked(file_engine(request.param)) as (engine, ds):
        yield request.param, engine, ds


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=EMITTED_DIALECTS)
async def emitted(request: pytest.FixtureRequest) -> AsyncGenerator[Shared]:
    """Read-only ``(dialect, engine, datasource)``, one per dialect per module."""
    async with checked(emission_engine(request.param)) as (engine, ds):
        yield request.param, engine, ds


@MODULE_LOOP
@pytest.mark.parametrize(("policy", "shape"), CASES)
async def test_scoped_sql_and_rows_match_the_previous_rewrite(
    file_backend: Shared, policy: str, shape: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend, engine, ds = file_backend
    await _assert_parity(engine=engine, ds=ds, dialect=backend, policy=policy, shape=shape,
                         monkeypatch=monkeypatch, executed=True)


@pytest.fixture(scope="module")
def pg_database(postgresql_proc: PostgreSQLExecutor) -> Iterator[DatasourceConfig]:
    """One seeded database for the module."""
    proc = postgresql_proc
    with DatabaseJanitor(user=proc.user, host=proc.host, port=proc.port, dbname=f"{proc.dbname}_rls",
                         template_dbname=proc.template_dbname, version=proc.version, password=proc.password) as db:
        with psycopg.connect(dbname=db.dbname, user=proc.user, password=proc.password, host=proc.host,
                             port=proc.port, options=proc.options) as conn:
            for stmt in seed_statements("postgres"):
                conn.execute(cast(LiteralString, stmt))
            conn.commit()
            ds = client_datasource(conn.info, name="test")
        yield ds


@contextlib.asynccontextmanager
async def _pg_engine(ds: DatasourceConfig, base_dir: str) -> AsyncGenerator[SlayerQueryEngine]:
    storage = YAMLStorage(base_dir=base_dir)
    async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
        await save_datasets(storage)
        await save_query_backed(engine)
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def pg_engine(pg_database: DatasourceConfig, tmp_path_factory: pytest.TempPathFactory,
                    ) -> AsyncGenerator[tuple[SlayerQueryEngine, DatasourceConfig]]:
    async with checked(_pg_engine(pg_database, str(tmp_path_factory.mktemp("rls_pg")))) as engine:
        yield engine, pg_database


@MODULE_LOOP
@pytest.mark.parametrize(("policy", "shape"), CASES)
async def test_scoped_sql_and_rows_match_the_previous_rewrite_on_postgres(
    pg_engine: tuple[SlayerQueryEngine, DatasourceConfig], policy: str, shape: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, ds = pg_engine
    await _assert_parity(engine=engine, ds=ds, dialect="postgres", policy=policy, shape=shape,
                         monkeypatch=monkeypatch, executed=True)


@MODULE_LOOP
@pytest.mark.parametrize(("policy", "shape"), CASES)
async def test_scoped_sql_matches_the_previous_rewrite_on_emission(
    emitted: Shared, policy: str, shape: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    dialect, engine, ds = emitted
    monkeypatch.setattr(SlayerSQLClient, "server_profile", correlating_profile)
    await _assert_parity(engine=engine, ds=ds, dialect=dialect, policy=policy, shape=shape,
                         monkeypatch=monkeypatch, executed=False)


@pytest.mark.parametrize("policy", ["column_pass", "join_multi_hop"])
@pytest.mark.parametrize("dialect", ["bigquery", "tsql"])
async def test_dotted_result_names_survive_scoping(
    dialect: str, policy: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with emission_engine(dialect) as (engine, _):
        unscoped = await engine.execute(SHAPES["joined_dims"], dry_run=True)
        scoped = SlayerQueryEngine(storage=engine.storage, policy=POLICIES[policy])
        monkeypatch.setattr(scoped, "_column_present", stub_column_present)
        try:
            response = await scoped.execute(SHAPES["joined_dims"], dry_run=True)
        finally:
            scoped.close()
    assert response.sql is not None
    assert unscoped.sql is not None
    emitted = parsed_query(response.sql, dialect=dialect).named_selects
    assert emitted == parsed_query(unscoped.sql, dialect=dialect).named_selects
    assert not any("." in name for name in emitted)
    assert response.columns == unscoped.columns
    assert all("." in name for name in response.columns)


# --------------------------------------------------------------------------- #
# Fail closed, on every statement kind the policy scopes
# --------------------------------------------------------------------------- #
def _join_policy(*, joins: list, whitelist: list[str]) -> SessionPolicy:
    ruleset = POLICIES["join_multi_hop"].ruleset.model_copy(update={"joins": tuple(joins), "whitelist": tuple(whitelist)})
    return POLICIES["join_multi_hop"].model_copy(update={"ruleset": ruleset})


async def _never_confirmed(**_kwargs: Any) -> None:  # NOSONAR(S7503) — stands in for the async engine method
    return None


async def _never_present(**_kwargs: Any) -> bool:  # NOSONAR(S7503) — stands in for the async engine method
    return False


#: refusal kind → (policy, column-presence stub or ``None`` for a join ruleset).
REFUSALS: dict[str, tuple[SessionPolicy, Any]] = {
    "unconfirmable_column": (POLICIES["column_pass"], _never_confirmed),
    "blocked_column": (POLICIES["column_block"], _never_present),
    "uncovered_table": (_join_policy(joins=[], whitelist=[]), None),
    "invalid_join_path": (_join_policy(
        joins=[ORDERS_RULE.model_copy(update={"join_path": ("orders.customer_id = regions.id",)}), ITEMS_RULE],
        whitelist=["regions"],
    ), None),
}


async def _scoped_engine(base: SlayerQueryEngine, kind: str, monkeypatch: pytest.MonkeyPatch) -> SlayerQueryEngine:
    policy, presence = REFUSALS[kind]
    engine = SlayerQueryEngine(storage=base.storage, policy=policy,
                               cache_config=CacheConfig(refresh_keys=(("orders", "COUNT(*)"),)))
    if presence is not None:
        monkeypatch.setattr(engine, "_column_present", presence)
    return engine


@pytest.mark.parametrize("mode", [{}, {"dry_run": True}, {"explain": True}, {"cache": True}],
                         ids=["execute", "dry_run", "explain", "cached"])
@pytest.mark.parametrize("kind", sorted(REFUSALS))
async def test_the_data_query_fails_closed(kind: str, mode: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    with ClientSpy().installed(monkeypatch) as spy:
        async with file_engine("sqlite") as (base, _):
            engine = await _scoped_engine(base, kind, monkeypatch)
            try:
                with pytest.raises(ForcedFilterError) as exc:
                    await engine.execute(SHAPES["plain"], **mode)
            finally:
                engine.close()
    assert exc.value.table == "orders"
    assert spy.executed == []


@pytest.mark.parametrize("kind", sorted(REFUSALS))
async def test_the_refresh_key_scan_fails_closed(kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    with ClientSpy().installed(monkeypatch) as spy:
        async with file_engine("sqlite") as (base, ds):
            engine = await _scoped_engine(base, kind, monkeypatch)
            client = SlayerSQLClient(datasource=ds)
            try:
                with pytest.raises(ForcedFilterError):
                    await engine._scan_one_table_values(
                        table="orders", exprs=["COUNT(*)"], dialect="sqlite", datasource=ds, client=client,
                    )
            finally:
                await client.aclose()
                engine.close()
    assert spy.executed == []


async def test_a_refresh_whose_scan_fails_closed_keeps_the_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    confirmed = {"value": True}

    async def _presence(**_kwargs: Any) -> Optional[bool]:  # NOSONAR(S7503) — stands in for the async engine method
        return True if confirmed["value"] else None

    with ClientSpy().installed(monkeypatch) as spy:
        async with file_engine("sqlite") as (base, _):
            engine = SlayerQueryEngine(storage=base.storage, policy=POLICIES["column_pass"],
                                       cache_config=CacheConfig(refresh_keys=(("orders", "COUNT(*)"),)))
            monkeypatch.setattr(engine, "_column_present", _presence)
            try:
                await engine.execute(SHAPES["plain"], cache=True)
                sent = len(spy.executed)
                confirmed["value"] = False
                result = await engine.refresh()
            finally:
                engine.close()
    assert [e.phase for e in result.errors] == ["refresh_key_scan"]
    assert "Forced filter" in result.errors[0].message
    assert result.refreshed == []
    assert result.expired_refreshed == []
    assert len(spy.executed) == sent


@pytest.mark.parametrize("kind", sorted(REFUSALS))
async def test_the_side_statistics_fail_closed(kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    with ClientSpy().installed(monkeypatch) as spy:
        async with file_engine("sqlite") as (base, _):
            engine = await _scoped_engine(base, kind, monkeypatch)
            try:
                with pytest.raises(ForcedFilterError) as exc:
                    await engine.detect_relationship_cardinality(data_source="test", dataset="customers")
            finally:
                engine.close()
    refused = exc.value.table
    assert refused is not None
    assert not [sql for sql in spy.executed if refused in sql]


@pytest.mark.parametrize("kind", sorted(REFUSALS))
async def test_the_type_probe_fails_closed_to_no_types(kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    with ClientSpy().installed(monkeypatch) as spy:
        async with file_engine("sqlite") as (base, _):
            engine = await _scoped_engine(base, kind, monkeypatch)
            try:
                types = await engine.get_result_column_types("orders")
            finally:
                engine.close()
    assert types == {}
    assert spy.probed == []
    assert spy.executed == []


# --------------------------------------------------------------------------- #
# Refresh-key scans and profiling read only the tenant's rows
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("policy", ["column_pass", "join_multi_hop"])
async def test_the_refresh_key_baseline_is_tenant_scoped(policy: str) -> None:
    async with file_engine("sqlite") as (base, _):
        engine = SlayerQueryEngine(storage=base.storage, policy=POLICIES[policy],
                                   cache_config=CacheConfig(refresh_keys=(("orders", "COUNT(*)"),)))
        try:
            await engine.execute(SHAPES["plain"], cache=True)
            (entry,) = (await engine._cache.snapshot()).values()
        finally:
            engine.close()
    assert [(v.table, v.value) for v in entry.refresh_key_values] == [("orders", 3)]


@pytest.mark.parametrize("policy", ["column_pass", "join_multi_hop"])
async def test_profiling_reads_only_the_tenants_rows(policy: str) -> None:
    async with file_engine("sqlite") as (base, _):
        engine = SlayerQueryEngine(storage=base.storage, policy=POLICIES[policy])
        try:
            report = await engine.detect_relationship_cardinality(data_source="test", dataset="customers")
        finally:
            engine.close()
    (finding,) = [f for f in report.findings if f.to == "orders"]
    assert finding.source_side is not None
    assert finding.target_side is not None
    assert (finding.source_side.row_count, finding.target_side.row_count) == (2, 3)


# --------------------------------------------------------------------------- #
# A qualified table is never a CTE
# --------------------------------------------------------------------------- #
_QUALIFIED_BESIDE_CTE = "WITH cte AS (SELECT 1 AS x) SELECT * FROM cte JOIN public.cte ON TRUE"


def test_a_qualified_table_sharing_a_cte_name_is_scoped() -> None:
    scoped = reference_scoped_sql(sql=_QUALIFIED_BESIDE_CTE, dialect="postgres",
                                  policy=POLICIES["column_block"], has_column=lambda _t, _c: True)
    tree = sqlglot.parse_one(scoped, read="postgres")
    (wrapped,) = [t for t in tree.find_all(exp.Table) if t.db == "public"]
    select = wrapped.find_ancestor(exp.Select)
    assert select is not None
    assert select.sql(dialect="postgres") == "SELECT * FROM public.cte WHERE org = 'a'"


def test_a_qualified_table_sharing_a_cte_name_fails_closed_when_uncovered() -> None:
    with pytest.raises(ForcedFilterError) as exc:
        reference_scoped_sql(sql=_QUALIFIED_BESIDE_CTE, dialect="postgres",
                             policy=REFUSALS["uncovered_table"][0], has_column=lambda _t, _c: None)
    assert exc.value.table == "cte"
