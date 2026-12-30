"""Unit tests for the engine-side forced-filter wiring: the ``has_column`` provider and
the policy dispatch. ``SqliteDialect.reflect_columns`` is mocked so no live schema is required.
"""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import sqlglot

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.core.policy import (
    ColumnFilterRuleset,
    JoinFilterRule,
    JoinFilterRuleset,
    SessionPolicy,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import ReflectedColumn, SqliteDialect
from slayer.sql.dialects.reflection import TableLocation
from slayer.sql.session_policy import ScopedTable
from slayer.storage.yaml_storage import YAMLStorage


def _mk_engine(tmp_path: Path, policy: SessionPolicy | None) -> SlayerQueryEngine:
    storage_dir = tmp_path / "storage"
    storage_dir.mkdir(exist_ok=True)
    return SlayerQueryEngine(storage=YAMLStorage(base_dir=str(storage_dir)), policy=policy)


async def _teardown(eng: SlayerQueryEngine) -> None:
    await eng.aclose()
    eng.close()


@pytest.fixture
async def engine(tmp_path: Path) -> AsyncIterator[SlayerQueryEngine]:
    eng = _mk_engine(
        tmp_path, SessionPolicy(ruleset=ColumnFilterRuleset(column="org", value="x"))
    )
    yield eng
    await _teardown(eng)


def _cols(*names):
    return [
        ReflectedColumn(name=n, type=DataType.STRING, is_float=False, db_type=None, comment=None)
        for n in names
    ]


def _patch_columns(monkeypatch: pytest.MonkeyPatch, fn):
    """Replace the probe's column read (the SQLite datasource's ``reflect_columns``)."""
    monkeypatch.setattr(SqliteDialect, "reflect_columns", fn)


async def _scoped(engine: SlayerQueryEngine, sql: str, *, dialect: str, datasource: DatasourceConfig) -> str:
    """Apply ``engine``'s policy to the parsed literal ``sql`` and render the tree."""
    tree = sqlglot.parse_one(sql, dialect=dialect)
    return (await engine._apply_policy(statement=tree, dialect=dialect, datasource=datasource)).sql(dialect=dialect)


def _ds(tmp_path, *, schema_name=None):
    (tmp_path / "probe.db").touch()  # a missing local database file is refused
    return DatasourceConfig(
        name="ds1",
        type="sqlite",
        database=str(tmp_path / "probe.db"),
        schema_name=schema_name,
    )


# -- _field_present ---------------------------------------------------------


async def test_field_present_true(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    _patch_columns(monkeypatch, lambda self, **k: _cols("org", "id"))
    present = await engine._column_present(
        datasource=_ds(tmp_path), scoped_table=ScopedTable(name="orders"), column="org"
    )
    assert present is True


async def test_field_present_false(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    _patch_columns(monkeypatch, lambda self, **k: _cols("id", "amount"))
    present = await engine._column_present(
        datasource=_ds(tmp_path), scoped_table=ScopedTable(name="orders"), column="org"
    )
    assert present is False


async def test_field_present_case_insensitive(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    _patch_columns(monkeypatch, lambda self, **k: _cols("Organization_UUID"))
    present = await engine._column_present(
        datasource=_ds(tmp_path),
        scoped_table=ScopedTable(name="orders"),
        column="organization_uuid",
    )
    assert present is True


async def test_field_present_none_on_empty(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    _patch_columns(monkeypatch, lambda self, **k: [])
    present = await engine._column_present(
        datasource=_ds(tmp_path), scoped_table=ScopedTable(name="orders"), column="org"
    )
    assert present is None


async def test_field_present_none_on_introspection_error(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    def boom(self, **k):
        raise RuntimeError("introspection blew up")

    _patch_columns(monkeypatch, boom)
    present = await engine._column_present(
        datasource=_ds(tmp_path), scoped_table=ScopedTable(name="orders"), column="org"
    )
    assert present is None


async def test_confirmed_result_is_cached(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    calls = {"n": 0}

    def counting(self, **k):
        calls["n"] += 1
        return _cols("org")

    _patch_columns(monkeypatch, counting)
    ds = _ds(tmp_path)
    st = ScopedTable(name="orders")
    assert await engine._column_present(datasource=ds, scoped_table=st, column="org") is True
    assert await engine._column_present(datasource=ds, scoped_table=st, column="org") is True
    assert calls["n"] == 1


async def test_none_result_is_not_cached(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    seq = iter([[], _cols("org")])

    def flaky(self, **k):
        return next(seq)

    _patch_columns(monkeypatch, flaky)
    ds = _ds(tmp_path)
    st = ScopedTable(name="orders")
    assert await engine._column_present(datasource=ds, scoped_table=st, column="org") is None
    assert await engine._column_present(datasource=ds, scoped_table=st, column="org") is True


async def test_cross_catalog_fails_closed(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    calls = {"n": 0}

    def counting(self, **k):
        calls["n"] += 1
        return _cols("org")

    _patch_columns(monkeypatch, counting)
    present = await engine._column_present(
        datasource=_ds(tmp_path),
        scoped_table=ScopedTable(catalog="other_project", name="orders"),
        column="org",
    )
    assert present is None
    assert calls["n"] == 0


async def test_schema_resolves_ast_first(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    seen = {}

    def capture(self, *, connection, inspector, table, schema, catalog):
        seen["schema"] = schema
        return _cols("org")

    _patch_columns(monkeypatch, capture)
    await engine._column_present(
        datasource=_ds(tmp_path, schema_name="ds_default"),
        scoped_table=ScopedTable(schema_name="ast_schema", name="orders"),
        column="org",
    )
    assert seen["schema"] == "ast_schema"


class _CapturingClient:
    def __init__(self) -> None:
        self.locations: list[TableLocation] = []
        self.datasource: DatasourceConfig | None = None

    async def reflect_columns(self, location: TableLocation) -> list[ReflectedColumn]:
        self.locations.append(location)
        return _cols("org")


async def test_a_quoted_default_schema_is_probed_quoted(engine: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch):
    client = _CapturingClient()
    monkeypatch.setattr(engine, "client_for", lambda _ds: client)
    ds = DatasourceConfig(name="sf", type="snowflake", host="acct", schema_name='"tenant"')
    client.datasource = ds
    assert await engine._column_present(datasource=ds, scoped_table=ScopedTable(name="orders"), column="org") is True
    (location,) = client.locations
    assert location.schema_name == "tenant"
    assert getattr(location.schema_name, "quote", None) is True


# ===========================================================================
# ClickHouse join rules
# ===========================================================================


def _join_policy():
    return SessionPolicy(
        ruleset=JoinFilterRuleset(
            table="customers",
            column="organization_uuid",
            value="orgA",
            joins=[
                JoinFilterRule(
                    target_table="orders",
                    join_path=["orders.customer_id = customers.id"],
                )
            ],
        )
    )


def _ch_ds():
    return DatasourceConfig(
        name="ch1", type="clickhouse", host="localhost", port=9000, database="default"
    )


@pytest.fixture
async def join_engine(tmp_path: Path) -> AsyncIterator[SlayerQueryEngine]:
    eng = _mk_engine(tmp_path, _join_policy())
    yield eng
    await _teardown(eng)


async def _always_present(**k):
    return True


# -- policy immutability -----------------------------------------------------


def test_policy_cannot_be_reassigned(engine):
    """Engine-scoped caches (profiling samples) assume engine scope = policy scope."""
    with pytest.raises(AttributeError):
        engine.policy = None
    assert engine.policy is not None


# -- _apply_policy dispatch --------------------------------------------------


async def test_apply_policy_no_policy_returns_verbatim(tmp_path):
    """With no policy the statement is returned as is."""
    eng = _mk_engine(tmp_path, None)
    statement = sqlglot.parse_one("SELECT  *  FROM   orders", dialect="sqlite")
    out = await eng._apply_policy(statement=statement, dialect="sqlite", datasource=_ds(tmp_path))
    await _teardown(eng)
    assert out == statement


async def test_apply_policy_column_ruleset_probes(engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(engine, "_column_present", _always_present)
    out = await _scoped(
        engine, "SELECT * FROM orders", dialect="sqlite", datasource=_ds(tmp_path)
    )
    assert "WHERE org = 'x'" in out


async def test_apply_policy_join_ruleset_does_not_probe(join_engine: SlayerQueryEngine, tmp_path, monkeypatch: pytest.MonkeyPatch):
    """The join path never calls _field_present."""
    async def boom(**k):
        raise AssertionError("_field_present must not be called for a join ruleset")

    monkeypatch.setattr(join_engine, "_column_present", boom)
    out = await _scoped(
        join_engine, "SELECT * FROM orders", dialect="sqlite", datasource=_ds(tmp_path)
    )
    assert "EXISTS" in out.upper()


async def test_apply_policy_join_rule_clickhouse_needs_no_version(join_engine: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch):
    """No profile has been probed, yet the join rule applies: it needs no server setting."""
    monkeypatch.setattr(join_engine, "_column_present", _always_present)
    out = await _scoped(
        join_engine, "SELECT * FROM orders", dialect="clickhouse", datasource=_ch_ds()
    )
    assert "allow_experimental_correlated_subqueries" not in out
    assert "EXISTS" not in out.upper()
    assert "_rls_src.customer_id GLOBAL IN (SELECT toNullable(_rls_j0.id)" in out


async def test_apply_policy_column_only_clickhouse_not_blocked(engine: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(engine, "_column_present", _always_present)
    out = await _scoped(
        engine, "SELECT * FROM orders", dialect="clickhouse", datasource=_ch_ds()
    )
    assert "allow_experimental_correlated_subqueries" not in out
    assert "org = 'x'" in out
