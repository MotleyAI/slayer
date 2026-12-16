"""Tests for importing DB column/table/dataset comments during ingestion.

Column comments land on ``DatasetField.description``, table comments on
``SlayerDataset.description``, and (BigQuery only) the dataset description on
``DatasourceConfig.description`` — always fill-if-empty, never overwriting.
"""

from __future__ import annotations

import argparse
import io
import re
from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NoReturn
from unittest.mock import AsyncMock, MagicMock, patch

import duckdb
import pytest
import sqlalchemy as sa
import sqlglot
from sqlglot import exp

import slayer.live_schema.ingestion as ingestion_mod
from slayer.async_utils import run_sync
from slayer.cli import _run_datasources_create
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.live_schema.ingestion import (
    IngestionScanReport,
    IntrospectedColumn,
    _additive_merge_existing,
    _fetch_schema_description,
    _print_ingest_addition,
    _safe_get_table_comment,
    _sqlite_probe_integer_columns,
    ingest_datasource_idempotent,
    introspect_table_to_dataset,
)
from slayer.live_schema.schema_drift import IdempotentIngestResult, DatasetAddition
from slayer.live_schema.schema_scope import SchemaRef
from slayer.mcp.server import _render_ingest_result
from slayer.database.client import DelegatingSqlClient, SlayerSQLClient
from slayer.sql.dialects import ReflectedColumn, SqlDialect, TableKeys, dialect_for_ds_type, dialect_for_sa_backend
from slayer.sql.dialects.reflection import NameEquality, SchemaLocation, TableLocation, clean_comment
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _mock_connection(dialect_name: str = "postgresql") -> MagicMock:
    # No spec: sa.Connection sets ``dialect`` in __init__, so a spec'd mock
    # rejects it.
    conn = MagicMock()
    conn.dialect.name = dialect_name
    return conn


class _Rows:
    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple]:
        return list(self._rows)

    def all(self) -> list[tuple]:
        return list(self._rows)

    def __iter__(self) -> Iterator[tuple]:
        return iter(self._rows)


class _CommentConnection:
    """Answers the INFORMATION_SCHEMA columns query with ``columns``, every other query with ``comments``."""

    def __init__(
        self, *, backend: str, columns: list[tuple], comments: list[tuple] | Exception,
    ) -> None:
        self.dialect = SimpleNamespace(name=backend)
        self.statements: list[str] = []
        self._columns = columns
        self._comments = comments

    def _respond(self, statement: str) -> list[tuple]:
        if "data_type" in statement.lower():
            return self._columns
        if isinstance(self._comments, Exception):
            raise self._comments
        return self._comments

    def exec_driver_sql(self, statement: str, *args: Any, **kwargs: Any) -> _Rows:
        assert not args, "catalog queries carry no bind parameters"
        assert not kwargs, "catalog queries carry no bind parameters"
        self.statements.append(statement)
        return _Rows(self._respond(statement))

    def rollback(self) -> None:
        pass

    def comment_queries(self) -> list[str]:
        return [s for s in self.statements if "data_type" not in s.lower()]


class _ColumnsRaisingInspector:
    default_schema_name: str | None = None

    def get_columns(self, *_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError("pg_collation does not exist")


_ID_X = [("id", "INTEGER"), ("x", "VARCHAR")]


def _fallback_comments(
    *, backend: str, comments: list[tuple] | Exception, columns: list[tuple] = _ID_X,
    table: str = "orders", schema: str | None = None,
) -> tuple[dict[str, str | None], _CommentConnection]:
    """Column name → comment from the dialect's ``reflect_columns`` with the Inspector failing."""
    conn = _CommentConnection(backend=backend, columns=columns, comments=comments)
    cols = dialect_for_sa_backend(backend).reflect_columns(
        connection=conn, inspector=_ColumnsRaisingInspector(),
        table=table, schema=schema, catalog=None,
    )
    return {c.name: c.comment for c in cols}, conn


_BIND = re.compile(r"(?<![:\w]):[A-Za-z_]\w*")


def _mock_inspector(
    columns: list[dict],
    *,
    pk: list[str] | None = None,
    table_comment: object = None,
) -> MagicMock:
    inspector = MagicMock(spec=sa.engine.Inspector)
    inspector.get_columns.return_value = columns
    inspector.get_pk_constraint.return_value = {"constrained_columns": pk or []}
    if isinstance(table_comment, Exception):
        inspector.get_table_comment.side_effect = table_comment
    else:
        inspector.get_table_comment.return_value = {"text": table_comment}
    return inspector


class _HookClient(DelegatingSqlClient):
    """Serves metadata reads through the datasource dialect's hooks over a mocked engine and Inspector."""

    def __init__(self, *, datasource: DatasourceConfig, connection: Any, inspector: Any = None) -> None:
        super().__init__(inner=SlayerSQLClient(datasource=datasource))
        self._connection = connection
        self._inspector = inspector

    @property
    def _dialect(self) -> SqlDialect:
        return dialect_for_ds_type(self.datasource.type)

    async def default_schema(self) -> str | None:
        return self._dialect.reflect_default_schema(connection=self._connection, inspector=self._inspector)

    async def current_catalog(self) -> str | None:
        return None

    async def name_equality(self) -> NameEquality:
        return self._dialect.name_equality

    async def reflect_columns(self, location: TableLocation) -> list[ReflectedColumn]:
        return self._dialect.reflect_columns(
            connection=self._connection, inspector=self._inspector, table=location.name,
            schema=location.schema_name, catalog=location.catalog,
        )

    async def reflect_table_keys(self, location: TableLocation) -> TableKeys:
        return self._dialect.reflect_table_keys(
            connection=self._connection, inspector=self._inspector, table=location.name,
            schema=location.schema_name, catalog=location.catalog,
        )

    async def table_comment(self, location: TableLocation) -> str | None:
        try:
            comment = self._inspector.get_table_comment(location.name, schema=location.schema_name)
        except NotImplementedError:
            return None
        return clean_comment(comment.get("text"))

    async def schema_description(self, schema: str | None, configured_schema: str | None) -> str | None:
        return self._dialect.reflect_schema_description(
            connection=self._connection, schema=schema, configured_schema=configured_schema,
        )


def _inspector_client(inspector: Any, *, ds_type: str = "postgres", backend: str = "postgresql") -> _HookClient:
    return _HookClient(
        datasource=DatasourceConfig(name="ds", type=ds_type), connection=_mock_connection(backend), inspector=inspector,
    )


@asynccontextmanager
async def _client(ds: DatasourceConfig) -> AsyncGenerator[SlayerSQLClient, None]:
    client = SlayerSQLClient(datasource=ds)
    try:
        yield client
    finally:
        await client.aclose()
        client.close()


async def _ingest(ds: DatasourceConfig) -> list[SlayerDataset]:
    async with _client(ds) as client:
        return await ingestion_mod.ingest_datasource_async(ds, client=client)


async def _report(ds: DatasourceConfig) -> IngestionScanReport:
    async with _client(ds) as client:
        return await ingestion_mod.ingest_datasource_report_async(ds, client=client)


async def _idempotent(*, datasource: DatasourceConfig | None, storage: YAMLStorage) -> IdempotentIngestResult:
    assert datasource is not None
    async with _client(datasource) as client:
        return await ingest_datasource_idempotent(datasource=datasource, storage=storage, client=client)


def _commented_duckdb(path: Path) -> None:
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, region VARCHAR)")
    conn.execute(
        """
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            amount DOUBLE,
            status VARCHAR,
            customer_id INTEGER REFERENCES customers(id)
        )
        """
    )
    conn.execute("COMMENT ON TABLE orders IS 'All orders'")
    conn.execute("COMMENT ON COLUMN orders.amount IS 'Order amount in USD'")
    conn.execute("COMMENT ON COLUMN customers.region IS 'Sales region'")
    conn.execute("INSERT INTO customers VALUES (1, 'US')")
    conn.execute("INSERT INTO orders VALUES (1, 100.0, 'completed', 1)")
    conn.close()


def _dataset_by_name(datasets: list[SlayerDataset], name: str) -> SlayerDataset:
    return next(m for m in datasets if m.name == name)


def _col(dataset: SlayerDataset, name: str) -> DatasetField:
    return next(c for c in dataset.fields if c.name == name)


# ---------------------------------------------------------------------------
# Normalization
# ---------------------------------------------------------------------------


class TestCleanComment:
    def test_strips_whitespace(self) -> None:
        assert clean_comment("  order id  ") == "order id"

    def test_empty_string_is_none(self) -> None:
        assert clean_comment("") is None

    def test_whitespace_only_is_none(self) -> None:
        assert clean_comment("   \n\t ") is None

    def test_none_passthrough(self) -> None:
        assert clean_comment(None) is None


# ---------------------------------------------------------------------------
# Inspector path: column + table comments
# ---------------------------------------------------------------------------


class TestInspectorPathComments:
    async def test_column_comments_land_on_descriptions(self) -> None:
        inspector = _mock_inspector(
            [
                {"name": "id", "type": sa.INTEGER(), "comment": "row id"},
                {"name": "amount", "type": sa.NUMERIC(10, 2), "comment": None},
                {"name": "note", "type": sa.TEXT()},  # no comment key at all
            ],
            pk=["id"],
            table_comment="Orders table",
        )
        model = await introspect_table_to_dataset(
            client=_inspector_client(inspector),
            table_name="orders",
            ref=None,
            data_source="ds",
        )
        assert model.description == "Orders table"
        assert _col(model, "id").description == "row id"
        assert _col(model, "amount").description is None
        assert _col(model, "note").description is None

    async def test_whitespace_comment_normalized_to_none(self) -> None:
        inspector = _mock_inspector(
            [{"name": "id", "type": sa.INTEGER(), "comment": "   "}],
            table_comment="  ",
        )
        model = await introspect_table_to_dataset(
            client=_inspector_client(inspector),
            table_name="t",
            ref=None,
            data_source="ds",
        )
        assert model.description is None
        assert _col(model, "id").description is None

    async def test_count_rename_keeps_description(self) -> None:
        inspector = _mock_inspector(
            [{"name": "_count", "type": sa.INTEGER(), "comment": "collides"}],
        )
        model = await introspect_table_to_dataset(
            client=_inspector_client(inspector),
            table_name="t",
            ref=None,
            data_source="ds",
        )
        assert _col(model, "count_col").description == "collides"


class TestSafeGetTableComment:
    async def test_returns_text(self) -> None:
        inspector = _mock_inspector([], table_comment="hello")
        assert await _safe_get_table_comment(_inspector_client(inspector), "t", None) == "hello"

    async def test_none_text(self) -> None:
        inspector = _mock_inspector([], table_comment=None)
        assert await _safe_get_table_comment(_inspector_client(inspector), "t", None) is None

    async def test_not_implemented_is_skipped(self) -> None:
        inspector = _mock_inspector([], table_comment=NotImplementedError())
        assert await _safe_get_table_comment(_inspector_client(inspector), "t", None) is None

    async def test_arbitrary_error_is_skipped(self) -> None:
        inspector = _mock_inspector([], table_comment=RuntimeError("boom"))
        assert await _safe_get_table_comment(_inspector_client(inspector), "t", None) is None

    async def test_whitespace_normalized(self) -> None:
        inspector = _mock_inspector([], table_comment="  x ")
        assert await _safe_get_table_comment(_inspector_client(inspector), "t", None) == "x"


class TestSqliteProbePreservesComments:
    async def test_non_affinity_engine_keeps_comments(self) -> None:
        cols = [IntrospectedColumn(name="a", type=DataType.INTEGER, comment="kept")]
        async with _client(DatasourceConfig(name="mem", type="duckdb", database=":memory:")) as client:
            with patch("slayer.database.sqlite_introspect.probe_sqlite_integer_column") as probe:
                out = await _sqlite_probe_integer_columns(client=client, sql_table="t", columns=cols)
        probe.assert_not_called()
        assert out[0].comment == "kept"

    async def test_widened_column_keeps_comment(self) -> None:
        async with _client(DatasourceConfig(name="mem", type="sqlite", database=":memory:")) as client:
            await client.execute("CREATE TABLE t (a INTEGER)")
            await client.execute("INSERT INTO t VALUES (1.5)")
            cols = [IntrospectedColumn(name="a", type=DataType.INTEGER, comment="probed")]
            out = await _sqlite_probe_integer_columns(client=client, sql_table="t", columns=cols)
            assert out[0].type is DataType.FLOAT
            assert out[0].comment == "probed"


# ---------------------------------------------------------------------------
# information_schema fallback: per-dialect comment SQL
# ---------------------------------------------------------------------------


class TestColumnCommentsFallback:
    @pytest.mark.parametrize(
        ("backend", "source_marker"),
        [
            ("mysql", "column_comment"),
            ("mariadb", "column_comment"),
            ("snowflake", "information_schema"),
            ("clickhouse", "system.columns"),
            ("postgresql", "col_description"),
        ],
    )
    def test_dialect_query_shape(self, backend: str, source_marker: str) -> None:
        comments, engine = _fallback_comments(
            backend=backend, comments=[("id", "row id"), ("x", None)],
        )
        assert comments == {"id": "row id", "x": None}
        (sql,) = engine.comment_queries()
        assert source_marker in sql.lower()
        assert "'orders'" in sql
        assert not _BIND.search(sql)

    @pytest.mark.parametrize("backend", ["mysql", "snowflake", "clickhouse", "postgresql"])
    def test_schema_is_an_escaped_literal(self, backend: str) -> None:
        comments, engine = _fallback_comments(
            backend=backend, comments=[("id", "row id")], schema="s1",
        )
        assert comments["id"] == "row id"
        (sql,) = engine.comment_queries()
        assert "'s1'" in sql
        assert not _BIND.search(sql)

    def test_clickhouse_defaults_to_current_database(self) -> None:
        _, engine = _fallback_comments(backend="clickhouse", comments=[("id", "c")], table="t")
        (sql,) = engine.comment_queries()
        assert "currentdatabase()" in sql.lower()

    @pytest.mark.parametrize(
        ("backend", "default_marker"),
        [
            ("mysql", "database()"),
            ("snowflake", "current_schema"),
            ("postgresql", "pg_table_is_visible"),
        ],
    )
    def test_no_schema_scopes_to_default(self, backend: str, default_marker: str) -> None:
        _, engine = _fallback_comments(backend=backend, comments=[("id", "c")], table="t")
        (sql,) = engine.comment_queries()
        assert default_marker in sql.lower()

    def test_hostile_names_stay_escaped_literals(self) -> None:
        payload = "'; DROP TABLE users;--"
        _, engine = _fallback_comments(backend="mysql", comments=[], table=payload, schema=payload)
        (sql,) = engine.comment_queries()
        (tree,) = sqlglot.parse(sql, read="mysql")
        assert tree is not None
        values = {lit.this for lit in tree.find_all(exp.Literal) if lit.is_string}
        assert payload in values

    def test_dialect_without_comment_query_reads_none(self) -> None:
        comments, engine = _fallback_comments(backend="mssql", comments=[("id", "x")], table="t")
        assert comments == {"id": None, "x": None}
        assert engine.comment_queries() == []

    def test_comment_query_error_keeps_columns(self) -> None:
        comments, _ = _fallback_comments(
            backend="mysql", comments=RuntimeError("no such view"), table="t",
        )
        assert comments == {"id": None, "x": None}

    def test_blank_comments_filtered(self) -> None:
        comments, _ = _fallback_comments(
            backend="mysql", comments=[("a", ""), ("b", "  "), ("c", "ok")],
            columns=[("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")], table="t",
        )
        assert comments == {"a": None, "b": None, "c": "ok"}

    def test_generic_fallback_merges_comments(self) -> None:
        comments, _ = _fallback_comments(backend="postgresql", comments=[("id", "row id")], table="t")
        assert comments == {"id": "row id", "x": None}


# ---------------------------------------------------------------------------
# DuckDB end-to-end (real engine — exercises the genuine fallback path)
# ---------------------------------------------------------------------------


class TestDuckDBEndToEnd:
    @pytest.fixture
    async def duckdb_datasets(self, tmp_path: Path) -> list[SlayerDataset]:
        db_path = tmp_path / "commented.duckdb"
        _commented_duckdb(db_path)
        ds = DatasourceConfig(name="ds", type="duckdb", database=str(db_path))
        return await _ingest(ds)

    def test_table_comment_becomes_model_description(self, duckdb_datasets) -> None:
        assert _dataset_by_name(duckdb_datasets, "orders").description == "All orders"

    def test_column_comments_become_descriptions(self, duckdb_datasets) -> None:
        orders = _dataset_by_name(duckdb_datasets, "orders")
        assert _col(orders, "amount").description == "Order amount in USD"
        customers = _dataset_by_name(duckdb_datasets, "customers")
        assert _col(customers, "region").description == "Sales region"

    def test_uncommented_stays_none(self, duckdb_datasets) -> None:
        orders = _dataset_by_name(duckdb_datasets, "orders")
        assert _col(orders, "status").description is None
        assert _dataset_by_name(duckdb_datasets, "customers").description is None


# ---------------------------------------------------------------------------
# Idempotent merge: fill-if-empty + reporting
# ---------------------------------------------------------------------------


async def _duckdb_idempotent_setup(tmp_path: Path) -> tuple[YAMLStorage, DatasourceConfig]:
    db_path = tmp_path / "live.duckdb"
    _commented_duckdb(db_path)
    storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
    ds = DatasourceConfig(name="ds", type="duckdb", database=str(db_path))
    await storage.save_datasource(ds)
    return storage, ds


def _addition_for(name: str, additions: list[DatasetAddition]) -> DatasetAddition | None:
    return next((a for a in additions if a.dataset_name == name), None)


class TestIdempotentDescriptionFill:
    async def test_created_model_reports_descriptions(self, tmp_path: Path) -> None:
        storage, ds = await _duckdb_idempotent_setup(tmp_path)
        result = await _idempotent(datasource=ds, storage=storage)
        addition = _addition_for("orders", result.additions)
        assert addition is not None
        assert addition.created
        assert "amount" in addition.described_fields
        assert addition.dataset_described is True
        loaded = await storage.get_dataset("orders", data_source="ds")
        assert loaded.description == "All orders"
        assert _col(loaded, "amount").description == "Order amount in USD"

    async def test_fill_if_empty_and_preserve_user_text(self, tmp_path: Path) -> None:
        storage, ds = await _duckdb_idempotent_setup(tmp_path)
        await _idempotent(datasource=ds, storage=storage)
        loaded = await storage.get_dataset("orders", data_source="ds")
        loaded.description = None
        for c in loaded.fields:
            if c.name == "amount":
                c.description = None
            if c.name == "status":
                c.description = "hand-authored"
        await storage.save_dataset(loaded)

        result = await _idempotent(datasource=ds, storage=storage)
        addition = _addition_for("orders", result.additions)
        assert addition is not None
        assert not addition.created
        assert addition.described_fields == ["amount"]
        assert addition.dataset_described is True
        assert addition.new_fields == []

        loaded2 = await storage.get_dataset("orders", data_source="ds")
        assert loaded2.description == "All orders"
        assert _col(loaded2, "amount").description == "Order amount in USD"
        assert _col(loaded2, "status").description == "hand-authored"

    async def test_reingest_is_noop_when_descriptions_present(self, tmp_path: Path) -> None:
        storage, ds = await _duckdb_idempotent_setup(tmp_path)
        await _idempotent(datasource=ds, storage=storage)
        result = await _idempotent(datasource=ds, storage=storage)
        for addition in result.additions:
            assert addition.described_fields == []
            assert addition.dataset_described is False

    async def test_new_commented_column_arrives_with_description(
        self, tmp_path: Path
    ) -> None:
        storage, ds = await _duckdb_idempotent_setup(tmp_path)
        await _idempotent(datasource=ds, storage=storage)
        conn = duckdb.connect(ds.database)
        conn.execute("ALTER TABLE orders ADD COLUMN discount DOUBLE")
        conn.execute("COMMENT ON COLUMN orders.discount IS 'Discount applied'")
        conn.close()

        result = await _idempotent(datasource=ds, storage=storage)
        addition = _addition_for("orders", result.additions)
        assert addition is not None
        assert "discount" in addition.new_fields
        # New fields carry their description implicitly — not double-counted.
        assert "discount" not in addition.described_fields
        loaded = await storage.get_dataset("orders", data_source="ds")
        assert _col(loaded, "discount").description == "Discount applied"


class TestAdditiveMergeDescriptions:
    def _persisted(self, description=None, col_description=None) -> SlayerDataset:
        return SlayerDataset(
            name="t",
            sql_table="t",
            data_source="ds",
            description=description,
            fields=[
                DatasetField(name="a", expression="a", datatype=DataType.INTEGER, description=col_description)
            ],
        )

    def _fresh(self) -> SlayerDataset:
        return SlayerDataset(
            name="t",
            sql_table="t",
            data_source="ds",
            description="fresh model desc",
            fields=[
                DatasetField(name="a", expression="a", datatype=DataType.INTEGER, description="fresh col desc")
            ],
        )

    def test_fills_empty_descriptions(self) -> None:
        outcome = _additive_merge_existing(
            persisted=self._persisted(), fresh=self._fresh()
        )
        assert outcome.described_fields == ["a"]
        assert outcome.dataset_described is True
        assert outcome.merged.description == "fresh model desc"
        assert _col(outcome.merged, "a").description == "fresh col desc"
        assert outcome.new_fields == []
        assert outcome.widened_fields == []

    def test_existing_descriptions_untouched(self) -> None:
        outcome = _additive_merge_existing(
            persisted=self._persisted(description="mine", col_description="my col"),
            fresh=self._fresh(),
        )
        assert outcome.described_fields == []
        assert outcome.dataset_described is False
        assert outcome.merged.description == "mine"
        assert _col(outcome.merged, "a").description == "my col"


# ---------------------------------------------------------------------------
# BigQuery dataset description
# ---------------------------------------------------------------------------


def _bq_connection(dataset_id: str | None, description: str | None = "ds desc"):
    """Mock BigQuery connection exposing the client the way sqlalchemy-bigquery does."""
    conn = _mock_connection("bigquery")
    conn.dialect.dataset_id = dataset_id
    client = MagicMock()
    client.get_dataset.return_value = SimpleNamespace(description=description)
    conn.connection._client = client
    return conn, client


async def _describe(*, connection: Any, datasource: DatasourceConfig, schema: str | None) -> str | None:
    client = _HookClient(datasource=datasource, connection=connection)
    return await _fetch_schema_description(client=client, datasource=datasource, schema=schema)


class TestFetchBigQueryDatasetDescription:
    async def test_non_bigquery_dialect_returns_none(self) -> None:
        ds = DatasourceConfig(name="d", type="duckdb", database="x.db")
        assert (
            await _describe(connection=_mock_connection("duckdb"), datasource=ds, schema=None)
            is None
        )

    async def test_explicit_schema_wins(self) -> None:
        conn, client = _bq_connection(dataset_id="dialect_ds")
        ds = DatasourceConfig(name="d", type="bigquery", schema_name="cfg_ds")
        out = await _describe(connection=conn, datasource=ds, schema="explicit_ds")
        assert out == "ds desc"
        assert client.get_dataset.call_args[0][0] == "explicit_ds"

    async def test_dialect_default_beats_schema_name(self) -> None:
        conn, client = _bq_connection(dataset_id="dialect_ds")
        ds = DatasourceConfig(name="d", type="bigquery", schema_name="cfg_ds")
        await _describe(connection=conn, datasource=ds, schema=None)
        assert client.get_dataset.call_args[0][0] == "dialect_ds"

    async def test_schema_name_is_last_resort(self) -> None:
        conn, client = _bq_connection(dataset_id=None)
        ds = DatasourceConfig(name="d", type="bigquery", schema_name="cfg_ds")
        await _describe(connection=conn, datasource=ds, schema=None)
        assert client.get_dataset.call_args[0][0] == "cfg_ds"

    async def test_unresolvable_dataset_returns_none(self) -> None:
        conn, client = _bq_connection(dataset_id=None)
        ds = DatasourceConfig(name="d", type="bigquery")
        assert (
            await _describe(connection=conn, datasource=ds, schema=None)
            is None
        )
        client.get_dataset.assert_not_called()

    async def test_client_error_returns_none(self) -> None:
        conn, client = _bq_connection(dataset_id="d1")
        client.get_dataset.side_effect = RuntimeError("403")
        ds = DatasourceConfig(name="d", type="bigquery")
        assert (
            await _describe(connection=conn, datasource=ds, schema=None)
            is None
        )

    async def test_whitespace_description_is_none(self) -> None:
        conn, _ = _bq_connection(dataset_id="d1", description="   ")
        ds = DatasourceConfig(name="d", type="bigquery")
        assert (
            await _describe(connection=conn, datasource=ds, schema=None)
            is None
        )


class TestIngestDatasourceReport:
    async def test_returns_models_and_no_description_for_duckdb(self, tmp_path: Path) -> None:
        db_path = tmp_path / "x.duckdb"
        _commented_duckdb(db_path)
        ds = DatasourceConfig(name="ds", type="duckdb", database=str(db_path))
        out = await _report(ds)
        assert isinstance(out, IngestionScanReport)
        assert {m.name for m in out.datasets} == {"customers", "orders"}
        assert out.schema_description is None

    async def test_wrapper_returns_plain_model_list(self, tmp_path: Path) -> None:
        db_path = tmp_path / "x.duckdb"
        _commented_duckdb(db_path)
        ds = DatasourceConfig(name="ds", type="duckdb", database=str(db_path))
        models = await _ingest(ds)
        assert isinstance(models, list)
        assert all(isinstance(m, SlayerDataset) for m in models)

    async def test_fetch_skipped_when_description_set(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fetch = AsyncMock(return_value="never used")
        monkeypatch.setattr(
            ingestion_mod, "_fetch_schema_description", fetch
        )
        db_path = tmp_path / "x.duckdb"
        _commented_duckdb(db_path)
        ds = DatasourceConfig(
            name="ds", type="duckdb", database=str(db_path), description="already set"
        )
        out = await _report(ds)
        fetch.assert_not_called()
        assert out.schema_description is None

    async def test_fetch_called_when_description_empty(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fetch = AsyncMock(return_value="dataset says hi")
        monkeypatch.setattr(
            ingestion_mod, "_fetch_schema_description", fetch
        )
        db_path = tmp_path / "x.duckdb"
        _commented_duckdb(db_path)
        ds = DatasourceConfig(name="ds", type="duckdb", database=str(db_path))
        out = await _report(ds)
        fetch.assert_called_once()
        assert out.schema_description == "dataset says hi"


# ---------------------------------------------------------------------------
# Idempotent path: datasource description persistence + failure isolation
# ---------------------------------------------------------------------------


def _sqlite_live_db(tmp_path: Path) -> str:
    db_path = str(tmp_path / "live.db")
    with transaction(db_path) as conn:
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    return db_path


def _patch_full_ingest(monkeypatch: pytest.MonkeyPatch, description: str | None):
    real = ingestion_mod.ingest_datasource_report_async

    async def _fake(*args, **kwargs):
        out = await real(*args, **kwargs)
        return out.model_copy(update={"schema_description": description})

    monkeypatch.setattr(ingestion_mod, "ingest_datasource_report_async", _fake)


class TestIdempotentDatasourceDescription:
    async def test_description_persisted_and_reported(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db_path = _sqlite_live_db(tmp_path)
        storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
        ds = DatasourceConfig(name="ds", type="sqlite", database=db_path)
        await storage.save_datasource(ds)
        _patch_full_ingest(monkeypatch, "From the dataset")

        result = await _idempotent(datasource=ds, storage=storage)
        assert result.datasource_described is True
        loaded = await storage.get_datasource("ds")
        assert loaded.description == "From the dataset"

        # Re-ingest with the reloaded datasource (as the CLI does): the
        # persisted description must make the second pass a no-op.
        result2 = await _idempotent(datasource=loaded, storage=storage)
        assert result2.datasource_described is False
        reloaded = await storage.get_datasource("ds")
        assert reloaded.description == "From the dataset"

    async def test_existing_description_never_overwritten(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db_path = _sqlite_live_db(tmp_path)
        storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
        ds = DatasourceConfig(
            name="ds", type="sqlite", database=db_path, description="user text"
        )
        await storage.save_datasource(ds)
        _patch_full_ingest(monkeypatch, "From the dataset")

        result = await _idempotent(datasource=ds, storage=storage)
        assert result.datasource_described is False
        loaded = await storage.get_datasource("ds")
        assert loaded.description == "user text"

    async def test_save_failure_is_isolated(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db_path = _sqlite_live_db(tmp_path)

        class _FailingSave(YAMLStorage):
            async def save_datasource(self, datasource: DatasourceConfig) -> None:
                if getattr(self, "_armed", False):
                    raise RuntimeError("disk full")
                await super().save_datasource(datasource)

        storage = _FailingSave(base_dir=str(tmp_path / "storage"))
        ds = DatasourceConfig(name="ds", type="sqlite", database=db_path)
        await storage.save_datasource(ds)
        storage._armed = True
        _patch_full_ingest(monkeypatch, "From the dataset")

        result = await _idempotent(datasource=ds, storage=storage)
        assert result.datasource_described is False
        assert any(
            e.dataset_name == "" and "datasource" in e.error.lower()
            for e in result.errors
        )
        # Dataset ingestion itself still succeeded.
        assert _addition_for("t", result.additions) is not None


# ---------------------------------------------------------------------------
# Report shape + rendering
# ---------------------------------------------------------------------------


class TestReportShape:
    def test_model_addition_defaults(self) -> None:
        addition = DatasetAddition(dataset_name="m", data_source="ds")
        assert addition.described_fields == []
        assert addition.dataset_described is False

    def test_result_default(self) -> None:
        assert IdempotentIngestResult().datasource_described is False

    def test_print_updated_with_descriptions(self) -> None:
        addition = DatasetAddition(
            dataset_name="orders",
            data_source="ds",
            described_fields=["amount", "status"],
            dataset_described=True,
        )
        buf = io.StringIO()
        _print_ingest_addition(addition, file=buf)
        out = buf.getvalue()
        assert "+descriptions: amount, status" in out
        assert "+dataset description" in out

    def test_print_created_with_descriptions(self) -> None:
        addition = DatasetAddition(
            dataset_name="orders",
            data_source="ds",
            created=True,
            new_fields=["a", "b", "c"],
            described_fields=["a", "b"],
        )
        buf = io.StringIO()
        _print_ingest_addition(addition, file=buf)
        assert "Created: orders (3 fields, 2 described)" in buf.getvalue()

    def test_print_created_without_descriptions_unchanged(self) -> None:
        addition = DatasetAddition(
            dataset_name="orders", data_source="ds", created=True, new_fields=["a"]
        )
        buf = io.StringIO()
        _print_ingest_addition(addition, file=buf)
        assert "Created: orders (1 fields)" in buf.getvalue()

    def test_description_only_update_is_printed(self) -> None:
        addition = DatasetAddition(
            dataset_name="orders", data_source="ds", described_fields=["amount"]
        )
        buf = io.StringIO()
        _print_ingest_addition(addition, file=buf)
        assert "Updated: orders" in buf.getvalue()


class TestMcpIngestRender:
    async def test_description_only_update_rendered(self) -> None:
        result = IdempotentIngestResult(
            additions=[DatasetAddition(
                dataset_name="orders", data_source="ds",
                described_fields=["amount"], dataset_described=True,
            )],
        )
        ds = DatasourceConfig(name="ds", type="sqlite", database=":memory:")
        async with _client(ds) as client:
            out = await _render_ingest_result(result, schema_name="", ds=ds, client=client)
        assert "+descriptions: amount" in out
        assert "+dataset description" in out

    async def test_datasource_only_description_not_swallowed(self) -> None:
        result = IdempotentIngestResult(datasource_described=True)
        ds = DatasourceConfig(name="ds", type="sqlite", database=":memory:")
        async with _client(ds) as client:
            out = await _render_ingest_result(result, schema_name="", ds=ds, client=client)
        assert "Datasource description imported." in out
        assert "already in sync" not in out


# ---------------------------------------------------------------------------
# CLI `datasources create --ingest` wiring
# ---------------------------------------------------------------------------


class TestCliDatasourcesCreateIngest:
    def _args(self, db_path: str, description: str | None = None) -> argparse.Namespace:
        return argparse.Namespace(
            connection_string=f"sqlite:///{db_path}",
            name="ds",
            description=description,
            yes=True,
            ingest=True,
            include=None,
            exclude=None,
            schema=None,
        )

    def test_dataset_description_imported(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db_path = _sqlite_live_db(tmp_path)
        storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
        _patch_full_ingest(monkeypatch, "Imported dataset description")

        _run_datasources_create(self._args(db_path), storage)
        loaded = run_sync(storage.get_datasource("ds"))
        assert loaded.description == "Imported dataset description"
        assert run_sync(storage.get_dataset("t", data_source="ds")) is not None

    def test_user_description_wins(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db_path = _sqlite_live_db(tmp_path)
        storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
        _patch_full_ingest(monkeypatch, "Imported dataset description")

        _run_datasources_create(self._args(db_path, description="user says"), storage)
        loaded = run_sync(storage.get_datasource("ds"))
        assert loaded.description == "user says"


# ---------------------------------------------------------------------------
# BigQuery driver contract (credential-free — pins the installed package)
# ---------------------------------------------------------------------------


class TestBigQueryDriverContract:
    def test_get_columns_carries_field_description(self) -> None:
        SchemaField = pytest.importorskip("google.cloud.bigquery").SchemaField
        bq_get_columns = pytest.importorskip("sqlalchemy_bigquery._types").get_columns
        cols = bq_get_columns([SchemaField("id", "INTEGER", description="row id")])
        assert cols[0]["comment"] == "row id"

    def test_get_table_comment_returns_table_description(self) -> None:
        BigQueryDialect = pytest.importorskip("sqlalchemy_bigquery").BigQueryDialect
        dialect = BigQueryDialect()
        dialect._get_table = MagicMock(
            return_value=SimpleNamespace(description="tbl desc")
        )
        out = dialect.get_table_comment(MagicMock(), "t")
        assert out == {"text": "tbl desc"}

    async def test_real_dialect_reflection_flows_into_slayer_model(self) -> None:
        """Run the REAL BigQueryDialect reflection over a locally built
        Table — only the network call is mocked — and feed its genuine
        output through introspect_table_to_model."""
        bq = pytest.importorskip("google.cloud.bigquery")
        SchemaField, Table = bq.SchemaField, bq.Table
        BigQueryDialect = pytest.importorskip("sqlalchemy_bigquery").BigQueryDialect
        table = Table("proj.dset.orders", schema=[
            SchemaField("id", "INTEGER", description="row id"),
            SchemaField("amount", "FLOAT", description="order amount"),
            SchemaField("status", "STRING"),
        ])
        table.description = "All orders"

        dialect = BigQueryDialect()
        with patch.object(BigQueryDialect, "_get_table", return_value=table):
            real_cols = dialect.get_columns(MagicMock(), "orders")
            real_comment = dialect.get_table_comment(MagicMock(), "orders")

        inspector = MagicMock(spec=sa.engine.Inspector)
        inspector.get_columns.return_value = real_cols
        inspector.get_pk_constraint.return_value = {"constrained_columns": []}
        inspector.get_table_comment.return_value = real_comment

        model = await introspect_table_to_dataset(
            client=_inspector_client(inspector, ds_type="bigquery", backend="bigquery"),
            table_name="orders",
            ref=SchemaRef(location=SchemaLocation(name="dset"), explicit=True),
            data_source="bq",
        )
        assert model.description == "All orders"
        cols = {c.name: c for c in model.fields}
        assert cols["id"].description == "row id"
        assert cols["id"].datatype is DataType.INTEGER
        assert cols["amount"].description == "order amount"
        assert cols["amount"].datatype is DataType.FLOAT
        assert cols["status"].description is None
