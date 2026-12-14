"""Integration tests for the Postgres facade.

Boots a real ``slayer pg-serve``-equivalent asyncio server (in a background
thread with its own event loop) backed by the bundled Jaffle Shop demo, and
drives it with the pure-Python ``asyncpg`` client — exercising startup, auth,
the extended/binary protocol, transactions, and concurrency end-to-end.
"""

from __future__ import annotations

import asyncio
import datetime
from collections.abc import Iterator

import pytest

from tests.integration._pg_serve_helpers import DEMO_DATASOURCE, start_pg_demo_server

#: The demo's one semantic model, and so its one schema.
MODEL = "jaffle_shop"
ORDERS_FIELDS = ["id", "customer_id", "ordered_at", "store_id", "subtotal", "tax_paid", "order_total", "status",
                 "item_skus"]
ORDERS_MEASURES = ["total_revenue", "net_sales", "tax_collected", "order_count", "unique_customers",
                   "avg_order_value", "effective_tax_rate", "sales_weighted_aov"]

asyncpg = pytest.importorskip("asyncpg")


@pytest.fixture(scope="module")
def pg_demo_server(
    shared_demo_duckdb: str, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[str, int]]:
    base = str(tmp_path_factory.mktemp("pg-demo"))
    loop, thread, host, port = start_pg_demo_server(
        token=None, prebuilt_duckdb=shared_demo_duckdb, base_dir=base
    )
    try:
        yield host, port
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=5)


@pytest.fixture(scope="module")
def pg_demo_server_with_token(
    shared_demo_duckdb: str, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[str, int, str]]:
    token = "s3cret"
    base = str(tmp_path_factory.mktemp("pg-demo-tok"))
    loop, thread, host, port = start_pg_demo_server(
        token=token, prebuilt_duckdb=shared_demo_duckdb, base_dir=base
    )
    try:
        yield host, port, token
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=5)


async def _connect(host: str, port: int, *, database: str = DEMO_DATASOURCE, password: str = "x"):  # NOSONAR(S2068) — test credential
    return await asyncpg.connect(
        host=host, port=port, user="tester", password=password, database=database,
        timeout=30,  # loaded CI runners: 10 concurrent connects took up to 10 s
    )


# --- connect / identity ------------------------------------------------------


async def test_connect_and_current_database(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        assert await conn.fetchval("SELECT current_database()") == DEMO_DATASOURCE
    finally:
        await conn.close()


async def test_arbitrary_database_name_accepted(pg_demo_server) -> None:
    # The database parameter is a logical DB name, not a datasource
    # selector — any name connects and current_database() echoes it back.
    host, port = pg_demo_server
    conn = await _connect(host, port, database="nope")
    try:
        assert await conn.fetchval("SELECT current_database()") == "nope"
    finally:
        await conn.close()


async def test_select_one(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        assert await conn.fetchval("SELECT 1") == 1
    finally:
        await conn.close()


async def test_version_string(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        version = await conn.fetchval("SELECT version()")
        assert version.startswith("PostgreSQL 14.0 (SLayer Postgres facade")
    finally:
        await conn.close()


# --- introspection -----------------------------------------------------------


async def test_information_schema_columns_mark_measures(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch(
            "SELECT table_schema, column_name, column_kind, data_type, udt_name "
            "FROM information_schema.columns WHERE table_name = 'orders' ORDER BY ordinal_position"
        )
        assert {r["table_schema"] for r in rows} == {MODEL}
        kinds = {r["column_name"]: r["column_kind"] for r in rows}
        assert [c for c, k in kinds.items() if k == "FIELD"] == ORDERS_FIELDS
        assert kinds["order_count"] == "MEASURE"
        assert list(kinds)[: len(ORDERS_FIELDS)] == ORDERS_FIELDS
        (order_count,) = [r for r in rows if r["column_name"] == "order_count"]
        assert order_count["data_type"] == f"{order_count['udt_name']} MEASURE"
    finally:
        await conn.close()


@pytest.mark.parametrize("relation", ["METRICS", "DIMENSIONS"])
async def test_the_metric_and_dimension_registries_are_gone(pg_demo_server, relation: str) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        with pytest.raises(asyncpg.UndefinedTableError):
            await conn.fetch(f"SELECT * FROM INFORMATION_SCHEMA.{relation}")
    finally:
        await conn.close()


async def test_pg_namespace(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch("SELECT * FROM pg_catalog.pg_namespace")
        assert {r["nspname"] for r in rows} == {MODEL, "pg_catalog"}
    finally:
        await conn.close()


async def test_information_schema_schemata_lists_the_model(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch("SELECT schema_name FROM information_schema.schemata")
        names = {r["schema_name"] for r in rows}
        assert MODEL in names
        assert "public" not in names
    finally:
        await conn.close()


async def test_pg_class_orders_present(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch("SELECT * FROM pg_catalog.pg_class WHERE relname = 'orders'")
        # WHERE is now honored; only `orders` comes back.
        assert {r["relname"] for r in rows} == {"orders"}
        assert rows[0]["relkind"] == b"r"  # asyncpg reads a "char" as bytes
    finally:
        await conn.close()


async def test_pg_attribute_has_orders_columns(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        oid = await conn.fetchval(
            "SELECT oid FROM pg_catalog.pg_class WHERE relname = 'orders'"
        )
        # WHERE is now honored server-side. Inline the OID rather
        # than binding $1: the pg facade types unannounced $N parameters as
        # TEXT (per asyncpg's wire expectation), and asyncpg refuses to
        # encode an int through a TEXT parameter.
        rows = await conn.fetch(
            # Not ``*``: asyncpg decodes no ``anyarray`` (``attmissingval``), from Postgres either.
            f"SELECT attrelid, attname, atttypid, attnum FROM pg_catalog.pg_attribute WHERE attrelid = {oid}"
        )
        assert len(rows) > 0
        assert all(r["attrelid"] == oid for r in rows)
    finally:
        await conn.close()


# --- Metabase v0.62 schema-sync queries (live asyncpg) -------------


async def test_metabase_get_tables_4way_join(pg_demo_server) -> None:
    """Corpus #9 — Metabase's describe-tables join across pg_class +
    pg_namespace + pg_description + pg_stat_user_tables. All demo tables
    surface with descriptions; estimated_row_count is NULL."""
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch(
            '''
            SELECT "n"."nspname" AS "schema",
                   "c"."relname" AS "name",
                   CASE "c"."relkind"
                        WHEN 'r' THEN 'TABLE'
                        WHEN 'p' THEN 'PARTITIONED TABLE'
                        WHEN 'v' THEN 'VIEW'
                        WHEN 'f' THEN 'FOREIGN TABLE'
                        WHEN 'm' THEN 'MATERIALIZED VIEW'
                        ELSE NULL END AS "type",
                   "d"."description" AS "description",
                   NULLIF("stat"."n_live_tup", 0) AS "estimated_row_count"
            FROM "pg_catalog"."pg_class" AS "c"
            INNER JOIN "pg_catalog"."pg_namespace" AS "n"
                ON "c"."relnamespace" = "n"."oid"
            LEFT JOIN "pg_catalog"."pg_description" AS "d"
                ON ("c"."oid" = "d"."objoid") AND ("d"."objsubid" = 0)
                AND ("d"."classoid" = 'pg_class'::regclass)
            LEFT JOIN "pg_stat_user_tables" AS "stat"
                ON ("n"."nspname" = "stat"."schemaname")
                AND ("c"."relname" = "stat"."relname")
            WHERE ("n"."nspname" !~ '^pg_')
              AND ("n"."nspname" <> 'information_schema')
              AND c.relkind in ('r', 'p', 'v', 'f', 'm')
              AND ("n"."nspname" IN ('jaffle_shop'))
            ORDER BY "type" ASC, "schema" ASC, "name" ASC
            '''
        )
        assert len(rows) >= 1
        assert all(r["estimated_row_count"] is None for r in rows)
        assert all(r["schema"] == MODEL for r in rows)
        # Columns came back with the aliased names exactly.
        assert set(rows[0].keys()) == {
            "schema", "name", "type", "description", "estimated_row_count",
        }
    finally:
        await conn.close()


async def test_metabase_describe_fields_columns_join(pg_demo_server) -> None:
    """Corpus #12 — describe-fields via information_schema.columns +
    table_constraints + key_column_usage with the COL_DESCRIPTION
    REGCLASS double-cast."""
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch(
            '''
            SELECT "c"."column_name" AS "name",
                   "c"."udt_name" AS "database-type",
                   "c"."table_schema" AS "table-schema",
                   "c"."table_name" AS "table-name",
                   COL_DESCRIPTION(
                       CAST(CAST(FORMAT('%I.%I',
                           CAST("c"."table_schema" AS TEXT),
                           CAST("c"."table_name" AS TEXT)) AS REGCLASS) AS OID),
                       "c"."ordinal_position"
                   ) AS "field-comment"
            FROM "information_schema"."columns" AS "c"
            WHERE c.table_schema !~ '^information_schema|catalog_history|pg_'
              AND ("c"."table_schema" IN ('jaffle_shop'))
            '''
        )
        assert rows
        assert all(r["table-schema"] == MODEL for r in rows)
    finally:
        await conn.close()


async def test_metabase_table_privileges_cte(pg_demo_server) -> None:
    """Corpus #8 — the table_privileges CTE. Exercises CTE recognition
    in is_catalog_only + the privilege stub macros."""
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch(
            '''
            WITH table_privileges AS (
                SELECT
                    NULL as role,
                    t.schemaname as schema,
                    t.objectname as table,
                    pg_catalog.has_any_column_privilege(current_user,
                        t.schemaname || '.' || t.objectname, 'select') as select_priv,
                    pg_catalog.has_table_privilege(current_user,
                        t.schemaname || '.' || t.objectname, 'delete') as delete_priv
                FROM (
                    SELECT schemaname, tablename AS objectname FROM pg_catalog.pg_tables
                    UNION
                    SELECT schemaname, viewname AS objectname FROM pg_catalog.pg_views
                    UNION
                    SELECT schemaname, matviewname AS objectname FROM pg_catalog.pg_matviews
                ) t
                WHERE t.schemaname !~ '^pg_'
                  AND t.schemaname <> 'information_schema'
            )
            SELECT t.* FROM table_privileges t
            '''
        )
        assert rows
        assert all(r["select_priv"] is True for r in rows)
        assert all(r["delete_priv"] is True for r in rows)
    finally:
        await conn.close()


@pytest.mark.parametrize("schema", [MODEL, "public"], ids=["the model", "the earlier schema name"])
async def test_metabase_fingerprint_three_part_qualified_column(pg_demo_server, schema: str) -> None:
    """Corpus #17 shape — Metabase's fingerprint queries use three-part qualified column refs; a query stored
    before the schema became the model still names ``public``."""
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch(
            f'''
            SELECT "{schema}"."orders"."id" AS "id"
            FROM "{schema}"."orders" LIMIT 5
            '''
        )
        assert len(rows) == 5
        assert all(list(r.keys()) == ["id"] for r in rows)
    finally:
        await conn.close()


@pytest.mark.parametrize("schema", [MODEL, "public"], ids=["the model", "the earlier schema name"])
async def test_metabase_fingerprint_substring_wrapper(pg_demo_server, schema: str) -> None:
    """Corpus #16 shape — Metabase's fingerprint queries wrap text columns in SUBSTRING(col, 1, 1234)."""
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch(
            f'''
            SELECT SUBSTRING("{schema}"."customers"."name", 1, 1234) AS "name_sub"
            FROM "{schema}"."customers" LIMIT 5
            '''
        )
        assert len(rows) == 5
        assert all(list(r.keys()) == ["name_sub"] for r in rows)
    finally:
        await conn.close()


# --- dataset queries ---------------------------------------------------------


async def test_a_measure_and_its_aggregate_agree(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        bare = await conn.fetchval("SELECT order_count FROM orders")
        through_agg = await conn.fetchval("SELECT AGG(order_count) FROM orders")
        counted = await conn.fetchval("SELECT COUNT(*) FROM orders")
        assert isinstance(counted, int)
        assert bare == through_agg == counted > 0
    finally:
        await conn.close()


async def test_a_generated_metric_name_is_no_column(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        for column in ("row_count", "order_total_sum"):
            with pytest.raises(asyncpg.UndefinedColumnError):
                await conn.fetch(f"SELECT {column} FROM orders")
    finally:
        await conn.close()


async def test_time_grain_group_by(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch(
            "SELECT DATE_TRUNC('month', ordered_at) AS m, COUNT(*) AS n FROM orders "
            "GROUP BY m ORDER BY m"
        )
        assert len(rows) > 0
        assert [list(r.keys()) for r in rows[:1]] == [["m", "n"]]
        assert [r["m"] for r in rows] == sorted(r["m"] for r in rows)
    finally:
        await conn.close()


async def test_cross_model_dimension(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch("SELECT customers.name, order_count FROM orders")
        assert len(rows) > 0
        assert list(rows[0].keys()) == ["name", "order_count"]
    finally:
        await conn.close()


async def test_select_star_returns_the_fields(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch("SELECT * FROM orders LIMIT 1")
        assert len(rows) == 1
        assert list(rows[0].keys()) == [*ORDERS_FIELDS, *ORDERS_MEASURES]
    finally:
        await conn.close()


async def test_select_star_with_aggregate_groups_by_the_fields(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch("SELECT *, COUNT(*) FROM orders LIMIT 3")
        assert len(rows) == 3
        assert list(rows[0].keys()) == [*ORDERS_FIELDS, *ORDERS_MEASURES, "COUNT(*)"]
    finally:
        await conn.close()


async def test_dml_rejected(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        with pytest.raises(asyncpg.PostgresError):
            await conn.execute("INSERT INTO orders VALUES (1)")
    finally:
        await conn.close()


async def test_a_cast_the_database_refuses_returns_a_postgres_error(pg_demo_server) -> None:
    """The database's own error reaches the client as an error response, and the connection stays usable."""
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        with pytest.raises(asyncpg.PostgresError):
            await conn.fetch("SELECT CAST(name AS INT) FROM customers LIMIT 1")
        assert await conn.fetchval("SELECT 1") == 1
    finally:
        await conn.close()


# --- parameterised queries ---------------------------------------------------


async def test_parameterised_catalog_query_binds(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch(
            "SELECT table_schema, table_name FROM information_schema.tables WHERE table_name = $1", "orders",
        )
        assert [(r["table_schema"], r["table_name"]) for r in rows] == [(MODEL, "orders")]
    finally:
        await conn.close()


async def test_parameterised_data_statement_binds_typed_values(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        counted = "SELECT COUNT(*) AS n FROM orders WHERE id = $1"
        order_id = await conn.fetchval("SELECT id FROM orders LIMIT 1")
        assert await conn.fetchval(counted, order_id) == 1
        assert await conn.fetchval(counted, "no' OR '1'='1") == 0
        day = await conn.fetchval("SELECT MAX(ordered_at) FROM orders")
        total = await conn.fetchval("SELECT COUNT(*) FROM orders")
        assert await conn.fetchval("SELECT COUNT(*) AS n FROM orders WHERE ordered_at <= $1", day) == total
        first = await conn.fetchval("SELECT MIN(ordered_at) FROM orders")
        before = first - datetime.timedelta(days=1)
        assert await conn.fetchval("SELECT COUNT(*) AS n FROM orders WHERE ordered_at <= $1", before) == 0
    finally:
        await conn.close()


async def test_bind_empty_string_against_int_column_succeeds(pg_demo_server) -> None:
    """pgjdbc-style empty-string-for-null-text bound against an
    INT-shaped catalog column previously tripped DuckDB's
    ``Conversion Error: Could not convert string '' to INT64``.
    The Bind-time rewrite swaps the literal to NULL so the query runs."""
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        # asyncpg leaves Parse OIDs empty (per _resolve_param_oids' docstring),
        # so $1 defaults to OID_TEXT — exactly the bug shape.
        rows = await conn.fetch(
            "SELECT objoid FROM pg_catalog.pg_description WHERE objsubid = $1",
            "",
        )
        # The query runs without raising; with $1 → NULL the predicate
        # matches no rows (no objsubid IS NULL is possible since the column
        # is INT NOT NULL in catalog data).
        assert rows == []
    finally:
        await conn.close()


# --- transactions ------------------------------------------------------------


async def test_transaction_block(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        async with conn.transaction():
            assert await conn.fetchval("SELECT 1") == 1
        # After the block the connection is reusable (tx returned to idle).
        assert await conn.fetchval("SELECT 1") == 1
    finally:
        await conn.close()


# --- concurrency -------------------------------------------------------------


async def test_concurrent_connections(pg_demo_server) -> None:
    host, port = pg_demo_server

    async def _one() -> int:
        conn = await _connect(host, port)
        try:
            return await conn.fetchval("SELECT 1")
        finally:
            await conn.close()

    results = await asyncio.gather(*[_one() for _ in range(10)])
    assert results == [1] * 10


# --- auth --------------------------------------------------------------------


async def test_auth_positive(pg_demo_server_with_token) -> None:
    host, port, token = pg_demo_server_with_token
    conn = await _connect(host, port, password=token)
    try:
        assert await conn.fetchval("SELECT 1") == 1
    finally:
        await conn.close()


async def test_auth_wrong_password(pg_demo_server_with_token) -> None:
    host, port, _token = pg_demo_server_with_token
    with pytest.raises(asyncpg.InvalidPasswordError):
        await _connect(host, port, password="wrong")  # NOSONAR(S2068) — test credential


# --- asyncpg type introspection ------------------------------------------------


async def test_asyncpg_reads_catalog_vector_and_array_columns(pg_demo_server) -> None:
    """asyncpg introspects ``int2vector`` and ``int2[]`` through ``pg_type`` before decoding them."""
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        indexes = await conn.fetch("SELECT indkey FROM pg_catalog.pg_index")
        keys = await conn.fetch("SELECT conkey FROM pg_catalog.pg_constraint WHERE contype = 'p'")
        assert indexes
        assert keys
        assert all(r["indkey"] for r in indexes)
        assert all(r["conkey"] for r in keys)
        assert {type(r["indkey"]) for r in indexes} | {type(r["conkey"]) for r in keys} == {list}
    finally:
        await conn.close()


async def test_asyncpg_binds_a_list_to_an_oid_array_parameter(pg_demo_server) -> None:
    host, port = pg_demo_server
    conn = await _connect(host, port)
    try:
        rows = await conn.fetch("SELECT typname FROM pg_catalog.pg_type WHERE oid = any($1::oid[]) ORDER BY oid",
                                [21, 25])
        assert [r["typname"] for r in rows] == ["int2", "text"]
    finally:
        await conn.close()
