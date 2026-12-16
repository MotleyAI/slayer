"""Nested-DAG multi-hop dotted dim referenced from a downstream stage.

An inner stage projects a multi-hop dotted dim (``customers.regions.name``) as the
flat field ``customers__regions__name``; downstream stages reference it by that
flat name (the dotted form is rejected). Exercised end-to-end via ``engine.execute``.
"""

import re
from slayer.storage.sqlite_conn import transaction
import tempfile

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.models import (
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    SlayerDataset,
    SourceDatasetOrigin,
)
from slayer.core.query import SlayerQuery, TimeDimension
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._trusted import trusting


# ---------------------------------------------------------------------------
# Fixtures: orders → customers → regions, with a deeper `countries` dataset
# for 3-hop tests.
# ---------------------------------------------------------------------------

def _ds() -> DatasourceConfig:
    return DatasourceConfig(name="test_ds", type="sqlite", database=":memory:")


def _countries_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="countries",
        source="countries",
        data_source="test_ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
        ], primary_key=['id'],
    )


def _regions_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="regions",
        source="regions",
        data_source="test_ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="country_id", expression="country_id", datatype=DataType.FLOAT),
            DatasetField(name="last_activity_at", expression="last_activity_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="countries", from_columns=["country_id"], to_columns=["id"])],
    )


def _customers_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        source="customers",
        data_source="test_ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="region_id", expression="region_id", datatype=DataType.FLOAT),
            DatasetField(name="revenue", expression="revenue", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
    )


def _orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        source="orders",
        data_source="test_ds",
        default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )


async def _engine_with_relationship_chain(
    *, trusted: bool = False,
) -> tuple[SlayerQueryEngine, tempfile.TemporaryDirectory]:
    """Build a YAMLStorage with orders → customers → regions → countries; ``trusted`` marks every relationship trusted."""
    tmp = tempfile.TemporaryDirectory()
    storage = YAMLStorage(base_dir=tmp.name)
    await storage.save_datasource(_ds())
    for dataset in (_countries_dataset(), _regions_dataset(), _customers_dataset(), _orders_dataset()):
        await storage.save_dataset(trusting(dataset) if trusted else dataset)
    engine = SlayerQueryEngine(storage=storage)
    return engine, tmp


async def _engine_with_real_sqlite(
    tmp_path,
) -> SlayerQueryEngine:
    """Build a YAMLStorage backed by a real on-disk SQLite DB seeded with
    a 4-table chain (countries → regions → customers → orders). Used by
    tests that need to verify execution semantics, not just SQL shape.
    """
    db_path = tmp_path / "test.db"
    with transaction(str(db_path)) as conn:
        conn.executescript(
            """
            CREATE TABLE countries (id INTEGER PRIMARY KEY, name TEXT);
            CREATE TABLE regions (
                id INTEGER PRIMARY KEY, name TEXT, country_id INTEGER,
                last_activity_at TEXT
            );
            CREATE TABLE customers (
                id INTEGER PRIMARY KEY, region_id INTEGER, revenue REAL
            );
            CREATE TABLE orders (
                id INTEGER PRIMARY KEY, customer_id INTEGER, amount REAL,
                created_at TEXT
            );
            INSERT INTO countries VALUES (1, 'US'), (2, 'EU');
            INSERT INTO regions VALUES
                (10, 'West',  1, '2025-01-01'),
                (11, 'East',  1, '2025-02-01'),
                (12, 'North', 2, '2025-03-01');
            INSERT INTO customers VALUES
                (100, 10, 500.0),
                (101, 11, 700.0),
                (102, 12, 300.0);
            INSERT INTO orders VALUES
                (1000, 100, 10.0, '2025-01-01'),
                (1001, 101, 20.0, '2025-02-01'),
                (1002, 102, 30.0, '2025-03-01');
            """
        )
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(
        DatasourceConfig(name="test_ds", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(_countries_dataset())
    await storage.save_dataset(_regions_dataset())
    await storage.save_dataset(_customers_dataset())
    await storage.save_dataset(_orders_dataset())
    return SlayerQueryEngine(storage=storage)


# ---------------------------------------------------------------------------
# SQL inspection helpers — implementation-agnostic. Walk the rendered SQL
# via sqlglot. Avoid raw-string assertions so the tests survive dialect
# quoting / formatting drift.
# ---------------------------------------------------------------------------

def _assert_reads_unrelated_customers(resp, *, outer_and_cm_only: bool = False) -> None:
    """``customers``, which no relationship path reaches from ``s1``, is aggregated over its own rows — never
    by re-aggregating an ``s1`` flat field — and announced as an unrelated dataset. ``outer_and_cm_only``
    checks for flat columns only in the outer query and the ``_cm_`` CTEs (the stage may hold the name)."""
    assert any(
        w.kind == "unrelated_dataset" and w.dataset == "customers" for w in resp.warnings or []
    ), resp.warnings
    assert resp.sql is not None
    tree = sqlglot.parse_one(resp.sql, dialect="sqlite")
    columns = [
        c for c in tree.find_all(exp.Column)
        if not outer_and_cm_only or (cte := c.find_ancestor(exp.CTE)) is None or cte.alias.startswith("_cm_")
    ]
    assert not [c for c in columns if c.name.startswith("customers__revenue")], resp.sql
    own_rows = [
        s for s in tree.find_all(exp.Select)
        if not s.args.get("group") and any(t.name == "customers" for t in s.find_all(exp.Table))
        and any(c.name == "revenue" for agg in s.find_all(exp.AggFunc) for c in agg.find_all(exp.Column))
    ]
    assert own_rows, resp.sql


def _outermost_select(sql: str, dialect: str = "sqlite") -> exp.Select:
    tree = sqlglot.parse_one(sql, dialect=dialect)
    assert isinstance(tree, exp.Select), f"expected outermost Select, got {type(tree).__name__}"
    return tree


def _outer_column_refs(sql: str, dialect: str = "sqlite") -> list[exp.Column]:
    """All `exp.Column` nodes whose nearest ancestor SELECT is the
    OUTERMOST SELECT of `sql` — i.e. columns directly in the outer
    projection / GROUP BY / ORDER BY / HAVING / WHERE.

    Does NOT include columns inside subqueries / CTEs / inner SELECTs.
    """
    outer = _outermost_select(sql, dialect=dialect)
    nodes: list[exp.Column] = []
    for col in outer.find_all(exp.Column):
        if col.parent_select is outer:
            nodes.append(col)
    return nodes


def _outer_tables_referenced(sql: str, dialect: str = "sqlite") -> set:
    """Set of `Column.table` values referenced in the OUTER SELECT."""
    return {c.table for c in _outer_column_refs(sql, dialect=dialect) if c.table}


def _innermost_select(tree) -> exp.Select:
    """The deepest-nested `exp.Select` in the tree (the very innermost
    subquery). Used to assert that a column reference appears OUTSIDE
    that innermost layer (e.g., in a CTE or in the outer wrapping)."""
    deepest = tree if isinstance(tree, exp.Select) else None
    deepest_depth = 0
    for node in tree.find_all(exp.Select):
        # Walk ancestors counting how deep this Select is.
        depth = 0
        cur = node.parent
        while cur is not None:
            depth += 1
            cur = cur.parent
        if depth > deepest_depth:
            deepest = node
            deepest_depth = depth
    assert deepest is not None
    return deepest


# ===========================================================================
# Test #1 — reported case: 2-stage, 2-hop dimension (the bug from Linear).
# ===========================================================================
class TestReportedCase:
    async def test_outer_references_inner_flat_alias_not_broken_hybrid(self) -> None:
        """Outer SELECT must reference `s1.customers__regions__name`, not
        the broken `customers__regions.name` (a table alias that doesn't
        exist in the outer FROM clause)."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__name"],
                "metrics": [{"metric": "count(s1.*)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_tables = _outer_tables_referenced(sql)
            # The broken table alias `customers__regions` must NOT appear
            # in the outer SELECT (it only legitimately exists inside the
            # inner stage's join).
            assert "customers__regions" not in outer_tables, (
                f"Outer SELECT must not reference `customers__regions` "
                f"(table alias from inner join, out of scope here).\n"
                f"got tables: {outer_tables}\nSQL:\n{sql}"
            )
            # The outer SELECT must reference `s1.customers__regions__name`.
            assert "s1" in outer_tables, (
                f"Outer SELECT must reference `s1` (the wrapped inner CTE).\n"
                f"got tables: {outer_tables}\nSQL:\n{sql}"
            )
            # Column name on s1 should be the flat form.
            outer_col_names = {
                c.name for c in _outer_column_refs(sql) if c.table == "s1"
            }
            assert "customers__regions__name" in outer_col_names, (
                f"Outer SELECT must reference s1.customers__regions__name.\n"
                f"got: {outer_col_names}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()

    async def test_end_to_end_against_real_sqlite(self, tmp_path) -> None:
        """Execute the repro query against a real SQLite DB and verify
        it runs (today it fails with `no such column`).
        """
        engine = await _engine_with_real_sqlite(tmp_path)
        inner = SlayerQuery.model_validate({
            "name": "s1",
            "population": "orders",
            "dimensions": ["customers.regions.name"],
            "metrics": [{"metric": "count(orders.*)"}],
        })
        outer = SlayerQuery.model_validate({
            "population": "s1",
            "dimensions": ["s1.customers__regions__name"],
            "metrics": [{"metric": "count(s1.*)"}],
        })
        resp = await engine.execute(query=[inner, outer])
        # Three distinct regions in the seed → three rows.
        assert resp.row_count == 3, f"got {resp.row_count} rows: {resp.data}"
        region_names = {row["s1.customers__regions__name"] for row in resp.data}
        assert region_names == {"West", "East", "North"}, region_names


# ===========================================================================
# Test #2 — 2-stage, 3-hop dimension (deeper relationship chain).
# ===========================================================================
class TestThreeHopDimension:
    async def test_three_hop_cross_stage(self) -> None:
        """Path `customers.regions.countries.name` (3 hops) should
        resolve in the outer stage the same way as 2-hop."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.countries.name"],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__countries__name"],
                "metrics": [{"metric": "count(s1.*)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_tables = _outer_tables_referenced(sql)
            # No `customers__regions__countries` table in outer scope.
            assert "customers__regions__countries" not in outer_tables, (
                f"Outer SELECT must not reference customers__regions__countries.\n"
                f"got: {outer_tables}\nSQL:\n{sql}"
            )
            assert "s1" in outer_tables
            outer_cols_on_s1 = {
                c.name for c in _outer_column_refs(sql) if c.table == "s1"
            }
            assert "customers__regions__countries__name" in outer_cols_on_s1, (
                f"Outer must reference flat 3-hop alias.\n"
                f"got: {outer_cols_on_s1}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()


# ===========================================================================
# Test #3 — cross-stage time dimension.
# ===========================================================================
class TestCrossStageTimeDimension:
    async def test_multi_hop_dotted_time_dim_cross_stage(self) -> None:
        """Inner stage projects a multi-hop dotted time dim
        `customers.regions.last_activity_at`. Outer references the same
        dotted path. Without the fix, the outer SQL emits a broken
        `customers__regions.last_activity_at` ref."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "time_dimensions": [TimeDimension(
                    field="customers.regions.last_activity_at",
                    granularity=TimeGranularity.MONTH,
                )],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            outer = SlayerQuery.model_validate({"population": "s1", "time_dimensions": [TimeDimension(
                    # Typed contract: flat downstream alias.
                    field="s1.customers__regions__last_activity_at",
                    granularity=TimeGranularity.MONTH,
                )], "metrics": [{"metric": "count(s1.*)"}]})
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_tables = _outer_tables_referenced(sql)
            assert "customers__regions" not in outer_tables, (
                f"Outer time-dim must not reference customers__regions.\n"
                f"got: {outer_tables}\nSQL:\n{sql}"
            )
            # The outer reference should hit s1.customers__regions__last_activity_at.
            outer_cols_on_s1 = {
                c.name for c in _outer_column_refs(sql) if c.table == "s1"
            }
            assert "customers__regions__last_activity_at" in outer_cols_on_s1, (
                f"Outer time-dim must reference flat alias.\n"
                f"got: {outer_cols_on_s1}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()


# ===========================================================================
# Test #4 — cross-dataset metric across stages: re-aggregation semantics.
# ===========================================================================
class TestCrossStageCrossModelMeasure:
    async def test_cross_model_measure_reaggregation_sql_shape(self) -> None:
        """Inner stage projects `sum(customers.revenue)`. Outer references
        same with `:sum` again → emits as a local re-aggregated metric
        `SUM(s1.customers__revenue_sum)`."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "sum(s1.customers__revenue_sum)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            # The outer SELECT must contain SUM(s1.customers__revenue_sum).
            outer = _outermost_select(sql)
            outer_sum_targets = []
            for sum_call in outer.find_all(exp.Sum):
                if sum_call.parent_select is not outer:
                    continue
                outer_sum_targets.extend(
                    (c.table, c.name) for c in sum_call.find_all(exp.Column)
                )
            assert ("s1", "customers__revenue_sum") in outer_sum_targets, (
                f"Outer SUM must target s1.customers__revenue_sum.\n"
                f"got: {outer_sum_targets}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()

    async def test_cross_model_measure_reaggregation_row_count(self, tmp_path) -> None:
        """Re-aggregation semantics: inner sums revenue grouped by region
        (3 rows). Outer re-sums to a single roll-up row over the same
        groups. Total revenue across the seed = 1500."""
        engine = await _engine_with_real_sqlite(tmp_path)
        inner = SlayerQuery.model_validate({
            "name": "s1",
            "population": "orders",
            "dimensions": ["customers.regions.name"],
            "metrics": [{"metric": "sum(customers.revenue)"}],
        })
        outer = SlayerQuery.model_validate({
            "population": "s1",
            "metrics": [{"metric": "sum(s1.customers__revenue_sum)"}],
        })
        resp = await engine.execute(query=[inner, outer])
        assert resp.row_count == 1, f"got {resp.row_count} rows: {resp.data}"
        # Total revenue from the 3 customers: 500 + 700 + 300 = 1500.
        # Each customer has exactly 1 order in the seed, so the inner
        # SUM per region matches per-customer revenue; outer re-SUM
        # totals 1500.
        row = resp.data[0]
        # Typed contract: re-aggregating the flat inner alias
        # surfaces under the canonical `<col>_sum` shape.
        assert "s1.customers__revenue_sum_sum" in row, (
            f"Re-aggregated flat alias must surface as "
            f"`s1.customers__revenue_sum_sum`.\nrow: {row}"
        )
        assert row["s1.customers__revenue_sum_sum"] == pytest.approx(1500.0), row


# ===========================================================================
# Test #5 — cross-stage filter referencing dotted dim.
# ===========================================================================
class TestCrossStageFilter:
    async def test_filter_dotted_ref_rewritten_to_flat(self) -> None:
        """Outer stage filter `customers.regions.name = 'West'` must
        compile to `s1.customers__regions__name = 'West'`."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__name"],
                "metrics": [{"metric": "count(s1.*)"}],
                "filters": ["s1.customers__regions__name = 'West'"],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            select = _outermost_select(sql)
            where = select.args.get("where")
            assert where is not None, f"Outer WHERE missing.\nSQL:\n{sql}"
            where_cols = list(where.find_all(exp.Column))
            where_tables = {c.table for c in where_cols if c.table}
            assert "customers__regions" not in where_tables, (
                f"Outer WHERE must not reference customers__regions.\n"
                f"got tables: {where_tables}\nSQL:\n{sql}"
            )
            # Both table and column must point at s1.customers__regions__name.
            assert any(
                c.table == "s1" and c.name == "customers__regions__name"
                for c in where_cols
            ), (
                f"Outer WHERE must reference s1.customers__regions__name.\n"
                f"got: {[(c.table, c.name) for c in where_cols]}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()

    async def test_filter_cross_stage_filters_rows(self, tmp_path) -> None:
        """Real execution: outer filter `customers.regions.name = 'West'`
        excludes the East and North rows, keeping only West (1 row)."""
        engine = await _engine_with_real_sqlite(tmp_path)
        inner = SlayerQuery.model_validate({
            "name": "s1",
            "population": "orders",
            "dimensions": ["customers.regions.name"],
            "metrics": [{"metric": "count(orders.*)"}],
        })
        outer = SlayerQuery.model_validate({
            "population": "s1",
            "dimensions": ["s1.customers__regions__name"],
            "metrics": [{"metric": "count(s1.*)"}],
            "filters": ["s1.customers__regions__name = 'West'"],
        })
        resp = await engine.execute(query=[inner, outer])
        assert resp.row_count == 1, f"got {resp.row_count} rows: {resp.data}"
        assert resp.data[0]["s1.customers__regions__name"] == "West"


# ===========================================================================
# Test #6 — cross-stage order_by referencing declared dim.
# ===========================================================================
class TestCrossStageOrderBy:
    async def test_order_by_dotted_ref_sql_shape(self) -> None:
        """When the dotted dim is declared in `dimensions` AND `order_by`,
        the dim-resolver fix flows through `alias_lookup` automatically."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__name"],
                "metrics": [{"metric": "count(s1.*)"}],
                "order": [{"field": "s1.customers__regions__name"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            select = _outermost_select(sql)
            order = select.args.get("order")
            assert order is not None, f"Outer ORDER BY missing.\nSQL:\n{sql}"
            order_cols = list(order.find_all(exp.Column))
            order_tables = {c.table for c in order_cols if c.table}
            assert "customers__regions" not in order_tables, (
                f"Outer ORDER BY must not reference customers__regions.\n"
                f"got: {order_tables}\nSQL:\n{sql}"
            )
            # Positive: ORDER BY must reference either the projection
            # alias `"s1.customers__regions__name"` (column with no table
            # qualifier — the outer SELECT's quoted alias) or the
            # underlying `s1.customers__regions__name` column.
            order_col_names = {c.name for c in order_cols}
            assert (
                "s1.customers__regions__name" in order_col_names
                or "customers__regions__name" in order_col_names
            ), (
                f"ORDER BY must reference the projection alias or the "
                f"flat column. got: {order_col_names}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()

    async def test_order_by_actually_sorts_rows(self, tmp_path) -> None:
        """Real execution: outer order_by `customers.regions.name`
        sorts the 3 region rows alphabetically (East < North < West)."""
        engine = await _engine_with_real_sqlite(tmp_path)
        inner = SlayerQuery.model_validate({
            "name": "s1",
            "population": "orders",
            "dimensions": ["customers.regions.name"],
            "metrics": [{"metric": "count(orders.*)"}],
        })
        outer = SlayerQuery.model_validate({
            "population": "s1",
            "dimensions": ["s1.customers__regions__name"],
            "metrics": [{"metric": "count(s1.*)"}],
            "order": [{"field": "s1.customers__regions__name"}],
        })
        resp = await engine.execute(query=[inner, outer])
        names = [row["s1.customers__regions__name"] for row in resp.data]
        assert names == sorted(names), f"Rows not sorted: {names}"
        assert names == ["East", "North", "West"], names


# ===========================================================================
# Test #9 — short-alias regression: existing flat-name reference still works.
# ===========================================================================
class TestShortAliasRegression:
    async def test_short_alias_still_resolves(self) -> None:
        """Users that already reference the flat alias
        (`customers__regions__name`) on the outer stage must keep working."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__name"],
                "metrics": [{"metric": "count(s1.*)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_tables = _outer_tables_referenced(sql)
            assert "s1" in outer_tables
            assert "customers__regions" not in outer_tables
            outer_cols_on_s1 = {
                c.name for c in _outer_column_refs(sql) if c.table == "s1"
            }
            assert "customers__regions__name" in outer_cols_on_s1
        finally:
            tmp.cleanup()


# ===========================================================================
# Test #12 — non-virtual single-stage multi-hop query: no regression.
# ===========================================================================
class TestNonVirtualModel:
    async def test_existing_single_stage_multi_hop_query_unchanged(self) -> None:
        """A single-stage table-backed query with the multi-hop dim
        (which already works today) must continue to work — no
        regression. Pin the join-walk SQL shape."""
        engine, tmp = await _engine_with_relationship_chain(trusted=True)
        try:
            single = SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            resp = await engine.execute(single, dry_run=True)
            sql = resp.sql or ""
            # Single-stage: the outermost SELECT uses the joined table
            # alias `customers__regions` (legitimately — the LEFT JOINs
            # are in the same scope). No `s1`-style virtual stage here.
            outer_tables = _outer_tables_referenced(sql)
            assert "customers__regions" in outer_tables, (
                f"Single-stage join-walk path must still emit "
                f"customers__regions table ref.\n"
                f"got: {outer_tables}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()


# ===========================================================================
# Test #13 — rename interaction: the canonical aggregation does NOT auto-resolve.
# ===========================================================================
class TestRenamedInnerMeasureCrossStage:
    async def test_renamed_cmm_aggregation_no_longer_resolves_after_rename(
        self,
    ) -> None:
        """The user-supplied rename propagates to the wrapped virtual dataset's
        field: `{metric: sum(customers.revenue), alias: rev}` on s1 leaves
        s1.fields with `rev` (not the canonical flat `customers__revenue_sum`).
        The outer's `sum(customers.revenue)` no longer matches the intercept's
        candidate flat name, so it never re-aggregates s1: `customers`, which no
        relationship path reaches from s1, is aggregated over its own rows."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)", "alias": "rev"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            _assert_reads_unrelated_customers(resp)
        finally:
            tmp.cleanup()

    async def test_renamed_cmm_via_rename_resolves(self) -> None:
        """The rename propagates to s1.fields,
        so `sum(rev)` on the outer DOES resolve (s1.get_field('rev')
        finds it as a local field, the standard local-aggregate
        path emits SUM(s1.rev))."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)", "alias": "rev"}],
            })
            outer = SlayerQuery.model_validate({"population": "s1", "metrics": [{"metric": "sum(s1.rev)"}]})
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_select = _outermost_select(sql)
            outer_sum_targets = []
            for s in outer_select.find_all(exp.Sum):
                if s.parent_select is not outer_select:
                    continue
                outer_sum_targets.extend(
                    (c.table, c.name) for c in s.find_all(exp.Column)
                )
            assert ("s1", "rev") in outer_sum_targets, (
                f"Outer SUM(s1.rev) expected after rename "
                f"propagation.\ngot: {outer_sum_targets}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()


# ===========================================================================
# Test #16 — cross-stage time_shift with dotted time dim.
# ===========================================================================
class TestCrossStageTimeShift:
    async def test_time_shift_over_multi_hop_dotted_time_dim(self) -> None:
        """Outer-stage `time_shift` applied to a multi-hop dotted time
        dim (`customers.regions.last_activity_at`) projected by the
        inner stage. The shifted CTE must reference the inner stage's
        flat alias, not the broken hybrid form."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "time_dimensions": [TimeDimension(
                    field="customers.regions.last_activity_at",
                    granularity=TimeGranularity.MONTH,
                )],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            outer = SlayerQuery(
                population="s1",
                time_dimensions=[TimeDimension(
                    # Typed contract: downstream flat alias.
                    field="s1.customers__regions__last_activity_at",
                    granularity=TimeGranularity.MONTH,
                )],
                metrics=[
                    {"metric": "count(s1.*)"},
                    {"metric": "time_shift(count(s1.*), -1, 'month')", "alias": "prev"},
                ],
            )
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_tables = _outer_tables_referenced(sql)
            # Negative: no hybrid `customers__regions` ref in the outer SELECT.
            assert "customers__regions" not in outer_tables, (
                f"time_shift over cross-stage dotted time dim must not "
                f"leak hybrid ref into outer.\n"
                f"got: {outer_tables}\nSQL:\n{sql}"
            )
            # Positive: the flat alias `customers__regions__last_activity_at`
            # must appear as a Column reference in the OUTER (post-inner)
            # SQL — not just inside the innermost subquery. time_shift
            # builds a self-join CTE that selects from s1 with the time
            # column offset; that select must reference the flat alias.
            tree = sqlglot.parse_one(sql, dialect="sqlite")
            non_innermost_flat_refs = [
                c for c in tree.find_all(exp.Column)
                if c.name == "customers__regions__last_activity_at"
                and c.parent_select is not _innermost_select(tree)
            ]
            assert non_innermost_flat_refs, (
                f"time_shift must reference flat multi-hop alias outside "
                f"the innermost subquery (in the shifted CTE or outer).\n"
                f"SQL:\n{sql}"
            )
        finally:
            tmp.cleanup()


# ===========================================================================
# Test #17 — serialization roundtrip strips breadcrumb.
# ===========================================================================
class TestSerializationRoundtripStripsBreadcrumb:
    async def test_yaml_roundtrip_drops_origin(self) -> None:
        """A SlayerDataset with `source_dataset_origin` set, persisted via
        YAMLStorage, loses the field on reload (it's `exclude=True`)."""
        tmp = tempfile.TemporaryDirectory()
        storage = YAMLStorage(base_dir=tmp.name)
        await storage.save_datasource(_ds())
        m = SlayerDataset(
            name="virtual_test",
            source="SELECT 1 AS one",
            data_source="test_ds",
            fields=[DatasetField(name="one", expression="one", datatype=DataType.FLOAT)],
            source_dataset_origin=SourceDatasetOrigin(
                name="upstream", data_source="test_ds",
            ),
        )
        await storage.save_dataset(m)
        loaded = await storage.get_dataset("virtual_test", data_source="test_ds")
        try:
            assert loaded.source_dataset_origin is None, (
                f"YAML roundtrip must drop source_dataset_origin. "
                f"Got: {loaded.source_dataset_origin}"
            )
        finally:
            tmp.cleanup()

    async def test_sqlite_storage_roundtrip_drops_origin(self, tmp_path) -> None:
        """Same as the YAML test but for SQLiteStorage — confirms the
        `exclude=True` field is honored across storage backends."""
        db_path = tmp_path / "slayer.db"
        storage = SQLiteStorage(db_path=str(db_path))
        await storage.save_datasource(_ds())
        m = SlayerDataset(
            name="virtual_test",
            source="SELECT 1 AS one",
            data_source="test_ds",
            fields=[DatasetField(name="one", expression="one", datatype=DataType.FLOAT)],
            source_dataset_origin=SourceDatasetOrigin(
                name="upstream", data_source="test_ds",
            ),
        )
        await storage.save_dataset(m)
        loaded = await storage.get_dataset("virtual_test", data_source="test_ds")
        assert loaded.source_dataset_origin is None, (
            f"SQLite roundtrip must drop source_dataset_origin. "
            f"Got: {loaded.source_dataset_origin}"
        )


# ===========================================================================
# Test #18 — no spurious breadcrumb on a normally-constructed table-backed dataset.
# ===========================================================================
class TestNoSpuriousBreadcrumb:
    def test_table_backed_model_has_no_origin(self) -> None:
        """A real table-backed `SlayerDataset` constructed normally has
        `source_dataset_origin is None`."""
        m = _orders_dataset()
        assert m.source_dataset_origin is None


# ===========================================================================
# Test #19 — cross-dataset count(*) cross-stage (alias resolution only).
# ===========================================================================
class TestCrossModelStarCountCrossStage:
    async def test_star_count_cross_stage_alias_resolution(self) -> None:
        """Inner projects `count(customers.*)`. Outer references same.
        Confirm the intercept matches `customers___count` on s1 and the
        outer metric resolves to a local count over that field. The
        outer aggregation must SUM the inner per-group count to roll up
        to total rows — using COUNT on the stage rows would silently
        return the number of groups instead of total rows (CodeRabbit
        review on PR #137).
        """
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "count(customers.*)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "sum(s1.customers___count)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            # Outer SELECT must SUM the inner per-group count, not COUNT
            # the stage rows.
            outer_select = _outermost_select(sql)
            sum_targets = []
            for sum_call in outer_select.find_all(exp.Sum):
                if sum_call.parent_select is not outer_select:
                    continue
                sum_targets.extend(
                    (c.table, c.name) for c in sum_call.find_all(exp.Column)
                )
            assert ("s1", "customers___count") in sum_targets, (
                f"Outer SUM must target s1.customers___count (re-aggregating "
                f"the inner per-group count).\n"
                f"got SUM targets: {sum_targets}\nSQL:\n{sql}"
            )
            # And explicitly NO outer COUNT of any shape — COUNT(*) and
            # COUNT(<col>) are both wrong here; the re-aggregation must
            # use SUM over the flat inner alias.
            outer_count_calls = [
                c for c in outer_select.find_all(exp.Count)
                if c.parent_select is outer_select
            ]
            assert not outer_count_calls, (
                f"Outer must not use COUNT for re-aggregation; expected "
                f"SUM over s1.customers___count.\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()


# ===========================================================================
# CodeRabbit review on PR #137 — semantics gate: intercept must fall
# through for non-distributive aggregations (avg, count_distinct, ...);
# only sum/min/max pass through unchanged, count re-maps to sum.
# ===========================================================================
class TestCrossModelInterceptSemanticsGate:
    async def test_avg_falls_through_to_cte_path(self) -> None:
        """Cross-stage `avg(customers.revenue)` must NOT be intercepted —
        averaging an inner-aggregated average is not equal to the overall
        average. `customers`, which no relationship path reaches from s1, is
        averaged over its own rows instead."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "avg(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "avg(customers.revenue)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            _assert_reads_unrelated_customers(resp)
        finally:
            tmp.cleanup()

    async def test_count_distinct_falls_through(self) -> None:
        """Cross-stage `count_distinct(customers.revenue)` is also
        non-distributive — `customers` is aggregated over its own rows."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "count_distinct(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "count_distinct(customers.revenue)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            _assert_reads_unrelated_customers(resp)
        finally:
            tmp.cleanup()

    async def test_sum_passes_through_intercept(self) -> None:
        """Regression guard: re-aggregating the flat inner alias
        `customers__revenue_sum` with `:sum` is distributive — outer
        emits SUM(s1.customers__revenue_sum)."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "sum(s1.customers__revenue_sum)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_select = _outermost_select(sql)
            sum_targets = []
            for sum_call in outer_select.find_all(exp.Sum):
                if sum_call.parent_select is not outer_select:
                    continue
                sum_targets.extend(
                    (c.table, c.name) for c in sum_call.find_all(exp.Column)
                )
            assert ("s1", "customers__revenue_sum") in sum_targets
        finally:
            tmp.cleanup()


# ===========================================================================
# CodeRabbit review on PR #137 — rename bookkeeping at the line-896
# intercept: a renamed intercepted metric must surface under the user
# alias, and filters / ORDER BY using the canonical aggregation
# must resolve to the renamed metric.
# ===========================================================================
class TestCrossModelInterceptRenameBookkeeping:
    async def test_renamed_intercept_surfaces_user_alias(self) -> None:
        """Outer projects `{metric: sum(customers__revenue_sum), alias: rev}`
        against `s1`. The re-aggregated metric must surface as `s1.rev`
        (the user rename), not the canonical `customers__revenue_sum_sum`."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "sum(s1.customers__revenue_sum)", "alias": "rev"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_select = _outermost_select(sql)
            outer_aliases = {p.alias_or_name for p in outer_select.expressions or []}
            assert "rev" in outer_aliases, (
                f"Outer projection must alias as `s1.rev` (the user "
                f"rename).\ngot: {outer_aliases}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()

    async def test_renamed_intercept_filter_via_aggregation(self) -> None:
        """Outer renames the re-aggregated flat metric to `rev` AND
        filters via the aggregation. The filter may use
        either the aggregation or the user alias; both resolve to the
        rename."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "sum(s1.customers__revenue_sum)", "alias": "rev"}],
                "filters": ["sum(s1.customers__revenue_sum) > 100"],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_select = _outermost_select(sql)
            # The filter should land on the renamed alias `rev`, which
            # in the outer SQL is the projection's `SUM(...)`. The HAVING
            # clause (or WHERE-on-aggregate) references the rename.
            # Loose assertion: `rev` appears somewhere in the outer
            # SELECT's WHERE/HAVING, and the broken canonical-flat does
            # NOT appear in WHERE/HAVING as a bare column.
            where = outer_select.args.get("where")
            having = outer_select.args.get("having")
            # CodeRabbit review round 2 on PR #137: assert the filter
            # didn't get silently dropped (at least one of WHERE/HAVING
            # must exist), and that it doesn't reference the internal
            # `_sum_sum` canonical alias the intercept's outer
            # aggregation produces internally.
            assert where is not None or having is not None, (
                f"Expected rewritten filter in WHERE or HAVING — neither "
                f"present means the filter was silently dropped.\nSQL:\n{sql}"
            )
            for clause in (where, having):
                if clause is None:
                    continue
                clause_cols = {(c.table, c.name) for c in clause.find_all(exp.Column)}
                # Must not reference the doubled-up `customers__revenue_sum_sum`
                # internal alias — the remap should have rewritten to either
                # the aggregation expression over `customers__revenue_sum`
                # (HAVING-style) or the rename `rev`. Note: in standard SQL,
                # HAVING references the aggregation expression directly, not
                # the projection alias, so we can't pin "must reference rev".
                broken = [t for t in clause_cols if t[1] == "customers__revenue_sum_sum"]
                assert not broken, (
                    f"Filter must not reference internal double-sum alias.\n"
                    f"got: {clause_cols}\nSQL:\n{sql}"
                )
        finally:
            tmp.cleanup()


# ===========================================================================
# Codex review round 2 on PR #137 — refuse two intercepted qfields that
# canonicalise to the same cross-stage aggregate with different `name`s.
# Without the guard, the second rename mutates the first call's projected
# metric alias and `user_projection` is left pointing at an orphan.
# ===========================================================================
class TestCrossModelInterceptDuplicateQfieldGuard:
    async def test_intercepted_unrenamed_works_as_middle_stage_in_three_stage_dag(
        self,
    ) -> None:
        """Typed contract end-to-end across a 3-stage DAG:
        stage 1 projects a cross-dataset metric (legal — has relationships),
        stage 2 re-aggregates the flat inner alias, stage 3
        re-aggregates the stage-2 flat alias. The contract requires
        every downstream stage to address its predecessor by flat
        field name; aggregation suffixes stack predictably
        (`*_sum`, then `*_sum_sum`)."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            s1 = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            s2 = SlayerQuery.model_validate({
                "name": "s2",
                "population": "s1",
                "metrics": [{"metric": "sum(s1.customers__revenue_sum)"}],
            })
            s3 = SlayerQuery.model_validate({
                "population": "s2",
                "metrics": [{"metric": "sum(s2.customers__revenue_sum_sum)"}],
            })
            resp = await engine.execute(query=[s1, s2, s3], dry_run=True)
            assert resp.sql is not None, "3-stage DAG must render SQL"
            # The outer SELECT (s3) should SUM the s2-projected
            # flat column. Walk the AST to confirm.
            outer_select = _outermost_select(resp.sql)
            outer_sum_targets = []
            for s in outer_select.find_all(exp.Sum):
                if s.parent_select is not outer_select:
                    continue
                outer_sum_targets.extend(
                    (c.table, c.name) for c in s.find_all(exp.Column)
                )
            assert ("s2", "customers__revenue_sum_sum") in outer_sum_targets, (
                f"Third-stage must SUM the s2 flat alias.\n"
                f"got: {outer_sum_targets}\nSQL:\n{resp.sql}"
            )
        finally:
            tmp.cleanup()

    async def test_intercept_skips_user_named_local_measure_that_looks_like_cmm_canonical(
        self,
    ) -> None:
        """Codex review on PR #137 round 10: a user-named local
        metric whose name coincidentally matches a cross-dataset
        canonical-flat shape must NOT be picked up by the cross-stage
        intercept. The intercept's `agg_column_names` set only
        includes auto-derived cross-dataset canonical-flats, so a
        renamed local metric like
        `{"metric": "sum(amount)", "alias": "customers__revenue_sum"}`
        on the inner stage stays distinct from a cross-dataset
        `sum(customers.revenue)` reference on the outer."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            # Inner has a local `sum(amount)` renamed to
            # `customers__revenue_sum`. There is NO real
            # `sum(customers.revenue)` cross-dataset metric projected.
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(orders.amount)", "alias": "customers__revenue_sum"}],
            })
            # Outer references `sum(customers.revenue)` — the intercept
            # candidate computes `customers__revenue_sum` and the
            # field exists on s1, BUT it isn't an auto-derived cross-
            # dataset canonical-flat (it's the user-renamed local
            # metric). The intercept must skip it: `customers`, which no
            # relationship path reaches from s1, is aggregated over its own rows.
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            _assert_reads_unrelated_customers(resp, outer_and_cm_only=True)
        finally:
            tmp.cleanup()

    async def test_unrenamed_intercepted_cmm_aggregate_filter_does_not_get_rewritten_as_where(
        self,
    ) -> None:
        """Codex round 7: a `sum(customers.revenue) > 100` filter on an
        outer query whose intercepted metric is unrenamed must NOT be
        silently rewritten to `WHERE s1.customers__revenue_sum > 100`
        — that applies the predicate BEFORE the outer SUM, not as
        HAVING on the re-aggregated metric.

        The fallback gating recognises the aggregation-canonical leaf
        and skips the dim-style rewrite: `customers`, which no relationship path
        reaches from s1, is aggregated over its own rows and the filter
        applies to that value."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "metrics": [{"metric": "sum(customers.revenue)"}],
                "filters": ["sum(customers.revenue) > 100"],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            _assert_reads_unrelated_customers(resp)
        finally:
            tmp.cleanup()

    async def test_intercepted_cmm_order_only_reaggregated_resolves(
        self,
    ) -> None:
        """D-D variant 1: an AGGREGATED outer stage may order by
        an EXPLICIT re-aggregation of an inner-stage field
        (``max(customers__revenue_sum)``) that is not re-projected. It
        materialises as a hidden aggregate on s1 and orders at the outer
        wrap — valid grouped SQL, resolving on s1, never a bare `customers`
        table."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__name"],
                "metrics": [{"metric": "count(s1.*)"}],
                "order": [{"field": "max(s1.customers__revenue_sum)"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_select = _outermost_select(sql)
            # Outer projects EXACTLY the two declared columns — the hidden
            # re-aggregate must not surface.
            projected = [p.alias_or_name for p in outer_select.expressions]
            assert projected == ["s1.customers__regions__name", "s1._count"], (
                f"outer projection leaked the hidden re-aggregate.\n"
                f"got: {projected}\nSQL:\n{sql}"
            )
            # The outer ORDER BY names the hidden re-aggregate (a MAX over the
            # inner column), never a bare `customers` table.
            order = outer_select.args.get("order")
            assert order is not None, f"Outer ORDER BY missing.\nSQL:\n{sql}"
            order_cols = list(order.find_all(exp.Column))
            assert "customers" not in {c.table for c in order_cols if c.table}, (
                f"ORDER BY must not reference a bare `customers` table.\nSQL:\n{sql}"
            )
            order_names = {c.name for c in order_cols}
            assert any("revenue_sum" in n and "max" in n.lower() for n in order_names), (
                f"ORDER BY must reference the hidden MAX re-aggregate.\n"
                f"got: {order_names}\nSQL:\n{sql}"
            )
        finally:
            tmp.cleanup()

    async def test_intercepted_cmm_order_only_bare_grouped_max_wraps(
        self,
    ) -> None:
        """D-D variant 2, as the typed pipeline resolves it: an
        AGGREGATED outer stage ordering by a BARE inner-stage field
        (``customers__revenue_sum``, not re-aggregated) is not in the outer
        GROUP BY. Stage 8 rejected it; the sort key now materialises as a
        hidden ``:max`` over the stage field and orders on that alias.

        The stage boundary is the point of this test: the wrap must resolve
        against the ``s1`` rowset (``MIN(s1."customers__revenue_sum")`` — the
        order defaults to ASC and the wrap is direction-aware),
        never
        reach back into s1's own source tables, and must not widen the outer
        grain or leak into the public projection."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__name"],
                "metrics": [{"metric": "count(s1.*)"}],
                "order": [{"field": "s1.customers__revenue_sum"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = " ".join(resp.sql.split())
            # Wrapped against the STAGE rowset, not s1's underlying tables.
            assert 'MIN(s1."customers__revenue_sum")' in sql, sql
            # Outer grain unchanged, wrap trimmed from the public projection.
            assert 'GROUP BY s1."customers__regions__name"' in sql, sql
            assert 'ORDER BY "s1.customers__revenue_sum_min"' in sql, sql
            outer_select = sql.rsplit(") AS _outer", 1)[0].rsplit("SELECT", 1)[0]
            assert "customers__revenue_sum_min" not in outer_select.split(
                "FROM ("
            )[0], sql
        finally:
            tmp.cleanup()

    async def test_intercepted_cmm_order_only_bare_ungrouped_splits(
        self,
    ) -> None:
        """D-D variant 3: a NON-aggregating outer stage (dedup off)
        ordering by a bare inner-stage field emits a valid SPLIT reference
        against the s1 rowset — resolving on s1, never a bare `customers`
        table."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__name"],
                "distinct_dimension_values": False,
                "order": [{"field": "s1.customers__revenue_sum"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            outer_select = _outermost_select(sql)
            order = outer_select.args.get("order")
            assert order is not None, f"Outer ORDER BY missing.\nSQL:\n{sql}"
            order_cols = list(order.find_all(exp.Column))
            assert order_cols, f"ORDER BY has no column.\nSQL:\n{sql}"
            # SPLIT reference qualified by the s1 stage rowset, single-identifier
            # leaf — never a bare `customers` table, never a composite token.
            col = order_cols[0]
            split_msg = (
                f"ORDER BY must be the split reference "
                f"s1.customers__revenue_sum, got '{col.table}.{col.name}'.\n"
                f"SQL:\n{sql}"
            )
            assert col.table == "s1", split_msg
            assert col.name == "customers__revenue_sum", split_msg
        finally:
            tmp.cleanup()

    async def test_intercepted_cmm_order_only_self_qualified_resolves(
        self,
    ) -> None:
        """A downstream stage may SELF-qualify an order ref
        with its own stage name (``s1.customers__revenue_sum``). The
        qualifier-aware host-local check must recognise the stage relation as
        the host, so it resolves identically to the bare form — not
        misclassified as a foreign-joined ref."""
        engine, tmp = await _engine_with_relationship_chain()
        try:
            inner = SlayerQuery.model_validate({
                "name": "s1",
                "population": "orders",
                "dimensions": ["customers.regions.name"],
                "metrics": [{"metric": "sum(customers.revenue)"}],
            })
            outer = SlayerQuery.model_validate({
                "population": "s1",
                "dimensions": ["s1.customers__regions__name"],
                "distinct_dimension_values": False,
                "order": [{"field": "s1.customers__revenue_sum"}],
            })
            resp = await engine.execute(query=[inner, outer], dry_run=True)
            sql = resp.sql or ""
            order = _outermost_select(sql).args.get("order")
            assert order is not None, f"Outer ORDER BY missing.\nSQL:\n{sql}"
            cols = list(order.find_all(exp.Column))
            assert cols, f"ORDER BY has no column.\nSQL:\n{sql}"
            assert cols[0].table == "s1", f"SQL:\n{sql}"
            assert cols[0].name == "customers__revenue_sum", f"SQL:\n{sql}"
        finally:
            tmp.cleanup()



# ===========================================================================
# Test #20 dropped — was for Mode A lenient dataset-filter path on virtual
# stages, but query-backed expansion does not propagate inner-dataset
# `filters` to the wrapped virtual dataset, so the lenient path is dead code
# for virtual stages. The strict path (DSL query filters) is the actual
# integration site for cross-stage dotted refs and is covered by tests
# in `TestCrossStageFilter` (#5).
# ===========================================================================


# ===========================================================================
# The cross-dataset-INTERCEPT rename site.
#
# A downstream-stage expression that references an intercepted cross-dataset
# aggregate BEFORE that same aggregate is selected+renamed must not orphan
# the frozen reference. This exercises the second rename site of the fix
# (the intercept branch), distinct from the local-agg site covered in
# tests/test_formula_referencing_measure_dev1779.py.
# ===========================================================================


def _dev1779_undeclared(sql: str) -> set[str]:
    """Dotted quoted aliases referenced but never declared with ``AS`` — a
    non-empty result means the SQL references a column no CTE projects."""
    declared = set(re.findall(r'AS "([^"]+)"', sql))
    referenced = {ref for ref in re.findall(r'"([^"]+)"', sql) if "." in ref}
    return referenced - declared


class TestInterceptRename:
    async def test_formula_before_renamed_intercept_ref(self, tmp_path) -> None:
        """Across a stage boundary: the outer stage lists an EXPRESSION
        over the re-aggregated intercept metric FIRST (which, on the old
        enrichment pipeline, froze the intercept's flat alias), then selects
        the same aggregate under an explicit rename. The branch's structural
        re-aggregation must keep both references pointing at one column
        regardless of declaration order.

        Downstream stages see a FLAT schema, so the outer stage
        references the inner cross-dataset aggregate by its flat path-mangled
        name ``customers__revenue_sum`` — the dotted ``customers.revenue``
        form is intentionally illegal past a stage boundary."""
        engine = await _engine_with_real_sqlite(tmp_path)
        inner = SlayerQuery.model_validate({
            "name": "s1",
            "population": "orders",
            "dimensions": ["customers.regions.name"],
            "metrics": [{"metric": "sum(customers.revenue)"}],
        })
        outer = SlayerQuery(
            population="s1",
            metrics=[
                {"metric": "sum(s1.customers__revenue_sum) / count(s1.*)", "alias": "avg_rev"},
                {"metric": "sum(s1.customers__revenue_sum)", "alias": "cust_rev"},
            ],
        )
        dry = await engine.execute(query=[inner, outer], dry_run=True)
        assert dry.sql is not None
        assert _dev1779_undeclared(dry.sql) == set(), dry.sql

        resp = await engine.execute(query=[inner, outer])  # must execute
        row = resp.data[0]
        # 3 region groups, total revenue 1500 → cust_rev=1500, avg_rev=1500/3.
        assert row["cust_rev"] == pytest.approx(1500.0), row
        assert row["avg_rev"] == pytest.approx(500.0), row
