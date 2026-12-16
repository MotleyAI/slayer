"""``distinct_dimension_values`` flag on ``SlayerQuery``.

Default ``True`` preserves the current Cube.js-style auto-dedup behaviour
(dim-only queries emit ``GROUP BY <dim aliases>``). Setting to ``False``
emits a flat projection (``SELECT <dims/td-exprs> FROM ... WHERE ...
ORDER BY ... LIMIT ...``) — no ``GROUP BY``. Any metric reference (in
``metrics``, ``filters``, or ``order``) is rejected with
``DistinctDimensionValuesError``.

Layered validation:
* Construction-time (Pydantic) — structural checks only: ``metrics``
  non-empty rejected; both ``dimensions`` and ``time_dimensions`` empty
  rejected.
* Compile-time — authoritative: ``filters`` / ``order`` parsed with
  full dataset context (custom aggregations, named metrics, post-variable
  substitution); any metric-reference shape rejected here.

Both halves are live on the typed pipeline: the structural half in
``SlayerQuery``'s validator, the compile-time half in
``bind_inputs._reject_metric_refs_for_raw_rows`` plus the aggregate-bucket
guard in ``plan_query``.
"""

import json
from slayer.storage.sqlite_conn import transaction
import tempfile

import pytest
from fastapi.testclient import TestClient
from mcp.server.mcpserver.exceptions import ToolError

from slayer.api.server import QueryRequest, create_app
from slayer.async_utils import run_sync
from slayer.client.slayer_client import SlayerClient
from slayer.core.enums import DataType, JoinType
from slayer.core.errors import DistinctDimensionValuesError, SlayerError
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    DatasetMetric,
    SlayerDataset,
)
from slayer.core.query import (
    OrderItem,
    QueryDimension,
    QueryMetric,
    SlayerQuery,
    TimeDimension,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage

from tests._engine_helpers import _engine_generate
from tests._mcp_results import text_blocks


# ---------------------------------------------------------------------------
# Known gap on the typed pipeline
# ---------------------------------------------------------------------------

# The compile-time half of the ``distinct_dimension_values`` contract now has
# a typed owner. ``stage_planner._reject_measure_refs_for_raw_rows`` runs
# BEFORE binding (so the targeted error beats the binder's generic
# "cannot resolve" / "function not allowed"), and a post-bind guard on
# the aggregate bucket catches anything the pre-scan's text walk misses.


# ---------------------------------------------------------------------------
# Helpers (mirror tests/test_filter_renamed_measure.py and
# tests/test_engine_namespacing.py).
# ---------------------------------------------------------------------------


def _orders_dataset(
    *,
    metrics: list[DatasetMetric] | None = None,
    aggregations: list[Aggregation] | None = None,
    relationships: list[DatasetRelationship] | None = None,
) -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        sql_table="orders",
        data_source="test_ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
        ],
        metrics=metrics or [],
        aggregations=aggregations or [],
        relationships=relationships or [],
    )


def _customers_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        sql_table="customers",
        data_source="test_ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
        ],
    )


async def _engine_with_storage() -> tuple[SlayerQueryEngine, tempfile.TemporaryDirectory]:
    """An engine backed by a YAML store seeded with one ``test_ds``
    datasource. Caller saves datasets then runs queries. ``tmp`` returned so
    the test can ``.cleanup()`` afterwards.
    """
    tmp = tempfile.TemporaryDirectory()
    storage = YAMLStorage(base_dir=tmp.name)
    await storage.save_datasource(
        DatasourceConfig(name="test_ds", type="sqlite", database=":memory:")
    )
    engine = SlayerQueryEngine(storage=storage)
    return engine, tmp


# ---------------------------------------------------------------------------
# Construction-time (Pydantic) — structural checks
# ---------------------------------------------------------------------------


class TestConstructionRejects:
    """Cheap structural checks. Deep filter/order parsing moves to
    query compilation, so cases that need dataset context live in
    ``TestCompileRejects`` below."""

    def test_measures_non_empty_rejected(self) -> None:
        """Case 1: ``metrics`` non-empty + flag=False → reject at construct.

        Pydantic v2 wraps ``ValueError``-subclass exceptions (which
        ``DistinctDimensionValuesError`` is) raised in
        ``model_validator(mode="after")`` into a ``ValidationError``.
        The error message bubbles up unchanged either way."""
        status_dim = QueryDimension(field="status")
        count_measure = QueryMetric(metric="count(*)")
        with pytest.raises(ValueError) as exc:
            SlayerQuery(
                population="orders",
                dimensions=[status_dim],
                metrics=[count_measure],
                distinct_dimension_values=False,
            )
        msg = str(exc.value)
        assert "distinct_dimension_values=False" in msg
        assert "metrics" in msg.lower()

    def test_dimensions_and_time_dimensions_both_empty_rejected(self) -> None:
        """Case 2: both empty → nothing to project → reject."""
        with pytest.raises(ValueError) as exc:
            SlayerQuery(
                population="orders",
                distinct_dimension_values=False,
            )
        msg = str(exc.value)
        assert "dimensions" in msg.lower()
        assert "time_dimensions" in msg.lower()

    def test_default_true_preserves_existing_behaviour(self) -> None:
        """Case 9: query without the field has the same Pydantic shape."""
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
        )
        assert q.distinct_dimension_values is True

    def test_distinct_dim_values_is_value_error(self) -> None:
        """Subclasses ``ValueError`` so existing ``except ValueError`` works."""
        assert issubclass(DistinctDimensionValuesError, ValueError)
        assert issubclass(DistinctDimensionValuesError, SlayerError)


class TestConstructionAccepts:
    """Cases that build cleanly at construction time even with
    flag=False — deep validation happens at compile time."""

    def test_dimensions_only(self) -> None:
        """Case 10: dims only, no filter, flag=False → builds."""
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            distinct_dimension_values=False,
        )
        assert q.distinct_dimension_values is False

    def test_dimensions_plus_time_dimensions(self) -> None:
        """Case 11: dims + time_dims, no metrics → builds."""
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            time_dimensions=[
                TimeDimension(field="orders.created_at", granularity="day"),
            ],
            distinct_dimension_values=False,
        )
        assert q.distinct_dimension_values is False

    def test_time_dimensions_only(self) -> None:
        """Case 12: time_dims only → builds (truncation is per-row, not agg)."""
        q = SlayerQuery(
            population="orders",
            time_dimensions=[
                TimeDimension(field="orders.created_at", granularity="day"),
            ],
            distinct_dimension_values=False,
        )
        assert q.distinct_dimension_values is False

    def test_scalar_filter_no_measure_ref(self) -> None:
        """Case 13: filter that references only base fields → builds."""
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["orders.amount > 100"],
            distinct_dimension_values=False,
        )
        assert q.distinct_dimension_values is False

    def test_order_on_plain_column(self) -> None:
        """Case 14: plain field order → builds."""
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            order=[OrderItem(field="orders.status")],
            distinct_dimension_values=False,
        )
        assert q.distinct_dimension_values is False

    def test_filter_with_var_placeholder_builds(self) -> None:
        """Case 14a: ``{var}`` placeholder filter passes Pydantic; the
        post-substitution check is what matters."""
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["orders.amount > {threshold}"],
            variables={"threshold": 100},
            distinct_dimension_values=False,
        )
        assert q.distinct_dimension_values is False

    def test_quoted_string_with_colon_passes(self) -> None:
        """Case 14b: quoted-string literal contains a colon — not a metric
        ref. Must NOT be rejected by a naive colon-substring detector
        (Pydantic-time check)."""
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["orders.status == 'a:b'"],
            distinct_dimension_values=False,
        )
        assert q.distinct_dimension_values is False


class TestCompileAccepts:
    """The companion to ``TestConstructionAccepts``: queries that survive
    full compilation with flag=False."""

    async def test_quoted_string_with_colon_survives_compile(self) -> None:
        """Case 14b (full path): the colon-in-quoted-string filter MUST
        survive compilation too — the post-substitution metric-ref check
        must not produce a false positive on literal text."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["orders.status == 'a:b'"],
            distinct_dimension_values=False,
        )
        sql = await _engine_generate(query=q, dataset=model)
        assert "GROUP BY" not in _normalise_sql(sql), sql

    async def test_filter_with_var_placeholder_resolves_to_scalar(self) -> None:
        """Case 14a (full path): ``{var}`` resolves to a scalar comparison
        and survives compilation."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["orders.amount > {threshold}"],
            variables={"threshold": 100},
            distinct_dimension_values=False,
        )
        sql = await _engine_generate(query=q, dataset=model)
        assert "GROUP BY" not in _normalise_sql(sql), sql


# ---------------------------------------------------------------------------
# Compile-time (semantic) — authoritative metric-reference check
# ---------------------------------------------------------------------------


class TestCompileRejects:
    """Each case: query passes Pydantic construction; then compilation
    raises ``DistinctDimensionValuesError``."""

    async def _expect_reject(self, query: SlayerQuery, dataset: SlayerDataset) -> str:
        with pytest.raises(DistinctDimensionValuesError) as exc:
            await _engine_generate(query=query, dataset=dataset)
        return str(exc.value)

    async def test_filter_aggregation(self) -> None:
        """Case 3: ``"sum(revenue) > 100"`` → reject."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["sum(orders.amount) > 100"],
            distinct_dimension_values=False,
        )
        msg = await self._expect_reject(q, model)
        assert "sum(orders.amount)" in msg or "aggregation" in msg.lower()

    async def test_filter_star_count(self) -> None:
        """Case 4: ``"count(*) > 0"`` → reject."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["count(orders.*) > 0"],
            distinct_dimension_values=False,
        )
        await self._expect_reject(q, model)

    async def test_filter_transform_call(self) -> None:
        """Case 5: ``"rank(sum(amount), direction='desc') <= 5"`` → reject."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["rank(sum(orders.amount), direction='desc') <= 5"],
            distinct_dimension_values=False,
        )
        await self._expect_reject(q, model)

    async def test_filter_arithmetic_over_aggregation(self) -> None:
        """Case 6: ``"sum(amount) / amount > 0"`` → reject."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["sum(orders.amount) / orders.amount > 0"],
            distinct_dimension_values=False,
        )
        await self._expect_reject(q, model)

    async def test_order_raw_formula_contains_measure(self) -> None:
        """Case 7: ``raw_formula="sum(amount)"`` on order → reject."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            order=[OrderItem(field="orders.status", raw_expression="sum(orders.amount)")],
            distinct_dimension_values=False,
        )
        await self._expect_reject(q, model)

    async def test_order_on_bare_model_measure_name(self) -> None:
        """Case 15: order field resolves to a saved ``DatasetMetric``."""
        model = _orders_dataset(
            metrics=[DatasetMetric(expression="sum(amount)", name="aov")],
        )
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            order=[OrderItem(field="orders.aov")],
            distinct_dimension_values=False,
        )
        await self._expect_reject(q, model)

    async def test_filter_on_bare_model_measure_name(self) -> None:
        """Case 16: filter resolves to a saved ``ModelMeasure``."""
        model = _orders_dataset(
            metrics=[DatasetMetric(expression="sum(amount)", name="aov")],
        )
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["orders.aov > 100"],
            distinct_dimension_values=False,
        )
        await self._expect_reject(q, model)

    async def test_filter_custom_aggregation_function_style(self) -> None:
        """Case 16a: filter calls a user-defined custom aggregation."""
        model = _orders_dataset(
            aggregations=[
                Aggregation(
                    name="weighted_revenue",
                    expression="SUM({amount} * {weight})",
                    params=[
                        AggregationParam(name="amount", sql="amount"),
                        AggregationParam(name="weight", sql="amount"),
                    ],
                ),
            ],
        )
        # Custom aggregation: `weighted_revenue(amount, weight=...)`
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["weighted_revenue(orders.amount, weight=orders.amount) > 0"],
            distinct_dimension_values=False,
        )
        with pytest.raises(DistinctDimensionValuesError):
            await _engine_generate(query=q, dataset=model)

    async def test_order_arithmetic_over_aggregations(self) -> None:
        """Codex + CodeRabbit (PR #172): ``raw_expression`` of arithmetic
        over aggregations (``sum(revenue) / count(*)``) parses as
        ``ArithmeticField`` with ``agg_refs`` non-empty. Must reject in
        raw-row mode — otherwise hidden aggregate metrics get
        materialised and ``GROUP BY`` returns."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            order=[OrderItem(field="orders.aov", raw_expression="sum(orders.amount) / count(orders.*)")],
            distinct_dimension_values=False,
        )
        with pytest.raises(DistinctDimensionValuesError):
            await _engine_generate(query=q, dataset=model)

    async def test_order_function_style_aggregate(self) -> None:
        """Case 16b: ``order=[{"column": "sum(amount)"}]`` — function-style
        aggregate via raw_expression. (Equivalent to a metric reference.)"""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            order=[OrderItem(field="orders.sum_amount", raw_expression="sum(orders.amount)")],
            distinct_dimension_values=False,
        )
        with pytest.raises(DistinctDimensionValuesError):
            await _engine_generate(query=q, dataset=model)

    async def test_filter_post_variable_substitution(self) -> None:
        """Case 16d: a variable cannot inject an aggregation — values bind as literals."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["{agg_filter}"],
            variables={"agg_filter": "sum(orders.amount) > 100"},
            distinct_dimension_values=False,
        )
        with pytest.raises(ValueError, match="variables supply literal values"):
            await _engine_generate(query=q, dataset=model)


# ---------------------------------------------------------------------------
# Error message content
# ---------------------------------------------------------------------------


class TestErrorMessage:
    async def test_message_names_offending_filter(self) -> None:
        """Case 29: error message points at the offending filter text."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["sum(orders.amount) > 100"],
            distinct_dimension_values=False,
        )
        with pytest.raises(DistinctDimensionValuesError) as exc:
            await _engine_generate(query=q, dataset=model)
        # The offending filter text must appear in the message.
        assert "sum(orders.amount) > 100" in str(exc.value)

    async def test_message_points_at_the_fix(self) -> None:
        """Case 30: error message includes the remediation hint."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["sum(orders.amount) > 100"],
            distinct_dimension_values=False,
        )
        with pytest.raises(DistinctDimensionValuesError) as exc:
            await _engine_generate(query=q, dataset=model)
        msg = str(exc.value).lower()
        # Mention either "distinct_dimension_values=True" or "remove" / "drop".
        assert (
            "distinct_dimension_values=true" in msg
            or "remove" in msg
            or "drop" in msg
        )

    async def test_message_names_offending_order(self) -> None:
        """Order-item form of case 29: error message must name the
        offending order spec, not just filters."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            order=[OrderItem(field="orders.status", raw_expression="sum(orders.amount)")],
            distinct_dimension_values=False,
        )
        with pytest.raises(DistinctDimensionValuesError) as exc:
            await _engine_generate(query=q, dataset=model)
        msg = str(exc.value)
        # Either the offending raw_formula text or "order" must appear.
        assert "sum(amount)" in msg or "order" in msg.lower()

    def test_construction_message_names_offending_field(self) -> None:
        """Construction-time message points at ``metrics`` or
        ``dimensions/time_dimensions``."""
        status_dim = QueryDimension(field="status")
        count_measure = QueryMetric(metric="count(*)")
        with pytest.raises(ValueError) as exc:
            SlayerQuery(
                population="orders",
                dimensions=[status_dim],
                metrics=[count_measure],
                distinct_dimension_values=False,
            )
        assert "metrics" in str(exc.value).lower()


# ---------------------------------------------------------------------------
# SQL generation — no GROUP BY when flag=False, GROUP BY when True
# ---------------------------------------------------------------------------


def _normalise_sql(sql: str) -> str:
    """Collapse whitespace for substring assertions."""
    return " ".join(sql.split()).upper()


class TestSQLGeneration:
    async def test_flag_false_no_group_by_with_dimensions(self) -> None:
        """Case 17: ``dim=[a,b], flag=False`` emits no GROUP BY."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status"), QueryDimension(field="orders.customer_id")],
            distinct_dimension_values=False,
        )
        sql = await _engine_generate(query=q, dataset=model)
        assert "GROUP BY" not in _normalise_sql(sql), sql
        # Both columns are projected.
        assert "status" in sql.lower()
        assert "customer_id" in sql.lower()

    async def test_flag_false_no_group_by_with_time_dimension(self) -> None:
        """Case 18: time_dims-only emits truncation as a projected column,
        no GROUP BY."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            time_dimensions=[
                TimeDimension(field="orders.created_at", granularity="day"),
            ],
            distinct_dimension_values=False,
        )
        sql = await _engine_generate(query=q, dataset=model)
        assert "GROUP BY" not in _normalise_sql(sql), sql
        # The DATE_TRUNC expression should appear.
        assert "date_trunc" in sql.lower() or "datetrunc" in sql.lower()

    async def test_flag_false_emits_where_clause(self) -> None:
        """Case 19: filter survives, no GROUP BY."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            filters=["orders.amount > 100"],
            distinct_dimension_values=False,
        )
        sql = await _engine_generate(query=q, dataset=model)
        norm = _normalise_sql(sql)
        assert "WHERE" in norm
        assert "GROUP BY" not in norm

    async def test_flag_false_emits_order_and_limit(self) -> None:
        """Case 20: ORDER BY + LIMIT survive, no GROUP BY."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            order=[OrderItem(field="orders.status")],
            limit=10,
            distinct_dimension_values=False,
        )
        sql = await _engine_generate(query=q, dataset=model)
        norm = _normalise_sql(sql)
        assert "ORDER BY" in norm
        assert "LIMIT" in norm
        assert "GROUP BY" not in norm

    async def test_flag_true_default_keeps_dim_only_dedup(self) -> None:
        """Case 21: regression pin — default ``True`` keeps GROUP BY."""
        model = _orders_dataset()
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            # No explicit flag — default True.
        )
        sql = await _engine_generate(query=q, dataset=model)
        assert "GROUP BY" in _normalise_sql(sql), sql


# ---------------------------------------------------------------------------
# Cross-dataset + multi-stage
# ---------------------------------------------------------------------------


class TestCrossModelDimensions:
    async def test_cross_model_dimensions_no_dedup(self) -> None:
        """Case 22: ``customers.region`` walks the relationship to customers; with flag=False,
        no GROUP BY → raw rows surface (duplicates preserved by SQL)."""
        engine, tmp = await _engine_with_storage()
        try:
            cust = _customers_dataset()
            await engine.storage.save_dataset(cust)
            orders = _orders_dataset(
                relationships=[
                    DatasetRelationship(
                        to="customers",
                        from_columns=["customer_id"], to_columns=["id"],
                        join_type=JoinType.LEFT,
                    ),
                ],
            )
            await engine.storage.save_dataset(orders)
            q = SlayerQuery(
                population="orders",
                dimensions=[QueryDimension(field="customers.region")],
                distinct_dimension_values=False,
            )
            resp = await engine.execute(q, dry_run=True)
            assert resp.sql is not None
            assert "GROUP BY" not in _normalise_sql(resp.sql), resp.sql
        finally:
            tmp.cleanup()


class TestMultiStageDag:
    async def test_inner_stage_raw_outer_aggregates(self) -> None:
        """Case 23: inner stage flag=False produces flat CTE; outer
        aggregates from it. Outer SQL has GROUP BY, inner CTE does not."""
        engine, tmp = await _engine_with_storage()
        try:
            orders = _orders_dataset()
            await engine.storage.save_dataset(orders)
            inner = SlayerQuery(
                population="orders",
                name="raw_rows",
                dimensions=[QueryDimension(field="orders.status"), QueryDimension(field="orders.amount")],
                distinct_dimension_values=False,
            )
            outer = SlayerQuery(
                population="raw_rows",
                dimensions=[QueryDimension(field="raw_rows.status")],
                metrics=[QueryMetric(metric="sum(raw_rows.amount)")],
                # Outer is default True (with aggregation, GROUP BY is mandatory).
            )
            resp = await engine.execute([inner, outer], dry_run=True)
            assert resp.sql is not None
            sql = resp.sql
            # The engine wraps inner stages as nested subqueries (not
            # WITH-CTEs), aliased ``AS <stage_name>``. Inner produces
            # raw rows; outer aggregates.
            assert "SUM(" in sql.upper()
            # Stronger check: GROUP BY appears EXACTLY once — only in the
            # outer aggregating SELECT, not in any inner raw-row stage.
            assert _normalise_sql(sql).count("GROUP BY") == 1, (
                f"GROUP BY should appear exactly once (outer aggregation), "
                f"not in inner raw-rows stages:\n{sql}"
            )
        finally:
            tmp.cleanup()


# ---------------------------------------------------------------------------
# End-to-end execution against a real SQLite database (proves the dedup
# is actually OFF, not just absent from the SQL string).
# ---------------------------------------------------------------------------


def _seed_orders_db_at(db_path) -> None:
    """Create + seed the shared 6-row ``orders`` SQLite table used by
    every end-to-end / surface test. Shape: 3 unique ``status`` values
    (``completed`` x3, ``pending`` x2, ``cancelled`` x1) so dim-only
    dedup is observable in the response row count."""
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE orders (
                id INTEGER PRIMARY KEY,
                status TEXT NOT NULL,
                amount REAL NOT NULL,
                customer_id INTEGER NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        rows = [
            (1, "completed", 100.0, 1, "2025-01-15"),
            (2, "completed", 200.0, 2, "2025-01-20"),
            (3, "pending", 50.0, 1, "2025-02-10"),
            (4, "cancelled", 75.0, 3, "2025-02-15"),
            (5, "completed", 300.0, 2, "2025-03-05"),
            (6, "pending", 25.0, 3, "2025-03-20"),
        ]
        cur.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", rows)


def _orders_slayer_dataset_for(data_source: str) -> SlayerDataset:
    """The shared ``SlayerDataset`` used by both the async fixture and the
    sync helper. Five fields; the ``id`` PK is restricted to count
    aggregations per SLayer defaults but never used as such here."""
    return SlayerDataset(
        name="orders",
        sql_table="orders",
        data_source=data_source,
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
        ],
    )


@pytest.fixture
async def sqlite_orders_env(tmp_path):
    """Real SQLite + YAML storage seeded with the shared ``orders`` dataset.
    The fixture returns the engine; tests use ``engine.storage`` when
    they need the underlying storage backend."""
    db_path = tmp_path / "orders.db"
    _seed_orders_db_at(db_path)
    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="ds", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(_orders_slayer_dataset_for("ds"))
    return SlayerQueryEngine(storage=storage)


class TestEndToEndExecution:
    async def test_flag_false_returns_raw_rows(self, sqlite_orders_env) -> None:
        """Case 24: row count > unique-tuple count → dedup is OFF."""
        engine = sqlite_orders_env
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            distinct_dimension_values=False,
        )
        resp = await engine.execute(q)
        # 6 rows in the source table, 3 unique status values. flag=False
        # must return 6 rows.
        assert resp.row_count == 6
        # All values should be present (with duplicates).
        statuses = [row["orders.status"] for row in resp.data]
        assert statuses.count("completed") == 3
        assert statuses.count("pending") == 2
        assert statuses.count("cancelled") == 1

    async def test_flag_true_dedupes(self, sqlite_orders_env) -> None:
        """Case 25: default flag=True returns 3 distinct tuples."""
        engine = sqlite_orders_env
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
        )
        resp = await engine.execute(q)
        assert resp.row_count == 3


# ---------------------------------------------------------------------------
# Surfaces — MCP, REST, SlayerClient
# ---------------------------------------------------------------------------


class TestMCPSurface:
    async def test_mcp_query_flag_false_returns_raw_rows(self, sqlite_orders_env) -> None:
        """Case 26: MCP ``query`` tool with flag=False returns raw rows.

        Uses ``mcp_server.call_tool(name=..., arguments=...)`` — same
        pattern as ``tests/test_mcp_server.py:_call``."""
        engine = sqlite_orders_env
        server = create_mcp_server(storage=engine.storage)
        content_blocks = text_blocks(await server.call_tool(
            name="query",
            arguments={
                "query": {
                    "population": "orders",
                    "dimensions": ["orders.status"],
                    "distinct_dimension_values": False,
                },
                "format": "json",
            },
        ))
        result = content_blocks[0].text
        payload = json.loads(result)
        # MCP `query` with format=json returns a JSON array of rows.
        assert isinstance(payload, list)
        # Raw-row mode: 6 rows in the source table.
        assert len(payload) == 6

    async def test_mcp_query_list_inner_flag_false(self, sqlite_orders_env) -> None:
        """Case 26a: ``query`` with a list whose inner stage flag=False feeds
        raw rows into an outer stage that aggregates."""
        engine = sqlite_orders_env
        server = create_mcp_server(storage=engine.storage)
        content_blocks = text_blocks(await server.call_tool(
            name="query",
            arguments={
                "query": [
                    {
                        "population": "orders",
                        "name": "raw_rows",
                        "dimensions": ["orders.status", "orders.amount"],
                        "distinct_dimension_values": False,
                    },
                    {
                        "population": "raw_rows",
                        "dimensions": ["raw_rows.status"],
                        "metrics": [{"metric": "sum(raw_rows.amount)"}],
                    },
                ],
                "format": "json",
            },
        ))
        payload = json.loads(content_blocks[0].text)
        # 3 unique status values, all 6 rows aggregated.
        assert isinstance(payload, list)
        assert len(payload) == 3

    async def test_mcp_query_list_outer_flag_false_with_measure_rejects(
        self, sqlite_orders_env,
    ) -> None:
        """Case 26b: outer stage flag=False AND outer metric ref →
        rejected. The MCP tool surfaces the error (raises or returns an
        error-shaped result — either is acceptable)."""
        engine = sqlite_orders_env
        server = create_mcp_server(storage=engine.storage)
        with pytest.raises((ToolError, DistinctDimensionValuesError, ValueError)):
            await server.call_tool(
                name="query",
                arguments={
                    "query": [
                        {
                            "population": "orders",
                            "name": "raw_rows",
                            "dimensions": ["orders.status", "orders.amount"],
                        },
                        {
                            "population": "raw_rows",
                            "dimensions": ["raw_rows.status"],
                            # Outer has flag=False but also a metric → reject.
                            "metrics": [{"metric": "sum(raw_rows.amount)"}],
                            "distinct_dimension_values": False,
                        },
                    ],
                    "format": "json",
                },
            )


class TestRESTSurface:
    def test_query_request_schema_has_flag(self) -> None:
        """OpenAPI documentation: ``QueryRequest`` must expose the field
        as an explicit Pydantic field (not just pass-through via
        ``extra="allow"``)."""
        assert "distinct_dimension_values" in QueryRequest.model_fields

    def test_post_query_with_flag_false(self, tmp_path) -> None:
        """Case 27: REST ``POST /query`` with ``"distinct_dimension_values": false``."""
        storage = _seed_sqlite_storage_sync(tmp_path)
        app = create_app(storage=storage)
        client = TestClient(app)
        resp = client.post(
            "/query",
            json={
                "population": "orders",
                "dimensions": ["orders.status"],
                "distinct_dimension_values": False,
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["row_count"] == 6

    def test_post_query_list_shape_per_stage_flag(self, tmp_path) -> None:
        """Case 27a: REST list shape — per-stage flag passes through."""
        storage = _seed_sqlite_storage_sync(tmp_path)
        app = create_app(storage=storage)
        client = TestClient(app)
        resp = client.post(
            "/query",
            json={
                "queries": [
                    {
                        "population": "orders",
                        "name": "raw_rows",
                        "dimensions": ["orders.status", "orders.amount"],
                        "distinct_dimension_values": False,
                    },
                    {
                        "population": "raw_rows",
                        "dimensions": ["raw_rows.status"],
                        "metrics": [{"metric": "sum(raw_rows.amount)"}],
                    },
                ],
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        # 3 unique statuses in the source data.
        assert body["row_count"] == 3


def _seed_sqlite_storage_sync(tmp_path):
    """Sync helper for non-async tests (REST ``TestClient`` runs sync).
    Re-uses the same SQLite seed + ``SlayerModel`` as ``sqlite_orders_env``;
    just swaps the async storage calls for ``run_sync`` wrappers."""
    db_path = tmp_path / "orders_sync.db"
    _seed_orders_db_at(db_path)
    storage_dir = tmp_path / "storage_sync"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    run_sync(
        storage.save_datasource(
            DatasourceConfig(name="ds", type="sqlite", database=str(db_path))
        )
    )
    run_sync(storage.save_dataset(_orders_slayer_dataset_for("ds")))
    return storage


class TestSlayerClientBody:
    def test_build_body_includes_flag(self) -> None:
        """Case 28: ``SlayerClient._build_query_body`` includes the flag
        when the SlayerQuery sets it."""
        q = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            distinct_dimension_values=False,
        )
        body = SlayerClient._build_query_body(q)
        assert body.get("distinct_dimension_values") is False

    def test_build_body_list_shape_per_stage(self) -> None:
        """Case 28a: list-input body preserves per-stage flag."""
        inner = SlayerQuery(
            population="orders",
            name="raw_rows",
            dimensions=[QueryDimension(field="orders.status")],
            distinct_dimension_values=False,
        )
        outer = SlayerQuery(
            population="raw_rows",
            dimensions=[QueryDimension(field="raw_rows.status")],
            metrics=[QueryMetric(metric="sum(raw_rows.amount)")],
        )
        body = SlayerClient._build_query_body([inner, outer])
        assert "queries" in body
        assert body["queries"][0].get("distinct_dimension_values") is False
        # Outer stage default-True must round-trip the same.
        assert body["queries"][1].get("distinct_dimension_values") is not False
