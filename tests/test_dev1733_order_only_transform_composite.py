"""Order-only transform / composite / windowed ORDER BY targets.

Full-support contract replacing the earlier plan-time rejection of inline
transform/composite order targets. Two silent-wrong-answer regressions pinned:
B1 — an order-only windowed aggregate rendered a plain SUM, dropping the window;
B2 — two hidden transform slots of the same op collided on one declared_name,
computing cumsum(a)+cumsum(a). Uniqueness now lives in the plan, not renderers.
"""
from __future__ import annotations

import re

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import (
    DistinctDimensionValuesError,
    PositionTypingError,
    ScalarOperandTypeError,
    UnknownReferenceError,
)
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.core.keys import FieldKey, Phase
from slayer.ir.planned import OrderEntry, PlannedQuery, Stage, StageKind, ValueSlot
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.generator import SQLGenerator
from slayer.sql.scope_check import assert_scope_closed
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage

_MONTH = [TimeDimension(field="orders.created_at", granularity="month")]

# A bare ROW-field operand must fail closed with either error; both REJECT.
# A row-field operand beside an aggregate now fails closed at the
# position typing pass (PositionTypingError names both failed typings).
_ROW_OPERAND_REJECTED = PositionTypingError


# SQL-inspection helpers — walk the AST, never match on formatting.
def _outermost_select(sql: str, *, dialect: str = "postgres") -> exp.Select:
    parsed = sqlglot.parse_one(sql, dialect=dialect)
    assert isinstance(parsed, exp.Select), f"not a SELECT:\n{sql}"
    return parsed


def _outer_select_columns(sql: str, *, dialect: str = "postgres") -> list[str]:
    """Alias names projected by the OUTERMOST SELECT (the public result)."""
    return [p.alias_or_name for p in _outermost_select(sql, dialect=dialect).expressions]


def _outer_order_by_names(sql: str, *, dialect: str = "postgres") -> list[str]:
    """Leaf identifier names referenced by the outermost ORDER BY."""
    order = _outermost_select(sql, dialect=dialect).args.get("order")
    if order is None:
        return []
    out: list[str] = []
    for ordered in order.expressions:
        col = ordered.this
        out.append(col.name if isinstance(col, exp.Column) else col.sql(dialect=dialect))
    return out


def _outer_order_by_sql(sql: str, *, dialect: str = "postgres") -> list[str]:
    """Full rendered SQL of each outermost ORDER BY term (expressions included)."""
    order = _outermost_select(sql, dialect=dialect).args.get("order")
    if order is None:
        return []
    return [o.this.sql(dialect=dialect) for o in order.expressions]


def _all_quoted_idents(sql: str) -> list[str]:
    return re.findall(r'"([^"]+)"', sql)


def _emitted_aliases(sql: str, *, dialect: str = "postgres") -> list[str]:
    """Every ``<expr> AS <alias>`` alias emitted; duplicates preserved (B2)."""
    parsed = sqlglot.parse_one(sql, dialect=dialect)
    return [a.alias for a in parsed.find_all(exp.Alias) if a.alias]


def _duplicate_select_aliases(sql: str, *, dialect: str = "postgres") -> list[str]:
    """Aliases emitted more than once within a single SELECT — the B2 signature."""
    parsed = sqlglot.parse_one(sql, dialect=dialect)
    dupes: list[str] = []
    for select in parsed.find_all(exp.Select):
        seen: set[str] = set()
        for proj in select.expressions:
            alias = proj.alias_or_name
            if not alias:
                continue
            if alias in seen:
                dupes.append(alias)
            seen.add(alias)
    return dupes


def _src_subquery_sql(sql: str, *, dialect: str = "sqlite") -> str:
    """Rendered SQL of the ``_src`` subquery inside a ``_wm_`` CTE."""
    parsed = sqlglot.parse_one(sql, dialect=dialect)
    for node in parsed.find_all(exp.Subquery):
        if node.alias == "_src":
            return node.sql(dialect=dialect)
    raise AssertionError(f"no `_src` subquery found — the _wm_ CTE is absent.\n{sql}")


def _cte_aggregate_sql(
    sql: str, *, cte: str, column: str, dialect: str = "sqlite",
) -> list[str]:
    """Rendered SQL of every aggregate over ``column`` inside the named CTE."""
    parsed = sqlglot.parse_one(sql, dialect=dialect)
    target = next(
        (c for c in parsed.find_all(exp.CTE) if c.alias == cte), None,
    )
    assert target is not None, f"no `{cte}` CTE found.\nSQL:\n{sql}"
    return [
        agg.sql(dialect=dialect)
        for agg in target.find_all(exp.AggFunc)
        if column in agg.sql(dialect=dialect)
    ]


def _hidden_order_alias(sql: str, *, dialect: str = "postgres") -> str:
    """The single outer ORDER BY alias, asserted absent from the projection (Law 2)."""
    names = _outer_order_by_names(sql, dialect=dialect)
    assert len(names) == 1, f"expected exactly one ORDER BY term, got {names}\n{sql}"
    alias = names[0]
    public = _outer_select_columns(sql, dialect=dialect)
    assert alias not in public, (
        f"hidden order target {alias!r} must not be projected.\n"
        f"outer SELECT: {public}\nSQL:\n{sql}"
    )
    return alias


# Fixtures — orders -> customers / suppliers.
async def _save_datasets(storage: YAMLStorage) -> None:
    await storage.save_dataset(SlayerDataset(
        name="customers", sql_table="customers", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
            DatasetField(name="revenue", expression="lifetime_revenue", datatype=DataType.FLOAT),
        ],
    ))
    await storage.save_dataset(SlayerDataset(
        name="suppliers", sql_table="suppliers", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
            DatasetField(name="revenue", expression="supplier_revenue", datatype=DataType.FLOAT),
        ],
    ))
    await storage.save_dataset(SlayerDataset(
        name="orders", sql_table="orders", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="supplier_id", expression="supplier_id", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="fee", expression="fee", datatype=DataType.FLOAT),
        ],
        relationships=[
            DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"]),
            DatasetRelationship(to="suppliers", from_columns=["supplier_id"], to_columns=["id"]),
        ],
    ))


_SEED = """
CREATE TABLE customers (id INTEGER PRIMARY KEY, region TEXT, lifetime_revenue REAL);
CREATE TABLE suppliers (id INTEGER PRIMARY KEY, region TEXT, supplier_revenue REAL);
CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, supplier_id INTEGER,
                     status TEXT, created_at TEXT, amount REAL, fee REAL);
INSERT INTO customers VALUES (100,'West',500.0),(101,'East',700.0);
INSERT INTO suppliers VALUES (200,'West',1000.0),(201,'East',2000.0);
INSERT INTO orders VALUES
    (1,100,200,'paid','2025-01-01',10.0,1.0),
    (2,100,200,'paid','2025-01-02',40.0,2.0),
    (3,101,201,'open','2025-02-01',20.0,4.0),
    (4,101,201,'open','2025-02-02', 5.0,8.0);
"""
# Monthly: Jan amount 50 / count 2, Feb amount 25 / count 2.
#   cumsum(sum(amount)) -> 50, 75;  cumsum(count(id)) -> 2, 4;  sum -> 52, 79 (B2)
# Status: paid 50 / count 2, open 25 / count 2;  sum(amount)/count(id) -> 25.0, 12.5


@pytest.fixture
async def engine(tmp_path):
    """Dry-run engine — SQL shape only, no database needed."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_datasource(
        DatasourceConfig(name="test", type="sqlite", database=":memory:"),
    )
    await _save_datasets(storage)
    return SlayerQueryEngine(storage=storage)


@pytest.fixture
async def exec_engine(tmp_path):
    """On-disk SQLite seeded for execution / ordering / value assertions."""
    db_path = tmp_path / "t.db"
    with transaction(str(db_path)) as conn:
        conn.executescript(_SEED)
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(
        DatasourceConfig(name="test", type="sqlite", database=str(db_path)),
    )
    await _save_datasets(storage)
    return SlayerQueryEngine(storage=storage)


async def _sql(engine: SlayerQueryEngine, query: SlayerQuery) -> str:
    """Render a query, asserting scope closure on the emitted statement."""
    resp = await engine.execute(query, dry_run=True)
    sql = resp.sql or ""
    assert_scope_closed(sql, dialect="sqlite")
    return sql


# Group 1 — entry point: composite ORDER BY strings become expressible.
class TestOrderItemEntryPoint:
    def test_composite_string_yields_placeholder_and_raw_formula(self) -> None:
        item = OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "desc"})
        assert item.ref is None, item.ref
        assert item.raw_expression == "sum(orders.amount) / count(orders.id)", item.raw_expression

    def test_transform_call_string_keeps_funcstyle_placeholder(self) -> None:
        item = OrderItem.model_validate({"field": "change(sum(orders.amount))", "direction": "desc"})
        assert item.ref is None, item.ref
        assert item.raw_expression == "change(sum(orders.amount))"

    def test_arithmetic_over_transform_yields_placeholder(self) -> None:
        item = OrderItem.model_validate({"field": "change(sum(amount)) / 2", "direction": "desc"})
        assert item.ref is None, item.ref
        assert item.raw_expression == "change(sum(amount)) / 2"

    def test_composite_over_declared_aliases_is_an_expression(self) -> None:
        item = OrderItem.model_validate({"field": "rev / cnt", "direction": "desc"})
        assert item.ref is None, item.ref
        assert item.raw_expression == "rev / cnt"

    @pytest.mark.parametrize(("direction", "expected"), [("desc", ["paid", "open"]), ("asc", ["open", "paid"])])
    async def test_composite_over_declared_aliases_sorts(self, exec_engine, direction, expected) -> None:
        resp = await exec_engine.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}, {"metric": "count(orders.*)", "alias": "cnt"}],
            "order": [{"field": "rev / cnt", "direction": direction}],
        }))
        assert [r["orders.status"] for r in resp.data] == expected

    def test_plain_column_and_dotted_ref_unaffected(self) -> None:
        assert OrderItem(field="status").field == "status"
        dotted = OrderItem(field="customers.region").ref
        assert dotted is not None
        assert (dotted.dataset, dotted.name) == ("customers", "region")
        agg = OrderItem.model_validate({"field": "sum(orders.amount)"})
        assert (agg.ref, agg.raw_expression) == (None, "sum(orders.amount)")

    async def test_root_qualified_composite_order_equals_bare(self, exec_engine) -> None:
        def query(order: str) -> SlayerQuery:
            return SlayerQuery(
                population="orders",
                dimensions=[QueryDimension(field="orders.status")],
                metrics=[QueryMetric(metric="sum(orders.amount)")],
                order=[OrderItem.model_validate({"field": order, "direction": "desc"})],
            )

        qualified = await exec_engine.execute(query("sum(orders.amount) / count(orders.id)"))
        bare = await exec_engine.execute(query("sum(orders.amount) / count(orders.id)"))
        assert qualified.sql == bare.sql
        assert qualified.data == bare.data

    async def test_real_column_named_like_placeholder_is_not_hijacked(
        self, tmp_path,
    ) -> None:
        """The sentinel is a marker, not a magic column name."""
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(
            DatasourceConfig(name="test", type="sqlite", database=":memory:"),
        )
        await storage.save_dataset(SlayerDataset(
            name="odd", sql_table="odd", data_source="test",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="_expr_pending", expression="weird_col", datatype=DataType.STRING),
            ],
        ))
        eng = SlayerQueryEngine(storage=storage)
        query = SlayerQuery(
            population="odd",
            dimensions=[QueryDimension(field="odd._expr_pending")],
            distinct_dimension_values=False,
            order=[OrderItem(field="odd._expr_pending", direction="asc")],
        )
        sql = await _sql(eng, query)
        assert "weird_col" in sql, sql

    def test_hand_built_order_item_without_raw_formula_is_not_formula_bound(self) -> None:
        """The sentinel alone is not the discriminator; raw_formula is."""
        item = OrderItem(field="odd._expr_pending", direction="asc")
        assert item.raw_expression is None


# Group 2 — order-only plain transforms materialise, order, and are stripped.
class TestOrderOnlyTransform:
    async def test_rank_order_only_hidden_and_ordered(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders.amount_sum"], sql
        alias = _hidden_order_alias(sql)
        assert "RANK()" in sql.upper(), sql
        assert alias in _emitted_aliases(sql), (
            f"hidden transform {alias!r} must be materialised in a step CTE.\n{sql}"
        )

    @pytest.mark.parametrize("formula", ["cumsum(sum(orders.amount))", "lag(sum(orders.amount))", "lead(sum(orders.amount))"])
    async def test_time_ordered_transforms_order_only(self, engine, formula: str) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem(field=formula, direction="desc")],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "orders.amount_sum"], sql
        _hidden_order_alias(sql)

    async def test_ntile_order_only(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "ntile(sum(orders.amount), n=4)", "direction": "asc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders.amount_sum"], sql
        _hidden_order_alias(sql)
        assert "NTILE" in sql.upper(), sql

    async def test_order_only_transform_alongside_declared_transform(self, engine) -> None:
        """The order-only transform joins the chain as another hidden step column."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="cumsum(sum(orders.amount))", alias="cs")],
            order=[OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "cs"], sql
        _hidden_order_alias(sql)

    async def test_order_only_transform_with_limit_and_offset(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"})],
            limit=2, offset=1,
        )
        sql = await _sql(engine, query)
        outermost = _outermost_select(sql)
        assert outermost.args.get("limit") is not None, sql
        assert outermost.args.get("offset") is not None, sql
        _hidden_order_alias(sql)

    async def test_order_only_transform_with_post_filter(self, engine) -> None:
        """The order-only transform's alias must survive the POST-filter wrap."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="cumsum(sum(orders.amount))", alias="cs")],
            filters=["cs > 5"],
            order=[OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "cs"], sql
        _hidden_order_alias(sql)


# Group 3 — change / change_pct: arithmetic-wrapped transforms. Stage 8 dropped
# these ORDER BY clauses entirely (top-level ArithmeticKey interned no slot).
class TestOrderOnlyChangeFamily:
    @pytest.mark.parametrize("formula", ["change(sum(orders.amount))", "change_pct(sum(orders.amount))"])
    async def test_change_family_order_only_emits_order_by(self, engine, formula: str) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem(field=formula, direction="desc")],
        )
        sql = await _sql(engine, query)
        assert _outer_order_by_names(sql), (
            f"ORDER BY must be emitted, not silently dropped.\nSQL:\n{sql}"
        )
        assert _outer_select_columns(sql) == ["orders.created_at", "orders.amount_sum"], sql
        alias = _hidden_order_alias(sql)
        assert alias in _emitted_aliases(sql), (
            f"the arithmetic wrapper {alias!r} needs its own materialised "
            f"column, not just its time_shift operand.\nSQL:\n{sql}"
        )

    async def test_change_family_emits_shift_join(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "change(sum(orders.amount))", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert "shifted_" in sql, sql
        assert "sjoin_" in sql, sql

    async def test_arithmetic_over_transform_order_only(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "cumsum(sum(orders.amount)) / 2", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "orders.amount_sum"], sql
        _hidden_order_alias(sql)


# Group 4 — order-only composites / scalar calls, no transform layers.
# Materialised as a hidden base-SELECT column, trimmed by the outer wrap (D4).
class TestOrderOnlyCompositeLocal:
    async def test_composite_arithmetic_order_only(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        alias = _hidden_order_alias(sql)
        assert alias in _emitted_aliases(sql), (
            f"the composite must be materialised (D4), not inlined.\n{sql}"
        )

    async def test_scalar_call_order_only(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "abs(sum(orders.amount))", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        _hidden_order_alias(sql)
        assert "ABS(" in sql.upper(), sql

    async def test_composite_operands_are_not_projected(self, engine) -> None:
        """Neither operand may leak into the public projection (Law 2)."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem(field="sum(orders.amount) / sum(orders.fee)", direction="desc")],
        )
        sql = await _sql(engine, query)
        public = _outer_select_columns(sql)
        assert public == ["orders.status", "orders._count"], sql
        assert not any("amount_sum" in c or "fee_sum" in c for c in public), public

    async def test_composite_order_with_limit(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "desc"})],
            limit=1,
        )
        sql = await _sql(engine, query)
        assert _outermost_select(sql).args.get("limit") is not None, sql
        _hidden_order_alias(sql)


# Group 5 — composites whose operands cross a relationship. A cross-dataset operand lives
# in a ``_cm_`` CTE, so the composite must be owned by the combined SELECT.
class TestOrderOnlyCompositeCrossModel:
    async def test_local_over_cross_model_order_only(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / sum(customers.revenue)", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        assert _outer_order_by_sql(sql), f"ORDER BY must be emitted.\n{sql}"
        assert "_cm_" in sql, sql

    async def test_cross_model_over_local_order_only(self, engine) -> None:
        """Reversed operand order — routing must not depend on which side is remote."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(customers.revenue) / sum(orders.amount)", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        assert _outer_order_by_sql(sql), f"ORDER BY must be emitted.\n{sql}"

    async def test_two_remote_models_in_one_order_composite(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({
                "field": "sum(customers.revenue) / sum(suppliers.revenue)",
                "direction": "desc",
            })],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        assert sql.count("_cm_orders__customers__revenue_sum") >= 1, sql
        assert sql.count("_cm_orders__suppliers__revenue_sum") >= 1, sql

    async def test_scalar_call_wrapping_cross_model_order_only(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "abs(sum(customers.revenue))", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        assert _outer_order_by_sql(sql), f"ORDER BY must be emitted.\n{sql}"

    async def test_transform_over_cross_model_aggregate_order_only(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "cumsum(sum(customers.revenue))", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "orders.amount_sum"], sql
        _hidden_order_alias(sql)


# Group 6 — hidden-alias uniqueness (B2). Uniqueness is a plan property: a hidden
# slot whose canonical name is taken gets a numeric suffix at intern time.
class TestHiddenAliasUniqueness:
    async def test_two_hidden_cumsums_get_distinct_aliases(self, engine) -> None:
        """B2 repro. Both hidden slots canonicalise to ``_cumsum_inner``."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="cumsum(sum(orders.amount)) + cumsum(count(orders.id))", alias="both")],
        )
        sql = await _sql(engine, query)
        assert not _duplicate_select_aliases(sql), (
            f"duplicate alias within one SELECT — the composite would resolve "
            f"both operands to the same column.\nSQL:\n{sql}"
        )
        idents = _all_quoted_idents(sql)
        assert "orders._cumsum_inner" in idents, sql
        assert "orders._cumsum_inner_2" in idents, sql

    @pytest.mark.parametrize("op", ["rank", "lag", "lead"])
    async def test_two_hidden_transforms_same_op_distinct_aliases(self, engine, op: str) -> None:
        kw = ", direction='desc'" if op == "rank" else ""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(
                metric=f"{op}(sum(orders.amount){kw}) + {op}(count(orders.id){kw})", alias="both",
            )],
        )
        sql = await _sql(engine, query)
        assert not _duplicate_select_aliases(sql), sql

    async def test_two_order_items_same_transform_op(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[
                OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"}),
                OrderItem.model_validate({"field": "rank(sum(orders.fee), direction='desc')", "direction": "asc"}),
            ],
        )
        sql = await _sql(engine, query)
        assert not _duplicate_select_aliases(sql), sql
        names = _outer_order_by_names(sql)
        assert len(names) == 2, (
            f"both order targets must survive: {names}\n{sql}"
        )
        assert len(set(names)) == 2, (
            f"the two order targets must use distinct aliases: {names}\n{sql}"
        )

    async def test_two_hidden_composites_same_op(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[
                OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "desc"}),
                OrderItem.model_validate({"field": "sum(orders.fee) / count(orders.id)", "direction": "asc"}),
            ],
        )
        sql = await _sql(engine, query)
        assert not _duplicate_select_aliases(sql), sql
        names = _outer_order_by_names(sql)
        assert len(set(names)) == 2, f"{names}\n{sql}"

    async def test_two_hidden_time_shifts_stay_distinct(self, engine) -> None:
        """The time_shift emitter's own allocation must keep working too."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[
                QueryMetric(metric="time_shift(sum(orders.amount), 1)", alias="s1"),
                QueryMetric(metric="time_shift(sum(orders.amount), 2)", alias="s2"),
            ],
        )
        sql = await _sql(engine, query)
        assert not _duplicate_select_aliases(sql), sql

    async def test_user_measure_named_like_a_hidden_slot(self, engine) -> None:
        """Public names are authoritative; the hidden slot must yield."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[
                QueryMetric(metric="cumsum(sum(orders.amount)) + 1", alias="shifted"),
                QueryMetric(metric="count(orders.id)", alias="_cumsum_inner"),
            ],
        )
        sql = await _sql(engine, query)
        assert not _duplicate_select_aliases(sql), (
            f"a user metric named _cumsum_inner must not collide with the "
            f"hidden transform slot.\nSQL:\n{sql}"
        )
        assert "_cumsum_inner" in _outer_select_columns(sql), sql

    async def test_user_measure_named_like_hidden_slot_declared_first(self, engine) -> None:
        """Reversed declaration order — must not depend on intern order."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[
                QueryMetric(metric="count(orders.id)", alias="_cumsum_inner"),
                QueryMetric(metric="cumsum(sum(orders.amount)) + 1", alias="shifted"),
            ],
        )
        sql = await _sql(engine, query)
        assert not _duplicate_select_aliases(sql), sql
        assert "_cumsum_inner" in _outer_select_columns(sql), sql

    async def test_public_names_are_never_renamed(self, engine) -> None:
        """A user-declared name is the result-key contract; it survives verbatim."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[
                QueryMetric(metric="cumsum(sum(orders.amount))", alias="c1"),
                QueryMetric(metric="cumsum(count(orders.id))", alias="c2"),
            ],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "c1", "c2"], sql


# Group 7 — windowed ORDER BY targets (S-a top-level, S-b inside a composite).
class TestWindowedOrderOnly:
    async def test_order_only_windowed_builds_wm_cte(self, engine) -> None:
        """B1 repro — a plain SUM here would silently drop the 90-day window."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        # Windowed producers render under uniform ``_cm_`` naming.
        assert "_cm_" in sql, (
            f"an order-only windowed metric needs its own _cm_ range-join CTE "
            f"— a plain SUM silently drops the window.\nSQL:\n{sql}"
        )
        assert "_w_time" in sql, sql
        assert "_src" in sql, sql
        assert _outer_select_columns(sql) == ["orders.created_at", "orders.id_count"], (
            f"the hidden windowed value must be trimmed from the projection.\n{sql}"
        )
        assert _outer_order_by_sql(sql), f"ORDER BY must be emitted.\n{sql}"

    async def test_order_only_windowed_is_cte_qualified_in_order_by(self, engine) -> None:
        """Trimmed from the projection, so the ORDER BY term must be CTE-qualified."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        terms = _outer_order_by_sql(sql)
        assert len(terms) == 1, terms
        assert terms[0].startswith("_cm_"), (
            f"hidden windowed order term must be CTE-qualified: {terms}\n{sql}"
        )

    async def test_windowed_inside_order_only_composite(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d') / count(orders.id)", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert "_cm_" in sql, sql
        assert _outer_select_columns(sql) == ["orders.created_at", "orders.id_count"], (
            f"nothing from the order-only composite may leak into the "
            f"projection.\n{sql}"
        )
        terms = _outer_order_by_sql(sql)
        assert len(terms) == 1, f"{terms}\n{sql}"
        # Load-bearing: the operand must resolve to the ``_cm_`` CTE column, not a
        # plain ``_base`` aggregate sitting beside an unused ``_cm_`` CTE (B1).
        assert "_cm_" in terms[0], (
            f"the composite must read the ROLLING value from its _cm_ CTE, "
            f"not a plain aggregate.\nORDER BY: {terms[0]}\nSQL:\n{sql}"
        )
        # ... and no plain aggregate may be materialised for it in ``_base``.
        base_sums = _cte_aggregate_sql(sql, cte="_base", column="amount")
        assert not base_sums, (
            f"a plain SUM of the windowed column must not be emitted in "
            f"_base.\ngot: {base_sums}\nSQL:\n{sql}"
        )

    async def test_hidden_and_public_windowed_in_one_query(self, engine) -> None:
        """Declared + different order-only windowed: two CTEs, one trimmed."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="w90")],
            order=[OrderItem.model_validate({"field": "sum(orders.fee, window='30d')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "w90"], sql
        assert len(re.findall(r"_cm_\w+ AS \(", sql)) == 2, sql

    async def test_declared_windowed_also_used_as_order_target_stays_public(
        self, engine,
    ) -> None:
        """A windowed key declared AND ordered on stays public, not reclassified hidden."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="w90")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "w90"], sql
        assert len(re.findall(r"_cm_\w+ AS \(", sql)) == 1, sql
        assert _outer_order_by_names(sql) == ["w90"], sql

    async def test_c13_two_aliases_for_one_windowed_key_plus_order(self, engine) -> None:
        """One windowed value under two names: both project; order must not collapse them."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[
                QueryMetric(metric="sum(orders.amount, window='90d')", alias="wa"),
                QueryMetric(metric="sum(orders.amount, window='90d')", alias="wb"),
            ],
            order=[OrderItem(field="wa", direction="desc")],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.created_at", "wa", "wb"], sql
        assert len(re.findall(r"_cm_\w+ AS \(", sql)) == 1, sql

    async def test_order_only_windowed_with_grain_dimension(self, engine) -> None:
        """A hidden order target must not change the projected-row-slot grain."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert "_w_dim_0" in sql, f"the status grain must reach _src.\n{sql}"
        assert _outer_select_columns(sql) == [
            "orders.status", "orders.created_at", "orders.id_count",
        ], sql

    async def test_order_only_windowed_inherits_row_filters_but_not_date_range(
        self, engine,
    ) -> None:
        """``_src`` inherits row filters but not date_range — the window reaches earlier rows."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity="month",
                date_range=["2025-02-01", "2025-02-28"],
            )],
            metrics=[QueryMetric(metric="count(orders.id)")],
            filters=["orders.status = 'paid'"],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        src = _src_subquery_sql(sql)
        assert "status" in src, f"row filter must reach _src.\n{src}\nSQL:\n{sql}"
        assert "2025-02-01" not in src, (
            f"date_range must NOT reach _src.\n{src}\nSQL:\n{sql}"
        )
        # Control: the date_range IS applied, just not inside ``_src``.
        assert "2025-02-01" in sql, sql

    async def test_order_only_windowed_with_limit(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
            limit=1,
        )
        sql = await _sql(engine, query)
        assert "LIMIT 1" in sql, sql

    async def test_post_filter_and_order_on_same_windowed_key(self, engine) -> None:
        """The order target reuses the filter's plan rather than minting a second."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="w90")],
            filters=["w90 > 0"],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert len(re.findall(r"_cm_\w+ AS \(", sql)) == 1, sql


class TestWindowedStillGuarded:
    """Boundaries: composite windowed in ``metrics``, windowed/transform combos."""

    async def test_windowed_in_declared_composite_measure_still_raises(self, engine) -> None:
        # Guard lifted: this now renders (scope-closed, no ``__regroup__`` leak),
        # despite the legacy "still_raises" name.
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d') / count(orders.id)", alias="x")],
        )
        sql = await _sql(engine, query)
        assert_scope_closed(sql, dialect="sqlite")
        assert "__regroup__" not in sql

    async def test_transform_over_windowed_order_target_still_raises(self, engine) -> None:
        # Guard lifted: transform over a LOCAL windowed order target now renders;
        # cross-dataset windowed is still guarded below.
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "cumsum(sum(orders.amount, window='90d'))", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert_scope_closed(sql, dialect="sqlite")
        assert "__regroup__" not in sql

    async def test_cross_model_windowed_order_target_still_raises(self, engine) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "sum(customers.revenue, window='90d')", "direction": "desc"})],
            to_many_handling="broadcast",
        )
        with pytest.raises(ValueError) as ei:
            await _sql(engine, query)
        # Cross-dataset windowed stays guarded — the host TD is not attributable
        # from the target root, so the producer refuses the window.
        assert "The windowed aggregate" in str(ei.value), ei.value
        assert "attributable from" in str(ei.value), ei.value

    async def test_non_sum_avg_windowed_order_target_still_raises(self, engine) -> None:
        # Lifted: a local non-sum/avg windowed order target now renders
        # (cross-dataset windowed stays guarded above).
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "max(orders.amount, window='90d')", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert_scope_closed(sql, dialect="sqlite")
        assert "__regroup__" not in sql


# Group 8 — widening the hidden-order branch must not cross its boundaries: some
# shapes keep raising; newly-resolved ones must not change grain.
class TestStillGuarded:
    async def test_joined_row_column_order_resolves_host_rooted(
        self, engine,
    ) -> None:
        """A host-rooted CTE sort key must not change grain or reach the projection."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem(field="customers.region", direction="desc")],
        )
        sql = await _sql(engine, query)
        parsed = _outermost_select(sql, dialect="sqlite")
        assert [e.alias_or_name for e in parsed.expressions] == [
            "orders.status", "orders._count",
        ], sql
        # Grain unchanged: the base CTE still groups on the query dim only.
        base_cte = next(
            (c.this for c in sqlglot.parse_one(sql, dialect="sqlite").find_all(exp.CTE)
             if c.alias == "_base"), None,
        )
        assert base_cte is not None, f"expected a `_base` CTE.\nSQL:\n{sql}"
        group = base_cte.args.get("group")
        assert group is not None, f"`_base` has no GROUP BY.\nSQL:\n{sql}"
        assert [g.name for g in group.expressions] == ["status"], (
            f"base GROUP BY grain widened past the query dims.\nSQL:\n{sql}"
        )

    async def test_ungrouped_row_column_still_splits(self, engine) -> None:
        """The split-emission path must be untouched."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            distinct_dimension_values=False,
            order=[OrderItem(field="orders.created_at", direction="asc")],
        )
        sql = await _sql(engine, query)
        parsed = _outermost_select(sql, dialect="sqlite")
        order = parsed.args.get("order")
        assert order is not None, sql
        col = order.expressions[0].this
        assert isinstance(col, exp.Column), sql
        assert col.table == "orders", sql

    async def test_in_predicate_order_expression_slots(self, engine) -> None:
        """A top-level ``IN`` over an aggregate orders through a hidden slot."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) in (1, 2)", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        _hidden_order_alias(sql)

    async def test_comparison_composite_order_still_works(self, engine) -> None:
        """Control: a boolean composite that DOES slot must keep working (guard not over-broad)."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) > 1 and sum(orders.amount) < 500", "direction": "desc"})],
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        _hidden_order_alias(sql)

    @pytest.mark.parametrize(("formula", "error"), [
        ("coalesce(sum(orders.amount), orders.id)", _ROW_OPERAND_REJECTED),  # scalar call with a row-field arg
        # ... and a time-dimension arg, whose mismatched branch types are reported first
        ("coalesce(sum(orders.amount), orders.created_at)", ScalarOperandTypeError),
    ])
    async def test_scalar_call_with_row_operand_raises_not_stringified(
        self, engine, formula: str, error: type[Exception],
    ) -> None:
        """A row-field operand inside a scalar call must raise, not be stringified."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem(field=formula, direction="desc")],
        )
        with pytest.raises(error):
            await _sql(engine, query)

    async def test_arithmetic_with_row_operand_raises(self, engine) -> None:
        """The arithmetic sibling of the case above; pinned so the two cannot drift apart."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / orders.id", "direction": "desc"})],
        )
        with pytest.raises(_ROW_OPERAND_REJECTED):
            await _sql(engine, query)

    def test_hidden_order_branch_rejects_unlisted_slot_kinds(self) -> None:
        """The hidden-ORDER-BY branch must dispatch on an explicit key-kind set,
        not on "any hidden slot with a materialised alias" — driven here with a
        hidden ROW slot carrying an alias, which must still be rejected."""

        slot = ValueSlot(type=DataType.INTEGER,
            id="s0",
            key=FieldKey(path=(), leaf="status"),
            declared_name="status",
            hidden=True,
            phase=Phase.ROW,
            stage=Stage(kind=StageKind.BASE),
        )
        planned = PlannedQuery(
            source_relation="orders",
            row_slots=[slot],
            order=[OrderEntry(
                slot_id="s0", direction="asc", phase=Phase.ROW,
            )],
        )
        # Built outside the raises block so only the call under test can throw.
        generator = SQLGenerator(dialect="sqlite")
        select = exp.Select()
        with pytest.raises(NotImplementedError) as ei:
            generator._apply_planned_order_limit(
                select=select,
                planned_query=planned,
                source_relation="orders",
                slots_by_id={"s0": slot},
                source_dataset=None,
                bundle=None,
                aliases_by_slot_id={"s0": ["orders.status"]},
            )
        assert "hidden slot" in str(ei.value), ei.value

    async def test_local_aggregate_order_only_unchanged(self, engine) -> None:
        """The hidden-aggregate contract must be untouched."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount)", "direction": "desc"})],
            limit=3,
        )
        sql = await _sql(engine, query)
        assert _outer_select_columns(sql) == ["orders.status", "orders._count"], sql
        assert _outer_order_by_names(sql) == ["orders.amount_sum"], sql


# Group 9 — dialect coverage. Quoting differs (MySQL backticks), so a
# string-built alias would silently degrade to a literal.
class TestDialectEmission:
    @pytest.mark.parametrize(
        "ds_type,dialect", [
            ("postgres", "postgres"), ("mysql", "mysql"),
            ("duckdb", "duckdb"), ("clickhouse", "clickhouse"),
        ],
    )
    async def test_order_only_transform_quotes_per_dialect(
        self, tmp_path, ds_type: str, dialect: str,
    ) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(
            DatasourceConfig(name="test", type=ds_type, database="db", host="h"),
        )
        await _save_datasets(storage)
        eng = SlayerQueryEngine(storage=storage)
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"})],
        )
        resp = await eng.execute(query, dry_run=True)
        sql = resp.sql or ""
        quote = "`" if dialect == "mysql" else '"'
        assert f"{quote}orders.status{quote}" in sql, sql
        parsed = sqlglot.parse_one(sql, dialect=dialect)
        assert parsed.args.get("order") is not None, sql

    @pytest.mark.parametrize(
        "ds_type,dialect", [("postgres", "postgres"), ("duckdb", "duckdb")],
    )
    async def test_order_only_composite_quotes_per_dialect(
        self, tmp_path, ds_type: str, dialect: str,
    ) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(
            DatasourceConfig(name="test", type=ds_type, database="db", host="h"),
        )
        await _save_datasets(storage)
        eng = SlayerQueryEngine(storage=storage)
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "desc"})],
        )
        resp = await eng.execute(query, dry_run=True)
        sql = resp.sql or ""
        assert_scope_closed(sql, dialect=dialect)
        assert _outer_select_columns(sql, dialect=dialect) == [
            "orders.status", "orders._count",
        ], sql


# Group 10 — execution. Both bugs emitted valid SQL but wrong numbers, which
# only value assertions catch.
class TestExecution:
    async def test_hidden_transform_collision_computes_correct_values(
        self, exec_engine,
    ) -> None:
        """B2 regression. Jan 50+2->52, Feb 75+4->79; colliding aliases gave 100/150."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="cumsum(sum(orders.amount)) + cumsum(count(orders.id))", alias="both")],
        )
        resp = await exec_engine.execute(query)
        values = [float(r["both"]) for r in resp.data]
        assert values == [52.0, 79.0], f"rows: {resp.data}"

    async def test_top_n_by_order_only_transform(self, exec_engine) -> None:
        """rank DESC puts open first — the inverse of ordering by amount, proving
        the transform (not its operand) drives the sort."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"})],
        )
        resp = await exec_engine.execute(query)
        assert [r["orders.status"] for r in resp.data] == ["open", "paid"], resp.data

    async def test_top_n_by_order_only_composite(self, exec_engine) -> None:
        """paid: 50/2 = 25.0   open: 25/2 = 12.5 -> paid first on DESC."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "desc"})],
        )
        resp = await exec_engine.execute(query)
        assert [r["orders.status"] for r in resp.data] == ["paid", "open"], resp.data

    async def test_composite_order_direction_is_honoured(self, exec_engine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "asc"})],
        )
        resp = await exec_engine.execute(query)
        assert [r["orders.status"] for r in resp.data] == ["open", "paid"], resp.data

    async def test_order_only_change_orders_by_the_delta(self, exec_engine: SlayerQueryEngine) -> None:
        """change(sum(amount)): Jan delta NULL, Feb -25. NULLs sort last on every
        dialect, so Feb leads both directions; the sum(amount) control leads with
        Jan, proving the sort runs and reads the asked-for term."""
        def _months(rows) -> list[str]:
            return [str(r["orders.created_at"])[:7] for r in rows]

        def _query(order: OrderItem) -> SlayerQuery:
            return SlayerQuery(
                population="orders",
                time_dimensions=_MONTH,
                metrics=[QueryMetric(metric="sum(orders.amount)")],
                order=[order],
            )

        resp_desc = await exec_engine.execute(
            _query(OrderItem.model_validate({"field": "change(sum(orders.amount))", "direction": "desc"})),
        )
        assert _months(resp_desc.data) == ["2025-02", "2025-01"], resp_desc.data

        resp_asc = await exec_engine.execute(
            _query(OrderItem.model_validate({"field": "change(sum(orders.amount))", "direction": "asc"})),
        )
        assert _months(resp_asc.data) == ["2025-02", "2025-01"], resp_asc.data
        assert set(resp_asc.columns) == {"orders.created_at", "orders.amount_sum"}

        resp_control = await exec_engine.execute(
            _query(OrderItem(field="orders.amount_sum", direction="desc")),
        )
        assert _months(resp_control.data) == ["2025-01", "2025-02"], (
            resp_control.data
        )

    async def test_hidden_order_slots_stripped_from_response(self, exec_engine: SlayerQueryEngine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "desc"})],
        )
        resp = await exec_engine.execute(query)
        assert resp.columns == ["orders.status", "orders._count"], resp.columns
        for row in resp.data:
            assert set(row) == {"orders.status", "orders._count"}, row
        # attributes only carries fields with display metadata, so assert absence.
        keys = set(resp.attributes.dimensions) | set(resp.attributes.metrics)
        assert not any("amount_sum" in k or "id_count" in k for k in keys), keys
        assert keys <= {"orders.status", "orders._count"}, keys

    async def test_hidden_transform_order_slot_stripped_from_response(
        self, exec_engine: SlayerQueryEngine,
    ) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            order=[OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"})],
        )
        resp = await exec_engine.execute(query)
        assert resp.columns == ["orders.status", "orders.amount_sum"], resp.columns
        assert all("rank" not in k for row in resp.data for k in row), resp.data

    async def test_order_only_windowed_executes_and_is_stripped(
        self, exec_engine: SlayerQueryEngine,
    ) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        resp = await exec_engine.execute(query)
        assert resp.columns == ["orders.created_at", "orders.id_count"], resp.columns
        assert len(resp.data) == 2, resp.data


# Group 11 — multi-stage: the same shapes inside a downstream StageSchema.
class TestMultiStage:
    async def test_downstream_stage_order_only_composite(self, exec_engine: SlayerQueryEngine) -> None:
        inner = SlayerQuery(
            name="s1",
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="amt"),
                QueryMetric(metric="count(orders.*)", alias="cnt"),
            ],
        )
        outer = SlayerQuery(
            population="s1",
            dimensions=[QueryDimension(field="s1.status")],
            metrics=[QueryMetric(metric="sum(s1.amt)", alias="total")],
            order=[OrderItem.model_validate({"field": "sum(s1.amt) / sum(s1.cnt)", "direction": "desc"})],
        )
        resp = await exec_engine.execute(query=[inner, outer])
        assert resp.columns == ["s1.status", "total"], resp.columns
        assert [r["s1.status"] for r in resp.data] == ["paid", "open"], resp.data

    async def test_downstream_stage_order_only_transform(self, exec_engine: SlayerQueryEngine) -> None:
        inner = SlayerQuery(
            name="s1",
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="amt")],
        )
        outer = SlayerQuery(
            population="s1",
            dimensions=[QueryDimension(field="s1.status")],
            metrics=[QueryMetric(metric="sum(s1.amt)", alias="total")],
            order=[OrderItem.model_validate({"field": "rank(sum(s1.amt), direction='desc')", "direction": "desc"})],
        )
        resp = await exec_engine.execute(query=[inner, outer])
        assert resp.columns == ["s1.status", "total"], resp.columns
        assert [r["s1.status"] for r in resp.data] == ["open", "paid"], resp.data

    async def test_downstream_stage_schema_excludes_hidden_order_slot(
        self, exec_engine: SlayerQueryEngine,
    ) -> None:
        """A hidden inner-stage order slot must not surface in the stage schema."""
        inner = SlayerQuery(
            name="s1",
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)", alias="cnt")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount) / count(orders.id)", "direction": "desc"})],
        )
        outer = SlayerQuery(
            population="s1",
            dimensions=[QueryDimension(field="s1.status")],
            metrics=[QueryMetric(metric="sum(s1.cnt)", alias="total")],
        )
        resp = await exec_engine.execute(query=[inner, outer])
        assert resp.columns == ["s1.status", "total"], resp.columns

    async def test_hidden_windowed_order_slot_absent_from_stage_schema(
        self, exec_engine: SlayerQueryEngine,
    ) -> None:
        """Law 2, windowed: an inner-stage order-only windowed target is not a stage column."""
        inner = SlayerQuery(
            name="s1",
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)", alias="n")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        outer = SlayerQuery(
            population="s1",
            metrics=[QueryMetric(metric="sum(s1.n)", alias="total")],
        )
        resp = await exec_engine.execute(query=[inner, outer])
        assert resp.columns == ["total"], resp.columns
        assert int(resp.data[0]["total"]) == 4, resp.data

    async def test_outer_stage_cannot_bind_hidden_windowed_order_slot(
        self, exec_engine,
    ) -> None:
        """Complement: a downstream reference to the hidden windowed column fails to resolve."""
        inner = SlayerQuery(
            name="s1",
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(metric="count(orders.id)", alias="n")],
            order=[OrderItem.model_validate({"field": "sum(orders.amount, window='90d')", "direction": "desc"})],
        )
        outer = SlayerQuery(
            population="s1",
            metrics=[QueryMetric(metric="sum(s1.amount_sum_window_90d)", alias="leaked")],
        )
        with pytest.raises(UnknownReferenceError) as ei:
            await exec_engine.execute(query=[inner, outer])
        # The error names the stage's real columns — the hidden slot is absent.
        assert "amount_sum_window_90d" in str(ei.value), ei.value

    async def test_hidden_alias_rename_does_not_leak_into_stage_schema(
        self, exec_engine: SlayerQueryEngine,
    ) -> None:
        """Plan-time hidden renaming must not reach the downstream binding surface."""
        inner = SlayerQuery(
            name="s1",
            population="orders",
            time_dimensions=_MONTH,
            metrics=[QueryMetric(
                metric="cumsum(sum(orders.amount)) + cumsum(count(orders.id))", alias="both",
            )],
        )
        outer = SlayerQuery(
            population="s1",
            metrics=[QueryMetric(metric="max(s1.both)", alias="peak")],
        )
        resp = await exec_engine.execute(query=[inner, outer])
        assert resp.columns == ["peak"], resp.columns
        assert float(resp.data[0]["peak"]) == 79.0, resp.data


# Group 9 — two pins superseded by Phase 1, inverted here (not deleted) so the
# supersession stays visible and neither contract can silently regress.
class TestSupersededByDev1703Phase1:
    async def test_grouped_row_column_order_max_wraps(self, exec_engine: SlayerQueryEngine) -> None:
        """Phase 1 replaced the rejection: a grouped LOCAL row field orders on a
        hidden ``<col>:max``. Seed: paid max = 2025-01-02, open = 2025-02-02, so
        DESC puts open first; a no-op sort would scramble that."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            metrics=[QueryMetric(metric="count(orders.*)")],
            order=[OrderItem(field="orders.created_at", direction="desc")],
        )
        resp = await exec_engine.execute(query)
        assert [r["orders.status"] for r in resp.data] == ["open", "paid"], resp.data
        # The sort key is hidden: it orders, but never surfaces as a column.
        assert resp.columns == ["orders.status", "orders._count"], resp.columns

    async def test_order_only_transform_in_raw_rows_mode_rejected(
        self, engine,
    ) -> None:
        """Raw-rows mode rejects a metric-referencing order target: the inner
        aggregate induces a GROUP BY, so a 4-row table came back with 2 rows."""
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.status")],
            distinct_dimension_values=False,
            order=[OrderItem.model_validate({"field": "rank(sum(orders.amount), direction='desc')", "direction": "desc"})],
        )
        with pytest.raises(DistinctDimensionValuesError) as ei:
            await _sql(engine, query)
        assert "rank(sum(orders.amount), direction='desc')" in str(ei.value), ei.value
