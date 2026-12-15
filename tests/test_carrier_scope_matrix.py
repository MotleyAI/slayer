"""Carrier × scope acceptance matrix.

* **Layer 1 — invariant sweep** (``TestScopeClosureInvariant``): every
  currently-passing (carrier, scope) combination emits scope-closed SQL. Each
  cell first asserts a *structural marker* proving the intended scope/carrier
  shape was actually exercised (guards against a fixture silently degrading to a
  plain ``_base``), then asserts ``assert_scope_closed`` passes.
* **Layer 2 — scope pins** (``TestScopeDefectPins``): scopes with no other
  passing representative, asserting their intended shape.

Plus the two flagged semantic pins — **F1** (1:N crossing aggregates keep
multiply-per-match) and **F4** (a host-local filter semi-joins into the scalar
cross-dataset CTE) — as SQL-shape assertions here; their executed-value
counterparts live in ``tests/integration/test_integration_duckdb.py``. And the
**RLS × isolation-CTE** cells, which exercise the validator's post-RLS
``allow_rls_correlation`` allowlist against the session-policy transform.

Carriers exercised: aggregate source (FieldKey / FieldSqlKey), explicit-time
positional arg, ``DatasetField.filter``, derived + time dimensions, WHERE filters
(typed + Mode-A), dataset filters, order refs. Scopes: host base ``_base``,
first/last ranked subquery, forward ``_cm_*`` CTE, ``time_shift`` CTE, windowed
producer CTE. ``_fm_``/``_wm_`` legacy scope shapes get direct validator
coverage in ``tests/test_scope_check.py`` (hand-written SQL).
"""

from __future__ import annotations

import re

import pytest
import sqlglot

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.policy import (
    ColumnFilterRuleset,
    JoinFilterRule,
    JoinFilterRuleset,
    SessionPolicy,
)
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.sql.dialects import get_dialect
from slayer.sql.scope_check import assert_scope_closed
from slayer.sql.session_policy import apply_session_policy
from tests._engine_helpers import _engine_generate
from tests._trusted import trusting, trusting_all

_ALWAYS = lambda *_args, **_kw: True  # noqa: E731 — RLS has_column probe stub


# --------------------------------------------------------------------------- #
# Dataset builders — the orders → customers → regions chain.
# --------------------------------------------------------------------------- #
def _regions() -> SlayerDataset:
    return SlayerDataset(
        name="regions", sql_table="regions", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="population", expression="population", datatype=DataType.FLOAT),
        ],
    )


def _customers(extra=None) -> SlayerDataset:
    cols = [
        DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
        DatasetField(name="region_id", expression="region_id", datatype=DataType.FLOAT),
        DatasetField(name="balance", expression="balance", datatype=DataType.FLOAT),
    ]
    cols += extra or []
    return SlayerDataset(
        name="customers", sql_table="customers", data_source="test", fields=cols,
        relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
    )


def _orders(*, extra=None, filters=None) -> SlayerDataset:
    cols = [
        DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
        DatasetField(name="status", expression="status", datatype=DataType.STRING),
        DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
        DatasetField(name="ordered_at", expression="ordered_at", datatype=DataType.DATETIME),
        DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
        DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        DatasetField(name="balance", expression="balance", datatype=DataType.FLOAT),
    ]
    cols += extra or []
    return SlayerDataset(
        name="orders", sql_table="orders", data_source="test",
        default_time_dimension="created_at", fields=cols,
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
        filters=filters or [],
    )


async def _gen(query, dataset, *, extra_datasets=None, dialect="postgres") -> str:
    # These pins describe the inline-join lowering of trusted hops.
    return await _engine_generate(
        query=query, dataset=trusting(dataset), extra_datasets=trusting_all(extra_datasets or []), dialect=dialect,
    )


def _cte_body(sql: str, cte_name_pattern: str) -> str:
    """Balanced-paren extraction of a single CTE body (local copy of the
    ``test_sql_generator`` helper so this module stays self-contained)."""
    m = re.search(rf"({cte_name_pattern})\s+AS\s*\(", sql)
    assert m, f"No CTE matching {cte_name_pattern!r} in:\n{sql}"
    start = sql.index("(", m.start()) + 1
    depth, i = 1, start
    while i < len(sql):
        if sql[i] == "(":
            depth += 1
        elif sql[i] == ")":
            depth -= 1
            if depth == 0:
                return sql[start:i]
        i += 1
    raise AssertionError(f"Unbalanced parens for CTE {m.group(1)!r}:\n{sql}")


# --------------------------------------------------------------------------- #
# Layer 1 — invariant sweep: currently-passing combos emit scope-closed SQL.
# Each cell asserts (structural marker exercised) THEN (assert_scope_closed).
# --------------------------------------------------------------------------- #
class TestScopeClosureInvariant:
    async def test_host_base_agg_source_columnkey(self) -> None:
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            dimensions=[QueryDimension(field="orders.status")],
        )
        sql = await _gen(query, _orders())
        assert "GROUP BY" in sql
        assert "_cm_" not in sql  # host base scope
        assert_scope_closed(sql)

    async def test_host_base_where_filter_typed(self) -> None:
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            filters=["orders.amount > 100"],
        )
        sql = await _gen(query, _orders())
        assert "WHERE" in sql
        assert_scope_closed(sql)

    async def test_host_base_where_filter_mode_a_crosses_join(self) -> None:
        # A Mode-A WHERE filter that crosses the orders→customers relationship pulls the
        # LEFT JOIN into the host base scope; still closed.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(orders.amount)")],
            filters=["customers.region_id > 0"],
        )
        sql = await _gen(query, _orders(), extra_datasets=[_customers(), _regions()])
        assert "LEFT JOIN customers" in sql
        assert_scope_closed(sql)

    async def test_host_base_model_filter(self) -> None:
        query = SlayerQuery(
            population="orders", metrics=[QueryMetric(metric="sum(orders.amount)")],
        )
        sql = await _gen(query, _orders(filters=["amount > 0"]))
        assert "WHERE" in sql
        assert_scope_closed(sql)

    async def test_cross_model_cm_cte_agg_source(self) -> None:
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            dimensions=[QueryDimension(field="orders.status")],
        )
        sql = await _gen(query, _orders(), extra_datasets=[_customers(), _regions()])
        assert "_cm_" in sql  # forward cross-dataset CTE scope
        assert_scope_closed(sql)

    async def test_first_last_ranked_explicit_time_arg(self) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="last(orders.balance, orders.ordered_at)")],
        )
        sql = await _gen(query, _orders())
        assert "_cm_" in sql  # ranked producer under the uniform _cm_ scope
        assert "ROW_NUMBER()" in sql
        assert "orders.ordered_at" in sql                    # explicit time carrier
        assert_scope_closed(sql)

    async def test_time_shift_cte(self) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[
                QueryMetric(metric="sum(orders.amount)"),
                QueryMetric(metric="time_shift(sum(orders.amount), -1)", alias="prev"),
            ],
        )
        sql = await _gen(query, _orders())
        assert "shifted_" in sql  # time_shift CTE scope
        assert_scope_closed(sql)

    async def test_order_ref_by_measure(self) -> None:
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="rev")],
            dimensions=[QueryDimension(field="orders.status")],
            order=[OrderItem(field="rev", direction="desc")],
        )
        sql = await _gen(query, _orders())
        assert "ORDER BY" in sql
        assert_scope_closed(sql)

    async def test_column_filter_carrier_host_base(self) -> None:
        # A per-metric DatasetField.filter (local) on the host base scope.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(orders.active_amount)")],
            dimensions=[QueryDimension(field="orders.status")],
        )
        model = _orders(extra=[
            DatasetField(name="active_amount", expression="amount", filter="status = 'active'",
                   datatype=DataType.FLOAT),
        ])
        sql = await _gen(query, model)
        assert "CASE" in sql  # filtered aggregate renders CASE WHEN
        assert_scope_closed(sql)

    @pytest.mark.parametrize("dialect", ["postgres", "sqlite", "duckdb", "mysql"])
    async def test_cross_model_closed_across_dialects(self, dialect: str) -> None:
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            dimensions=[QueryDimension(field="orders.status")],
        )
        sql = await _gen(query, _orders(), extra_datasets=[_customers(), _regions()],
                         dialect=dialect)
        assert_scope_closed(sql, dialect=dialect)


# --------------------------------------------------------------------------- #
# F1 / F4 semantic pins (SQL-shape). Values pinned in test_integration_duckdb.
# --------------------------------------------------------------------------- #
class TestSemanticPinsSqlShape:
    async def test_f4_scalar_cross_model_agg_semi_joins_host_local_filter(self) -> None:
        # No dimensions ⇒ scalar cross-dataset aggregate. The
        # host-local filter (orders.status='paid') restricts the target-rooted
        # _cm_ CTE's population via a correlated EXISTS — never via a
        # cardinality-changing join of the CTE body.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            filters=["orders.status = 'paid'"],
        )
        sql = await _gen(query, _orders(), extra_datasets=[_customers(), _regions()])
        cm_body = _cte_body(sql, r"_cm_\w+")
        assert "EXISTS" in cm_body.upper(), cm_body
        assert "paid" in cm_body, (
            f"the host-local filter must semi-join into the CTE:\n{cm_body}"
        )
        assert_scope_closed(sql)

    async def test_f1_crossing_agg_no_dedup(self) -> None:
        # F1: a crossing aggregate keeps multiply-per-match semantics — its
        # isolated CTE sums over the joined rows with NO EXISTS/DISTINCT dedup
        # (the structural basis of the F1 decision). Executed-value behavior is
        # pinned in test_integration_duckdb.py::TestF1F4SemanticValues.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            dimensions=[QueryDimension(field="orders.status")],
        )
        sql = await _gen(query, _orders(), extra_datasets=[_customers(), _regions()])
        cm_body = _cte_body(sql, r"_cm_\w+")
        assert "SUM(" in cm_body.upper()
        assert "EXISTS" not in cm_body.upper(), cm_body
        assert "COUNT(DISTINCT" not in cm_body.upper(), cm_body
        assert_scope_closed(sql)


# --------------------------------------------------------------------------- #
# RLS × isolation-CTE — the validator's post-RLS allowlist against the
# session-policy transform (validator runs pre-RLS by default; post-RLS carries
# the _rls_src correlated-EXISTS allowlist).
# --------------------------------------------------------------------------- #
class TestRlsIsolationCte:
    async def _cross_dataset_sql(self) -> str:
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            dimensions=[QueryDimension(field="orders.status")],
        )
        sql = await _gen(query, _orders(), extra_datasets=[_customers(), _regions()])
        assert "_cm_" in sql
        return sql

    async def test_column_ruleset_over_isolation_cte_closed(self) -> None:
        sql = await self._cross_dataset_sql()
        assert_scope_closed(sql)  # pre-RLS
        wrapped = apply_session_policy(
            sqlglot.parse_one(sql, dialect="postgres"), sql_dialect=get_dialect("postgres"),
            policy=SessionPolicy(ruleset=ColumnFilterRuleset(column="org", value="7ef3")),
            has_column=_ALWAYS,
        ).sql(dialect="postgres")
        # Column ruleset wraps each table with a plain WHERE (no correlation);
        # closed even without the allowlist, and with it.
        assert_scope_closed(wrapped)
        assert_scope_closed(wrapped, allow_rls_correlation=True)

    async def test_join_ruleset_correlated_exists_needs_allowlist(self) -> None:
        sql = await self._cross_dataset_sql()
        wrapped = apply_session_policy(
            sqlglot.parse_one(sql, dialect="postgres"), sql_dialect=get_dialect("postgres"),
            policy=SessionPolicy(ruleset=JoinFilterRuleset(
                table="customers", column="organization_uuid", value="orgA",
                joins=[JoinFilterRule(
                    target_table="orders",
                    join_path=["orders.customer_id = customers.id"])],
            )),
            has_column=_ALWAYS,
        ).sql(dialect="postgres")
        assert "_rls_src" in wrapped  # intentional correlated EXISTS emitted
        # The checker is correlation-aware (planner-emitted semi-joins
        # correlate legally), so the RLS correlation passes with
        # and without the legacy allowlist flag.
        assert_scope_closed(wrapped)
        assert_scope_closed(wrapped, allow_rls_correlation=True)


# --------------------------------------------------------------------------- #
# Layer 2 — scope pins. Rich cross-dataset / first-last / windowed coverage
# lives in tests/test_sql_generator.py.
# --------------------------------------------------------------------------- #
class TestScopeDefectPins:
    async def test_windowed_measure_emits_wm_cte(self) -> None:
        # Duration-windowed metrics emit a range-join producer CTE under the
        # `_cm_` producer scope. Rich coverage lives in
        # tests/test_sql_generator.py (TestFields / TestWindowedMeasureGuards)
        # and tests/integration/test_integration_windowed_measures.py.
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="rev_w")],
        )
        sql = await _gen(query, _orders())
        assert "_cm_" in sql  # windowed producer under the uniform _cm_ scope

    async def test_cross_model_source_crosses_further_join(self) -> None:
        customers = _customers(extra=[
            DatasetField(name="deep_pop", expression="regions.population", datatype=DataType.FLOAT),
        ])
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.deep_pop)")],
        )
        sql = await _gen(query, _orders(), extra_datasets=[customers, _regions()])
        cm_body = _cte_body(sql, r"_cm_\w+")
        assert "LEFT JOIN regions AS regions" in cm_body

    async def test_time_shift_cross_model_partition(self) -> None:
        # The shifted CTE is a ScopeFrame that pulls the join a cross-dataset
        # partition crosses. Rich coverage lives in
        # tests/test_dev1474_time_shift_cross_model_partition.py.
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH)],
            dimensions=[QueryDimension(field="customers.region_id")],
            metrics=[
                QueryMetric(metric="sum(orders.amount)"),
                QueryMetric(metric="time_shift(sum(orders.amount), -1)", alias="prev"),
            ],
        )
        sql = await _gen(query, _orders(), extra_datasets=[_customers(), _regions()])
        assert "shifted_" in sql
        assert_scope_closed(sql)
