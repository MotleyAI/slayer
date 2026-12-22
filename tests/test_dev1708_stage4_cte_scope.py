"""Stage 4 — cross-dataset / isolation CTE renderer on ScopeFrame.

These tests pin the Stage-4 deliverables NOT already covered by the pinned
``_DEV1526_STAGE4`` xfails in ``tests/test_sql_generator.py`` (which cover the
plain cross-dataset aggregate-source-crossing shapes and auto-promote when the
CTE ScopeFrame lands). Here we add:

* **Further-relationship derived TIME grain** — a shared-grain derived TIME dimension whose
  ``DatasetField.sql`` crosses a further relationship must pull that relationship into BOTH
  the host ``_base`` and the per-plan ``_cm_*`` CTE (Law 1 in the CTE ScopeFrame + the host-side
  anchoring fix that fixes both from one helper).
* **Cross-dataset parametric kwarg** — a parametric-aggregation kwarg naming a
  DERIVED target field (qualified form) expands its ``DatasetField.sql`` and pulls
  the crossed relationship into the ``_cm_*`` CTE.
* **Forward first/last materialisation** — a forward first/last whose source
  ``DatasetField.sql`` crosses a relationship materialises the crossed value as a ``_val_<n>``
  projection INSIDE the ranked subquery (Law 2), and the routed-HAVING variant
  binds to the same alias.
* **Routed WHERE / HAVING** filters on derived crossing target fields pull
  their relationships.
* **Null-safe grain join-back (Codex F2)** — grain equality in the combined
  SELECT's LEFT JOIN ON uses dialect-aware null-safe predicates so NULL
  dimension values / nullable truncated time grains join back instead of
  dropping.
* **Plain derived (non-TIME) shared-grain dim** — formerly raised here; now
  RENDERS (the raise-pin below became a render-pin). Full coverage lives
  in tests/test_dev1728_derived_shared_grain.py.
* **Generation-wide AliasAllocator determinism** — repeated / multi-CTE renders
  are byte-stable.

Every SQL-shape test additionally asserts ``assert_scope_closed`` on the
emitted statement (Codex F9 — direct per-shape validator evidence, independent
of the suite-wide ``SLAYER_VALIDATE_SCOPES=1`` hook).
"""

from __future__ import annotations

import os
import re as _re
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.storage.sqlite_conn import transaction
import tempfile
from typing import AsyncIterator

import pytest

from sqlglot import exp

import slayer.sql.dialects as dialects_mod
from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import UnknownReferenceError
from slayer.core.models import (
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    SlayerDataset,
)
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.scope_check import assert_scope_closed
from slayer.storage.yaml_storage import YAMLStorage

from tests._cross_dataset_chain import (
    _extract_cte_body,
    _joinback_on_predicate,
    _norm,
    _split_at_ranked_subquery,
)
from tests._trusted import trusted_chain_gen as _gen


# =========================================================================== #
# Shared-grain derived TIME dimension crossing a further relationship.
# =========================================================================== #
class TestDev1701SharedGrainDerivedTimeDim:
    """A cross-dataset aggregate grouped by a joined derived TIME dimension whose
    ``DatasetField.sql`` crosses a FURTHER relationship must pull it into BOTH the host
    ``_base`` and the ``_cm_*`` CTE, and anchor the derived expression under the
    canonical path alias — not bare ``regions`` (which is unbound in scope)."""

    async def test_cross_model_agg_grouped_by_crossing_derived_td(self) -> None:
        query = SlayerQuery(
            population="orders_x",
            time_dimensions=[TimeDimension(
                field="customers_v2.region_opened_eff",
                granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        base_body = _extract_cte_body(sql, r"_base")
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        # Host base: the derived TD anchors under the path alias + pulls regions.
        assert "customers_v2__regions.opened_at" in base_body, base_body
        assert "LEFT JOIN regions AS customers_v2__regions" in base_body, base_body
        assert "regions.opened_at" not in _norm(base_body).replace(
            "customers_v2__regions.opened_at", ""), base_body
        # CTE: rooted at customers_v2 → the derived TD anchors under the DIRECT
        # regions alias (one hop from the target) and pulls that relationship.
        assert "LEFT JOIN regions AS regions" in cm_body, cm_body
        assert "regions.opened_at" in cm_body, cm_body

    async def test_host_base_local_measure_derived_td_crossing(self) -> None:
        """Host-side only (no cross-dataset agg): a local metric grouped by the
        crossing derived TD must still anchor + pull the relationship (the host-side
        half of the further-hop fix, unpinned before Stage 4)."""
        query = SlayerQuery(
            population="orders_x",
            time_dimensions=[TimeDimension(
                field="customers_v2.region_opened_eff",
                granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="sum(orders_x.amount)")],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        assert "LEFT JOIN regions AS customers_v2__regions" in sql, sql
        assert "customers_v2__regions.opened_at" in sql, sql

    async def test_host_base_dim_only_derived_td_crossing(self) -> None:
        """Dim-only query grouped by the crossing derived TD — same anchoring."""
        query = SlayerQuery(
            population="orders_x",
            time_dimensions=[TimeDimension(
                field="customers_v2.region_opened_eff",
                granularity=TimeGranularity.MONTH)],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        assert "LEFT JOIN regions AS customers_v2__regions" in sql, sql
        assert "customers_v2__regions.opened_at" in sql, sql


class TestDev1701AnchoringDirectionMatrix:
    """Anchoring-direction coverage (Codex F6): direct / one-hop-joined /
    further-hop-joined / target-rooted derived TIME dims, host + CTE contexts.
    Guards against double-prefixing (``customers_v2__customers_v2__regions``) or
    misrooting an ordinary joined derived TD."""

    async def test_local_derived_td_unaffected(self) -> None:
        """A LOCAL derived TD (no crossing) keeps its host-rooted anchor."""
        orders_extra = [DatasetField(
            name="eff_created", expression="coalesce(created_at, created_at)",
            datatype=DataType.DATETIME)]
        query = SlayerQuery(
            population="orders_x",
            time_dimensions=[TimeDimension(
                field="orders_x.eff_created",
                granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="sum(orders_x.amount)")],
        )
        sql = await _gen(query, orders_extra=orders_extra)
        assert_scope_closed(sql)
        assert "orders_x.created_at" in sql, sql
        assert "customers_v2__" not in sql, sql

    async def test_one_hop_joined_derived_td_anchors_at_direct_alias(self) -> None:
        """A one-hop joined derived TD (customers_v2.signup_at based) anchors at
        the direct ``customers_v2`` alias, never double-prefixed."""
        customers_extra = [DatasetField(
            name="signup_eff", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="POSTGRES", expression="datetime(signup_at, '+1 month')")]),
            datatype=DataType.DATETIME)]
        query = SlayerQuery(
            population="orders_x",
            time_dimensions=[TimeDimension(
                field="customers_v2.signup_eff",
                granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="sum(orders_x.amount)")],
        )
        sql = await _gen(query, customers_extra=customers_extra)
        assert_scope_closed(sql)
        assert "customers_v2.signup_at" in sql, sql
        assert "customers_v2__customers_v2" not in sql, sql

    async def test_no_double_prefix_on_further_hop(self) -> None:
        """The further-hop fix never emits a doubled path alias."""
        query = SlayerQuery(
            population="orders_x",
            time_dimensions=[TimeDimension(
                field="customers_v2.region_opened_eff",
                granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="sum(orders_x.amount)")],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        # Positive: the corrected expression + join are present (Codex finding 8
        # — a pure negative could pass if the ref vanished entirely).
        assert "customers_v2__regions.opened_at" in sql, sql
        assert "LEFT JOIN regions AS customers_v2__regions" in sql, sql
        # Negative: no doubled path alias.
        assert "customers_v2__customers_v2__regions" not in sql, sql
        assert "regions__regions" not in sql, sql


# =========================================================================== #
# Cross-dataset remainder — parametric kwarg naming a derived target col.
# =========================================================================== #
class TestDev1527CrossModelKwarg:
    async def test_qualified_derived_crossing_kwarg_expands_and_pulls_join(self) -> None:
        """``weighted_avg(weight=customers_v2.deep_weight)`` where deep_weight's
        sql is ``regions.weight`` — the kwarg expands to the crossing expression
        and the CTE pulls the regions relationship."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(
                metric="weighted_avg(customers_v2.lifetime_value, weight=customers_v2.deep_weight)")],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        assert "LEFT JOIN regions AS regions" in cm_body, cm_body
        assert "regions.weight" in cm_body, cm_body
        # The broken bare-field form must not appear.
        assert "customers_v2.deep_weight" not in cm_body, cm_body

    async def test_qualified_plain_kwarg_unchanged(self) -> None:
        """A non-crossing qualified kwarg (``weight=customers_v2.id``) still
        renders the bare target field with no spurious join."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(
                metric="weighted_avg(customers_v2.lifetime_value, weight=customers_v2.id)")],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        assert "customers_v2.id" in cm_body, cm_body
        assert "LEFT JOIN regions" not in cm_body, cm_body

    async def test_bare_crossing_kwarg_still_bind_errors(self) -> None:
        """The bare form ``weight=deep_weight`` (no relation qualifier) resolves
        against the HOST scope by DSL rule and raises at bind time — the
        supported form is the qualified one. Pinned so Stage 4 doesn't silently
        widen the bare-name surface."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(
                metric="weighted_avg(customers_v2.lifetime_value, weight=orders_x.deep_weight)")],
        )
        with pytest.raises(UnknownReferenceError):
            await _gen(query)


# =========================================================================== #
# Forward variant — first/last crossing value materialisation.
# =========================================================================== #
class TestDev1702B2ForwardMaterialization:
    async def test_forward_last_crossing_source_materialized_in_subquery(self) -> None:
        """Forward ``last`` whose source sql crosses a relationship: the crossed value is
        materialised as a ``_val_<n>`` column INSIDE the ranked subquery, and the
        outer aggregate references the bare alias (never the raw crossing ref)."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(
                metric="last(customers_v2.deep_pop, customers_v2.signup_at)")],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        norm = _norm(cm_body)
        # Ranked subquery present, pulls the further relationship inside it.
        assert "ROW_NUMBER()" in norm, norm
        outer, inner = _split_at_ranked_subquery(norm)
        assert "LEFT JOIN regions AS regions" in inner, inner
        # Law 2: value materialised as _val_N inside the subquery; the outer
        # MAX(...) references the alias (optionally relation-qualified against
        # the ranked subquery alias), not the crossing ref.
        assert _re.search(r"regions\.population AS _val_\d+", inner), inner
        assert _re.search(
            r"MAX\(CASE WHEN _ranked_rn = 1 AND NOT _ranked_key IS NULL THEN (?:\w+\.)?_val_\d+", outer), outer
        assert "regions.population" not in outer, outer

    async def test_forward_last_crossing_time_arg_registers_join(self) -> None:
        """Codex F1: the explicit positional TIME arg of a first/last can itself
        cross a relationship (``region_opened_eff`` = ``coalesce(regions.opened_at, …)``).
        The arg must resolve through the ranked subquery's scope so its relationship is
        pulled INSIDE the subquery and the ORDER BY references the anchored ref
        — not a bare unbound ``regions.opened_at``."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(
                metric="last(customers_v2.lifetime_value, customers_v2.region_opened_eff)")],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        norm = _norm(cm_body)
        _outer, inner = _split_at_ranked_subquery(norm)
        # The time arg's crossed relationship is registered inside the ranked subquery,
        # and the ORDER BY ranks on the anchored expression.
        assert "LEFT JOIN regions AS regions" in inner, inner
        assert "ORDER BY" in inner, inner
        assert "regions.opened_at" in inner, inner

    async def test_forward_last_crossing_value_and_filter(self) -> None:
        """Codex F3: a forward first/last whose source sql crosses one relationship AND
        whose ``DatasetField.filter`` crosses a DIFFERENT (deeper) relationship — both are
        independently resolved through the ranked subquery's scope, so BOTH
        relationships land inside it and NO raw crossing ref leaks into the CTE's outer
        aggregate scope. Distinct expressions (value = regions.population,
        filter = regions__countries.gdp) prove independent resolution: an
        implementation that resolves only the value would leave the countries
        relationship unregistered."""
        customers_extra = [DatasetField(
            name="deep_pop_flt", expression="regions.population", datatype=DataType.FLOAT,
            filter="regions.countries.gdp > 5")]
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(
                metric="last(customers_v2.deep_pop_flt, customers_v2.signup_at)")],
        )
        sql = await _gen(query, customers_extra=customers_extra)
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        norm = _norm(cm_body)
        outer, inner = _split_at_ranked_subquery(norm)
        # BOTH the value's relationship (regions) and the filter's deeper one
        # (regions → countries) resolve inside the ranked subquery.
        assert "LEFT JOIN regions AS regions" in inner, inner
        assert "LEFT JOIN countries AS regions__countries" in inner, inner
        # Neither crossing ref leaks into the outer aggregate scope.
        assert "regions.population" not in outer, outer
        assert "regions__countries.gdp" not in outer, outer

    async def test_filter_on_a_ranked_measure_lands_on_the_outer_select(
        self,
    ) -> None:
        """A filter on the forward crossing first/last metric is applied where
        the ranked value is READABLE — the combined SELECT — and nowhere else.

        It used to be a HAVING inside the CTE. That is the filtered-local failure: the
        CTE is LEFT JOINed back, so dropping its row resurrects the host row
        carrying NULL instead of removing it. The predicate must therefore sit
        on the outer, non-aggregating SELECT, where it drops the row for real.
        Neither the raw crossing field nor a HAVING may appear anywhere.
        """
        query = SlayerQuery(
            population="orders_x",
            dimensions=["customers_v2.status"],
            metrics=[QueryMetric(
                metric="last(customers_v2.deep_pop, customers_v2.signup_at)")],
            filters=["last(customers_v2.deep_pop, customers_v2.signup_at) > 5"],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        norm = _norm(sql)
        assert "HAVING" not in norm, norm
        rk_name = _re.search(r"(_cm_\w+) AS \(", norm)
        assert rk_name is not None, norm
        # The outer WHERE reads the ranked CTE's own output column.
        tail = norm[norm.rfind("WHERE"):]
        assert tail.startswith("WHERE"), norm
        assert rk_name.group(1) in tail, tail
        assert "regions.population" not in tail, tail

    async def test_compound_routed_filter_nested_arith_registers_join(self) -> None:
        """Codex F4: the routed-filter pre-pass walks the FULL ValueKey tree.
        A filter wrapping the crossing aggregate in a nested arithmetic node
        (``sum(deep_pop) + 1 > 5`` → ArithmeticKey(>) → ArithmeticKey(+) →
        AggregateKey) must still discover and register the aggregate leaf's
        crossed relationship in the producer FROM. The compound
        aggregate-phase filter lands as an outer WHERE on the producer value."""
        query = SlayerQuery(
            population="orders_x",
            dimensions=["customers_v2.status"],
            metrics=[QueryMetric(metric="sum(customers_v2.deep_pop)")],
            filters=["sum(customers_v2.deep_pop) + 1 > 5"],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        norm_cm = _norm(cm_body)
        assert "LEFT JOIN regions AS regions" in norm_cm, norm_cm
        assert "SUM(regions.population)" in norm_cm, norm_cm
        norm = _norm(sql)
        assert "HAVING" not in norm, norm
        assert '"deep_pop_sum" + 1' in norm, norm

    async def test_local_value_first_last_is_materialised_exactly_once(
        self,
    ) -> None:
        """A forward first/last whose source is LOCAL to the target crosses the
        ranked scope's projection boundary exactly once.

        This asserted NO materialisation at all: the ranked subquery re-exported
        ``<target>.*``, so a target-local value was already there and only a
        CROSSING one needed a ``_val_``. The scope projects a NAMED list now
        (P-B), so every value it publishes is materialised — the claim that
        still matters, and the one a duplicate-projection bug would break, is
        that it is published ONCE.
        """
        query = SlayerQuery(
            population="orders_x",
            dimensions=["customers_v2.status"],
            metrics=[QueryMetric(
                metric="last(customers_v2.lifetime_value, customers_v2.signup_at)")],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        _outer, inner = _split_at_ranked_subquery(_norm(cm_body))
        projected = _re.findall(r"customers_v2\.lifetime_value AS (_val_\d+)", inner)
        assert len(projected) == 1, inner
        vals = _re.findall(r"AS (_val_\d+)", inner)
        assert len(vals) == len(set(vals)), inner


# =========================================================================== #
# Routed WHERE filter on a derived crossing target field.
# =========================================================================== #
class TestRoutedFilterDerivedCrossing:
    async def test_where_routed_derived_crossing_filter_pulls_join(self) -> None:
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
            filters=["customers_v2.deep_pop > 5"],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        assert "LEFT JOIN regions AS regions" in cm_body, cm_body
        assert "regions.population > 5" in _norm(cm_body), cm_body

    async def test_scalar_call_wrapped_crossing_filter_pulls_join(self) -> None:
        """Codex F4 follow-up: a routed filter wrapping a crossing derived field
        in a scalar call (``abs(customers_v2.deep_pop) > 5``) must expand the arg,
        emit a real ``ABS(regions.population)`` predicate, and pull the relationship —
        not fall through to a stringified-key literal."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
            filters=["abs(customers_v2.deep_pop) > 5"],
        )
        sql = await _gen(query)
        assert_scope_closed(sql)
        cm_body = _norm(_extract_cte_body(sql, r"_cm_\w+"))
        assert "LEFT JOIN regions AS regions" in cm_body, cm_body
        assert "ABS(regions.population) > 5" in cm_body, cm_body
        # The broken stringified-key literal must not appear.
        assert "ColumnSqlKey" not in cm_body, cm_body


# =========================================================================== #
# Plain derived (non-TIME) shared-grain dim — renders (was a raise).
# =========================================================================== #
class TestDerivedSharedGrainRenders:
    async def test_plain_derived_dim_shared_grain_renders(self) -> None:
        """A PLAIN derived (non-TIME) dimension on the target path used as
        cross-dataset shared grain now RENDERS (the former raise is
        removed): the derived expression is expanded inside the ``_cm_*`` CTE,
        grouped, and joined back null-safe. Full coverage lives in
        tests/test_dev1728_derived_shared_grain.py."""
        query = SlayerQuery(
            population="orders_x",
            dimensions=["customers_v2.deep_pop"],
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
        )
        sql = await _gen(query)  # must not raise
        assert_scope_closed(sql)
        cm_body = _norm(_extract_cte_body(sql, r"_cm_\w+"))
        assert "regions.population" in cm_body, cm_body
        assert 'AS "deep_pop"' in cm_body, cm_body

    async def test_derived_source_unaffected_by_grain_guard(self) -> None:
        """The guard fires ONLY for a shared-grain dim — a derived aggregate
        SOURCE crossing a relationship is still rendered."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(metric="sum(customers_v2.deep_pop)")],
        )
        sql = await _gen(query)  # must not raise
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        assert "SUM(regions.population)" in cm_body, cm_body

    async def test_derived_filter_unaffected_by_grain_guard(self) -> None:
        """A derived crossing FILTER is not caught by the shared-grain guard —
        and it renders correctly: expanded predicate + pulled relationship in the CTE."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
            filters=["customers_v2.deep_pop > 1"],
        )
        sql = await _gen(query)  # must not raise
        assert_scope_closed(sql)
        cm_body = _extract_cte_body(sql, r"_cm_\w+")
        assert "LEFT JOIN regions AS regions" in cm_body, cm_body
        assert "regions.population > 1" in _norm(cm_body), cm_body

    async def test_local_derived_dim_broadcast_unaffected(self) -> None:
        """A HOST-LOCAL derived dim (path=()) still broadcasts via CROSS JOIN —
        the guard is scoped to path-bearing shared-grain dims only."""
        orders_extra = [DatasetField(
            name="amt_bucket", expression="amount * 2", datatype=DataType.FLOAT)]
        query = SlayerQuery(
            population="orders_x",
            dimensions=["orders_x.amt_bucket"],
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
            to_many_handling="broadcast",
        )
        sql = await _gen(query, orders_extra=orders_extra)  # must not raise
        assert_scope_closed(sql)
        assert "CROSS JOIN" in sql, sql

    async def test_time_trunc_derived_grain_supported_not_raised(self) -> None:
        """A TimeTrunc-wrapped derived grain gets full support, NOT the raise."""
        query = SlayerQuery(
            population="orders_x",
            time_dimensions=[TimeDimension(
                field="customers_v2.region_opened_eff",
                granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
        )
        sql = await _gen(query)  # must not raise
        assert_scope_closed(sql)


# =========================================================================== #
# Generation-wide AliasAllocator determinism (Codex F5 mitigation).
# =========================================================================== #
class TestAllocatorDeterminism:
    async def test_repeated_render_byte_identical(self) -> None:
        query = SlayerQuery(
            population="orders_x",
            metrics=[QueryMetric(
                metric="last(customers_v2.deep_pop, customers_v2.signup_at)")],
        )
        sql1 = await _gen(query)
        sql2 = await _gen(query)
        assert sql1 == sql2

    async def test_multi_cte_query_stable(self) -> None:
        """A query with two crossing first/last CTEs renders deterministically,
        and no ``_val_`` alias is defined twice within any single CTE body
        (within-scope collision would be a real correctness bug)."""
        query = SlayerQuery(
            population="orders_x",
            metrics=[
                QueryMetric(
                    metric="last(customers_v2.deep_pop, customers_v2.signup_at)"),
                QueryMetric(
                    metric="last(customers_v2.deep_weight, customers_v2.signup_at)"),
            ],
        )
        sql1 = await _gen(query)
        sql2 = await _gen(query)
        assert sql1 == sql2
        assert_scope_closed(sql1)
        # Within-scope: no CTE body defines the same _val alias twice. Name
        # length-fitting may shorten an over-limit ranked CTE name (dropping the metric
        # substring — the two CTEs here differ only by hash), so locate them by
        # the ``_cm_`` prefix rather than the metric name.
        rk_names = _re.findall(r"(_cm_\w+)\s+AS\s*\(", sql1)
        assert len(rk_names) >= 2, f"expected two ranked CTEs:\n{sql1}"
        for name in rk_names:
            body = _extract_cte_body(sql1, _re.escape(name))
            vals = _re.findall(r"AS (_val_\d+)", body)
            assert len(vals) == len(set(vals)), f"dup _val in {name}: {vals}"
        # Design invariant (generation-wide allocator, per
        # slayer/sql/naming.py): sibling CTEs in one generation never mint the
        # same _val_<n>. Pinned as a regression guard for that locked decision.
        all_vals = _re.findall(r"AS (_val_\d+)", sql1)
        assert len(all_vals) == len(set(all_vals)), f"cross-CTE _val reuse: {all_vals}"


# =========================================================================== #
# Null-safe grain join-back — per-dialect SQL-shape snapshots (Codex F8).
# =========================================================================== #
# Every dialect strategy's expected null-safe form (Codex F8 — classify each).
# ``bigquery`` shares the base ``IS NOT DISTINCT FROM``; it is covered ONLY at
# the strategy level below because its end-to-end join-back alias mangling
# (dotted ``_base."a.b.c"`` → ``_base___a___b.c``) is a separate Stage-9
# concern that trips the scope validator regardless of the equality
# form (the same mangling breaks the plain ``=`` join-back).
_NULLSAFE_STRATEGY = {
    "PostgresDialect": "IS NOT DISTINCT FROM",
    "DuckdbDialect": "IS NOT DISTINCT FROM",
    "SnowflakeDialect": "IS NOT DISTINCT FROM",
    "BigqueryDialect": "IS NOT DISTINCT FROM",
    "TrinoDialect": "IS NOT DISTINCT FROM",
    "PrestoDialect": "IS NOT DISTINCT FROM",
    "DatabricksDialect": "IS NOT DISTINCT FROM",
    "SparkDialect": "IS NOT DISTINCT FROM",
    "ClickhouseDialect": "IS NOT DISTINCT FROM",
    "MysqlDialect": "<=>",
    "SqliteDialect": " IS ",
    "TsqlDialect": "= t2.a AND NOT t1.a IS NULL AND NOT t2.a IS NULL) OR (t1.a IS NULL AND t2.a IS NULL)",
    "OracleDialect": "CASE WHEN t1.a = t2.a OR (t1.a IS NULL AND t2.a IS NULL) THEN 1 ELSE 0 END = 1",
    "RedshiftDialect": "= t2.a AND NOT t1.a IS NULL AND NOT t2.a IS NULL) OR (t1.a IS NULL AND t2.a IS NULL)",
}


class TestNullSafeDialectStrategy:
    """Codex F8: every configured ``SqlDialect`` strategy emits the correct
    null-safe equality from ``build_null_safe_eq`` (unit-level, engine-free —
    covers BigQuery, whose end-to-end join-back is Stage-9)."""

    @pytest.mark.parametrize("cls_name,marker", sorted(_NULLSAFE_STRATEGY.items()))
    def test_strategy_null_safe_form(self, cls_name: str, marker: str) -> None:

        cls = getattr(dialects_mod, cls_name)
        dialect = cls()
        left = exp.column("a", table="t1")
        right = exp.column("a", table="t2")
        rendered = dialect.build_null_safe_eq(left, right).sql(
            dialect=dialect.sqlglot_name)
        assert marker in rendered, f"{cls_name}: {rendered!r}"


# Native single-token null-safe forms (engine-level end-to-end wiring).
_NULLSAFE_NATIVE = {
    "postgres": "IS NOT DISTINCT FROM",
    "duckdb": "IS NOT DISTINCT FROM",
    "snowflake": "IS NOT DISTINCT FROM",
    "trino": "IS NOT DISTINCT FROM",
    "databricks": "IS NOT DISTINCT FROM",
    "clickhouse": "IS NOT DISTINCT FROM",
    "mysql": "<=>",
    "sqlite": " IS ",
    "oracle": "CASE WHEN",
}
# Dialects with no native null-safe equality → expanded predicate.
_NULLSAFE_EXPANDED = ("tsql", "redshift")


class TestNullSafeJoinBackDialects:
    @pytest.mark.parametrize("dialect,marker", sorted(_NULLSAFE_NATIVE.items()))
    async def test_join_back_native_null_safe(
        self, dialect: str, marker: str
    ) -> None:
        """The grain join-back ON predicate uses the dialect's native null-safe
        equality (asserted against the extracted ``LEFT JOIN _cm_* ON`` clause,
        not a loose whole-SQL scan — Codex finding 5)."""
        query = SlayerQuery(
            population="orders_x",
            dimensions=["customers_v2.status"],
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
        )
        sql = await _gen(query, dialect=dialect)
        on_pred = _joinback_on_predicate(sql, dialect=dialect)
        # The native null-safe token in the ON predicate itself proves the
        # join-back is not a plain `col = col`.
        assert marker in on_pred, f"[{dialect}] ON: {on_pred!r}"

    @pytest.mark.parametrize("dialect", _NULLSAFE_EXPANDED)
    async def test_join_back_expanded_null_safe(self, dialect: str) -> None:
        """Dialects without a native form emit the full expanded two-valued predicate
        ``(a = b AND NOT a IS NULL AND NOT b IS NULL) OR (a IS NULL AND b IS NULL)``."""
        query = SlayerQuery(
            population="orders_x",
            dimensions=["customers_v2.status"],
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
        )
        sql = await _gen(query, dialect=dialect)
        on_pred = _norm(_joinback_on_predicate(sql, dialect=dialect)).upper()
        assert " OR " in on_pred, on_pred
        assert on_pred.count(" IS NULL") == 4, on_pred
        assert " AND " in on_pred, on_pred
        # A bare equality (both sides non-null) is still one arm of the OR.
        assert "=" in on_pred, on_pred


# =========================================================================== #
# Null-safe grain join-back — SQLite EXECUTION (NULL dim retains its row).
# =========================================================================== #
def _seed_sqlite(db_path: str) -> None:
    with transaction(db_path) as con:
        cur = con.cursor()
        cur.execute(
            "CREATE TABLE regions (id INTEGER PRIMARY KEY, name TEXT, population REAL)"
        )
        cur.executemany(
            "INSERT INTO regions VALUES (?,?,?)",
            # region 2 has a NULL name — the nullable grain the rerooted join-back
            # test groups on.
            [(1, "NA", 100.0), (2, None, 200.0)],
        )
        cur.execute(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, region_id INTEGER, "
            "lifetime_value REAL, status TEXT)"
        )
        cur.executemany(
            "INSERT INTO customers VALUES (?,?,?,?)",
            [
                (1, 1, 10.0, "active"),
                (2, 2, 20.0, None),   # NULL status — the grain value under test
                (3, 1, 30.0, None),   # NULL status
            ],
        )
        cur.execute(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, "
            "amount REAL, status TEXT)"
        )
        cur.executemany(
            "INSERT INTO orders VALUES (?,?,?,?)",
            [
                (1, 1, 5.0, "paid"),
                (2, 2, 7.0, "paid"),
                (3, 3, 9.0, "paid"),
            ],
        )


@pytest.fixture
async def sqlite_engine() -> AsyncIterator[SlayerQueryEngine]:
    with tempfile.TemporaryDirectory() as d:
        db_path = os.path.join(d, "t.db")
        _seed_sqlite(db_path)
        storage = YAMLStorage(base_dir=os.path.join(d, "store"))
        await storage.save_datasource(
            DatasourceConfig(name="test", type="sqlite", database=db_path)
        )
        # SQLite-shaped datasets (no schema qualifier).
        await storage.save_dataset(SlayerDataset(
            name="regions", source="regions", data_source="test",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="name", datatype=DataType.STRING),
                DatasetField(name="population", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        ))
        await storage.save_dataset(SlayerDataset(
            name="customers_v2", source="customers", data_source="test",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="region_id", datatype=DataType.INTEGER),
                DatasetField(name="lifetime_value", datatype=DataType.FLOAT),
                DatasetField(name="status", datatype=DataType.STRING),
                DatasetField(name="deep_pop", expression="regions.population", datatype=DataType.FLOAT),
            ], primary_key=['id'],
            relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
        ))
        await storage.save_dataset(SlayerDataset(
            name="orders_x", source="orders", data_source="test",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="amount", datatype=DataType.FLOAT),
                DatasetField(name="status", datatype=DataType.STRING),
            ], primary_key=['id'],
            relationships=[DatasetRelationship(to="customers_v2", from_columns=["customer_id"], to_columns=["id"])],
        ))
        yield SlayerQueryEngine(storage=storage)


class TestNullSafeJoinBackExecution:
    async def test_null_grain_retains_aggregate_forward(self, sqlite_engine) -> None:
        """Group by a nullable target dim (customers_v2.status) with a cross-dataset
        aggregate: the NULL-status group must retain its joined-back aggregate,
        not drop to NULL (the whole point of the null-safe join-back)."""
        resp = await sqlite_engine.execute(SlayerQuery(
            population="orders_x",
            dimensions=["customers_v2.status"],
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
        ))
        by_status = {r["customers_v2.status"]: r for r in resp.data}
        assert None in by_status, resp.data
        null_row = by_status[None]
        # customers 2 & 3 both have NULL status; their lifetime_values (20 + 30)
        # must survive the join-back.
        assert null_row["customers_v2.lifetime_value_sum"] == 50.0, resp.data

    async def test_null_grain_retains_aggregate_filtered_local(self, sqlite_engine: SlayerQueryEngine) -> None:
        """Same, for a filtered-local (host-rooted) isolation CTE
        join-back. The filter references a joined table (customers_v2) so the
        metric isolates into a rerooted CTE joined back on the nullable
        ``customers_v2.status`` grain. The NULL-status group (customers 2 & 3,
        both ltv > 15) must retain amount 7+9 = 16 — a plain ``=`` join-back
        drops it to NULL."""
        await sqlite_engine.storage.save_dataset(SlayerDataset(
            name="orders_x", source="orders", data_source="test",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="amount", datatype=DataType.FLOAT),
                DatasetField(name="status", datatype=DataType.STRING),
                # Filter references a JOINED table → filtered-local
                # isolation. High-ltv customers (2 & 3) have NULL status.
                DatasetField(name="amt_hi", expression="amount", datatype=DataType.FLOAT,
                       filter="customers_v2.lifetime_value > 15"),
            ], primary_key=['id'],
            relationships=[DatasetRelationship(to="customers_v2", from_columns=["customer_id"], to_columns=["id"])],
        ))
        resp = await sqlite_engine.execute(SlayerQuery(
            population="orders_x",
            dimensions=[QueryDimension(field="customers_v2.status")],
            metrics=[QueryMetric(metric="sum(orders_x.amt_hi)")],
        ))
        by_status = {r["customers_v2.status"]: r for r in resp.data}
        assert None in by_status, resp.data
        # customers 2 (order amt 7) + 3 (order amt 9), both ltv > 15, NULL status.
        assert by_status[None]["orders_x.amt_hi_sum"] == 16.0, resp.data

    async def test_null_grain_retains_aggregate_rerooted(self, sqlite_engine) -> None:
        """Rerooted (target-rooted) join-back on a nullable grain.
        Grouping a cross-dataset aggregate by ``customers_v2.regions.name`` (a
        multi-hop dim reachable from the target's own relationship graph) re-roots the
        CTE at customers_v2 and joins back on ``regions.name``. Region 2 has a
        NULL name; its customer's lifetime_value (20) must survive the
        null-safe join-back rather than dropping."""
        resp = await sqlite_engine.execute(SlayerQuery(
            population="orders_x",
            dimensions=["customers_v2.regions.name"],
            metrics=[QueryMetric(metric="sum(customers_v2.lifetime_value)")],
        ))
        by_name = {
            r["customers_v2.regions.name"]: r for r in resp.data
        }
        assert None in by_name, resp.data
        # customer 2 (region 2, NULL name) has lifetime_value 20.
        assert by_name[None]["customers_v2.lifetime_value_sum"] == 20.0, resp.data
