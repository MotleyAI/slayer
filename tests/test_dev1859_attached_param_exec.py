"""Leg C executed values (SQLite + DuckDB): an attached
(aggregate-valued) parameter on a row-level / literal / mixed source compiles by
row-attaching the parameter's producer into the aggregation's input relation,
rooted at the parameter's own home in every mode.
Every oracle is a raw-row reduction in ``tests/_dev1859_fixtures``.

Spec: openspec …/specs/queries/partitioned-aggregates — "Attached parameters on
row-level sources"; queries/semantics — "Ungrained aggregate parameters type at
the query grain".
"""

from __future__ import annotations

import pytest

from slayer.core.errors import ParameterGrainError, SlayerError
from slayer.sql.scope_check import assert_scope_closed

from slayer.core.query import QueryMetric

from tests._dev1841_fixtures import (
    assoc_q,
    bcast_q,
    broadcast_warnings,
    dev1840_datasets,
    error_q,
    make_exec_engine as make_orders_engine,
    q as orders_q,
    status_key,
)
from tests._dev1847_fixtures import (
    make_exec_engine as make_sales_engine,
    region_key,
    sales_q,
)
from tests._dev1859_fixtures import (
    assoc_wavg_new_without_c4,
    assoc_wavg_region_weight,
    broadcast_wavg_global,
    broadcast_wavg_target_side,
    cross_dataset_param_by_status,
    customers_wsum_datasets,
    literal_source_wsum_by_region,
    mixed_plus_param_by_region,
    ordinary_avg_amount_global,
    ordinary_wavg_by_region,
    ordinary_wavg_global,
    sales_wsum_datasets,
    ungrained_wsum_assoc_by_status,
    ungrained_wsum_reagg_by_region,
    ungrained_wsum_row_by_region,
)

_HEADLINE = ("weighted_avg(customers.spend, "
             "weight=sum(orders.amount, partition_by=customers.regions.name))")
_ORDINARY = "weighted_avg(sales.amount, weight=sum(sales.amount, partition_by=sales.region))"
_MIXED_PARAM = ("weighted_avg(sales.quantity * avg(sales.unit_price, partition_by=sales.product), "
                "weight=sum(sales.amount, partition_by=sales.region))")
_CROSS = ("weighted_avg("
          "orders.amount, weight=sum(customers.spend, partition_by=customers.regions.name))")
_TARGET_SIDE = ("weighted_avg(customers.spend, "
                "weight=sum(customers.spend, partition_by=customers.regions.name))")


@pytest.fixture(params=["sqlite", "duckdb"])
async def orders_engine(request):
    async for engine in make_orders_engine(request):
        yield engine


@pytest.fixture(params=["sqlite", "duckdb"])
async def orders_wsum_engine(request):
    async for engine in make_orders_engine(request, datasets=customers_wsum_datasets()):
        yield engine


@pytest.fixture(params=["sqlite", "duckdb"])
async def sales_engine(request):
    async for engine in make_sales_engine(request, datasets=sales_wsum_datasets()):
        yield engine


@pytest.fixture(params=["sqlite", "duckdb"])
async def weak_plans_engine(request):
    async for engine in make_orders_engine(
            request, datasets=dev1840_datasets(strong_plans=False)):
        yield engine


def _region_vals(resp, metric):
    return {k[0]: v[metric] for k, v in region_key(resp).items()}


def _assert_region(vals, oracle):
    for region, expected in oracle.items():
        if expected is None:
            assert vals[region] is None, region
        else:
            assert float(vals[region]) == pytest.approx(expected), region


class TestAssociateHeadline:
    async def test_region_weighted_average_by_status(self, orders_engine):
        """Scenario: Associate-mode attached parameter executes."""
        resp = await orders_engine.execute(assoc_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric=_HEADLINE, alias="w")]))
        by = status_key(resp)
        assert set(by) == {("ok",), ("new",)}
        for status, expected in assoc_wavg_region_weight().items():
            assert float(by[(status,)]["w"]) == pytest.approx(expected)

    async def test_null_region_entity_weights_by_the_null_cell(self, orders_engine):
        """Scenario: A NULL-region entity weights by the NULL cell — c4's NULL
        region cell (its order + the orphan order) weights c4 in, distinct from
        dropping c4 entirely."""
        resp = await orders_engine.execute(assoc_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric=_HEADLINE, alias="w")]))
        new = float(status_key(resp)[("new",)]["w"])
        assert new == pytest.approx(assoc_wavg_region_weight()["new"])
        assert new != pytest.approx(assoc_wavg_new_without_c4())


class TestDefaultAndErrorModeTwins:
    async def test_broadcast_mode_broadcasts_the_global_value(self, orders_engine):
        """Scenario: Broadcast-mode twin — an explicit broadcast roots the parameter's
        producer at orders inside the customers-rooted producer and broadcasts the
        global weighted value identically to both status cells, with the broadcast
        warning."""
        resp = await orders_engine.execute(bcast_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric=_HEADLINE, alias="w")]))
        by = status_key(resp)
        expected = broadcast_wavg_global()
        for status in ("ok", "new"):
            assert float(by[(status,)]["w"]) == pytest.approx(expected)
        assert broadcast_warnings(resp)

    async def test_broadcast_mode_target_side_parameter_executes(self, orders_engine):
        """Control: a parameter reading only customers-side fields nests inside
        the customers-rooted producer and broadcasts to both cells."""
        resp = await orders_engine.execute(bcast_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric=_TARGET_SIDE, alias="w")]))
        by = status_key(resp)
        expected = broadcast_wavg_target_side()
        for status in ("ok", "new"):
            assert float(by[(status,)]["w"]) == pytest.approx(expected)
        assert broadcast_warnings(resp)

    async def test_error_mode_refuses_the_dimension(self, orders_engine):
        """Scenario: Default-mode twin — error mode refuses the unattributable
        dimension, never a parameter/determination error."""
        q = error_q(dimensions=["orders.status"],
                    metrics=[QueryMetric(metric=_HEADLINE, alias="w")])
        with pytest.raises(SlayerError) as ei:
            await orders_engine.execute(q)
        msg = str(ei.value)
        assert "status" in msg
        assert "row-level value" not in msg  # not the deleted parameter remedy
        assert "not determined" not in msg


class TestOrdinaryKernel:
    async def test_global_row_attached_weight(self, sales_engine):
        """Scenario: Ordinary-mode attached parameter executes — a global query
        so per-region weights vary, distinguishable from the plain average."""
        resp = await sales_engine.execute(sales_q(
            metrics=[QueryMetric(metric=_ORDINARY, alias="w")]))
        got = float(resp.data[0]["w"])
        assert got == pytest.approx(ordinary_wavg_global())
        assert got != pytest.approx(ordinary_avg_amount_global())

    async def test_positional_parameter_matches_keyword(self, sales_engine):
        """Requirement: a parameter may be positional — the second positional arg
        folds onto ``weight`` and equals the keyword spelling."""
        kw = await sales_engine.execute(sales_q(
            metrics=[QueryMetric(metric=_ORDINARY, alias="w")]))
        pos = await sales_engine.execute(sales_q(
            metrics=[QueryMetric(
                metric="weighted_avg(sales.amount, sum(sales.amount, partition_by=sales.region))",
                alias="w")]))
        assert float(pos.data[0]["w"]) == pytest.approx(
            float(kw.data[0]["w"]))


class TestMixedPlusParameter:
    async def test_both_inputs_row_attached(self, sales_engine):
        """Scenario: Attached parameter beside a mixed source — the source
        constituent and the parameter both row-attach; no placeholder leak."""
        resp = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric=_MIXED_PARAM, alias="w")]))
        _assert_region(_region_vals(resp, "w"), mixed_plus_param_by_region())


class TestUngrainedParameterThreeKernels:
    async def test_row_source(self, sales_engine):
        """Scenario: Ungrained parameter on a row-level source — wsum(amount,
        weight=sum(amount)); the weight types at [region] (region total²)."""
        resp = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric="wsum(sales.amount, weight=sum(sales.amount))",
                                   alias="w")]))
        _assert_region(_region_vals(resp, "w"), ungrained_wsum_row_by_region())

    async def test_association(self, orders_wsum_engine):
        """Scenario: Ungrained parameter under association — the weight types at
        [status], broadcast onto each distinct customer."""
        resp = await orders_wsum_engine.execute(assoc_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(
                metric="wsum(customers.spend, weight=sum(orders.amount))", alias="w")]))
        by = status_key(resp)
        for status, expected in ungrained_wsum_assoc_by_status().items():
            assert float(by[(status,)]["w"]) == pytest.approx(expected)

    async def test_reaggregation(self, sales_engine):
        """Scenario: Ungrained parameter on a re-aggregation — the ungrained
        count(id) types at [region] and is carried onto each city cell."""
        resp = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(
                metric=("wsum(sum(sales.amount, partition_by=[sales.city, sales.region]), "
                         "weight=count(sales.id))"),
                alias="w")]))
        _assert_region(_region_vals(resp, "w"),
                       ungrained_wsum_reagg_by_region())


class TestLiteralSource:
    async def test_literal_source_with_attached_parameter_is_row_grain(self, sales_engine):
        """Scenario: Literal source with an attached parameter is row grain —
        wsum(1, weight=…) = row count × region total, never a re-aggregation
        over an empty grain."""
        resp = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(
                metric="wsum(1, weight=sum(sales.amount, partition_by=sales.region))",
                alias="w")]))
        _assert_region(_region_vals(resp, "w"),
                       literal_source_wsum_by_region())


class TestCrossModelParameterOnLocalRoot:
    async def test_cross_model_attached_parameter_executes(self, orders_engine):
        """Scenario: Cross-model attached parameter on a local root — each order
        weighted by its customer's region SPEND total, attached per order row."""
        resp = await orders_engine.execute(orders_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric=_CROSS, alias="w")]))
        by = status_key(resp)
        for status, expected in cross_dataset_param_by_status().items():
            assert float(by[(status,)]["w"]) == pytest.approx(expected)

    async def test_unattributable_parameter_stays_rejected(self, weak_plans_engine):
        """Scenario: Undetermined attached parameter stays rejected — under the default
        mode the parameter's key across the unproven customers→plans hop associates, and
        the orders grain does not determine it: the typed determination error names the
        parameter, never wrong values."""
        q = orders_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(
                metric=("weighted_avg(orders.amount, weight="
                         "sum(customers.spend, partition_by=customers.plans.level))"),
                alias="w")])
        with pytest.raises(ParameterGrainError) as ei:
            await weak_plans_engine.execute(q)
        msg = str(ei.value)
        assert "DEV-" not in msg
        assert "weight" in msg
        assert "determine" in msg.lower()

    @pytest.mark.parametrize("build", [orders_q, assoc_q], ids=["default", "associate"])
    @pytest.mark.parametrize(("dims", "partition"), [
        (["orders.status"], "[]"),
        (["orders.status", "orders.channel"], "[orders.status]"),
    ], ids=["to_unit", "to_status"])
    async def test_regrouped_undetermined_parameter_stays_rejected(self, weak_plans_engine, build, dims, partition):
        """Scenario: Undetermined attached parameter stays rejected — a local root regrouped by its own
        partition_by= refuses like its ungrouped twin, never with values."""
        q = build(dimensions=dims, metrics=[QueryMetric(
            metric=("weighted_avg(orders.amount, weight=sum(customers.spend, "
                    f"partition_by=customers.plans.level), partition_by={partition})"),
            alias="w")])
        with pytest.raises(ParameterGrainError, match="weight"):
            await weak_plans_engine.execute(q)

    @pytest.mark.parametrize("build", [orders_q, assoc_q], ids=["default", "associate"])
    async def test_nested_undetermined_parameter_stays_rejected(self, weak_plans_engine, build):
        """Scenario: Undetermined attached parameter stays rejected — an aggregate nested in the parameter's
        expression refuses like the direct form."""
        q = build(dimensions=["orders.status"], metrics=[QueryMetric(
            metric="weighted_avg(orders.amount, weight=1 + sum(customers.spend, partition_by=customers.plans.level))",
            alias="w")])
        with pytest.raises(ParameterGrainError, match="weight"):
            await weak_plans_engine.execute(q)

    async def test_regrouped_determined_parameter_executes(self, weak_plans_engine):
        """A regrouped local root whose parameter the order row determines still executes."""
        resp = await weak_plans_engine.execute(orders_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(
                metric=("weighted_avg(orders.amount, weight=sum(customers.spend, "
                        "partition_by=customers.tier), partition_by=[])"),
                alias="w")]))
        assert any(r["w"] is not None for r in resp.data)


class TestUndeterminedParameterRejected:
    async def test_associate_parameter_not_entity_determined(self, orders_engine):
        """Scenario: Undetermined attached parameter stays rejected — an associate
        parameter grained by ``status`` (an order attribute the customer entity
        does not determine) fails with the typed determination error, never wrong
        values. Distinct from the cross-dataset input-safety residue above."""
        q = assoc_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(
                metric=("weighted_avg(customers.spend, "
                         "weight=sum(orders.amount, partition_by=orders.status))"),
                alias="w")])
        with pytest.raises(SlayerError) as ei:
            await orders_engine.execute(q)
        msg = str(ei.value)
        assert "DEV-" not in msg
        assert "determine" in msg.lower()


class TestFilterAndOrderPositions:
    _FILT = "wsum(sales.amount, weight=sum(sales.amount))"

    async def test_filter_only_prunes_with_values_unchanged(self, sales_engine):
        """Scenario: Attached parameter in filter and order positions — the
        filter types as a metric, pruning rows with survivors unchanged."""
        full = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric="sum(sales.amount)", alias="tot")]))
        pruned = await sales_engine.execute(sales_q(
            dimensions=["sales.region"], filters=[f"{self._FILT} > 10000"],
            metrics=[QueryMetric(metric="sum(sales.amount)", alias="tot")]))
        kept = {k[0] for k in region_key(pruned)}
        assert kept == {"South", "East"}  # 19600, 32400 > 10000
        full_tot = _region_vals(full, "tot")
        for region, row in region_key(pruned).items():
            assert float(row["tot"]) == pytest.approx(float(full_tot[region[0]]))

    async def test_order_by_projected_measure_name(self, sales_engine):
        """Scenario: ordered by the name of its projected metric."""
        resp = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric=_ORDINARY, alias="w")],
            order=[{"field": "w", "direction": "desc"}]))
        order = [r["sales.region"] for r in resp.data if r["w"] is not None]
        by_val = ordinary_wavg_by_region()
        assert order == sorted(order, key=lambda reg: by_val[reg] or 0.0, reverse=True)

    async def test_order_by_raw_formula(self, sales_engine):
        """Scenario: appears only as a raw ORDER BY expression (no projection)."""
        resp = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric="sum(sales.amount)", alias="tot")],
            order=[{"field": _ORDINARY, "direction": "desc"}]))
        by_val = ordinary_wavg_by_region()
        present = [r["sales.region"] for r in resp.data
                   if by_val[r["sales.region"]] is not None]
        assert present == sorted(present, key=lambda reg: by_val[reg] or 0.0, reverse=True)


#: the SAME attached aggregate as source constituent AND parameter — one producer.
_DEDUP = ("weighted_avg(sales.quantity * sum(sales.amount, partition_by=sales.region), "
          "weight=sum(sales.amount, partition_by=sales.region))")


class TestSqlHygiene:
    @pytest.mark.parametrize("formula", [
        _ORDINARY, _MIXED_PARAM, _DEDUP,
        "wsum(1, weight=sum(sales.amount, partition_by=sales.region))"])
    async def test_no_placeholder_leak_and_scope_closed(self, sales_engine, formula):
        resp = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric=formula, alias="w")]), dry_run=True)
        assert "__regroup__" not in resp.sql, resp.sql
        assert_scope_closed(resp.sql)

    async def test_adding_parameter_measure_is_cardinality_neutral(self, sales_engine):
        base = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric="sum(sales.amount)", alias="tot")]))
        withp = await sales_engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric="sum(sales.amount)", alias="tot"),
                      QueryMetric(metric=_ORDINARY, alias="w")]))
        assert len(withp.data) == len(base.data)
        a = {k: v["tot"] for k, v in region_key(base).items()}
        b = {k: v["tot"] for k, v in region_key(withp).items()}
        assert len(a) == len(base.data)  # no collapsed duplicate region keys
        assert a == b
