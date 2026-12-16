"""Positions, resolution order, and the error contract for dotted saved-metric references.

A dotted reference to a saved metric is legal wherever its formula is and equals the formula
written out there; where the formula is refused, the reference is refused with the same error.
Resolution order is declared-alias → field → saved metric, so a *selected* dotted metric stays
addressable by its name in filters/ORDER BY.
"""

from __future__ import annotations

import pytest

from slayer.core.errors import ComputedDimensionError, DistinctDimensionValuesError

from tests._dev1842_fixtures import gen, make_exec_engine, q, rows_by

AOV = "sum(customers.spend) / count(customers.*)"


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_backend(request):
    async for engine in make_exec_engine(request):
        yield request.param, engine


def _assert_names_saved_metric(message: str) -> None:
    low = message.lower()
    assert "saved metric" in low, message
    assert "aov" in message, message


class TestFormerlyIneligiblePositions:
    """Each formerly refused position gives what the formula written out gives."""

    async def test_aggregation_over_a_saved_metric_equals_its_formula(self) -> None:
        assert await gen(q(metrics=[{"metric": "sum(customers.aov)", "alias": "x"}])) == await gen(
            q(metrics=[{"metric": f"sum({AOV})", "alias": "x"}]))

    async def test_plain_dimension_entry_fails_as_its_formula(self) -> None:
        for dim in ("customers.aov", AOV):
            query = q(dimensions=[dim], metrics=[{"metric": "sum(orders.amount)", "alias": "a"}])
            with pytest.raises(ComputedDimensionError):
                await gen(query)

    async def test_unselected_filter_equals_its_formula(self) -> None:
        def query(cond: str):
            return q(dimensions=["customers.tier"], metrics=[{"metric": "sum(orders.amount)", "alias": "a"}],
                     filters=[cond])
        assert await gen(query("customers.aov > 100")) == await gen(query(f"{AOV} > 100"))

    async def test_order_by_formula_equals_its_formula(self) -> None:
        def query(key: str):
            return q(dimensions=["customers.tier"], metrics=[{"metric": "sum(orders.amount)", "alias": "a"}],
                     order=[{"field": key, "direction": "desc"}])
        assert await gen(query("customers.aov")) == await gen(query(AOV))

    async def test_partition_by_member_runs_as_its_formula(self, exec_backend) -> None:
        _, engine = exec_backend
        by_tier = []
        for key in ("customers.aov", AOV):
            resp = await engine.execute(q(dimensions=["customers.tier"],
                                          metrics=[{"metric": f"sum(orders.amount, partition_by={key})", "alias": "a"}]))
            by_tier.append({k: float(r["a"]) for (k,), r in rows_by(resp, "customers.tier").items()})
        assert by_tier[0] == by_tier[1] == {None: 7.0, "bronze": 40.0, "gold": 40.0, "silver": 30.0}


class TestRawRowQueries:
    async def test_raw_row_filter_dotted_measure_targeted_error(self) -> None:
        """``distinct_dimension_values=False`` rejects a dotted saved-metric
        reference in a filter — the raw-row detector sees through the ``DottedRef``
        and names the specific metric (the filter branch quotes the predicate)."""
        query = q(distinct_dimension_values=False,
                  dimensions=["customers.tier"],
                  filters=["customers.aov > 0"])
        with pytest.raises(DistinctDimensionValuesError) as ei:
            await gen(query)
        message = str(ei.value)
        assert "customers.aov" in message
        assert "metric" in message.lower()

    async def test_raw_row_order_dotted_measure_targeted_error(self) -> None:
        query = q(distinct_dimension_values=False,
                  dimensions=["customers.tier"],
                  order=[{"field": "customers.aov", "direction": "desc"}])
        with pytest.raises(DistinctDimensionValuesError) as ei:
            await gen(query)
        _assert_names_saved_metric(str(ei.value))


class TestUnresolvableDottedLeaf:
    async def test_neither_column_nor_measure_names_both_namespaces(self) -> None:
        """``customers.zzz`` matches nothing: the error names ``customers`` and
        mentions BOTH namespaces (a real field AND the metric namespace), and
        never suggests an aggregation suffix for a non-field."""
        query = q(metrics=[{"metric": "customers.zzz", "alias": "x"}])
        with pytest.raises(ValueError) as ei:
            await gen(query)
        message = str(ei.value)
        low = message.lower()
        assert "customers" in message
        assert "metric" in low, "must mention the saved-metric namespace"
        # The field namespace is present too — either the word or a real field.
        assert "field" in low or "spend" in message or "tier" in message
        assert ":sum" not in message, "must not suggest an aggregation suffix"

    async def test_close_measure_name_is_suggested(self) -> None:
        query = q(metrics=[{"metric": "customers.aovv", "alias": "x"}])
        with pytest.raises(ValueError) as ei:
            await gen(query)
        message = str(ei.value)
        assert "Did you mean" in message
        assert "aov" in message

    async def test_close_column_name_is_suggested(self) -> None:
        """A near-miss to a FIELD suggests it — both namespaces feed the
        suggester, not just metrics."""
        query = q(metrics=[{"metric": "customers.tierr", "alias": "x"}])
        with pytest.raises(ValueError) as ei:
            await gen(query)
        message = str(ei.value)
        assert "Did you mean" in message
        assert "tier" in message


class TestSelectedMeasureAddressable:
    """A selected dotted metric is addressable by its name (declared-alias
    precedence). The tests verify the filter/ORDER actually binds to the
    SELECTED slot by asserting the observed effect, not just that SQL compiled."""

    async def test_dotted_name_filter_applies_to_selected_slot(self, exec_backend):
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=["customers.tier"],
            metrics=[{"metric": "customers.aov"}],
            filters=["customers.aov > 100"]))
        rows = [r for r in resp.data if r.get("customers.aov") is not None]
        assert rows, "filter removed everything — it did not bind to the aov slot"
        for r in rows:
            assert float(r["customers.aov"]) > 100

    async def test_dotted_name_order_uses_selected_slot(self, exec_backend):
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=["customers.tier"],
            metrics=[{"metric": "customers.aov"}],
            order=[{"field": "customers.aov", "direction": "desc"}]))
        vals = [float(r["customers.aov"]) for r in resp.data
                if r.get("customers.aov") is not None]
        assert vals == sorted(vals, reverse=True)
        assert len(vals) > 1

    async def test_explicit_alias_filter_applies_to_selected_slot(self, exec_backend):
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=["customers.tier"],
            metrics=[{"metric": "customers.aov", "alias": "myaov"}],
            filters=["myaov > 100"]))
        rows = [r for r in resp.data if r.get("myaov") is not None]
        assert rows
        for r in rows:
            assert float(r["myaov"]) > 100
