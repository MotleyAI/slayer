"""Filter pushdown over the shared walker.

Semi-join correlation resolves through the same bidirectional traversal as
every other hop: no declared reverse relationship is needed, an ambiguous correlation
hop errors in both modes (never dropped), a named edge carries the
correlation, and reverse round-trip saved metrics stay rejected.
"""

from __future__ import annotations

import tempfile
from collections.abc import AsyncIterator

import pytest

from slayer.core.errors import AmbiguousRelationshipPathError
from slayer.core.models import DatasetMetric
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1853_fixtures import (
    CHAIN_PUSHDOWN_OK_SPEND,
    CHAIN_REVERSE_AGG_TOTAL,
    PARALLEL_PUSHDOWN_BILLING_OK_POP,
    chain_engine,
    parallel_engine,
)


@pytest.fixture
async def fwd_engine() -> AsyncIterator[SlayerQueryEngine]:
    with tempfile.TemporaryDirectory() as d:
        yield await chain_engine(d)


@pytest.fixture
async def unnamed_engine() -> AsyncIterator[SlayerQueryEngine]:
    with tempfile.TemporaryDirectory() as d:
        yield await parallel_engine(d, named=False)


@pytest.fixture
async def named_engine() -> AsyncIterator[SlayerQueryEngine]:
    with tempfile.TemporaryDirectory() as d:
        yield await parallel_engine(d, named=True)


class TestPushdownWithoutDeclaredReverseJoin:
    async def test_semi_join_over_the_inverted_default_left_edge(
        self, fwd_engine,
    ) -> None:
        resp = await fwd_engine.execute(SlayerQuery.model_validate({
            "population": "orders",
            "filters": ["orders.status = 'ok'"],
            "metrics": [{"metric": "sum(customers.spend)", "alias": "cs"}],
        }))
        assert len(resp.data) == 1
        assert resp.data[0]["cs"] == pytest.approx(CHAIN_PUSHDOWN_OK_SPEND)


class TestAmbiguousCorrelationFailsClosed:
    def _query(self, *, to_many_handling: str = "broadcast") -> SlayerQuery:
        return SlayerQuery.model_validate({
            "population": "customers",
            "metrics": [{"metric": "sum(regions.pop)", "alias": "rp"}],
            "filters": ["customers.orders.status = 'ok'"],
            "to_many_handling": to_many_handling,
        })

    async def test_lenient_mode_errors_instead_of_drop_and_warn(
        self, unnamed_engine,
    ) -> None:
        query = self._query()
        with pytest.raises(AmbiguousRelationshipPathError) as ei:
            await unnamed_engine.execute(query)
        msg = str(ei.value)
        assert "billing_customer_id" in msg
        assert "shipping_customer_id" in msg

    async def test_error_mode_errors_the_same_way(self, unnamed_engine) -> None:
        query = self._query(to_many_handling="error")
        with pytest.raises(AmbiguousRelationshipPathError):
            await unnamed_engine.execute(query)


class TestNamedEdgeTargetPathPushesDown:
    async def test_host_filter_pushes_into_a_named_edge_producer(
        self, named_engine,
    ) -> None:
        # The aggregate's target path IS the named edge; the reverse
        # correlation must invert that exact edge, not re-parse "orders"
        # (which is ambiguous across the billing/shipping pair).
        resp = await named_engine.execute(SlayerQuery(
            population="orders", filters=["orders.status = 'ok'"],
            metrics=[{"metric": "sum(orders.billing_customer.spend)",
                       "alias": "cs"}]))
        assert len(resp.data) == 1
        # Billing customers with an ok order: Alice (o1) 100 + Bob (o3) 150.
        assert resp.data[0]["cs"] == pytest.approx(250.0)

    async def test_filter_sharing_the_named_edge_prefix_binds_to_the_chain(
        self, named_engine,
    ) -> None:
        # The filter ref rides the aggregate's named-edge prefix (D3): it must
        # bind to the reverse chain node, not resolve the token as a dataset.
        resp = await named_engine.execute(SlayerQuery(
            population="orders",
            metrics=[{"metric": "sum(orders.billing_customer.regions.pop)",
                       "alias": "rp"}],
            filters=["orders.billing_customer.tier = 'gold'"]))
        assert len(resp.data) == 1
        # Each region counts once when one of its customers is gold: Alice in North, Cara in South.
        assert resp.data[0]["rp"] == pytest.approx(300.0)


class TestNamedEdgeCarriesTheCorrelation:
    async def test_semi_join_values_through_the_billing_edge(
        self, named_engine,
    ) -> None:
        # Customers with an ok billing order: Alice, Bob — both North.
        # North's pop counts once (never join-multiplied); South is excluded.
        resp = await named_engine.execute(SlayerQuery.model_validate({
            "population": "customers",
            "metrics": [{"metric": "sum(regions.pop)", "alias": "rp"}],
            "filters": ["customers.billing_customer.status = 'ok'"],
        }))
        assert len(resp.data) == 1
        assert resp.data[0]["rp"] == \
            pytest.approx(PARALLEL_PUSHDOWN_BILLING_OK_POP)


class TestReverseRoundTripComposes:
    async def test_saved_measure_crossing_back_over_the_reverse_hop(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            engine = await chain_engine(d)
            storage = engine.storage
            customers = await storage.get_dataset("customers", data_source="test")
            assert customers is not None
            customers.metrics = [
                *customers.metrics,
                DatasetMetric(name="order_total", expression="sum(orders.amount)"),
            ]
            await storage.save_dataset(customers)
            query = SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "customers.order_total", "alias": "x"}]})
            # A second ``orders`` occurrence over every order, orphan included (mirror parity).
            resp = await engine.execute(query)
            assert resp.data[0]["x"] == CHAIN_REVERSE_AGG_TOTAL
