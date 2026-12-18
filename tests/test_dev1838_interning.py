"""Stage 1 — producer interning (design D3) + warning pins (D6).

Spec: openspec …/specs/queries/partitioned-aggregates — "Structurally identical
producers render once" (the cross-scope extension). A producer needed by
several scopes — including a nested sub-plan AND the top level — is ONE shared
relation; producers differing in any part of their spec stay separate; sharing
never changes response warnings.

Feature-missing today: the shared-producer asserts (the ``_2`` twin exists)
and the D3 identity API. The executed values and warning pins are green today
and must stay green through interning.
"""

from __future__ import annotations

import pytest

from slayer.ir.source_bundle import ResolvedSourceBundle

from slayer.core.query import QueryMetric

from tests._dev1841_fixtures import pushed_filter_infos
from tests._dev1838_fixtures import (
    _seed_duckdb,
    _seed_sqlite,
    BAND,
    BAND_WM,
    SPEND_BAND,
    cte_aliases,
    dev1838_datasets,
    make_exec_engine,
    month_key,
    month_td,
    q,
)
from tests._engine_helpers import seeded_exec_engine
from tests._trusted import trusting_all
from slayer.ir import planned
from slayer.engine import plan

M = QueryMetric(metric="sum(orders.amount)", alias="m")


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_backend(request):
    async for engine in make_exec_engine(request):
        yield request.param, engine


@pytest.fixture(params=["sqlite", "duckdb"])
async def trusted_backend(request):
    """``exec_backend`` over trusted relationships: pins the lowering these tests were written for."""
    seed = _seed_duckdb if request.param == "duckdb" else _seed_sqlite
    async with seeded_exec_engine(dialect=request.param, seed=seed, datasets=trusting_all(dev1838_datasets())) as (engine, _db):
        yield request.param, engine


def _cm_count(sql: str, dialect: str) -> int:
    """Top-level producer count by the D3-pinned uniform ``_cm_`` prefix —
    deliberately name-scheme-agnostic beyond the prefix (class-(b) renames
    re-bless goldens, not these counts)."""
    return len(cte_aliases(sql, "_cm_", dialect=dialect))


def _band_wm_query(*windows: str, filters=None):
    measures = [M] + [
        QueryMetric(metric=f"sum(orders.amount, window='{w}')", alias=f"w{w[:-1]}")
        for w in windows
    ]
    kw = {"filters": filters} if filters else {}
    return q(dimensions=["orders.region", BAND], time_dimensions=month_td(),
             metrics=measures, **kw)


class TestSharedAcrossScopes:
    async def test_nested_and_top_level_share_one_city_producer(
        self, exec_backend,
    ) -> None:
        """The flagship: band × wm needs the city totals
        at the top level AND inside the windowed producer's sub-plan — one
        relation, no ``_2`` twin, executed values unchanged."""
        dialect, engine = exec_backend
        query = _band_wm_query("1y")
        resp = await engine.execute(query)
        got = {
            (r["orders.region"], int(r["band"]),
             month_key(r["orders.ordered_at"])):
                (float(r["m"]), float(r["w1"]))
            for r in resp.data
        }
        assert set(got) == set(BAND_WM)
        for key, (m, w) in BAND_WM.items():
            assert got[key][0] == pytest.approx(m), key
            assert got[key][1] == pytest.approx(w), key
        dry = await engine.execute(query, dry_run=True)
        # One city producer + one windowed producer — no ``_2`` twin.
        assert _cm_count(dry.sql, dialect) == 2, cte_aliases(
            dry.sql, "_cm_", dialect=dialect,
        )

    async def test_two_nested_scopes_and_top_level_share_one_producer(
        self, exec_backend,
    ) -> None:
        """Consumers at three depths/coordinates (base row join on city; each
        windowed producer joins on region/band/month) keep their own attach
        coordinates while sharing the one city relation."""
        dialect, engine = exec_backend
        query = _band_wm_query("90d", "45d")
        resp = await engine.execute(query)
        got = {
            (r["orders.region"], int(r["band"]),
             month_key(r["orders.ordered_at"])): r
            for r in resp.data
        }
        cell = got[("North", 1, "2024-02")]
        assert float(cell["w90"]) == pytest.approx(60.0)
        # 45d back from Feb's end (~Jan 15) drops the Jan 10 row.
        assert float(cell["w45"]) == pytest.approx(50.0)
        dry = await engine.execute(query, dry_run=True)
        # One shared city producer + the two windowed producers.
        assert _cm_count(dry.sql, dialect) == 3, cte_aliases(
            dry.sql, "_cm_", dialect=dialect,
        )

    async def test_inherited_filter_shared_by_all_scopes_interns(
        self, exec_backend,
    ) -> None:
        """A row filter inherited identically into every scope's city producer
        (frame bound + population conjunct): the bodies are identical, so one
        relation serves both scopes; ``_src`` alone carries the frame-bound
        rewrite."""
        dialect, engine = exec_backend
        query = _band_wm_query(
            "90d", filters=["orders.ordered_at >= '2024-02-01' and orders.status = 'ok'"],
        )
        resp = await engine.execute(query)
        got = {
            (r["orders.region"], int(r["band"]),
             month_key(r["orders.ordered_at"])): float(r["w90"])
            for r in resp.data
        }
        assert got[("North", 1, "2024-02")] == pytest.approx(30.0)
        dry = await engine.execute(query, dry_run=True)
        assert _cm_count(dry.sql, dialect) == 2, cte_aliases(
            dry.sql, "_cm_", dialect=dialect,
        )

    async def test_same_aggregate_in_both_roles_shares_one_producer(
        self, trusted_backend,
    ) -> None:
        """Green pin — the cross-dataset dual-role shape (per-tier spend banded
        AND selected, tier in the grain) already shares one producer; interning
        must keep it that way with both roles' values correct."""
        dialect, engine = trusted_backend
        query = q(
            dimensions=["customers.tier", {"field": SPEND_BAND,
                                           "alias": "sband"}],
            metrics=[M, QueryMetric(
                metric="sum(customers.spend, partition_by=customers.tier)",
                alias="rt")],
        )
        resp = await engine.execute(query)
        got = {
            (r["customers.tier"], r["sband"]):
                (float(r["m"]),
                 None if r["rt"] is None else float(r["rt"]))
            for r in resp.data
        }
        assert got == {
            ("gold", "lo"): (30.0, 100.0), ("silver", "hi"): (40.0, 210.0),
            ("bronze", "lo"): (40.0, 40.0), (None, "lo"): (7.0, None),
        }
        dry = await engine.execute(query, dry_run=True)
        assert _cm_count(dry.sql, dialect) == 1, cte_aliases(
            dry.sql, "_cm_", dialect=dialect,
        )


class TestProducersThatMustStaySeparate:
    async def test_different_window_durations_stay_separate(
        self, exec_backend,
    ) -> None:
        dialect, engine = exec_backend
        dry = await engine.execute(_band_wm_query("90d", "45d"), dry_run=True)
        # One shared city producer + one windowed producer per duration.
        assert _cm_count(dry.sql, dialect) == 3, cte_aliases(
            dry.sql, "_cm_", dialect=dialect,
        )

    async def test_different_ranking_columns_stay_separate(
        self, exec_backend,
    ) -> None:
        """Default ``ordered_at`` vs an explicit joined ranking field: two
        producers, distinct values (green pin)."""
        dialect, engine = exec_backend
        query = q(dimensions=["orders.status"], metrics=[
            QueryMetric(metric="last(orders.amount)", alias="lb"),
            QueryMetric(metric="last(orders.amount, customers.signup_at)", alias="ls"),
        ])
        resp = await engine.execute(query)
        by = {r["orders.status"]: r for r in resp.data}
        assert float(by["ok"]["lb"]) == pytest.approx(7.0)
        assert float(by["ok"]["ls"]) == pytest.approx(5.0)
        dry = await engine.execute(query, dry_run=True)
        assert _cm_count(dry.sql, dialect) == 2, cte_aliases(
            dry.sql, "_cm_", dialect=dialect,
        )

    async def test_different_measure_filters_stay_separate(
        self, exec_backend,
    ) -> None:
        dialect, engine = exec_backend
        query = q(
            dimensions=["orders.region", BAND], time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount, window='90d')", alias="w"),
                QueryMetric(metric="sum(orders.ok_amount, window='90d')", alias="wok"),
            ],
        )
        resp = await engine.execute(query)
        got = {
            (r["orders.region"], int(r["band"]),
             month_key(r["orders.ordered_at"])): r
            for r in resp.data
        }
        cell = got[("North", 1, "2024-01")]
        assert float(cell["w"]) == pytest.approx(30.0)
        # ok_amount drops the Jan 20 'new' row.
        assert float(cell["wok"]) == pytest.approx(10.0)
        dry = await engine.execute(query, dry_run=True)
        # One shared city producer + one windowed producer per source field.
        assert _cm_count(dry.sql, dialect) == 3, cte_aliases(
            dry.sql, "_cm_", dialect=dialect,
        )

    def test_identity_separates_differing_inherited_filter_context(self) -> None:
        """D3 negative pin at the identity layer: two structurally equal
        producer bodies whose plans differ only in an inherited row-filter
        conjunct must carry different interning identities. (The renderer
        cannot produce this divergence inside one stage today, so the pin
        lives on the identity function itself.)"""
        identity = getattr(planned, "regroup_producer_identity", None)
        assert identity is not None, (
            "D3: planned.regroup_producer_identity is not "
            "implemented yet"
        )
        models = dev1838_datasets()
        bundle = ResolvedSourceBundle(
            dialect="postgres",
            population=models[0], referenced_datasets=models[1:],
        )
        base = plan.plan_query(query=q(
            dimensions=["orders.region", BAND],
            metrics=[M],
        ), bundle=bundle)
        filtered = plan.plan_query(query=q(
            dimensions=["orders.region", BAND],
            metrics=[M], filters=["orders.status = 'ok'"],
        ), bundle=bundle)
        (attach_a,) = base.regroup_attach_plans
        (attach_b,) = filtered.regroup_attach_plans
        assert identity(attach_a) != identity(attach_b)
        # Determinism: the same attach yields the same identity twice.
        first = identity(attach_a)
        again = identity(attach_a)
        assert first == again


class TestWarningsUnchangedBySharing:
    """D6 — warnings are keyed by semantic event, never by producer identity;
    interning must neither drop nor double-surface them (green pins)."""

    async def test_pushed_filter_names_each_producer_once(
        self, trusted_backend,
    ) -> None:
        """Two producers (the band's inner and ``cm``) each push the mixed-OR
        filter: one entry per metric; ``cm`` counts the CityA customer only."""
        _, engine = trusted_backend
        resp = await engine.execute(q(
            dimensions=[{"field": SPEND_BAND, "alias": "sband"}],
            metrics=[M, QueryMetric(metric="sum(customers.spend)", alias="cm")],
            filters=["orders.city = 'CityA' OR customers.tier = '__none__'"],
        ))
        pushed = pushed_filter_infos(resp)
        assert len({w.metric for w in pushed}) == 2, pushed
        assert all("city" in w.filter_text for w in pushed)
        (row,) = resp.data
        assert row["sband"] == "lo"
        assert float(row["m"]) == pytest.approx(30.0)
        assert float(row["cm"]) == pytest.approx(100.0)

    async def test_shared_producer_pushed_filter_reports_once(
        self, exec_backend,
    ) -> None:
        """The dual-role shape's ONE producer, consumed by both roles, pushes
        the host filter: exactly one entry — never one per consumer."""
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=["customers.tier", {"field": SPEND_BAND,
                                           "alias": "sband"}],
            metrics=[M, QueryMetric(
                metric="sum(customers.spend, partition_by=customers.tier)",
                alias="rt")],
            filters=["orders.city = 'CityA' OR customers.tier = '__none__'"],
        ))
        pushed = pushed_filter_infos(resp)
        assert len(pushed) == 1, [w.metric for w in pushed]
        (row,) = resp.data
        assert (row["customers.tier"], row["sband"]) == (
            "gold", "lo",
        )
        assert float(row["m"]) == pytest.approx(30.0)
        assert float(row["rt"]) == pytest.approx(100.0)

    async def test_shared_producer_shape_carries_no_spurious_warning(
        self, exec_backend,
    ) -> None:
        _, engine = exec_backend
        resp = await engine.execute(
            _band_wm_query("1y", filters=["orders.status = 'ok'"]),
        )
        assert not resp.warnings, [
            getattr(w, "kind", "?") for w in resp.warnings
        ]
