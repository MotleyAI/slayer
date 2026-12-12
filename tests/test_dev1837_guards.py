"""Guard rework (design D5) — both directions.

Lifted direction: a row regroup attach (computed dimension) with a transform
metric renders in both chains; the old catch-all arm is gone from the
source, and the windowed/ranked arm is lifted (its absence is
scanned in tests/test_dev1835_guards.py); the cross-dataset arm is lifted
(row-attach × cross-dataset now broadcasts); the CTE-body arms are lifted
(nested attaches hoist — the positive contract below and
the residue scan in tests/test_dev1838_cte_body_lifts.py). Also pinned: the
two stale stage_planner issue refs re-pointed (D5).
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

import slayer
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.plan import plan_query
from slayer.sql.generator import SQLGenerator

from slayer.core.query import QueryMetric

from tests._dev1837_fixtures import (
    BAND35,
    dev1837_datasets,
    gen,
    month_td,
    q,
)

BAND = {"field": BAND35, "alias": "band"}

#: The lifted windowed/ranked arm — kept only as the no-residue scan needle
#: (tests/test_dev1835_guards.py imports it).
ARM_WINDOWED_RANKED = (
    "A row regroup attach (computed dimension) combined with a windowed or "
    "ranked measure is not yet supported (DEV-1835)."
)
ARM_CROSS_DATASET = (
    "A row regroup attach (computed dimension) combined with a cross-model "
    "measure is not yet supported (DEV-1836)."
)
#: The lifted CTE-body arms — kept only as no-residue scan needles
#: (tests/test_dev1838_cte_body_lifts.py imports them).
ARM_ROW_CTE_BODY = (
    "A row regroup attach (computed dimension) nested in a CTE body is not "
    "yet supported (DEV-1838)."
)
ARM_COMBINED_CTE_BODY = (
    "A partitioned-aggregate regroup attach nested in a CTE body is not yet "
    "supported (DEV-1838)."
)

#: The lifted catch-all arm — must survive nowhere in the package.
OLD_ARM_FRAGMENT = (
    "combined with a cross-model / windowed / ranked / transform measure, "
    "or nested in a CTE body, is not yet supported (DEV-1824)"
)
#: The two stage_planner messages whose stale issue refs D5 re-points.
STALE_PLANNER_FRAGMENTS = (
    "inside a computed dimension (e.g. 'customers.spend:sum(partition_by=...)') "
    "is not yet supported (DEV-1824)",
    "whose producer itself needs a cross-model or nested-regroup CTE "
    "is not yet supported (DEV-1824)",
)


def _normalized(text: str) -> str:
    """Source text with whitespace and quotes collapsed, so a string literal
    wrapped across source lines still matches its runtime message."""
    return re.sub(r"[\s\"']+", "", text)


def _sources_containing(fragment: str) -> list:
    package_root = Path(slayer.__file__).parent
    needle = _normalized(fragment)
    return [
        str(p) for p in package_root.rglob("*.py")
        if needle in _normalized(p.read_text())
    ]


def _bundle() -> ResolvedSourceBundle:
    models = dev1837_datasets()
    return ResolvedSourceBundle(
        dialect="postgres",
        population=models[0], referenced_datasets=list(models[1:]),
    )


class TestLiftedDirection:
    @pytest.mark.parametrize(
        "formula", ["cumsum(sum(orders.amount))", "time_shift(sum(orders.amount), -1)"],
    )
    async def test_band_with_transform_renders(self, formula: str) -> None:
        sql = await gen(q(
            dimensions=["orders.region", BAND],
            time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="m"),
                QueryMetric(metric=formula, alias="x"),
            ],
        ))
        assert "__regroup__" not in sql, sql

    async def test_band_with_partitioned_and_transform_renders(self) -> None:
        """The cross-dataset chain's lifted direction (Codex F8 — behavioral
        negative alongside the source scan)."""
        sql = await gen(q(
            dimensions=["orders.region", BAND],
            time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="m"),
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="rt"),
                QueryMetric(metric="time_shift(sum(orders.amount), -1)", alias="prev"),
            ],
        ))
        assert "__regroup__" not in sql, sql

    def test_old_catch_all_arm_has_no_remaining_references(self) -> None:
        assert not _sources_containing(OLD_ARM_FRAGMENT)


class TestRemainingArmsExactMessages:
    async def test_windowed_measure_renders(self) -> None:
        """Lifted direction: the former windowed-arm shape renders
        (executed ground truth: the band-wm matrix cell)."""
        sql = await gen(q(
            dimensions=["orders.region", BAND],
            time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="m"),
                QueryMetric(metric="sum(orders.amount, window='1y')", alias="w"),
            ],
        ))
        assert "__regroup__" not in sql, sql

    async def test_ranked_measure_renders(self) -> None:
        """Lifted direction: the former ranked-arm shape renders."""
        sql = await gen(q(
            dimensions=["orders.region", BAND],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="m"),
                QueryMetric(metric="last(orders.amount)", alias="l"),
            ],
        ))
        assert "__regroup__" not in sql, sql

    async def test_cross_model_measure_arm_is_lifted(self) -> None:
        """The band × cross-dataset arm is lifted: it renders (the cross-dataset
        metric broadcasts across the host-derived band) and the old arm message
        is gone from the sources."""
        sql = await gen(q(
            dimensions=["orders.region", BAND],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="m"),
                QueryMetric(metric="sum(customers.spend)", alias="cm"),
            ],
        ))
        assert "__regroup__" not in sql, sql
        assert not _sources_containing(ARM_CROSS_DATASET)


class TestCteBodyArms:
    """The former CTE-body deferrals are lifted: an
    attach-carrying plan renders as a CTE body whose producer relations hoist
    into the enclosing statement's flat WITH (the D2 split), leaving a
    WITH-free body with no leaked placeholder."""

    @staticmethod
    def _split_cte_body(planned, bundle):
        generator = SQLGenerator(dialect="postgres")
        generator.install_generation()
        generator._gen_attached_types = planned.attached_types
        hoisted, body = generator._split_ast_ctes(generator._build_from_planned(
            planned, bundle=bundle, as_cte_body=True, reuse_allocator=True,
        ))
        return hoisted, body.sql(dialect="postgres", pretty=True)

    def _assert_hoistable(self, hoisted, body: str) -> None:
        assert any(e.name.startswith("_cm_") for e in hoisted)
        parsed = sqlglot.parse_one(body, read="postgres")
        assert not list(parsed.find_all(exp.With)), body
        assert "__regroup__" not in body

    def test_row_attach_renders_as_hoistable_cte_body(self) -> None:
        bundle = _bundle()
        planned = plan_query(query=q(
            dimensions=["orders.region", BAND],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
        ), bundle=bundle)
        self._assert_hoistable(*self._split_cte_body(planned, bundle))

    def test_combined_attach_renders_as_hoistable_cte_body(self) -> None:
        bundle = _bundle()
        planned = plan_query(query=q(
            dimensions=["orders.region"],
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="rt"),
            ],
        ), bundle=bundle)
        self._assert_hoistable(*self._split_cte_body(planned, bundle))


class TestStalePlannerRefsRepointed:
    """D5 — only the two demonstrably stale stage_planner issue refs move."""

    def test_stale_fragments_gone_from_source(self) -> None:
        offenders = [
            (path, frag)
            for frag in STALE_PLANNER_FRAGMENTS
            for path in _sources_containing(frag)
        ]
        assert not offenders, offenders

    async def test_cross_model_dim_source_unattributable_partition_rejected(
        self,
    ) -> None:
        # The blanket "cross-model source in a computed dimension" guard is
        # lifted; the residual check is attributability — `region` is a host
        # field, unreachable from the customers root.
        cband = (
            "CASE WHEN sum(customers.spend, partition_by=orders.region) > 100 "
            "THEN 1 ELSE 0 END"
        )
        query = q(
            dimensions=["orders.region", {"field": cband, "alias": "cband"}],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
            to_many_handling="broadcast",
        )
        with pytest.raises(ValueError, match=r"partition_by") as ei:
            await gen(query)
        msg = str(ei.value)
        assert "region" in msg
        assert "DEV-1824" not in msg
