"""Law 11, product factorisation (architecture/semantics.arc42.md §3): an inferred product-anchor query measuring one
group's aggregates returns the reduced query's rows paired with every cell of the other groups' anchors."""

from __future__ import annotations

from typing import Any, Optional

import pytest

from slayer.engine.query_engine import SlayerResponse

from tests._dev2015_fixtures import bucket_key
from tests._dev2212_fixtures import BACKENDS, rounded, run, seed_engine

R, P = "customers.region", "tickets.priority"
SPINE = [{"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}]

#: id → (metric, spine only)
MEASURES: dict[str, tuple[str, bool]] = {
    "count": ("customers.customer_count", False),
    "join-sum": ("sum(orders.amount)", False),
    "ratio": ("customers.customer_count / orders.total_revenue", False),
    "cumsum": ("cumsum(customers.customer_count)", True),
    "second-order": ("sum(sum(orders.amount))", False),
}
FILTERS: dict[str, list[str]] = {
    "none": [],
    "other-group": ["tickets.priority = 'low'"],
    "home-group": ["customers.segment = 'retail'"],
}


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _cells(resp: SlayerResponse, dims: list[str], *, spine: bool) -> list[tuple]:
    def key(r: dict[str, Any]) -> tuple:
        return (*(r[d] for d in dims), *((bucket_key(r["time_spine.timestamp"]),) if spine else ()))
    return sorted(((key(r), rounded(r["v"])) for r in resp.data), key=repr)


def _cases() -> list[Any]:
    out = []
    for mid, (_, spine_only) in MEASURES.items():
        for spine in ((True,) if spine_only else (False, True)):
            for fid in FILTERS:
                out.append(pytest.param(mid, spine, fid, id=f"{mid}-{'spine' if spine else 'flat'}-{fid}"))
    return out


@pytest.mark.parametrize("measure, spine, filters", _cases())
async def test_a_product_query_factorises_into_the_reduced_query_and_the_other_anchors(
        backend: str, measure: str, spine: bool, filters: str) -> None:
    metric = {"metric": MEASURES[measure][0], "alias": "v"}
    common: dict[str, Any] = {"metrics": [metric], "filter": FILTERS[filters] or None}
    if spine:
        common["time_dimensions"] = SPINE
    async with seed_engine(backend) as eng:
        product = await run(eng, dimensions=[R, P], **common)
        reduced = await run(eng, dimensions=[R], **common)
        other = await run(eng, dimensions=[P], filters=FILTERS[filters] or None)
    priorities = sorted(r[P] for r in other.data)
    expected: list[tuple[tuple, Optional[float]]] = sorted(
        (((*k[:1], p, *k[1:]), v) for k, v in _cells(reduced, [R], spine=spine) for p in priorities), key=repr)
    assert expected, "the reduced query returns no rows"
    assert _cells(product, [R, P], spine=spine) == expected
