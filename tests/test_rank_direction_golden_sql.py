"""Golden SQL for rank-family window ordering and NULL isolation; mechanics in ``tests/_golden_harness.py``."""

from __future__ import annotations

from pathlib import Path

from slayer.core.query import QueryMetric, SlayerQuery

from tests._dev1847_fixtures import gen, sales_q
from tests._golden_harness import bind_golden_tests, record_raise
from tests._rank_direction_fixtures import DIALECTS

GOLDEN_PATH = Path(__file__).parent / "golden" / "rank_direction_sql_baseline.json"

# ``<case_id>::<dialect>`` -> why this entry is allowed to change right now.
ALLOWED_DELTAS: dict[str, str] = {}


def _q(expression: str, dimensions: list[str]) -> SlayerQuery:
    return sales_q(dimensions=dimensions, metrics=[QueryMetric(metric=expression, alias="r")])


def _cases() -> dict[str, SlayerQuery]:
    region, region_city = ["sales.region"], ["sales.region", "sales.city"]
    return {
        "rank/asc": _q("rank(sum(sales.amount), direction='asc')", region),
        "rank/desc": _q("rank(sum(sales.amount), direction='desc')", region),
        "rank/asc_partitioned": _q("rank(sum(sales.amount), partition_by=sales.region, direction='asc')", region_city),
        "dense_rank/asc": _q("dense_rank(sum(sales.amount), direction='asc')", region),
        "dense_rank/desc": _q("dense_rank(sum(sales.amount), direction='desc')", region),
        "ntile/n4": _q("ntile(sum(sales.amount), n=4)", region),
        "percent_rank/plain": _q("percent_rank(sum(sales.amount))", region),
        "ntile/n4_desc": _q("ntile(sum(sales.amount), n=4, direction='desc')", region),
        "percent_rank/desc": _q("percent_rank(sum(sales.amount), direction='desc')", region),
        "rank/non_numeric": _q("rank(min(sales.city), direction='asc')", region),
        "rank/two_keys_partitioned": _q(
            "rank(order_by=[desc(sum(sales.amount)), asc(sales.city)], partition_by=sales.region)", region_city),
        **{
            f"{fn}/two_keys_{first}_{second}": _q(
                f"{fn}(order_by=[{first}(sum(sales.amount)), {second}(sales.city)]{n})", region_city)
            for fn, n in [("rank", ""), ("dense_rank", ""), ("ntile", ", n=2"), ("percent_rank", "")]
            for first, second in [("desc", "asc"), ("asc", "desc")]
        },
    }


async def _generate_one(query: SlayerQuery, dialect: str):
    """Emitted SQL, or a structured record of the raised error."""
    try:
        return await gen(query, dialect=dialect)
    except Exception as exc:  # noqa: BLE001 — the exception itself is contract
        return record_raise(exc)


bind_golden_tests(
    namespace=globals(),
    golden_path=GOLDEN_PATH,
    cases=_cases,
    dialects=DIALECTS,
    allowed=ALLOWED_DELTAS,
    generate_one=_generate_one,
)


def test_no_case_records_an_error(baseline) -> None:
    assert not [k for k, v in baseline.items() if isinstance(v, dict) and "error" in v]
