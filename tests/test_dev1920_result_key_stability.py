"""Result keys do not depend on the spelling (spec: aggregations/functional-form › Result keys are unchanged)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.query import SlayerQuery
from tests._dev1920_fixtures import FISCAL_QUARTER, StoreFactory, make_store, run  # noqa: F401 — fixture
from tests._dev2598_fixtures import folded

MONTH = {"field": "orders.created_at", "granularity": "month"}

#: (unnamed metric, its result key).
METRIC_KEYS = [
    ("sum(orders.amount)", "orders.amount_sum"),
    ("count(orders.*)", "orders._count"),
    ("sum(orders.amount) / count(orders.*)", "orders.amount_sum_count"),
    ("sum(orders.amount) FILTER (WHERE orders.status = 'paid')", "orders.amount_sum_filter_status_paid"),
    ('sum(orders."amount")', "orders.amount_sum"),
    ("sum(customers.regions.population)", "customers.regions.population_sum"),
    ("count(customers.*)", "customers._count"),
    ("count(customers.name)", "customers.name_count"),
    ("percentile(orders.price, p=0.9)", "orders.price_percentile_p_0_9"),
    ("percentile(orders.price, 0.9)", "orders.price_percentile_p_0_9"),
    ("last(orders.balance, orders.updated_at)", "orders.balance_last_updated_at"),
    ("weighted_avg(orders.price, orders.amount)", "orders.price_weighted_avg_weight_amount"),
    ("count_distinct(orders.customer_id)", "orders.customer_id_count_distinct"),
    ("sum(orders.amount::INT)", "orders.cast_amount_as_int_sum"),
    ("sum(CAST(orders.amount AS INT))", "orders.cast_amount_as_int_sum"),
    ("sum(orders.amount) * {k}", "orders.amount_sum_k"),
    ("sum(orders.amount) / max(orders.price) + min(orders.balance)", "orders.amount_sum_price_max_balance_min"),
    ("avg(orders.price) - min(orders.price)", "orders.price_avg_price_min"),
    # 48 characters: the longest name kept whole.
    ("sum(orders.amount) + sum(orders.price) + sum(orders.balance) + count(orders.*) + max(orders.price)",
     "orders.amount_sum_price_sum_balance_sum_count_price_max"),
    # Over 48 characters: folded once, with a hash of the composed name.
    ("sum(orders.amount) + sum(orders.price) + sum(orders.balance) + count(orders.*) + max(orders.price) + min(orders.price)",
     "orders." + folded("amount_sum_price_sum_balance_sum_count_price_max_price_min")),
    ("sum(orders.amount) FILTER (WHERE orders.status = 'paid' AND orders.region = 'North')",
     "orders.amount_sum_filter_status_paid_and_region_north"),
]

#: (query fields, the result keys in order).
QUERY_KEYS = [
    pytest.param({"metrics": ["cumsum(sum(orders.amount))"], "time_dimensions": [MONTH]},
                 ["orders.created_at", "orders.cumsum_amount_sum"], id="transform"),
    pytest.param({"metrics": ["sum(orders.amount, window='30d')"], "time_dimensions": [MONTH]},
                 ["orders.created_at", "orders.amount_sum_window_30d"], id="window-kwarg"),
    pytest.param({"metrics": ["sum(orders.amount)"], "dimensions": ["sum(orders.amount, partition_by=orders.region)"]},
                 ["orders.amount_sum_partition_by_region", "orders.amount_sum"], id="partitioned-dimension"),
    pytest.param({"metrics": ["sum(orders.amount)"], "dimensions": ["upper(orders.status)"]},
                 ["orders.upper_status", "orders.amount_sum"], id="scalar-dimension"),
    pytest.param({"metrics": ["sum(orders.amount)"], "dimensions": ["orders.status || '-' || orders.region"]},
                 ["orders.concat_concat_status_region", "orders.amount_sum"], id="concat-dimension"),
    pytest.param({"metrics": ["sum(orders.amount)"],
                  "dimensions": ["case when sum(orders.amount, partition_by=orders.customer_id) > 50 then 'high' else 'other' end"]},
                 ["orders." + folded("iif_amount_sum_partition_by_customer_id_50_high_other"), "orders.amount_sum"],
                 id="hashed-dimension"),
    pytest.param({"metrics": ["sum(orders.amount)"], "dimensions": ["date_trunc('month', orders.created_at)"]},
                 ["orders.created_at", "orders.amount_sum"], id="date-trunc-dimension"),
    pytest.param({"metrics": ["sum(orders.amount)"], "time_dimensions": ["date_trunc('month', orders.created_at)"]},
                 ["orders.created_at", "orders.amount_sum"], id="date-trunc-time-dimension"),
    pytest.param({"metrics": ["sum(orders.amount)"], "dimensions": ["date_trunc('fiscal_quarter', orders.created_at)"]},
                 ["orders.created_at", "orders.amount_sum"], id="custom-granularity-dimension"),
]

#: (unnamed computed-dimension expression, its auto-name).
DIMENSION_NAMES = [
    ("sum(orders.amount, partition_by=orders.region)", "amount_sum_partition_by_region"),
    ("count(*, partition_by=region)", "_count_partition_by_region"),
    ("case when sum(orders.amount, partition_by=orders.customer_id) > 50 then 'high' else 'other' end",
     folded("iif_amount_sum_partition_by_customer_id_50_high_other")),
    ("case when sum(amount, partition_by=customer_id) > 50 and count(*, partition_by=customer_id) > 1 "
     "then 'high' else 'other' end",
     folded("iif_amount_sum_partition_by_customer_id_50_and_count_partition_by_customer_id_1_high_other")),
]


async def _keys(factory: StoreFactory, fields: dict[str, Any]) -> list[str]:
    storage = await factory(granularities=[FISCAL_QUARTER])
    resp = await run(storage, {"population": "orders", **fields})
    return resp.columns


@pytest.mark.parametrize(("measure", "key"), METRIC_KEYS)
async def test_measure_key(make_store: StoreFactory, measure: str, key: str) -> None:  # noqa: F811
    assert await _keys(make_store, {"metrics": [measure], "variables": {"k": 2}}) == [key]


@pytest.mark.parametrize(("fields", "keys"), QUERY_KEYS)
async def test_query_keys(make_store: StoreFactory, fields: dict, keys: list[str]) -> None:  # noqa: F811
    assert await _keys(make_store, fields) == keys


@pytest.mark.parametrize(("expression", "name"), DIMENSION_NAMES)
async def test_computed_dimension_auto_name(make_store: StoreFactory, expression: str,  # noqa: F811
                                            name: str) -> None:
    [dim] = SlayerQuery.model_validate({"population": "orders", "dimensions": [expression]}).dimensions or []
    assert dim.ref is None
    keys = await _keys(make_store, {"dimensions": [expression], "metrics": ["count(orders.*)"]})
    assert keys == [f"orders.{name}", "orders._count"]
