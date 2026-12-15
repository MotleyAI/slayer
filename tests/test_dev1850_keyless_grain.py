"""Keyless-grain dual-role cross-dataset partitioned aggregate.

Exact local/cross-dataset parity for a partitioned aggregate whose partition key
is absent from the query dimensions. A combined-position consumer (metric,
arithmetic/scalar composite, transform input, raw ORDER BY target) fails at plan time with the SAME ``not a query dimension`` ValueError
the local twin raises — never the internal ``missing a host / producer``
RuntimeError. A row-scope reference (any filter over the aggregate, ORDER BY the
dimension's name) executes row-routed exactly as it does
locally, with one producer relation and no combined twin.

Feature-missing today: the cross-dataset combined-consumer and row-scope shapes
raise the internal RuntimeError (the retired pin
``test_dual_role_without_partition_key_in_grain_unsupported`` documented it).
The local twins, the already-clean cross-dataset metric-only error, and the keyless banded-only shape are green today and stay green.
"""

from __future__ import annotations

import pytest

from slayer.ir.planned import MaskTyping
from slayer.engine.cardinality.relationship_safety import crossing_local_root_predicate, query_grain_witness
from slayer.engine.elaborate import resolve_homes
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.bind_inputs import bind_query_inputs
from slayer.engine.elaborate_env import type_and_split_filters
from slayer.ir.source_bundle import resolve_scope

from slayer.core.query import QueryMetric

from tests._dev1838_fixtures import (
    SPEND_BAND,
    _seed_duckdb,
    _seed_sqlite,
    cte_aliases,
    dev1838_datasets,
    gen,
    make_exec_engine,
    q,
)
from tests._engine_helpers import seeded_exec_engine
from tests._trusted import trusting_all

LOCAL_AGG = "sum(orders.amount, partition_by=orders.city)"
CM_AGG = "sum(customers.spend, partition_by=customers.tier)"
LOCAL_BAND = "CASE WHEN sum(orders.amount, partition_by=orders.city) > 25 THEN 'hi' ELSE 'lo' END"


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_backend(request):
    async for engine in make_exec_engine(request):
        yield request.param, engine


@pytest.fixture(params=["sqlite", "duckdb"])
async def trusted_backend(request):
    """``exec_backend`` over trusted relationships: pins the single-producer lowering."""
    seed = _seed_duckdb if request.param == "duckdb" else _seed_sqlite
    async with seeded_exec_engine(dialect=request.param, seed=seed,
                                  datasets=trusting_all(dev1838_datasets())) as (engine, _db):
        yield request.param, engine


def _cm_count(sql: str, dialect: str) -> int:
    return len(cte_aliases(sql, "_cm_", dialect=dialect))


def _dim(expression: str, name: str) -> dict:
    return {"field": expression, "alias": name}


# --------------------------------------------------------------------------- #
# Combined-position consumers reject the keyless grain — local == cross-dataset.
# --------------------------------------------------------------------------- #
_COMBINED_CONSUMER_CASES = [
    # A computed dimension banding the aggregate AND a combined consumer of it,
    # with the partition key absent from the dimensions. Cross-dataset RuntimeError
    # today; local twin already clean. (dims, metrics, order, filters, key)
    pytest.param(
        [_dim(LOCAL_BAND, "cband")],
        [QueryMetric(metric=LOCAL_AGG, alias="rt")],
        None, None, "city", id="dual_role_measure-local",
    ),
    pytest.param(
        [_dim(SPEND_BAND, "sband")],
        [QueryMetric(metric=CM_AGG, alias="rt")],
        None, None, "customers.tier", id="dual_role_measure-cross_model",
    ),
    pytest.param(
        [_dim(LOCAL_BAND, "cband")],
        [QueryMetric(metric="sum(orders.amount)", alias="m")],
        [{"field": LOCAL_AGG, "direction": "asc"}], None, "city",
        id="raw_order_target-local",
    ),
    pytest.param(
        [_dim(SPEND_BAND, "sband")],
        [QueryMetric(metric="sum(orders.amount)", alias="m")],
        [{"field": CM_AGG, "direction": "asc"}], None, "customers.tier",
        id="raw_order_target-cross_model",
    ),
    pytest.param(
        [_dim(LOCAL_BAND, "cband")],
        [QueryMetric(metric=f"{LOCAL_AGG} + 1", alias="rt")],
        None, None, "city", id="composite_operand-local",
    ),
    pytest.param(
        [_dim(SPEND_BAND, "sband")],
        [QueryMetric(metric=f"{CM_AGG} + 1", alias="rt")],
        None, None, "customers.tier", id="composite_operand-cross_model",
    ),
    pytest.param(
        [_dim(LOCAL_BAND, "cband")],
        [QueryMetric(metric=f"coalesce({LOCAL_AGG}, 0)", alias="rt")],
        None, None, "city", id="scalar_call_operand-local",
    ),
    pytest.param(
        [_dim(SPEND_BAND, "sband")],
        [QueryMetric(metric=f"coalesce({CM_AGG}, 0)", alias="rt")],
        None, None, "customers.tier", id="scalar_call_operand-cross_model",
    ),
    pytest.param(
        [_dim(LOCAL_BAND, "cband")],
        [QueryMetric(metric=f"rank({LOCAL_AGG}, direction='desc')", alias="rt")],
        None, None, "city", id="transform_input-local",
    ),
    pytest.param(
        [_dim(SPEND_BAND, "sband")],
        [QueryMetric(metric=f"rank({CM_AGG}, direction='desc')", alias="rt")],
        None, None, "customers.tier", id="transform_input-cross_model",
    ),
    # Already-clean today (no computed dimension): the aggregate is consumed only
    # as a metric — a combined position, so it stays rejected.
    pytest.param(
        ["orders.status"], [QueryMetric(metric=CM_AGG, alias="rt")],
        None, None, "customers.tier", id="measure_only-cross_model",
    ),
]


@pytest.mark.parametrize("dims,measures,order,filters,key", _COMBINED_CONSUMER_CASES)
async def test_combined_consumer_keyless_grain_rejected(
    dims, measures, order, filters, key,
) -> None:
    kw = {"dimensions": dims, "metrics": measures}
    if order:
        kw["order"] = order
    if filters:
        kw["filter"] = filters
    query = q(**kw)
    with pytest.raises(ValueError, match=r"not a query dimension") as ei:
        await gen(query)
    msg = str(ei.value)
    assert key in msg, msg
    assert "Add it to dimensions/time_dimensions" in msg, msg  # the remedy
    assert "missing a host / producer" not in msg  # never the internal RuntimeError
    assert "__regroup__" not in msg


async def test_filter_only_cross_model_aggregate_types_as_field(exec_backend) -> None:
    """A filter-only keyless aggregate is a field over its attached constituent: silver (210) keeps orders 3-5."""
    _, engine = exec_backend
    kw = {"metrics": [QueryMetric(metric="sum(orders.amount)", alias="m")]}
    direct = await engine.execute(q(dimensions=["orders.status"], filters=[f"{CM_AGG} > 100"], **kw))
    via = await engine.execute(q(
        dimensions=["orders.status", _dim(f"CASE WHEN {CM_AGG} > 100 THEN 1 ELSE 0 END", "above")],
        filters=["above = 1"], **kw,
    ))
    assert {r["orders.status"]: r["m"] for r in direct.data} == {"ok": pytest.approx(40.0)}
    assert {r["orders.status"]: r["m"] for r in via.data} == {"ok": pytest.approx(40.0)}


_ERROR_TEMPLATE = (
    "PartitionKeyError: The partition_by field '{key}' is not a query dimension.\n"
    "  at metric 'rt'\n"
    "  suggestion: Add it to dimensions/time_dimensions, or choose one of: {dims}."
)


async def test_keyless_dual_role_error_shape_matches_local() -> None:
    """The cross-dataset clean error is identical IN SHAPE to the local twin's —
    same wording, differing only in the offending key and the available dims."""
    local_query = q(
        dimensions=[_dim(LOCAL_BAND, "cband")],
        metrics=[QueryMetric(metric=LOCAL_AGG, alias="rt")],
    )
    cm_query = q(
        dimensions=[_dim(SPEND_BAND, "sband")],
        metrics=[QueryMetric(metric=CM_AGG, alias="rt")],
    )
    with pytest.raises(ValueError) as local_ei:
        await gen(local_query)
    with pytest.raises(ValueError) as cm_ei:
        await gen(cm_query)
    assert str(local_ei.value) == _ERROR_TEMPLATE.format(key="city", dims="cband")
    assert str(cm_ei.value) == _ERROR_TEMPLATE.format(
        key="customers.tier", dims="sband",
    )


# --------------------------------------------------------------------------- #
# Dimension-only consumption keeps the finer-grain exemption (executes keyless).
# --------------------------------------------------------------------------- #
async def test_keyless_banded_only_executes(trusted_backend) -> None:
    dialect, engine = trusted_backend
    query = q(
        dimensions=[_dim(SPEND_BAND, "sband")],
        metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
    )
    resp = await engine.execute(query)
    got = {r["sband"]: r["m"] for r in resp.data}
    assert got == {"hi": pytest.approx(40.0), "lo": pytest.approx(77.0)}
    dry = await engine.execute(query, dry_run=True)
    assert _cm_count(dry.sql, dialect) == 1, cte_aliases(
        dry.sql, "_cm_", dialect=dialect,
    )


# --------------------------------------------------------------------------- #
# Row-scope references execute row-routed — cross-dataset mirrors local exactly.
# --------------------------------------------------------------------------- #
async def test_keyless_filter_over_own_cross_model_aggregate_row_routes(
    trusted_backend,
) -> None:
    """The filter references the same aggregate the dimension bands: row-routed,
    the predicate applies per base row against the attached per-tier value before
    aggregation. Only silver rows (spend 210 > 100) survive → the 'lo' group is
    removed and 'hi' keeps its value. One producer, no combined twin."""
    dialect, engine = trusted_backend
    query = q(
        dimensions=[_dim(SPEND_BAND, "sband")],
        metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
        filters=[f"{CM_AGG} > 100"],
    )
    resp = await engine.execute(query)
    got = {r["sband"]: r["m"] for r in resp.data}
    assert got == {"hi": pytest.approx(40.0)}
    dry = await engine.execute(query, dry_run=True)
    assert _cm_count(dry.sql, dialect) == 1, cte_aliases(
        dry.sql, "_cm_", dialect=dialect,
    )


def test_filter_over_own_cross_model_aggregate_routes_row_not_combined() -> None:
    """The dim's OWN cross-dataset aggregate in a filter types as FIELD (row-scoped, attached), not metric."""
    models = dev1838_datasets()
    bundle = ResolvedSourceBundle(
        dialect="postgres",
        population=models[0], referenced_datasets=list(models[1:]),
    )
    query = q(
        dimensions=[_dim(SPEND_BAND, "sband")],
        metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
        filters=[f"{CM_AGG} > 100"],
    )
    scope = resolve_scope(bundle=bundle)
    prebound = bind_query_inputs(query=query, bundle=bundle, scope=scope)
    homes = resolve_homes(prebound, bundle=bundle, scope=scope)
    crossing_root = crossing_local_root_predicate(scope=scope, bundle=bundle, homes=homes)
    _, typings = type_and_split_filters(
        prebound, witness=query_grain_witness(scope=scope, bundle=bundle), crossing_root=crossing_root, homes=homes,
    )
    assert [(t.typing, t.stratum) for t in typings] == [(MaskTyping.FIELD, 1)]


async def test_keyless_order_by_dimension_name_cross_model_row_routes(
    trusted_backend,
) -> None:
    """ORDER BY the computed dimension's NAME sorts by the banded value and stays
    row-routed — no combined attach synthesized for the order reference."""
    dialect, engine = trusted_backend
    query = q(
        dimensions=[_dim(SPEND_BAND, "sband")],
        metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
        order=[{"field": "orders.sband", "direction": "asc"}],
    )
    resp = await engine.execute(query)
    rows = [(r["sband"], r["m"]) for r in resp.data]
    assert rows == [("hi", pytest.approx(40.0)), ("lo", pytest.approx(77.0))]
    dry = await engine.execute(query, dry_run=True)
    assert _cm_count(dry.sql, dialect) == 1, cte_aliases(
        dry.sql, "_cm_", dialect=dialect,
    )


# Local twins — the mirror the cross-dataset shapes must match (green today).
async def test_keyless_filter_over_own_local_aggregate_row_routes(
    exec_backend,
) -> None:
    _, engine = exec_backend
    resp = await engine.execute(q(
        dimensions=[_dim(LOCAL_BAND, "cband")],
        metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
        filters=[f"{LOCAL_AGG} > 25"],
    ))
    got = {r["cband"]: r["m"] for r in resp.data}
    assert got == {"hi": pytest.approx(107.0)}


async def test_keyless_order_by_dimension_name_local_row_routes(
    exec_backend,
) -> None:
    _, engine = exec_backend
    resp = await engine.execute(q(
        dimensions=[_dim(LOCAL_BAND, "cband")],
        metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
        order=[{"field": "orders.cband", "direction": "asc"}],
    ))
    rows = [(r["cband"], r["m"]) for r in resp.data]
    assert rows == [("hi", pytest.approx(107.0)), ("lo", pytest.approx(10.0))]
