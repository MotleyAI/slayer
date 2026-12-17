"""A stage's own time dimension is the transform time axis (shift/change/cumsum/last/windowed) and carries the functional surfaces (gran-order key, suffixed keys)."""

from __future__ import annotations

import os
import tempfile

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import OrderItem, SlayerQuery, TimeDimension
from tests._dev1471_fixtures import (
    BACKENDS,
    MONTHLY_INNER as _INNER,
    MONTHLY_ROWS as _MONTHLY,
    date_str,
    make_engine,
    orders_dataset,
    orders_table_spec,
    region_chain_datasets,
    region_chain_tables,
)

TG = TimeGranularity


async def _exec_outer(backend: str, tmp: str, outer: SlayerQuery, *, tables=None, datasets=None, inner=None):
    engine = await make_engine(
        backend, base_dir=os.path.join(tmp, "store"),
        db_path=os.path.join(tmp, f"t.{backend}"),
        tables=tables or [orders_table_spec(_MONTHLY)], datasets=datasets or [orders_dataset()],
    )
    return await engine.execute(query=[inner or _INNER, outer])


def _by_month(data: list[dict], value_key: str) -> dict:
    return {date_str(r["s1.created_at"]): r[value_key] for r in data}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_time_shift_over_stage_time_dimension(backend: str) -> None:
    outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [TimeDimension(field="s1.created_at", granularity=TG.MONTH)],
        "metrics": [
            {"metric": "sum(s1.rev)"},
            {"metric": "time_shift(sum(s1.rev), -1, 'month')", "alias": "prev"},
        ],
    })
    with tempfile.TemporaryDirectory() as tmp:
        resp = await _exec_outer(backend, tmp, outer)
    assert _by_month(resp.data, "prev") == {
        "2025-01-01": None, "2025-02-01": 100.0, "2025-03-01": 200.0, "2025-04-01": 300.0,
    }


@pytest.mark.parametrize("backend", BACKENDS)
async def test_change_and_cumsum_over_stage_time_dimension(backend: str) -> None:
    outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [TimeDimension(field="s1.created_at", granularity=TG.MONTH)],
        "metrics": [
            {"metric": "change(sum(s1.rev))", "alias": "chg"},
            {"metric": "cumsum(sum(s1.rev))", "alias": "cum"},
        ],
    })
    with tempfile.TemporaryDirectory() as tmp:
        resp = await _exec_outer(backend, tmp, outer)
    assert _by_month(resp.data, "chg") == {
        "2025-01-01": None, "2025-02-01": 100.0, "2025-03-01": 100.0, "2025-04-01": 100.0,
    }
    assert _by_month(resp.data, "cum") == {
        "2025-01-01": 100.0, "2025-02-01": 300.0, "2025-03-01": 600.0, "2025-04-01": 1000.0,
    }


@pytest.mark.parametrize("backend", BACKENDS)
async def test_last_over_stage_time_dimension(backend: str) -> None:
    outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [TimeDimension(field="s1.created_at", granularity=TG.MONTH)],
        "metrics": [{"metric": "last(sum(s1.rev))", "alias": "lst"}],
    })
    with tempfile.TemporaryDirectory() as tmp:
        resp = await _exec_outer(backend, tmp, outer)
    assert set(_by_month(resp.data, "lst").values()) == {400.0}


# A dataset holding exactly the inner stage's monthly rows — the spec's reference
# for "identical to the same shapes evaluated over a model-backed dataset".
def _monthly_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="monthly", sql_table="monthly", data_source="ds",
        default_time_dimension="month_ts",
        fields=[
            DatasetField(name="month_ts", expression="month_ts", datatype=DataType.DATETIME),
            DatasetField(name="rev", expression="rev", datatype=DataType.FLOAT),
        ],
    )


_MONTHLY_DATASET_TABLE = {
    "name": "monthly",
    "columns": [("month_ts", "TIMESTAMP"), ("rev", "DOUBLE")],
    "rows": [("2025-01-01", 100.0), ("2025-02-01", 200.0), ("2025-03-01", 300.0), ("2025-04-01", 400.0)],
}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_windowed_aggregate_over_stage_time_dimension(backend: str) -> None:
    """rev:sum(window='60d') on the stage bucket equals the dataset-backed evaluation
    over a dataset holding the same monthly rows (transforms spec equivalence)."""
    def windowed(pop: str) -> list:
        return [{"metric": f"sum({pop}.rev, window='60d')", "alias": "win"}]

    stage_outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [TimeDimension(field="s1.created_at", granularity=TG.MONTH)],
        "metrics": windowed("s1"),
    })
    model_query = SlayerQuery.model_validate({
        "population": "monthly",
        "time_dimensions": [TimeDimension(field="monthly.month_ts", granularity=TG.MONTH)],
        "metrics": windowed("monthly"),
    })
    with tempfile.TemporaryDirectory() as tmp:
        stage_resp = await _exec_outer(backend, tmp, stage_outer)
        model_engine = await make_engine(
            backend, base_dir=os.path.join(tmp, "model_store"),
            db_path=os.path.join(tmp, f"m.{backend}"),
            tables=[_MONTHLY_DATASET_TABLE], datasets=[_monthly_dataset()],
        )
        model_resp = await model_engine.execute(model_query)
    stage = _by_month(stage_resp.data, "win")
    model = {date_str(r["monthly.month_ts"]): r["win"] for r in model_resp.data}
    assert stage == model
    assert model  # guard against an empty-vs-empty false pass


@pytest.mark.parametrize("backend", BACKENDS)
async def test_time_shift_over_multi_hop_flat_time_dimension(backend: str) -> None:
    tables = region_chain_tables(
        regions=[(10, "A", "2025-01-10"), (11, "B", "2025-02-10"), (12, "C", "2025-03-10")],
        customers=[(100, 10), (101, 11), (102, 12)],
        orders=[(1000, 100), (1001, 100), (1002, 101), (1003, 102), (1004, 102), (1005, 102)],
    )
    inner = SlayerQuery.model_validate({
        "name": "s1", "population": "orders",
        "time_dimensions": [TimeDimension(
            field="customers.regions.last_activity_at", granularity=TG.MONTH,
        )],
        "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
    })
    col = "customers__regions__last_activity_at"
    outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [TimeDimension(field=f"s1.{col}", granularity=TG.MONTH)],
        "metrics": [
            {"metric": "sum(s1.n)"},
            {"metric": "time_shift(sum(s1.n), -1, 'month')", "alias": "prev"},
        ],
    })
    with tempfile.TemporaryDirectory() as tmp:
        resp = await _exec_outer(backend, tmp, outer, tables=tables, datasets=region_chain_datasets(), inner=inner)
    prev = {date_str(r[f"s1.{col}"]): r["prev"] for r in resp.data}
    assert prev == {"2025-01-01": None, "2025-02-01": 2, "2025-03-01": 1}


# --- two stage time dimensions: main_time_dimension, else the surviving default ---
# NOTE: spec scenario names created_at month+year (one field); same-field
# selection is deferred (DEV-1925), so this uses two distinct fields.
# shipped_at is constant so ``change`` over the created_at axis is unambiguous
# and differs from the shipped_at axis (which would be all-NULL, one bucket).
_TWO_TD_ROWS = [
    (1, 100, 100.0, "W", "2025-01-15", "2025-06-01"),
    (2, 101, 250.0, "E", "2025-02-15", "2025-06-01"),
    (3, 102, 400.0, "N", "2025-03-15", "2025-06-01"),
]
_TWO_TD_INNER = SlayerQuery.model_validate({
    "name": "s1", "population": "orders",
    "dimensions": ["orders.created_at", "orders.shipped_at"],
    "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
})


async def _two_td_engine(backend: str, tmp: str):
    return await make_engine(
        backend, base_dir=os.path.join(tmp, "store"),
        db_path=os.path.join(tmp, f"t.{backend}"),
        tables=[orders_table_spec(_TWO_TD_ROWS)], datasets=[orders_dataset()],
    )


@pytest.mark.parametrize("backend", BACKENDS)
async def test_two_stage_time_dimensions_without_main_default_to_the_surviving_axis(backend: str) -> None:
    outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [
            TimeDimension(field="s1.created_at", granularity=TG.MONTH),
            TimeDimension(field="s1.shipped_at", granularity=TG.MONTH),
        ],
        "metrics": [{"metric": "change(sum(s1.rev))", "alias": "chg"}],
    })
    with tempfile.TemporaryDirectory() as tmp:
        engine = await _two_td_engine(backend, tmp)
        resp = await engine.execute(query=[_TWO_TD_INNER, outer])
    # orders' default created_at survives in s1, so it breaks the tie (time-spine spec).
    chg = {date_str(r["s1.created_at"]): r["chg"] for r in resp.data}
    assert chg == {"2025-01-01": None, "2025-02-01": 150.0, "2025-03-01": 150.0}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_main_time_dimension_selects_stage_axis(backend: str) -> None:
    outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [
            TimeDimension(field="s1.created_at", granularity=TG.MONTH),
            TimeDimension(field="s1.shipped_at", granularity=TG.MONTH),
        ],
        "main_time_dimension": "s1.created_at",
        "metrics": [{"metric": "change(sum(s1.rev))", "alias": "chg"}],
    })
    with tempfile.TemporaryDirectory() as tmp:
        engine = await _two_td_engine(backend, tmp)
        resp = await engine.execute(query=[_TWO_TD_INNER, outer])
    # change over the created_at axis (shipped_at constant ⇒ shipped axis would be all NULL).
    chg = {date_str(r["s1.created_at"]): r["chg"] for r in resp.data}
    assert chg == {"2025-01-01": None, "2025-02-01": 150.0, "2025-03-01": 150.0}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_order_by_selects_stage_axis(backend: str) -> None:
    def outer(metric: str, **extra) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "population": "s1",
            "time_dimensions": [
                TimeDimension(field="s1.created_at", granularity=TG.MONTH),
                TimeDimension(field="s1.shipped_at", granularity=TG.MONTH),
            ],
            "metrics": [{"metric": metric, "alias": "chg"}], **extra,
        })

    with tempfile.TemporaryDirectory() as tmp:
        engine = await _two_td_engine(backend, tmp)
        named = await engine.execute(query=[_TWO_TD_INNER, outer("change(sum(s1.rev), order_by=s1.shipped_at)")])
        main = await engine.execute(
            query=[_TWO_TD_INNER, outer("change(sum(s1.rev))", main_time_dimension="s1.shipped_at")])
    # One shipped bucket per created month: no previous bucket on the shipped axis.
    expected = {"2025-01-01": None, "2025-02-01": None, "2025-03-01": None}
    assert {date_str(r["s1.created_at"]): r["chg"] for r in main.data} == expected
    assert {date_str(r["s1.created_at"]): r["chg"] for r in named.data} == expected


# --- functional surfaces on a stage time dimension ---
@pytest.mark.parametrize("backend", BACKENDS)
async def test_order_by_stage_bucket(backend: str) -> None:
    outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [TimeDimension(field="s1.created_at", granularity=TG.MONTH)],
        "metrics": [{"metric": "sum(s1.rev)"}],
        "order": [OrderItem.model_validate({"field": "date_trunc('month', s1.created_at)", "direction": "desc"})],
    })
    with tempfile.TemporaryDirectory() as tmp:
        resp = await _exec_outer(backend, tmp, outer)
    buckets = [date_str(r["s1.created_at"]) for r in resp.data]
    assert buckets == ["2025-04-01", "2025-03-01", "2025-02-01", "2025-01-01"]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_two_granularities_of_one_stage_column(backend: str) -> None:
    outer = SlayerQuery.model_validate({
        "population": "s1",
        "time_dimensions": [
            TimeDimension(field="s1.created_at", granularity=TG.MONTH),
            TimeDimension(field="s1.created_at", granularity=TG.YEAR),
        ],
        "metrics": [{"metric": "sum(s1.rev)"}],
    })
    with tempfile.TemporaryDirectory() as tmp:
        resp = await _exec_outer(backend, tmp, outer)
    assert resp.data, "expected rows"
    keys = set(resp.data[0].keys())
    assert "s1.created_at.month" in keys
    assert "s1.created_at.year" in keys
    years = {date_str(r["s1.created_at.year"]) for r in resp.data}
    assert years == {"2025-01-01"}
    months = {date_str(r["s1.created_at.month"]) for r in resp.data}
    assert months == {"2025-01-01", "2025-02-01", "2025-03-01", "2025-04-01"}
