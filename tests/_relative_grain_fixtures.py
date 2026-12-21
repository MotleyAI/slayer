"""Shared helpers for relative partitions, filled inner levels and the inner time axis (the spine seed)."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any

import pytest

from slayer.core.errors import QueryTypeError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev2015_fixtures import bucket_key, calendar_dataset, num, spine_datasets, value

R = "customers.region"
OD = "orders.order_date"
MONTH_TD = {"field": OD, "granularity": "month"}
DAY = "date_trunc('day', orders.order_date)"
MONTH = "date_trunc('month', orders.order_date)"
SPINE_DAY = "date_trunc('day', time_spine.timestamp)"
JAN_BOUNDS = ["time_spine.timestamp >= '2025-01-01'", "time_spine.timestamp < '2025-02-01'"]
FILL_CUSTOMERS = "fill(orders.customer_id, customers.id)"
#: Spine days filled with 0: ``coalesce(sum(orders.amount, partition_by=plus(<spine day>)), 0)``.
FILLED_DAY = f"coalesce(sum(orders.amount, partition_by=plus({SPINE_DAY})), 0)"
_TEMPORAL = re.compile(r"^\d{4}-\d{2}-\d{2}")


def seed_datasets() -> list[SlayerDataset]:
    """The spine seed's datasets plus ``calendar`` (every day from 2025-01-01, 181 days)."""
    return [*spine_datasets(), calendar_dataset()]


def query(*metrics: str, **extra: Any) -> SlayerQuery:
    """``metrics`` aliased ``v0``, ``v1``, …"""
    return SlayerQuery.model_validate({
        "metrics": [{"metric": e, "alias": f"v{i}"} for i, e in enumerate(metrics)], **extra,
    })


def cells(resp: SlayerResponse, *, by: Iterable[str], n: int = 1, width: int = 7) -> dict[Any, Any]:
    """``{key: v0}`` (or ``(v0, …)`` for ``n > 1``); a time-valued key is bucketed to ``width`` characters."""
    by = list(by)
    out: dict[Any, Any] = {}
    for row in resp.data:
        parts = tuple(_key(value(row, b), width=width) for b in by)
        k = parts[0] if len(parts) == 1 else parts
        assert k not in out, (k, resp.data)
        vals = tuple(_num(row[f"v{i}"]) for i in range(n))
        out[k] = vals[0] if n == 1 else vals
    return out


def _key(v: Any, *, width: int) -> Any:
    if v is None or isinstance(v, int) or (isinstance(v, str) and not _TEMPORAL.match(v)):
        return v
    return bucket_key(v, width=width)


def _num(v: Any) -> Any:
    return v if isinstance(v, (list, str)) or v is None else pytest.approx(num(v), abs=1e-9)


async def by_months(engine: SlayerQueryEngine, *metrics: str, **extra: Any) -> dict[Any, Any]:
    """``metrics`` by ``orders.order_date`` at month."""
    resp = await engine.execute(query(*metrics, time_dimensions=[MONTH_TD], **extra))
    return cells(resp, by=[OD], n=len(metrics))


async def by_regions(engine: SlayerQueryEngine, *metrics: str, **extra: Any) -> dict[Any, Any]:
    """``metrics`` by ``customers.region``."""
    dims = extra.pop("dimensions", [R])
    resp = await engine.execute(query(*metrics, dimensions=dims, **extra))
    return cells(resp, by=["region"], n=len(metrics))


async def refused(engine: SlayerQueryEngine, q: SlayerQuery | list[SlayerQuery | dict],
                  error: type[BaseException] = QueryTypeError) -> BaseException:
    """The typed error ``q`` fails with before any SQL runs."""
    with pytest.raises(error) as err:
        await engine.execute(q)
    return err.value


def first_line(err: BaseException) -> str:
    return str(err).splitlines()[0]
