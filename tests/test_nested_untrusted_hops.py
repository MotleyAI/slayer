"""A to-many dataset beneath nested untrusted to-one hops is read row by row (spec: queries/semantics › Declared
cardinality never changes a value).

Model: ``statuses``, ``plans`` and ``charges`` each relate to ``subscriptions`` on (customer, month); ``charges`` also
relates to ``plans`` and ``refunds`` to ``charges``, so ``statuses`` sits beneath two (charges) or three (refunds)
nested untrusted to-one hops.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev1737_fixtures import BACKENDS, TableSpec, seed_backend
from tests._engine_helpers import seeded_exec_engine

M = "2026-03-01"
ACTIVE, CHURNED = ("c1", M, "active", 3), ("c1", M, "churned", 0)
ORDERS = {"active first": [ACTIVE, CHURNED], "churned first": [CHURNED, ACTIVE]}

N = {"metric": "count(subscriptions.*)", "alias": "n"}
CANCELLED = {"metric": "sum(subscriptions.plans.charges.amount) FILTER (WHERE subscriptions.plans.charges.kind = "
                       "'cancel')", "alias": "cancelled"}
REFUNDED = {"metric": "sum(subscriptions.plans.charges.refunds.amount)", "alias": "refunded"}
ELIGIBLE = {"field": "subscriptions.statuses.eligible", "alias": "eligible"}
ACTIVE_FILTER = "subscriptions.statuses.status = 'active'"

_KEYS = {
    "subscriptions": ["customer", "month"],
    "statuses": ["customer", "month", "status"],
    "plans": ["customer", "plan", "month"],
    "charges": ["customer", "plan", "month", "kind"],
    "refunds": ["customer", "plan", "month", "kind", "refund"],
}
_TYPES = {"customer": ("TEXT", "String"), "month": ("DATE", "Date"), "status": ("TEXT", "String"),
          "months_in_status": ("INT", "Integer"), "plan": ("TEXT", "String"), "product": ("TEXT", "String"),
          "kind": ("TEXT", "String"), "amount": ("DOUBLE", "Float"), "refund": ("TEXT", "String")}
_COLUMNS = {
    "subscriptions": ["customer", "month"],
    "statuses": ["customer", "month", "status", "months_in_status"],
    "plans": ["customer", "plan", "month", "product"],
    "charges": ["customer", "plan", "month", "kind", "amount"],
    "refunds": ["customer", "plan", "month", "kind", "refund", "amount"],
}
_EDGES = {
    "statuses": [("subscriptions", ["customer", "month"])],
    "plans": [("subscriptions", ["customer", "month"])],
    "charges": [("subscriptions", ["customer", "month"]), ("plans", ["customer", "plan", "month"])],
    "refunds": [("charges", ["customer", "plan", "month", "kind"])],
}

#: The spec scenario: one subscription, one plan, one -60 cancel charge.
SCENARIO: dict[str, list[tuple]] = {
    "subscriptions": [("c1", M)],
    "plans": [("c1", "p1", M, "core")],
    "charges": [("c1", "p1", M, "cancel", -60.0)],
    "refunds": [],
}
#: Clean data with an unmatched row at each level: c2 has no status row, charge (c1, p9) no plan, plan c3 no
#: subscription.
CLEAN: dict[str, list[tuple]] = {
    "subscriptions": [("c1", M), ("c2", M)],
    "plans": [("c1", "p1", M, "core"), ("c2", "p2", M, "core"), ("c3", "p3", M, "core")],
    "charges": [("c1", "p1", M, "cancel", -60.0), ("c1", "p1", M, "fee", 100.0), ("c2", "p2", M, "cancel", -10.0),
                ("c1", "p9", M, "cancel", -5.0), ("c3", "p3", M, "cancel", -7.0)],
    "refunds": [("c1", "p1", M, "cancel", "r1", 5.0), ("c1", "p1", M, "fee", "r2", 20.0),
                ("c2", "p2", M, "cancel", "r3", 2.0), ("c1", "p9", M, "cancel", "r4", 1.0),
                ("c3", "p3", M, "cancel", "r5", 3.0)],
}


def _tables(rows: dict[str, list[tuple]], statuses: list[tuple]) -> list[TableSpec]:
    data = {**rows, "statuses": statuses}
    return [TableSpec(name=name, columns=[(c, _TYPES[c][0]) for c in cols], rows=data[name])
            for name, cols in _COLUMNS.items()]


def _datasets(*, trusted: bool) -> list[SlayerDataset]:
    def field(name: str) -> dict[str, Any]:
        return {"name": name, "expression": {"sql": f'"{name}"'}, "datatype": _TYPES[name][1]}

    def rel(to: str, cols: list[str]) -> dict[str, Any]:
        return {"to": to, "from_columns": cols, "to_columns": cols, **({"trusted": True} if trusted else {})}

    out = []
    for name, cols in _COLUMNS.items():
        fields = [field(c) for c in cols]
        if name == "statuses":
            fields.append({"name": "eligible", "expression": {"sql": "coalesce(months_in_status >= 1, false)"},
                           "datatype": "Boolean"})
        out.append(SlayerDataset.model_validate({
            "name": name, "source": name, "data_source": "test", "primary_key": _KEYS[name], "fields": fields,
            "relationships": [rel(to, c) for to, c in _EDGES.get(name, [])],
        }))
    return out


@contextlib.asynccontextmanager
async def _engine(backend: str, rows: dict[str, list[tuple]], statuses: list[tuple], *,
                  trusted: bool = False) -> AsyncGenerator[SlayerQueryEngine]:
    tables = _tables(rows, statuses)
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables),
                                  datasets=_datasets(trusted=trusted)) as (eng, _):
        yield eng


def _norm(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    return round(float(value), 6) if isinstance(value, (int, float)) else value


def _rows(resp: SlayerResponse) -> list[tuple]:
    """Rows as tuples over the response columns, ``eligible`` read as a boolean (SQLite returns 0/1)."""
    def cell(row: dict[str, Any], column: str) -> Any:
        value = row[column]
        return bool(value) if column == "eligible" and value is not None else _norm(value)

    return sorted((tuple(cell(r, c) for c in resp.columns) for r in resp.data), key=repr)


async def _run(backend: str, rows: dict[str, list[tuple]], statuses: list[tuple], query: dict[str, Any], *,
               trusted: bool = False) -> SlayerResponse:
    async with _engine(backend, rows, statuses, trusted=trusted) as eng:
        return await eng.execute(SlayerQuery.model_validate({"population": "subscriptions", **query}))


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("order", sorted(ORDERS))
async def test_a_to_many_dataset_beneath_nested_untrusted_hops_is_read_row_by_row(backend: str, order: str) -> None:
    resp = await _run(backend, SCENARIO, ORDERS[order], {
        "dimensions": [ELIGIBLE], "metrics": [N, CANCELLED], "filters": [ACTIVE_FILTER]})
    assert resp.columns == ["eligible", "n", "cancelled"]
    assert _rows(resp) == [(True, 1.0, -60.0)]


SHAPES: dict[str, dict[str, Any]] = {
    "dimension alone": {"dimensions": [ELIGIBLE]},
    "NULL-rejecting filter": {"dimensions": [ELIGIBLE], "filters": [ACTIVE_FILTER]},
    "filter keeping NULLs": {"dimensions": [ELIGIBLE],
                             "filters": ["coalesce(subscriptions.statuses.status, 'none') <> 'churned'"]},
    "filter alone": {"filters": [ACTIVE_FILTER]},
}
DEPTHS: dict[str, list[dict[str, Any]]] = {"two hops": [N, CANCELLED], "three hops": [N, REFUNDED]}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("order", sorted(ORDERS))
@pytest.mark.parametrize("shape", sorted(SHAPES))
@pytest.mark.parametrize("depth", sorted(DEPTHS))
async def test_nested_untrusted_hops_return_what_trusted_ones_return_on_clean_data(
    backend: str, order: str, shape: str, depth: str,
) -> None:
    query = {**SHAPES[shape], "metrics": DEPTHS[depth]}
    trusted = await _run(backend, CLEAN, ORDERS[order], query, trusted=True)
    untrusted = await _run(backend, CLEAN, ORDERS[order], query)
    assert _rows(untrusted) == _rows(trusted)
    assert "ROW_NUMBER" in (untrusted.sql or "").upper() or "DISTINCT" in (untrusted.sql or "").upper()


ORACLE: dict[str, list[tuple]] = {
    # Only c1 remains, eligible; its planless charge never reaches it.
    "NULL-rejecting filter": [(True, 1.0, -60.0, 25.0)],
    # c2, with no status row, is kept as not eligible; so are the charges no subscription reaches, since a metric
    # counts its own rows whatever the population.
    "filter keeping NULLs": [(False, 1.0, -22.0, 6.0), (True, 1.0, -60.0, 25.0)],
}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("shape", sorted(ORACLE))
async def test_the_trusted_oracle_reads_the_expected_values(backend: str, shape: str) -> None:
    resp = await _run(backend, CLEAN, ORDERS["churned first"], {
        **SHAPES[shape], "metrics": [N, CANCELLED, REFUNDED]}, trusted=True)
    assert _rows(resp) == ORACLE[shape]
