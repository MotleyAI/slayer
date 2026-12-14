"""``customer ← orders ← lineitem`` with DATE order dates, seeded into SQLite and DuckDB; a planned-statement capture.

Revenue per order: o1 140, o2 100, o3 80, o4 30, o5 60; per customer: c1 240, c2 80, c3 90.
First order: c1 1992-03-01, c2 1993-02-01, c3 1992-07-01. Only o3 (c2) is rush.
"""

from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager
from typing import Any, Optional

import pytest
from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.keys import AttachedKey
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine import query_engine as query_engine_module
from slayer.engine.compile.regroup import AttachTable
from slayer.engine.key_metadata import AttachedTyping, SlotTyping
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.planned import PlannedQuery, RegroupAttachPlan, _iter_plans_with_producers
from tests._engine_helpers import seed_tables, seeded_exec_engine

#: (order_key, customer_key, order_date, total_price, is_rush, priority, coupon)
ORDERS = [
    (1, 1, "1992-03-01", 150.25, False, 2, None),
    (2, 1, "1993-05-01", 100.0, False, 1, None),
    (3, 2, "1993-02-01", 80.0, True, 3, None),
    (4, 3, "1992-07-01", 30.0, False, 2, None),
    (5, 3, "1994-01-01", 60.5, False, 1, None),
]
#: (order_key, line_number, extended_price, discount)
LINEITEMS = [(1, 1, 100.0, 0.1), (1, 2, 50.0, 0.0), (2, 1, 200.0, 0.5), (3, 1, 80.0, 0.0), (4, 1, 40.0, 0.25),
             (5, 1, 60.0, 0.0)]
REVENUE = "sum(lineitem.extended_price * (1 - lineitem.discount))"
COHORT = "min(orders.order_date, partition_by=orders.customer_key)"
COHORT_YEAR = f"date_trunc('year', {COHORT})"
COHORT_FILTER = f"{COHORT_YEAR} = DATE '1992-01-01'"
RUSH = "max(orders.is_rush, partition_by=orders.customer_key)"
ORDER_COUNT = "count(orders.order_key, partition_by=orders.customer_key)"
SPEND = "sum(orders.total_price, partition_by=orders.customer_key)"
COUPON = "max(orders.coupon, partition_by=orders.customer_key)"
#: One filter per attached type the renderer coerces by.
MATRIX_FILTERS = {
    "boolean-as-number": f"{RUSH} = 1",
    "date-vs-timestamp": f"{COHORT} = TIMESTAMP '1993-02-01 00:00:00'",
    "integer": f"{ORDER_COUNT} = 2",
    "decimal": f"{SPEND} > 100.5",
    "null-only": f"{COUPON} IS NULL",
}


def _field(name: str, datatype: DataType, **kw: Any) -> DatasetField:
    return DatasetField(name=name, expression=name, datatype=datatype, **kw)


def datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(name="customer", sql_table="customer", data_source="test",
                      fields=[_field("customer_key", DataType.INTEGER, primary_key=True)]),
        SlayerDataset(
            name="orders", sql_table="orders", data_source="test",
            fields=[
                _field("order_key", DataType.INTEGER, primary_key=True),
                _field("customer_key", DataType.INTEGER),
                _field("order_date", DataType.DATE),
                _field("total_price", DataType.DECIMAL),
                _field("is_rush", DataType.BOOLEAN),
                _field("priority", DataType.INTEGER),
                _field("coupon", DataType.FLOAT),
            ],
            relationships=[DatasetRelationship(to="customer", from_columns=["customer_key"],
                                               to_columns=["customer_key"])],
        ),
        SlayerDataset(
            name="lineitem", sql_table="lineitem", data_source="test",
            fields=[
                _field("order_key", DataType.INTEGER),
                _field("line_number", DataType.INTEGER),
                _field("extended_price", DataType.FLOAT),
                _field("discount", DataType.FLOAT),
            ],
            relationships=[DatasetRelationship(to="orders", from_columns=["order_key"], to_columns=["order_key"])],
        ),
    ]


def seed(db_path: str) -> None:
    seed_tables(db_path, {
        "customer": ("customer_key INTEGER PRIMARY KEY", [(1,), (2,), (3,)]),
        "orders": ("order_key INTEGER PRIMARY KEY, customer_key INTEGER, order_date DATE, "
                   "total_price DECIMAL(10, 2), is_rush BOOLEAN, priority INTEGER, coupon DOUBLE", ORDERS),
        "lineitem": ("order_key INTEGER, line_number INTEGER, extended_price DOUBLE, discount DOUBLE", LINEITEMS),
    })


@asynccontextmanager
async def attached_engine(dialect: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=dialect, seed=seed, datasets=datasets()) as (eng, _):
        yield eng


def revenue_query(*, population: Optional[str], **kw: Any) -> SlayerQuery:
    body: dict[str, Any] = {"metrics": [{"metric": REVENUE, "alias": "rev"}], **kw}
    if population is not None:
        body["population"] = population
    return SlayerQuery.model_validate(body)


def total(resp: SlayerResponse) -> float:
    [row] = resp.data
    return float(row["rev"])


class Capture(BaseModel):
    """The last planned statement; each attached value's minting typing and the population it was minted on."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    planned: list[PlannedQuery] = []
    typings: dict[str, AttachedTyping] = {}
    minted_on: dict[str, Optional[str]] = {}

    def plans(self) -> Iterator[PlannedQuery]:
        yield from _iter_plans_with_producers(self.planned)

    def read_outside_its_minting_plan(self, attach: str) -> bool:
        """Whether a plan over another population than the minting plan's reads ``attach``."""
        return any(attach in own_reads(p) and population_name(p) != self.minted_on[attach] for p in self.plans())


def install_capture(monkeypatch: pytest.MonkeyPatch) -> Capture:
    """Body for a ``capture`` fixture; a module wraps it so the name lives where consumed (no F811 shadow)."""
    cap = Capture()
    real_plan = query_engine_module.plan_stages
    real_register = AttachTable.register

    def plan_spy(*, queries, bundle):
        cap.typings, cap.minted_on = {}, {}
        out = real_plan(queries=queries, bundle=bundle)
        cap.planned = list(out)
        return out

    def register_spy(self: AttachTable, attach: RegroupAttachPlan, *, typing: SlotTyping) -> RegroupAttachPlan:
        out = real_register(self, attach, typing=typing)
        for key, found in self.typings.items():
            if key not in cap.typings:
                cap.typings[key] = found
                cap.minted_on[key] = typing.population.name if typing.population is not None else None
        return out

    monkeypatch.setattr(query_engine_module, "plan_stages", plan_spy)
    monkeypatch.setattr(AttachTable, "register", register_spy)
    return cap


def population_name(plan: PlannedQuery) -> Optional[str]:
    return plan.render_source_dataset.name if plan.render_source_dataset is not None else None


_OWN_FIELDS_SKIPPED = ("stage_bundle", "render_source_dataset", "attached_types")


def attached_keys(plan: PlannedQuery) -> list[AttachedKey]:
    """Every ``AttachedKey`` in ``plan``'s own body, its attaches' substitutions included, its producers' excluded."""
    out: list[AttachedKey] = []

    def walk(node: Any) -> None:
        if isinstance(node, AttachedKey):
            out.append(node)
            for _, member in node.on:
                walk(member)
        elif isinstance(node, RegroupAttachPlan):
            for sub in node.substitutions:
                walk(sub.placeholder)
            for member, _ in node.join_pairs:
                walk(member)
        elif isinstance(node, BaseModel):
            for name in type(node).model_fields:
                walk(getattr(node, name))
        elif isinstance(node, (list, tuple, set, frozenset)):
            for x in node:
                walk(x)
        elif isinstance(node, dict):
            for x in node.values():
                walk(x)

    for name in type(plan).model_fields:
        if name not in _OWN_FIELDS_SKIPPED:
            walk(getattr(plan, name))
    return out


def own_reads(plan: PlannedQuery) -> set[str]:
    return {k.attach for k in attached_keys(plan)}
