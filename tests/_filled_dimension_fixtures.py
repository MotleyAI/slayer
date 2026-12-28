"""The grid seed and the channel-carrying spine seed for filled dimensions (spec: queries/population › A filled
dimension lists every value of its fill set as a row), and the checks every Tier 1 server runs."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any, Optional

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev1737_fixtures import TableSpec
from tests._dev2015_fixtures import (
    CUSTOMERS,
    RETURNS,
    bucket_key,
    calendar_dataset,
    calendar_table,
    customers_dataset,
    num,
    returns_dataset,
)

_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
TRANSITIONS = TableSpec(
    name="transitions",
    columns=[("id", "INT"), ("region", "TEXT"), ("tier_last_year", "TEXT"), ("tier_this_year", "TEXT"),
             ("amount", "DOUBLE")],
    rows=[
        (1, "N", "bronze", "bronze", 10.0), (2, "N", "bronze", "silver", 25.0), (3, "N", "bronze", "silver", 15.0),
        (4, "S", "silver", "gold", 50.0), (5, "S", "gold", "plat", 100.0), (6, "N", "plat", "gold", 80.0),
        (7, "S", "silver", "silver", None),
    ],
)
NULLABLE_EVENTS = TableSpec(
    name="nullable_events",
    columns=[("id", "INT"), ("cat_a", "TEXT"), ("cat_b", "TEXT"), ("val", "DOUBLE")],
    rows=[(1, None, "X", 10.0), (2, "A", "Y", 20.0), (3, "A", None, 30.0)],
)
ORDERS = TableSpec(
    name="orders",
    columns=[("id", "INT"), ("customer_id", "INT"), ("order_date", "DATE"), ("amount", "DOUBLE"), ("channel", "TEXT")],
    rows=[(1, 1, "2025-01-10", 100.0, "web"), (2, 2, "2025-01-20", 50.0, "store"), (3, 1, "2025-02-05", 70.0, "web")],
)
TABLES = [TRANSITIONS, NULLABLE_EVENTS, CUSTOMERS, ORDERS, RETURNS, calendar_table()]
#: Staff reaching ``teams`` and ``sites`` each over its own to-one hop.
STAFF = TableSpec(name="staff", columns=[("id", "INT"), ("team_id", "INT"), ("site_id", "INT")],
                  rows=[(1, 1, 1), (2, 2, 2), (3, 2, 2)])
TEAMS = TableSpec(name="teams", columns=[("id", "INT"), ("factor", "INT")], rows=[(1, 1000), (2, 2000)])
SITES = TableSpec(name="sites", columns=[("id", "INT"), ("factor", "INT")], rows=[(1, 1), (2, 2)])
HOP_TABLES = [STAFF, TEAMS, SITES]

TIERS = ("bronze", "silver", "gold", "plat")
LAST = "transitions.tier_last_year"
THIS = "transitions.tier_this_year"
N = {"metric": "count(transitions.*)", "alias": "n"}
TIER_MATRIX: dict[str, Any] = {"dimensions": [f"fill({LAST})", f"fill({THIS})"], "metrics": [N]}
OBSERVED = {("bronze", "bronze"): 1, ("bronze", "silver"): 2, ("silver", "gold"): 1, ("gold", "plat"): 1,
            ("plat", "gold"): 1, ("silver", "silver"): 1}
FULL_MATRIX = {(a, b): OBSERVED.get((a, b), 0) for a in TIERS for b in TIERS}

CID = "orders.customer_id"
FILL_CUSTOMERS = f"fill({CID}, customers.id)"
ORDER_COUNT = {"metric": "count(orders.*)", "alias": "n"}
SPINE = "time_spine.timestamp"
#: Customers × the spine months Jan–Mar: ``count(orders.*)`` and its running total.
SPINE_FILL: dict[str, Any] = {
    "dimensions": [FILL_CUSTOMERS],
    "time_dimensions": [{"field": SPINE, "granularity": "month", "date_range": ["2025-01-01", "2025-03-31"]}],
    "metrics": [ORDER_COUNT, {"metric": "cumsum(count(orders.*))", "alias": "c"}],
}
SPINE_FILL_ROWS = {
    (1, "2025-01"): (1, 1), (1, "2025-02"): (1, 2), (1, "2025-03"): (0, 2),
    (2, "2025-01"): (1, 1), (2, "2025-02"): (0, 1), (2, "2025-03"): (0, 1),
    (3, "2025-01"): (0, 0), (3, "2025-02"): (0, 0), (3, "2025-03"): (0, 0),
}
#: A fill from a stage that returns no row: the rows are those of the unfilled query.
EMPTY_FILL_SOURCE: list[SlayerQuery | dict[Any, Any]] = [
    {"name": "first", "dimensions": ["customers.id"], "filters": ["customers.id = 99"]},
    {"dimensions": [f"fill({CID}, first.id)"], "metrics": [ORDER_COUNT]},
]
#: Region N's tiers of last year, filled from every tier, with the grand total.
ROLLUP_FILL = ("SELECT tier_last_year, COUNT(*) AS n FROM transitions WHERE region = 'N' "
               "GROUP BY ROLLUP (tier_last_year WITH FILL FROM (SELECT tier_last_year FROM transitions))")
ROLLUP_FILL_ROWS = {"bronze": 3, "silver": 0, "gold": 0, "plat": 1, None: 4}


def transitions_dataset(*, data_source: str = "test") -> SlayerDataset:
    return SlayerDataset(
        name="transitions", source="transitions", data_source=data_source, primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="tier_last_year", datatype=DataType.STRING),
            DatasetField(name="tier_this_year", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT),
        ],
    )


def nullable_events_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="nullable_events", source="nullable_events", data_source="test", primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="cat_a", datatype=DataType.STRING),
            DatasetField(name="cat_b", datatype=DataType.STRING),
            DatasetField(name="val", datatype=DataType.FLOAT),
        ],
    )


def channel_orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="orders", data_source="test", default_time_dimension="order_date", primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="order_date", datatype=DataType.DATE),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="channel", datatype=DataType.STRING),
        ],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )


def filled_datasets(*, customer_filters: Optional[list[str]] = None) -> list[SlayerDataset]:
    """The datasets over ``TABLES``; ``customer_filters`` are ``customers``' dataset filters."""
    customers = customers_dataset().model_copy(update={"filters": customer_filters or []})
    return [transitions_dataset(), nullable_events_dataset(), customers, channel_orders_dataset(), returns_dataset(),
            calendar_dataset()]


def hop_datasets() -> list[SlayerDataset]:
    """``staff`` → ``teams`` and ``staff`` → ``sites``, both many-to-one."""
    def factored(name: str) -> SlayerDataset:
        return SlayerDataset(name=name, source=name, data_source="test", primary_key=["id"], fields=[
            DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="factor", datatype=DataType.INTEGER)])

    staff = SlayerDataset(
        name="staff", source="staff", data_source="test", primary_key=["id"],
        fields=[DatasetField(name=n, datatype=DataType.INTEGER) for n in ("id", "team_id", "site_id")],
        relationships=[DatasetRelationship(to="teams", from_columns=["team_id"], to_columns=["id"]),
                       DatasetRelationship(to="sites", from_columns=["site_id"], to_columns=["id"])],
    )
    return [staff, factored("teams"), factored("sites")]


def _key(v: Any) -> Any:
    # SQLite returns a bucket as ISO text.
    if v is None or isinstance(v, int) or (isinstance(v, str) and not _ISO_DATE.match(v)):
        return v
    return bucket_key(v)


def cells(resp: SlayerResponse, keys: Iterable[str], values: Iterable[str] = ("n",)) -> dict[Any, Any]:
    """``{key tuple (or the one key): value (or value tuple)}``; asserts the keys are unique."""
    keys, values = list(keys), list(values)
    out: dict[Any, Any] = {}
    for row in resp.data:
        k = tuple(_key(row[c]) for c in keys)
        k = k[0] if len(k) == 1 else k
        assert k not in out, (k, resp.data)
        vals = tuple(v if isinstance(v, list) else num(v) for v in (row[c] for c in values))
        out[k] = vals[0] if len(vals) == 1 else vals
    return out


def matrix(resp: SlayerResponse) -> dict[Any, Any]:
    return cells(resp, [LAST, THIS])


async def check_filled(engine: SlayerQueryEngine, *, data_source: str) -> None:
    """The tier matrix, customers filled beside the spine, an empty fill source and a ROLLUP fill."""
    assert matrix(await engine.execute(TIER_MATRIX, data_source=data_source)) == FULL_MATRIX
    spine = await engine.execute(SPINE_FILL, data_source=data_source)
    assert cells(spine, [CID, SPINE], ["n", "c"]) == SPINE_FILL_ROWS
    assert cells(await engine.execute(EMPTY_FILL_SOURCE, data_source=data_source), [CID]) == {1: 2, 2: 1}
    rollup = await engine.execute_slayer_sql(ROLLUP_FILL, data_source=data_source)
    assert {r[rollup.columns[0]]: num(r["n"]) for r in rollup.data} == ROLLUP_FILL_ROWS
