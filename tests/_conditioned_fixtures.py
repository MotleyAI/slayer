"""Seeds and builders for conditioned relationships, range keys and carried instants (spec: models/relationship-conditions,
models/range-keys, queries/carried-instants, sql/conditioned-joins).

Tables (datasource ``test``)::

    orders (id, customer_id, account_id, order_date, amount):
        1 7 1 2024-06-01 100 | 2 7 1 2025-01-01 200 | 3 7 2 2025-03-01 300
        4 8 2 2024-01-01  40 | 5 8 3 2024-07-01  50 | 6 9 3 2024-07-01  60
    customers (id, name): 7 Ann | 8 Bob | 9 Cy
    tier_history (customer_id, tier, valid_from, valid_to):
        7 silver 2023-01-01 2025-01-01 | 7 gold 2025-01-01 NULL | 8 bronze 2024-06-01 NULL
    tier_changes (customer_id, tier, changed_at): 7 silver 2023-01-01 | 7 gold 2025-01-01 | 8 bronze 2024-06-01
    plan_history (customer_id, plan_id, valid_from, valid_to):
        7 P1 2023-01-01 2025-01-01 | 7 P2 2025-01-01 NULL | 8 P1 2024-01-01 NULL
    plans (plan_id, name, valid_from, valid_to):
        P1 Basic 2020-01-01 2024-07-01 | P1 Basic+ 2024-07-01 NULL | P2 Pro 2020-01-01 NULL
    plan_prices (plan_id, price, valid_from, valid_to):
        P1 10 2020-01-01 2024-07-01 | P1 12 2024-07-01 NULL | P2 30 2020-01-01 NULL
    region_history (customer_id, region, valid_from, valid_to):
        7 EU 2020-01-01 2025-02-01 | 7 US 2025-02-01 NULL | 8 EU 2020-01-01 NULL
    accounts (id, name, is_active): 1 acme true | 2 beta false | 3 gamma true
    returns (id, customer_id, return_date, reason):
        1 7 2024-12-01 damaged | 2 7 2025-02-01 late | 3 8 2024-07-01 damaged
    emp (empno, ename, sal): 1 A 800 | 2 B 1500 | 3 C 3000 | 4 D 9999
    salgrade (grade, losal, hisal): 1 700 1200 | 2 1201 1400 | 3 1401 2000 | 4 2001 3000 | 5 3001 9999

Order 2 is dated exactly at customer 7's change, order 4 before customer 8's first version, order 6's customer has no
versions. Total revenue is 750.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Iterable
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Optional

from pydantic import ValidationError

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._engine_helpers import seeded_exec_engine

DS = "test"
BACKENDS = ("duckdb", "sqlite")
TOTAL = 750.0
REVENUE = {"metric": "sum(orders.amount)", "alias": "revenue"}

ORDERS = TableSpec(name="orders", columns=[
    ("id", "INT"), ("customer_id", "INT"), ("account_id", "INT"), ("order_date", "DATE"), ("amount", "DOUBLE")],
    rows=[(1, 7, 1, "2024-06-01", 100.0), (2, 7, 1, "2025-01-01", 200.0), (3, 7, 2, "2025-03-01", 300.0),
          (4, 8, 2, "2024-01-01", 40.0), (5, 8, 3, "2024-07-01", 50.0), (6, 9, 3, "2024-07-01", 60.0)])
CUSTOMERS = TableSpec(name="customers", columns=[("id", "INT"), ("name", "TEXT")],
                      rows=[(7, "Ann"), (8, "Bob"), (9, "Cy")])
TIER_ROWS = [(7, "silver", "2023-01-01", "2025-01-01"), (7, "gold", "2025-01-01", None),
             (8, "bronze", "2024-06-01", None)]
#: Customer 7 also ``platinum`` over ``[2024-12-01, 2025-06-01)``, overlapping both its versions.
OVERLAPPING_TIER_ROWS = [*TIER_ROWS, (7, "platinum", "2024-12-01", "2025-06-01")]
CHANGE_ROWS = [(7, "silver", "2023-01-01"), (7, "gold", "2025-01-01"), (8, "bronze", "2024-06-01")]
#: Customer 7 also ``platinum`` at 2025-01-01, a second row with gold's start.
TIED_CHANGE_ROWS = [*CHANGE_ROWS, (7, "platinum", "2025-01-01")]
PLAN_HISTORY = TableSpec(name="plan_history", columns=[
    ("customer_id", "INT"), ("plan_id", "TEXT"), ("valid_from", "DATE"), ("valid_to", "DATE")],
    rows=[(7, "P1", "2023-01-01", "2025-01-01"), (7, "P2", "2025-01-01", None), (8, "P1", "2024-01-01", None)])
PLANS = TableSpec(name="plans", columns=[("plan_id", "TEXT"), ("name", "TEXT"), ("valid_from", "DATE"),
                                         ("valid_to", "DATE")],
                  rows=[("P1", "Basic", "2020-01-01", "2024-07-01"), ("P1", "Basic+", "2024-07-01", None),
                        ("P2", "Pro", "2020-01-01", None)])
PLAN_PRICES = TableSpec(name="plan_prices", columns=[("plan_id", "TEXT"), ("price", "DOUBLE"), ("valid_from", "DATE"),
                                                     ("valid_to", "DATE")],
                        rows=[("P1", 10.0, "2020-01-01", "2024-07-01"), ("P1", 12.0, "2024-07-01", None),
                              ("P2", 30.0, "2020-01-01", None)])
REGION_HISTORY = TableSpec(name="region_history", columns=[
    ("customer_id", "INT"), ("region", "TEXT"), ("valid_from", "DATE"), ("valid_to", "DATE")],
    rows=[(7, "EU", "2020-01-01", "2025-02-01"), (7, "US", "2025-02-01", None), (8, "EU", "2020-01-01", None)])
ACCOUNTS = TableSpec(name="accounts", columns=[("id", "INT"), ("name", "TEXT"), ("is_active", "BOOLEAN")],
                     rows=[(1, "acme", True), (2, "beta", False), (3, "gamma", True)])
RETURNS = TableSpec(name="returns", columns=[("id", "INT"), ("customer_id", "INT"), ("return_date", "DATE"),
                                             ("reason", "TEXT")],
                    rows=[(1, 7, "2024-12-01", "damaged"), (2, 7, "2025-02-01", "late"),
                          (3, 8, "2024-07-01", "damaged")])
EMP = TableSpec(name="emp", columns=[("empno", "INT"), ("ename", "TEXT"), ("sal", "INT")],
                rows=[(1, "A", 800), (2, "B", 1500), (3, "C", 3000), (4, "D", 9999)])
SALGRADE = TableSpec(name="salgrade", columns=[("grade", "INT"), ("losal", "INT"), ("hisal", "INT")],
                     rows=[(1, 700, 1200), (2, 1201, 1400), (3, 1401, 2000), (4, 2001, 3000), (5, 3001, 9999)])


def tier_history_table(rows: Optional[list[tuple]] = None) -> TableSpec:
    return TableSpec(name="tier_history", columns=[
        ("customer_id", "INT"), ("tier", "TEXT"), ("valid_from", "DATE"), ("valid_to", "DATE")],
        rows=rows if rows is not None else TIER_ROWS)


def tier_changes_table(rows: Optional[list[tuple]] = None) -> TableSpec:
    return TableSpec(name="tier_changes", columns=[("customer_id", "INT"), ("tier", "TEXT"), ("changed_at", "DATE")],
                     rows=rows if rows is not None else CHANGE_ROWS)


def tables(*, tier_rows: Optional[list[tuple]] = None, change_rows: Optional[list[tuple]] = None) -> list[TableSpec]:
    return [ORDERS, CUSTOMERS, tier_history_table(tier_rows), tier_changes_table(change_rows), PLAN_HISTORY, PLANS,
            PLAN_PRICES, REGION_HISTORY, ACCOUNTS, RETURNS, EMP, SALGRADE]


# --------------------------------------------------------------------------- #
# Conditions
# --------------------------------------------------------------------------- #
def interval_test(instant: str, *, via: str, start: str = "valid_from", end: str = "valid_to") -> str:
    """``instant`` at or after ``via.start`` and, where ``via.end`` is not NULL, before it."""
    return f"{instant} >= {via}.{start} and ({via}.{end} is null or {instant} < {via}.{end})"


TIER_AT_SALE = interval_test("order_date", via="tier_at_sale")
TIER_NOW = interval_test("current_date()", via="tier_now")
TIER_ASOF = interval_test("order_date", via="tier_asof", start="changed_at")
PLAN_AT_SALE = interval_test("order_date", via="plan_at_sale")
PLAN = interval_test("as_of()", via="plan")
PLAN_BEFORE = interval_test("as_of() - interval '1 day'", via="plan_before")
PRICE_AT = interval_test("as_of()", via="price_at")
REGION_AT = interval_test("as_of()", via="region_at")
BAND = "sal >= grade.losal and sal <= grade.hisal"
ACTIVE = "active_account.is_active = true"
LATER = "later_returns.return_date >= order_date"
LEAD_END = "lead(changed_at) over (partition by customer_id order by changed_at)"


def _f(name: str, datatype: DataType = DataType.STRING, expression: Optional[str] = None) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, expression=expression)


def rel(to: str, *, pairs: Iterable[tuple[str, str]] = (), condition: Any = None, **extra: Any) -> DatasetRelationship:
    """A relationship to ``to`` on ``pairs``; ``condition`` is passed only when set."""
    pairs = list(pairs)
    data: dict[str, Any] = {"to": to, "from_columns": [p[0] for p in pairs], "to_columns": [p[1] for p in pairs],
                            **extra}
    if condition is not None:
        data["condition"] = condition
    return DatasetRelationship.model_validate(data)


def tier_at_sale(condition: Any = TIER_AT_SALE, **extra: Any) -> DatasetRelationship:
    return rel("tier_history", pairs=[("customer_id", "customer_id")], condition=condition, name="tier_at_sale",
               **extra)


def tier_now(**extra: Any) -> DatasetRelationship:
    return rel("tier_history", pairs=[("customer_id", "customer_id")], condition=TIER_NOW, name="tier_now", **extra)


def tier_asof(condition: Any = TIER_ASOF, **extra: Any) -> DatasetRelationship:
    return rel("tier_changes", pairs=[("customer_id", "customer_id")], condition=condition, name="tier_asof", **extra)


def plan_at_sale() -> DatasetRelationship:
    return rel("plan_history", pairs=[("customer_id", "customer_id")], condition=PLAN_AT_SALE, name="plan_at_sale")


def to_customer(name: str = "customer", *, source_key: str = "customer_id") -> DatasetRelationship:
    return rel("customers", pairs=[(source_key, "id")], name=name)


def active_account() -> DatasetRelationship:
    return rel("accounts", pairs=[("account_id", "id")], condition=ACTIVE, name="active_account")


def later_returns() -> DatasetRelationship:
    return rel("returns", pairs=[("customer_id", "customer_id")], condition=LATER, name="later_returns")


def range_key(key: list[str], *, start: str = "valid_from", end: str = "valid_to", **extra: Any) -> dict[str, Any]:
    return {"key": key, "start": start, "end": end, **extra}


def dataset(name: str, fields: list[DatasetField], *, primary_key: Optional[list[str]] = None,
            relationships: Optional[list[DatasetRelationship]] = None, range_keys: Optional[list[dict]] = None,
            **extra: Any) -> SlayerDataset:
    """A dataset over table ``name``; ``range_keys`` is passed only when set."""
    data: dict[str, Any] = {"name": name, "source": name, "data_source": DS, "fields": fields,
                            "primary_key": primary_key or [], "relationships": relationships or [], **extra}
    if range_keys is not None:
        data["range_keys"] = range_keys
    return SlayerDataset.model_validate(data)


def orders_dataset(relationships: Optional[list[DatasetRelationship]] = None, **extra: Any) -> SlayerDataset:
    """``orders`` with ``tier_at_sale``, ``tier_now``, ``tier_asof``, ``plan_at_sale``, ``customer``,
    ``active_account`` and ``later_returns``, unless ``relationships`` replaces them."""
    if relationships is None:
        relationships = [tier_at_sale(), tier_now(), tier_asof(), plan_at_sale(), to_customer(), active_account(),
                         later_returns()]
    return dataset("orders", [
        _f("id", DataType.INTEGER), _f("customer_id", DataType.INTEGER), _f("account_id", DataType.INTEGER),
        _f("order_date", DataType.DATE), _f("amount", DataType.FLOAT), *extra.pop("fields", [])],
        primary_key=["id"], relationships=relationships, **extra)


def customers_dataset(relationships: Optional[list[DatasetRelationship]] = None) -> SlayerDataset:
    if relationships is None:
        relationships = [rel("region_history", pairs=[("id", "customer_id")], condition=REGION_AT, name="region_at")]
    return dataset("customers", [_f("id", DataType.INTEGER), _f("name")], primary_key=["id"],
                   relationships=relationships)


def _history_fields(key: str, value: str, *, key_type: DataType = DataType.INTEGER,
                    value_type: DataType = DataType.STRING) -> list[DatasetField]:
    return [_f(key, key_type), _f(value, value_type), _f("valid_from", DataType.DATE), _f("valid_to", DataType.DATE)]


def tier_history_dataset(*, range_keys: Optional[list[dict]] = None, with_range_key: bool = True,
                         relationships: Optional[list[DatasetRelationship]] = None,
                         fields: Optional[list[DatasetField]] = None) -> SlayerDataset:
    """``tier_history`` keyed ``(customer_id, valid_from)`` with the range key on ``customer_id``, and a plain
    ``holder`` hop to ``customers``."""
    keys = range_keys if range_keys is not None else ([range_key(["customer_id"])] if with_range_key else None)
    return dataset("tier_history", fields or _history_fields("customer_id", "tier"),
                   primary_key=["customer_id", "valid_from"], range_keys=keys,
                   relationships=[to_customer("holder")] if relationships is None else relationships)


def tier_changes_dataset(*, end: str = LEAD_END, end_field: Optional[DatasetField] = None,
                         range_keys: Optional[list[dict]] = None) -> SlayerDataset:
    """``tier_changes`` with ``valid_to`` the next ``changed_at`` of its customer and the as-of key over it."""
    return dataset("tier_changes", [
        _f("customer_id", DataType.INTEGER), _f("tier"), _f("changed_at", DataType.DATE),
        end_field or _f("valid_to", DataType.DATE, expression=end)],
        primary_key=["customer_id", "changed_at"],
        range_keys=range_keys if range_keys is not None else [range_key(["customer_id"], start="changed_at")])


def plan_history_dataset(relationships: Optional[list[DatasetRelationship]] = None) -> SlayerDataset:
    if relationships is None:
        relationships = [rel("plans", pairs=[("plan_id", "plan_id")], condition=PLAN, name="plan"),
                         rel("plans", pairs=[("plan_id", "plan_id")], condition=PLAN_BEFORE, name="plan_before")]
    return dataset("plan_history", _history_fields("customer_id", "plan_id", value_type=DataType.STRING),
                   primary_key=["customer_id", "valid_from"], range_keys=[range_key(["customer_id"])],
                   relationships=relationships)


def plans_dataset() -> SlayerDataset:
    return dataset("plans", [_f("plan_id"), _f("name"), _f("valid_from", DataType.DATE), _f("valid_to", DataType.DATE)],
                   primary_key=["plan_id", "valid_from"], range_keys=[range_key(["plan_id"])],
                   relationships=[rel("plan_prices", pairs=[("plan_id", "plan_id")], condition=PRICE_AT,
                                      name="price_at")])


def plan_prices_dataset() -> SlayerDataset:
    return dataset("plan_prices", _history_fields("plan_id", "price", key_type=DataType.STRING,
                                                  value_type=DataType.FLOAT),
                   primary_key=["plan_id", "valid_from"], range_keys=[range_key(["plan_id"])])


def region_history_dataset() -> SlayerDataset:
    return dataset("region_history", _history_fields("customer_id", "region"),
                   primary_key=["customer_id", "valid_from"], range_keys=[range_key(["customer_id"])])


def accounts_dataset() -> SlayerDataset:
    return dataset("accounts", [_f("id", DataType.INTEGER), _f("name"), _f("is_active", DataType.BOOLEAN)],
                   primary_key=["id"])


def returns_dataset() -> SlayerDataset:
    return dataset("returns", [_f("id", DataType.INTEGER), _f("customer_id", DataType.INTEGER),
                               _f("return_date", DataType.DATE), _f("reason")], primary_key=["id"])


def emp_dataset(relationships: Optional[list[DatasetRelationship]] = None) -> SlayerDataset:
    if relationships is None:
        relationships = [rel("salgrade", condition=BAND, name="grade")]
    return dataset("emp", [_f("empno", DataType.INTEGER), _f("ename"), _f("sal", DataType.INTEGER)],
                   primary_key=["empno"], relationships=relationships)


def salgrade_dataset(*, with_range_key: bool = True) -> SlayerDataset:
    return dataset("salgrade", [_f("grade", DataType.INTEGER), _f("losal", DataType.INTEGER),
                                _f("hisal", DataType.INTEGER)], primary_key=["grade"],
                   range_keys=[range_key([], start="losal", end="hisal", end_inclusive=True)] if with_range_key
                   else None)


def all_datasets(**replace: SlayerDataset) -> list[SlayerDataset]:
    """Every dataset of the seed, each replaceable by name."""
    out = {d.name: d for d in (
        orders_dataset(), customers_dataset(), tier_history_dataset(), tier_changes_dataset(), plan_history_dataset(),
        plans_dataset(), plan_prices_dataset(), region_history_dataset(), accounts_dataset(), returns_dataset(),
        emp_dataset(), salgrade_dataset())}
    out.update(replace)
    return list(out.values())


@contextlib.asynccontextmanager
async def engine(backend: str, datasets: Optional[list[SlayerDataset]] = None, *,
                 tier_rows: Optional[list[tuple]] = None, change_rows: Optional[list[tuple]] = None,
                 ) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the seed; ``datasets`` defaults to ``all_datasets()``."""
    seeded = tables(tier_rows=tier_rows, change_rows=change_rows)
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, seeded),
                                  datasets=datasets if datasets is not None else all_datasets(),
                                  cache=False) as (eng, _):
        yield eng


# --------------------------------------------------------------------------- #
# Reading results
# --------------------------------------------------------------------------- #
def q(**kw: Any) -> SlayerQuery:
    return SlayerQuery.model_validate(kw)


def norm(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float, Decimal)):
        return round(float(value), 6)
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:10]
    return value


def by(resp: SlayerResponse, key: str, value: str = "revenue") -> dict[Any, Any]:
    """``{row[key]: row[value]}``; a repeated key is a failure."""
    out: dict[Any, Any] = {}
    for row in resp.data:
        k = norm(row[key])
        assert k not in out, (k, resp.data)
        out[k] = norm(row[value])
    return out


def rows(resp: SlayerResponse, *keys: str) -> list[tuple]:
    return sorted((tuple(norm(r[k]) for k in keys) for r in resp.data), key=repr)


def refusal(exc: BaseException) -> str:
    """A refusal's own message, without the input pydantic echoes beside it."""
    if isinstance(exc, ValidationError):
        return "; ".join(str(e["msg"]) for e in exc.errors())
    return str(exc)


def sql_of(resp: SlayerResponse) -> str:
    assert resp.sql is not None
    return " ".join(resp.sql.split())


async def revenue_by(eng: SlayerQueryEngine, dimension: str, **extra: Any) -> dict[Any, Any]:
    resp = await eng.execute(q(dimensions=[dimension], metrics=[REVENUE], **extra))
    return by(resp, dimension)


#: Revenue by the tier valid at each order's date.
TIER_AT_SALE_REVENUE = {"silver": 100.0, "gold": 500.0, "bronze": 50.0, None: 100.0}
#: Revenue by each order's customer's tier today (every open version is current).
TIER_NOW_REVENUE = {"gold": 600.0, "bronze": 90.0, None: 60.0}
#: Revenue by the ``plans`` name valid at each order's date.
PLAN_NAME_REVENUE = {"Basic": 140.0, "Basic+": 50.0, "Pro": 500.0, None: 60.0}
#: The same one day before each order's date.
PLAN_BEFORE_NAME_REVENUE = {"Basic": 190.0, "Pro": 500.0, None: 60.0}
#: Revenue by the region valid at each order's date, reached through ``tier_at_sale.holder``.
REGION_AT_SALE_REVENUE = {"EU": 350.0, "US": 300.0, None: 100.0}
