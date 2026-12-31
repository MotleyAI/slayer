"""The composite shop of specs ``models/composite-datasets``: its tables and datasets on SQLite and DuckDB, the
composites ``customer``, ``sales`` and ``order_desk`` as definitions, and engines over them.

A composite is a dataset whose ``composite`` holds its members and one row definition (``key``, ``shared``, ``base``
or ``relation``); its own fields, metrics, filters and keys are the dataset's. A member's ``on`` maps each key part,
shared relationship or ``from``-side field to the member's own expression. Composite definitions are plain dicts,
validated only when a test builds or saves one, so a missing feature fails its own test.
"""

from __future__ import annotations

import contextlib
import copy
import datetime
from collections.abc import AsyncGenerator, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import pytest
import pytest_asyncio

from slayer.core import errors
from slayer.core.models import SlayerDataset
from slayer.core.policy import SessionPolicy
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate import IN_PROCESS
from tests._ossie_gate_fixtures import Provider, Table, file_provider, gate_engine

Backend = Literal["sqlite", "duckdb"]
SHOP_DS = "shop"

#: A reference past a composite's boundary; names the composite and the segment, lists what is reachable there.
BOUNDARY_ERROR = "CompositeBoundaryError"
#: A read through a composite left unresolved by a database-following change; names it and its problems.
UNRESOLVED_ERROR = "UnresolvedCompositeError"
#: A composite refused when saved; ``reasons`` lists every problem.
INVALID_ERROR = "CompositeDatasetInvalidError"
#: A dataset with none, or more than one, of ``source``, ``source_queries`` and ``composite``; names the modes given.
SOURCE_MODE_ERROR = "DatasetSourceModeError"


def error(name: str) -> type[Exception]:
    """A typed error of ``slayer.core.errors``; a missing one fails only its own test."""
    found = getattr(errors, name, None)
    if found is None:
        pytest.fail(f"slayer.core.errors has no {name}")
    return found


def _d(text: str) -> datetime.date:
    return datetime.date.fromisoformat(text)


# --------------------------------------------------------------------------- #
# Tables
# --------------------------------------------------------------------------- #
PROFILES = Table(name="profiles", columns=(("id", "INT"), ("plan", "TEXT")),
                 rows=((1, "pro"), (2, "free"), (3, "pro")))
ACQUISITION = Table(name="acquisition", columns=(("customer_id", "INT"), ("channel", "TEXT")),
                    rows=((2, "ads"), (3, "seo"), (4, "ads")))
DELIVERY = Table(name="delivery", columns=(("customer_id", "INT"), ("zone", "TEXT")),
                 rows=((1, "north"), (5, "south")))
REGIONS = Table(name="regions", columns=(("id", "INT"), ("name", "TEXT")), rows=((1, "North"), (2, "South")))
CUSTOMERS = Table(name="customers", columns=(("id", "INT"), ("name", "TEXT"), ("tier", "TEXT"), ("region_id", "INT")),
                  rows=((1, "Ann", "gold", 1), (2, "Bob", "silver", 2), (3, "Cy", "gold", 1)))
ORDERS = Table(name="orders", columns=(("id", "INT"), ("customer_id", "INT"), ("payer_id", "INT"),
                                       ("amount", "DECIMAL"), ("order_date", "DATE")),
               rows=((10, 1, 2, Decimal(100), _d("2025-01-05")), (11, 1, 1, Decimal(50), _d("2025-02-10")),
                     (12, 2, 2, Decimal(70), _d("2025-02-11")), (13, None, 3, Decimal(5), _d("2025-03-01"))))
RETURNS = Table(name="returns", columns=(("id", "INT"), ("customer_id", "INT"), ("amount", "DECIMAL"),
                                         ("return_date", "DATE"), ("processed_at", "DATE")),
                rows=((20, 1, Decimal(30), _d("2025-01-20"), _d("2025-02-02")),
                      (21, 3, Decimal(10), _d("2025-04-03"), _d("2025-04-04"))))
EVENTS = Table(name="events", columns=(("id", "INT"), ("amount", "DECIMAL"), ("event_ts", "TIMESTAMP")),
               rows=((30, Decimal(1), datetime.datetime(2025, 1, 7, 10)),
                     (31, Decimal(2), datetime.datetime(2025, 5, 1, 9))))
TABLES: tuple[Table, ...] = (PROFILES, ACQUISITION, DELIVERY, REGIONS, CUSTOMERS, ORDERS, RETURNS, EVENTS)


# --------------------------------------------------------------------------- #
# Plain datasets
# --------------------------------------------------------------------------- #
def _fields(*specs: tuple[str, str]) -> list[dict[str, Any]]:
    return [{"name": name, "datatype": datatype} for name, datatype in specs]


def _to(target: str, from_column: str, to_column: str = "id") -> dict[str, Any]:
    return {"to": target, "from_columns": [from_column], "to_columns": [to_column], "cardinality": "many_to_one"}


def plain_definitions(*, data_source: str = SHOP_DS) -> dict[str, dict[str, Any]]:
    """The shop's table-backed datasets as definitions, keyed by name."""
    out: dict[str, dict[str, Any]] = {
        "profiles": {"fields": _fields(("id", "Integer"), ("plan", "String")), "primary_key": ["id"]},
        "acquisition": {"fields": _fields(("customer_id", "Integer"), ("channel", "String")),
                        "unique_keys": [["customer_id"]]},
        "delivery": {"fields": _fields(("customer_id", "Integer"), ("zone", "String")),
                     "unique_keys": [["customer_id"]]},
        "regions": {"fields": _fields(("id", "Integer"), ("name", "String")), "primary_key": ["id"]},
        "customers": {"fields": _fields(("id", "Integer"), ("name", "String"), ("tier", "String"),
                                        ("region_id", "Integer")),
                      "primary_key": ["id"], "relationships": [_to("regions", "region_id")]},
        "orders": {"fields": _fields(("id", "Integer"), ("customer_id", "Integer"), ("payer_id", "Integer"),
                                     ("amount", "Decimal"), ("order_date", "Date")),
                   "primary_key": ["id"], "relationships": [_to("customers", "customer_id")],
                   "metrics": [{"name": "revenue", "expression": "sum(amount)"}]},
        "returns": {"fields": _fields(("id", "Integer"), ("customer_id", "Integer"), ("amount", "Decimal"),
                                      ("return_date", "Date"), ("processed_at", "Date")),
                    "primary_key": ["id"], "default_time_dimension": "return_date",
                    "relationships": [_to("customers", "customer_id")],
                    "metrics": [{"name": "return_amount", "expression": "sum(amount)"}]},
        "events": {"fields": [*_fields(("id", "Integer"), ("amount", "Decimal"), ("event_ts", "DateTime")),
                              {"name": "event_date", "datatype": "Date", "expression": "CAST(event_ts AS DATE)"}],
                   "primary_key": ["id"]},
    }
    return {name: {"name": name, "source": name, "data_source": data_source, **body} for name, body in out.items()}


def plain_datasets(*, data_source: str = SHOP_DS, **replaced: dict[str, Any]) -> list[SlayerDataset]:
    """The shop's table-backed datasets; ``replaced`` swaps a definition by name."""
    definitions = {**plain_definitions(data_source=data_source), **replaced}
    return [SlayerDataset.model_validate(d) for d in definitions.values()]


# --------------------------------------------------------------------------- #
# The composites, as definitions
# --------------------------------------------------------------------------- #
def customer_def(*, data_source: str = SHOP_DS) -> dict[str, Any]:
    """The ``key`` composite: one row per customer id any of its three members holds."""
    return {"name": "customer", "data_source": data_source,
            "composite": {"key": ["id"], "members": [
                {"dataset": "profiles", "on": {"id": "id"}},
                {"dataset": "acquisition", "on": {"id": "customer_id"}},
                {"dataset": "delivery", "on": {"id": "customer_id"}}]},
            "fields": [{"name": "plan", "expression": "profiles.plan"},
                       {"name": "channel", "expression": "acquisition.channel"},
                       {"name": "zone", "expression": "delivery.zone"}]}


def sales_def(*, data_source: str = SHOP_DS) -> dict[str, Any]:
    """The ``shared`` composite: every order, return and event, on one date and customer."""
    return {"name": "sales", "data_source": data_source,
            "composite": {"shared": [{"name": "date", "time": True}, {"name": "customer", "to": "customers"}],
                          "members": [
                              {"dataset": "orders", "on": {"date": "order_date", "customer": "customer_id"}},
                              {"dataset": "returns", "on": {"date": "processed_at", "customer": "customer_id"}},
                              {"dataset": "events", "on": {"date": "event_date"}}]}}


def order_desk_def(*, data_source: str = SHOP_DS) -> dict[str, Any]:
    """The ``base`` composite: orders, their customers (``inner``) and those customers' regions."""
    return {"name": "order_desk", "data_source": data_source,
            "composite": {"base": "orders", "members": [
                {"dataset": "customers", "on": {"customer_id": "id"}, "type": "inner"},
                {"dataset": "regions", "from": "customers", "on": {"region_id": "id"}}]}}


#: A stored dataset's name spelled like ``order_desk``'s private reading of its member ``customers``.
COPY_NAMESAKE = "_slayer_member__10_order_desk__customers"


def copy_namesake() -> dict[str, Any]:
    """A table-backed dataset over ``customers`` named :data:`COPY_NAMESAKE`."""
    return {**plain_definitions()["customers"], "name": COPY_NAMESAKE, "relationships": []}


def people_def(*, data_source: str = SHOP_DS) -> dict[str, Any]:
    """A ``base`` composite flattening ``customers``, keyed on ``id``."""
    return {"name": "people", "data_source": data_source, "primary_key": ["id"],
            "composite": {"base": {"dataset": "customers", "flatten": True}, "members": []}}


def shop_composites(*, data_source: str = SHOP_DS) -> list[dict[str, Any]]:
    return [customer_def(data_source=data_source), sales_def(data_source=data_source),
            order_desk_def(data_source=data_source)]


def member(definition: dict[str, Any], alias: str) -> dict[str, Any]:
    """The ``members`` entry of ``definition`` under ``alias`` (its dataset's name when it sets none), to edit."""
    for entry in definition["composite"]["members"]:
        if entry.get("alias", entry.get("dataset")) == alias:
            return entry
    raise AssertionError(f"no member {alias!r}")


def edited(definition: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """A deep copy of ``definition`` with ``changes`` set at its top level."""
    return {**copy.deepcopy(definition), **changes}


def composite(definition: dict[str, Any]) -> SlayerDataset:
    """``definition`` as a dataset."""
    return SlayerDataset.model_validate(copy.deepcopy(definition))


# --------------------------------------------------------------------------- #
# The query-backed dataset ``qb`` of specs ``models/field-expressions``
# --------------------------------------------------------------------------- #
QB_STAGE: dict[str, Any] = {"population": "orders", "dimensions": ["orders.customer_id"],
                            "metrics": ["sum(orders.amount)"]}
#: ``qb``'s rows: ``customer_id``, ``amount_sum``.
QB_ROWS: list[tuple[Any, ...]] = [(1, 150), (2, 70), (None, 5)]


def declared(name: str, expression: str, **more: Any) -> dict[str, Any]:
    """A declared derived field."""
    return {"name": name, "expression": expression, **more}


def qb_def(*fields: dict[str, Any], data_source: str = SHOP_DS, **attributes: Any) -> dict[str, Any]:
    """``qb``: orders' amount per customer, declaring ``fields``; ``attributes`` set its other parts."""
    out: dict[str, Any] = {"name": "qb", "data_source": data_source, "source_queries": [copy.deepcopy(QB_STAGE)],
                           **attributes}
    if fields:
        out["fields"] = [copy.deepcopy(f) for f in fields]
    return out


def to_customers(from_column: str = "customer_id") -> dict[str, Any]:
    """A relationship to ``customers`` from ``from_column``."""
    return _to("customers", from_column)


def customers_to_qb(*fields: dict[str, Any], to_column: str = "customer_id") -> dict[str, Any]:
    """``customers`` related to ``qb`` on ``id`` → ``to_column``, declaring ``fields``."""
    out = plain_definitions()["customers"]
    out["fields"] = [*out["fields"], *(copy.deepcopy(f) for f in fields)]
    out["relationships"] = [*out["relationships"], _to("qb", "id", to_column)]
    return out


async def save_all(engine: SlayerQueryEngine, *definitions: dict[str, Any]) -> list[SlayerDataset]:
    """Each definition saved through the engine, validated, in order."""
    return [await engine.save_dataset(SlayerDataset.model_validate(copy.deepcopy(d))) for d in definitions]


# --------------------------------------------------------------------------- #
# Engines
# --------------------------------------------------------------------------- #
def shop_provider(backend: Backend, base: Path, *, tables: Sequence[Table] = ()) -> Provider:
    """An in-process database seeded with the shop's tables; ``tables`` replaces or adds to them by name."""
    seeded = {t.name: t for t in (*TABLES, *tables)}
    return file_provider(backend, base / "db", list(seeded.values()))


@contextlib.asynccontextmanager
async def shop_engine(backend: Backend, base: Path, *, composites: Sequence[dict[str, Any]] | None = None,
                      datasets: Sequence[SlayerDataset] | None = None, tables: Sequence[Table] = (),
                      policy: SessionPolicy | None = None,
                      provider: Provider | None = None) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over the shop: its plain ``datasets`` stored as given, then each of ``composites`` (the shop's three
    by default) saved through the engine's storage, validated."""
    provider = provider or shop_provider(backend, base, tables=tables)
    plain = plain_datasets() if datasets is None else list(datasets)
    async with gate_engine(provider, base / "engine", data_source=SHOP_DS, datasets=plain, policy=policy) as engine:
        for definition in shop_composites() if composites is None else composites:
            await engine.storage.save_dataset(composite(definition))
        yield engine


def shop_fixtures() -> tuple[Any, Any]:
    """Module fixtures ``backend`` (each in-process engine) and ``shop`` (the shop engine on it, all three composites
    saved)."""

    @pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
    def backend(request: pytest.FixtureRequest) -> str:
        return request.param

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
    async def shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        async with shop_engine(backend, tmp_path_factory.mktemp(f"shop_{backend}")) as engine:
            yield engine

    return backend, shop


# --------------------------------------------------------------------------- #
# Query pieces
# --------------------------------------------------------------------------- #
def month(field: str) -> dict[str, str]:
    """A month time dimension over ``field``."""
    return {"field": field, "granularity": "month"}


def asc(*fields: str) -> list[dict[str, str]]:
    return [{"field": f, "direction": "asc"} for f in fields]
