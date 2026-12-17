"""Executed fixtures for models/dataset-keys › Every use of a key reads the dataset's key sets (underscored so pytest
skips the module). Datasets use dataset-level keys only (``source``, ``primary_key``, ``unique_keys``); relationships
declare no cardinality.

Seed ``seed_keys`` (scenarios 1-5)
----------------------------------
people (id, first_name, last_name, city)   primary_key [id], unique_keys [[first_name, last_name]]
   1  Ann  Lee   Paris
   2  Ann  Moss  Rome
   3  Bob  Hart  Paris
   4  Cy   Lee   Oslo     (no badges)

badges (id, first_name, last_name, kind, points)   primary_key [id]
   1  Ann  Lee   gold     10
   2  Ann  Lee   silver   20
   3  Ann  Moss  gold     40
   4  Bob  Hart  gold     80
   5  Bob  Hart  silver  160

badges -> people on [first_name, last_name] (covers the unique key: to-one):
   sum(points) by people.city:  Paris = 30 + 240 = 270, Rome = 40
   per person:  Ann Lee 30, Ann Moss 40, Bob Hart 240, Cy Lee NULL
badges -> people on [first_name] (part of the key: unproven, associated; Ann's badges reach Paris and Rome):
   sum(points) by people.city:  Paris = 10+20+40+80+160 = 310, Rome = 10+20+40 = 70

order_lines (order_id, line_no, sku)   primary_key [order_id, line_no]
   (1, 1, A)  (1, 2, B)  (2, 1, A)
shipments (id, order_id, line_no, carrier, weight)   primary_key [id]; -> order_lines on [order_id, line_no]
   1  1 1  UPS   1        3  1 2  UPS   4        5  2 1  UPS  16
   2  1 1  UPS   2        4  1 2  DHL   8        6  2 1  DHL  32
   sum(weight) per line:  (1,1,A) 3, (1,2,B) 12, (2,1,A) 48
   per carrier, each line once:  UPS lines (1,1) (1,2) (2,1) -> 3 (a plain join counts 4), skus {A, B} -> 2
                                 DHL lines (1,2) (2,1)       -> 2, skus {B, A} -> 2

Seed ``seed_keyless_people`` (scenario 6): people declares NO primary key, unique_keys [[first_name, last_name]]
------------------------------------------------------------------------------------------------------------
people:  1 Ann Lee Paris | 2 Ann Moss Rome | 3 Kim NULL Oslo | 4 Kim NULL Bern | 5 Bob Hart Oslo
badges:  1 Ann Lee gold | 2 Ann Lee silver | 3 Ann Moss gold | 4 Kim NULL gold | 5 Kim NULL gold | 6 Bob Hart silver
A unique key is not row identity (it may hold NULLs): each person is told apart by the per-query row number, so the
two (Kim, NULL) people stay two. count(people.*) by badges.kind, population people:
   on [first_name]:             gold = Ann Lee, Ann Moss, Kim 3, Kim 4 = 4; silver = Ann Lee, Ann Moss, Bob = 3
                                (keyed by (first_name, last_name) the Kims would collapse: gold 3)
   on [first_name, last_name]:  gold = Ann Lee, Ann Moss = 2; silver = Ann Lee, Bob = 2;
                                NULL kind = Kim 3, Kim 4 (NULL never joins) = 2
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._engine_helpers import seed_tables, seeded_exec_engine

BACKENDS = ["sqlite", "duckdb"]
DS = "test"
FULL = ["first_name", "last_name"]
PART = ["first_name"]

_I, _S, _F = DataType.INTEGER, DataType.STRING, DataType.FLOAT
_PEOPLE_DDL = "id INTEGER, first_name VARCHAR, last_name VARCHAR, city VARCHAR"
_BADGES_DDL = "id INTEGER, first_name VARCHAR, last_name VARCHAR, kind VARCHAR, points DOUBLE"


def seed_keys(db_path: str) -> None:
    seed_tables(db_path, {
        "people": (_PEOPLE_DDL, [(1, "Ann", "Lee", "Paris"), (2, "Ann", "Moss", "Rome"), (3, "Bob", "Hart", "Paris"),
                                 (4, "Cy", "Lee", "Oslo")]),
        "badges": (_BADGES_DDL, [(1, "Ann", "Lee", "gold", 10.0), (2, "Ann", "Lee", "silver", 20.0),
                                 (3, "Ann", "Moss", "gold", 40.0), (4, "Bob", "Hart", "gold", 80.0),
                                 (5, "Bob", "Hart", "silver", 160.0)]),
        "order_lines": ("order_id INTEGER, line_no INTEGER, sku VARCHAR", [(1, 1, "A"), (1, 2, "B"), (2, 1, "A")]),
        "shipments": ("id INTEGER, order_id INTEGER, line_no INTEGER, carrier VARCHAR, weight DOUBLE", [
            (1, 1, 1, "UPS", 1.0), (2, 1, 1, "UPS", 2.0), (3, 1, 2, "UPS", 4.0), (4, 1, 2, "DHL", 8.0),
            (5, 2, 1, "UPS", 16.0), (6, 2, 1, "DHL", 32.0)]),
    })


def seed_keyless_people(db_path: str) -> None:
    seed_tables(db_path, {
        "people": (_PEOPLE_DDL, [(1, "Ann", "Lee", "Paris"), (2, "Ann", "Moss", "Rome"), (3, "Kim", None, "Oslo"),
                                 (4, "Kim", None, "Bern"), (5, "Bob", "Hart", "Oslo")]),
        "badges": (_BADGES_DDL, [(1, "Ann", "Lee", "gold", 10.0), (2, "Ann", "Lee", "silver", 20.0),
                                 (3, "Ann", "Moss", "gold", 40.0), (4, "Kim", None, "gold", 80.0),
                                 (5, "Kim", None, "gold", 160.0), (6, "Bob", "Hart", "silver", 320.0)]),
    })


def _fields(*spec: tuple[str, DataType]) -> list[DatasetField]:
    return [DatasetField(name=n, datatype=t) for n, t in spec]


def people(*, primary_key: Sequence[str] = ("id",)) -> SlayerDataset:
    return SlayerDataset(
        name="people", data_source=DS, source="people", primary_key=list(primary_key), unique_keys=[FULL],
        fields=_fields(("id", _I), ("first_name", _S), ("last_name", _S), ("city", _S)),
    )


def badges(*, on: Sequence[str]) -> SlayerDataset:
    return SlayerDataset(
        name="badges", data_source=DS, source="badges", primary_key=["id"],
        fields=_fields(("id", _I), ("first_name", _S), ("last_name", _S), ("kind", _S), ("points", _F)),
        relationships=[DatasetRelationship(to="people", from_columns=list(on), to_columns=list(on))],
    )


def people_datasets(*, on: Sequence[str]) -> list[SlayerDataset]:
    """``people`` keyed by ``[id]`` and ``[first_name, last_name]``; ``badges`` relating to it on ``on``."""
    return [people(), badges(on=on)]


def keyless_people_datasets(*, on: Sequence[str]) -> list[SlayerDataset]:
    """``people`` with no primary key, only ``unique_keys: [[first_name, last_name]]``."""
    return [people(primary_key=()), badges(on=on)]


def order_datasets() -> list[SlayerDataset]:
    """``order_lines`` keyed by ``[order_id, line_no]``; ``shipments`` relating to it on both fields."""
    lines = SlayerDataset(
        name="order_lines", data_source=DS, source="order_lines", primary_key=["order_id", "line_no"],
        fields=_fields(("order_id", _I), ("line_no", _I), ("sku", _S)),
    )
    ships = SlayerDataset(
        name="shipments", data_source=DS, source="shipments", primary_key=["id"],
        fields=_fields(("id", _I), ("order_id", _I), ("line_no", _I), ("carrier", _S), ("weight", _F)),
        relationships=[DatasetRelationship(to="order_lines", from_columns=["order_id", "line_no"],
                                           to_columns=["order_id", "line_no"])],
    )
    return [lines, ships]


@asynccontextmanager
async def keys_engine(
    dialect: str, *, datasets: list[SlayerDataset], seed: Callable[[str], None] = seed_keys,
) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine on ``dialect`` over ``seed``'s tables with ``datasets`` saved."""
    async with seeded_exec_engine(dialect=dialect, seed=seed, datasets=datasets) as (engine, _db):
        yield engine


def query(*, population: str, dimensions: list[str], metrics: dict[str, str], **extra: Any) -> dict[str, Any]:
    """A query body; ``metrics`` maps alias to expression."""
    return {"population": population, "dimensions": dimensions,
            "metrics": [{"metric": m, "alias": a} for a, m in metrics.items()], **extra}


def by(resp: SlayerResponse, *keys: str, value: str | tuple[str, ...]) -> dict[Any, Any]:
    """``{key tuple (or the one key): value (or value tuple)}`` over the response rows."""
    out: dict[Any, Any] = {}
    for row in resp.data:
        k = tuple(row[c] for c in keys)
        v = tuple(row[c] for c in value) if isinstance(value, tuple) else row[value]
        out[k[0] if len(k) == 1 else k] = v
    return out


def warning_kinds(resp: SlayerResponse) -> list[str]:
    return [w.kind for w in resp.warnings or []]
