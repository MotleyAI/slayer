"""Spec: models/save-validation › Enforced keys name declared keys of a table-backed dataset (scenarios whose
wording follows ``source`` and composite unique keys)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._deprecated_input_helpers import errors_in
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2437_fixtures import CLEAN, DS, tables
from tests._engine_helpers import seed_tables, seeded_exec_engine

BACKENDS = ["sqlite", "duckdb"]
NAME_KEY = ["first_name", "last_name"]

PEOPLE_AND_BADGES = {
    "people": ("id INTEGER, first_name VARCHAR, last_name VARCHAR, city VARCHAR",
               [(1, "Ann", "Lee", "Oslo"), (2, "Bob", "Ray", "Rome"), (3, "Ann", "Ray", "Oslo")]),
    "badges": ("id INTEGER, first_name VARCHAR, last_name VARCHAR, points INTEGER",
               [(1, "Ann", "Lee", 10), (2, "Ann", "Lee", 5), (3, "Bob", "Ray", 7), (4, "Ann", "Ray", 1)]),
}
POINTS_BY_CITY = {"population": "badges", "dimensions": ["people.city"],
                  "metrics": [{"metric": "sum(badges.points)", "alias": "points"}]}
CUSTOMERS_V2 = TableSpec(name="customers_v2", columns=tables(CLEAN)[0].columns, rows=CLEAN)


def _people(**extra: Any) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "people", "source": "people", "data_source": DS,
        "fields": [{"name": "id", "datatype": "Integer"}, {"name": "first_name", "datatype": "String"},
                   {"name": "last_name", "datatype": "String"}, {"name": "city", "datatype": "String"}],
        "primary_key": ["id"], "unique_keys": [NAME_KEY], **extra,
    })


def _badges() -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "badges", "source": "badges", "data_source": DS,
        "fields": [{"name": "id", "datatype": "Integer"}, {"name": "first_name", "datatype": "String"},
                   {"name": "last_name", "datatype": "String"}, {"name": "points", "datatype": "Integer"}],
        "primary_key": ["id"],
        "relationships": [{"to": "people", "from_columns": NAME_KEY, "to_columns": NAME_KEY,
                           "cardinality": "many_to_one"}],
    })


def _customers(**extra: Any) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "customers", "source": "customers", "data_source": DS,
        "fields": [{"name": n, "datatype": "String"} for n in ("customer_id", "region", "manager_id", "tier")]
        + [{"name": "weight", "datatype": "Float"}],
        "primary_key": ["customer_id"], **extra,
    })


async def _stored(eng: SlayerQueryEngine, name: str) -> SlayerDataset:
    dataset = await eng.storage.get_dataset(name, data_source=DS)
    assert dataset is not None
    return dataset


def _joins_people_inline(sql: str | None) -> bool:
    assert sql is not None
    return "JOIN people AS people ON" in " ".join(sql.split())


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_composite_unique_key_may_be_enforced(backend: str) -> None:
    """Scenario: A composite unique key may be enforced."""
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_tables(p, PEOPLE_AND_BADGES),
                                  datasets=[]) as (eng, _):
        await eng.storage.save_dataset(_people())
        await eng.storage.save_dataset(_badges())
        untrusted = await eng.execute(SlayerQuery.model_validate(POINTS_BY_CITY))
        await eng.storage.save_dataset(_people(enforced_keys=[NAME_KEY]))
        stored = await _stored(eng, "people")
        trusted = await eng.execute(SlayerQuery.model_validate(POINTS_BY_CITY))
    assert stored.enforced_keys == [NAME_KEY]
    assert not _joins_people_inline(untrusted.sql), untrusted.sql
    assert _joins_people_inline(trusted.sql), trusted.sql
    assert {row["people.city"]: row["points"] for row in trusted.data} == {"Oslo": 16, "Rome": 7}


async def test_a_query_backed_dataset_cannot_carry_enforced_keys() -> None:
    """Scenario: A query-backed dataset cannot carry enforced keys (``source`` is a query)."""
    query_backed = _customers(name="customers_q", source="SELECT * FROM customers")
    enforced = _customers(name="customers_q", source="SELECT * FROM customers", enforced_keys=[["customer_id"]])
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_backend("duckdb", p, tables(CLEAN)),
                                  datasets=[]) as (eng, _):
        with pytest.raises(Exception) as caught:  # noqa: PT011 — asserted typed below
            await eng.storage.save_dataset(enforced)
        assert await eng.storage.get_dataset("customers_q", data_source=DS) is None
        await eng.storage.save_dataset(query_backed)
    assert any(isinstance(e, SlayerError) for e in errors_in(caught.value)), caught.value


@pytest.mark.parametrize("source", ["customers_v2", "SELECT * FROM customers_v2"], ids=["table", "query"])
async def test_repointing_through_source_drops_enforced_keys(source: str) -> None:
    """Scenario: Repointing drops enforced keys (via ``source``)."""
    async with seeded_exec_engine(dialect="duckdb",
                                  seed=lambda p: seed_backend("duckdb", p, [*tables(CLEAN), CUSTOMERS_V2]),
                                  datasets=[]) as (eng, _):
        await eng.storage.save_dataset(_customers(enforced_keys=[["customer_id"]]))
        stored = await _stored(eng, "customers")
        assert stored.enforced_keys == [["customer_id"]]
        await eng.storage.save_dataset(SlayerDataset.model_validate({**stored.model_dump(), "source": source}))
        repointed = await _stored(eng, "customers")
    assert "customers_v2" in str(repointed.model_dump()["source"])
    assert repointed.enforced_keys == []
