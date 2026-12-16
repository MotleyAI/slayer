"""Spec: models/dataset-keys › Ingestion declares every reflected key."""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path

import duckdb
import pytest

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import owned_query_engine

SHOP = "shop"
BACKENDS = ["sqlite", "duckdb"]
NAME_KEY = ["first_name", "last_name"]

PEOPLE_COLUMNS = "id INTEGER PRIMARY KEY, first_name VARCHAR, last_name VARCHAR, city VARCHAR"
PEOPLE_ROWS = "INSERT INTO people VALUES (1, 'Ann', 'Lee', 'Oslo'), (2, 'Bob', 'Ray', 'Rome'), (3, 'Ann', 'Ray', 'Oslo')"
PEOPLE = (f"CREATE TABLE people({PEOPLE_COLUMNS}, UNIQUE (first_name, last_name))", PEOPLE_ROWS)
PEOPLE_WITHOUT_UNIQUE = ("DROP TABLE people", f"CREATE TABLE people({PEOPLE_COLUMNS})", PEOPLE_ROWS)
BADGES = (
    "CREATE TABLE badges(id INTEGER PRIMARY KEY, first_name VARCHAR, last_name VARCHAR, points INTEGER, "
    "FOREIGN KEY (first_name, last_name) REFERENCES people(first_name, last_name))",
    "INSERT INTO badges VALUES (1, 'Ann', 'Lee', 10), (2, 'Ann', 'Lee', 5), (3, 'Bob', 'Ray', 7), (4, 'Ann', 'Ray', 1)",
)
POINTS_BY_CITY = {"population": "badges", "dimensions": ["people.city"],
                  "metrics": [{"metric": "sum(badges.points)", "alias": "points"}]}

#: ``people`` as a 2.3 store held it after ingesting ``PEOPLE``: the composite unique key not declared.
PEOPLE_2_3 = f"""\
version: 33
name: people
sql_table: people
query_variables: {{}}
data_source: {SHOP}
fields:
- name: id
  datatype: Integer
  primary_key: true
  unique: false
  hidden: false
- name: first_name
  datatype: String
  primary_key: false
  unique: false
  hidden: false
- name: last_name
  datatype: String
  primary_key: false
  unique: false
  hidden: false
- name: city
  datatype: String
  primary_key: false
  unique: false
  hidden: false
metrics: []
aggregations: []
relationships: []
enforced_keys:
- - id
filters: []
hidden: false
access_tags: []
"""


#: ``PEOPLE_2_3`` also declaring ``city`` unique, a key the database does not enforce.
PEOPLE_2_3_CITY_UNIQUE = PEOPLE_2_3.replace(
    "- name: city\n  datatype: String\n  primary_key: false\n  unique: false",
    "- name: city\n  datatype: String\n  primary_key: false\n  unique: true",
)
assert PEOPLE_2_3_CITY_UNIQUE != PEOPLE_2_3


def _write_legacy(tmp_path: Path, text: str) -> None:
    legacy = tmp_path / "store" / "models" / SHOP / "people.yaml"
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_text(text, encoding="utf-8")


def _run(backend: str, path: Path, statements: Sequence[str]) -> None:
    if backend == "duckdb":
        with contextlib.closing(duckdb.connect(str(path))) as con:
            for statement in statements:
                con.execute(statement)
        return
    with transaction(path) as con:
        for statement in statements:
            con.execute(statement)


def _datasource(backend: str, tmp_path: Path, statements: Sequence[str]) -> DatasourceConfig:
    path = tmp_path / ("shop.duckdb" if backend == "duckdb" else "shop.db")
    _run(backend, path, statements)
    return DatasourceConfig(name=SHOP, type=backend, database=str(path))


@contextlib.asynccontextmanager
async def _engine(tmp_path: Path, ds: DatasourceConfig) -> AsyncGenerator[SlayerQueryEngine]:
    async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store")), datasources=[ds]) as eng:
        yield eng


async def _ingest(eng: SlayerQueryEngine, ds: DatasourceConfig) -> None:
    result = await eng.ingest_idempotent(ds)
    assert not result.errors, result.errors


async def _stored(eng: SlayerQueryEngine, name: str) -> SlayerDataset:
    dataset = await eng.storage.get_dataset(name, data_source=SHOP)
    assert dataset is not None
    return dataset


def _key_sets(keys: list[list[str]]) -> list[list[str]]:
    return sorted(sorted(k) for k in keys)


def _joins_people_inline(sql: str | None) -> bool:
    """A trusted to-one hop joins the ``people`` table itself, not a de-duplicated projection."""
    assert sql is not None
    return "JOIN people AS people ON" in " ".join(sql.split())


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_composite_unique_constraint_is_declared(backend: str, tmp_path: Path) -> None:
    """Scenario: A composite unique constraint is declared."""
    ds = _datasource(backend, tmp_path, (*PEOPLE, *BADGES))
    async with _engine(tmp_path, ds) as eng:
        await _ingest(eng, ds)
        people = await _stored(eng, "people")
        resp = await eng.execute(SlayerQuery.model_validate(POINTS_BY_CITY))
    assert people.primary_key == ["id"]
    assert people.unique_keys == [NAME_KEY]
    assert _key_sets(people.enforced_keys) == [NAME_KEY, ["id"]]
    assert _joins_people_inline(resp.sql), resp.sql
    assert {row["people.city"]: row["points"] for row in resp.data} == {"Oslo": 16, "Rome": 7}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_reingestion_adds_the_key_to_a_stored_dataset(backend: str, tmp_path: Path) -> None:
    """Scenario: Re-ingestion adds the key to a stored dataset."""
    ds = _datasource(backend, tmp_path, PEOPLE)
    async with _engine(tmp_path, ds) as eng:
        _write_legacy(tmp_path, PEOPLE_2_3)
        before = await _stored(eng, "people")
        assert before.enforced_keys == [["id"]]
        await _ingest(eng, ds)
        people = await _stored(eng, "people")
    assert people.unique_keys == [NAME_KEY]
    assert people.primary_key == ["id"]
    assert _key_sets(people.enforced_keys) == [NAME_KEY, ["id"]]
    assert [f.name for f in people.fields] == ["id", "first_name", "last_name", "city"]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_reingestion_keeps_an_unenforced_declared_key(backend: str, tmp_path: Path) -> None:
    """Re-ingestion adds a missing key and never removes one."""
    ds = _datasource(backend, tmp_path, PEOPLE)
    async with _engine(tmp_path, ds) as eng:
        _write_legacy(tmp_path, PEOPLE_2_3_CITY_UNIQUE)
        await _ingest(eng, ds)
        people = await _stored(eng, "people")
    assert _key_sets(people.unique_keys) == [["city"], NAME_KEY]
    assert people.primary_key == ["id"]
    assert _key_sets(people.enforced_keys) == [NAME_KEY, ["id"]]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dropped_composite_constraint_clears_its_enforcement(backend: str, tmp_path: Path) -> None:
    """Scenario: A dropped composite constraint clears its enforcement."""
    ds = _datasource(backend, tmp_path, PEOPLE)
    async with _engine(tmp_path, ds) as eng:
        await _ingest(eng, ds)
        assert _key_sets((await _stored(eng, "people")).enforced_keys) == [NAME_KEY, ["id"]]
    _run(backend, Path(ds.database or ""), PEOPLE_WITHOUT_UNIQUE)
    async with _engine(tmp_path, ds) as eng:
        entries = await eng.validate_datasets(data_source=SHOP)
        texts = [json.dumps(e.model_dump(mode="json")) for e in entries if e.dataset_name == "people"]
        assert any("enforced" in t and "first_name" in t for t in texts), texts
        result = await eng.apply_drift_deletes(entries)
        assert not result.errors, result.errors
        people = await _stored(eng, "people")
    assert people.enforced_keys == [["id"]]
    assert people.unique_keys == [NAME_KEY]
    assert people.primary_key == ["id"]
