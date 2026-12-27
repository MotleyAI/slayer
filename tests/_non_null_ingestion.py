"""Reflected nullability and ``enforced_not_null`` ingestion, checked alike on every Tier-1 database (spec:
models/fk-ingestion › Ingestion records enforced non-null key members › A NOT NULL unique column is recorded).

Each server suite seeds a ``NonNullSeed`` table: ``id`` (primary key where the database declares one), ``email`` NOT
NULL and ``phone`` nullable, both UNIQUE where the database holds unique constraints (``keys``). Where it holds none
(ClickHouse, BigQuery, Trino, Presto) the check is narrowed: reflection reports ``email`` not nullable and ``phone``
nullable, and ingestion records no ``enforced_not_null``; Presto's memory connector refuses NOT NULL, so there both are
nullable. Spark enforces no NOT NULL and its ``DESCRIBE`` states none, so there every column's nullability is unknown.
"""

from __future__ import annotations

from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.sql.dialects.reflection import TableLocation
from slayer.storage.yaml_storage import YAMLStorage
from tests._dotted_schema import sql_client
from tests._duckdb_family import FamilyProvider, fresh_namespace
from tests._engine_helpers import owned_query_engine


class NonNullSeed(BaseModel):
    """The seeded table's location, and whether the database holds its unique constraints."""

    table: str = "nn_people"
    #: ``None``: the datasource's schema.
    schema_name: str | None = None
    keys: bool = True
    #: The database holds ``email`` NOT NULL (Presto's memory connector refuses it: both columns nullable).
    not_null: bool = True
    #: The catalog states nullability (Spark's does not: every column reads unknown).
    stated: bool = True


def non_null_ddl(table: str, *, text: str = "VARCHAR(64)", integer: str = "INTEGER", keys: bool = True) -> str:
    """The seed table's DDL; without ``keys``, no primary or unique constraint."""
    if keys:
        return f"CREATE TABLE {table} (id {integer} PRIMARY KEY, email {text} NOT NULL UNIQUE, phone {text} UNIQUE)"
    return f"CREATE TABLE {table} (id {integer}, email {text} NOT NULL, phone {text})"


async def check_reflected(ds: DatasourceConfig, *, seed: NonNullSeed) -> None:
    async with sql_client(ds) as client:
        columns = await client.reflect_columns(TableLocation(name=seed.table,
                                                             schema_name=seed.schema_name or ds.schema_name))
    nullable = {c.name.lower(): c.nullable for c in columns}
    expected = (not seed.not_null, True) if seed.stated else (None, None)
    assert (nullable.get("email"), nullable.get("phone")) == expected, nullable


async def ingested(ds: DatasourceConfig, *, storage_dir: str, seed: NonNullSeed) -> SlayerDataset:
    """The dataset ingestion makes of ``seed.table``."""
    storage = YAMLStorage(base_dir=storage_dir)
    async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
        result = await engine.ingest_idempotent(ds, include_tables=[seed.table],
                                                schema=seed.schema_name or ds.schema_name)
        assert not result.errors, result.errors
        found = [d for n in await storage.list_datasets(ds.name)
                 if (d := await storage.get_dataset(n, data_source=ds.name)) is not None
                 and (d.source_table() or "").lower().endswith(seed.table.lower())]
    assert len(found) == 1, [d.name for d in found]
    return found[0]


async def check_ingested(ds: DatasourceConfig, *, storage_dir: str, seed: NonNullSeed) -> None:
    dataset = await ingested(ds, storage_dir=storage_dir, seed=seed)
    names = {f.name.lower(): f.name for f in dataset.fields}
    assert not [f.name for f in dataset.fields if f.not_null], dataset.fields
    if not seed.keys:
        assert dataset.enforced_not_null == []
        return
    assert sorted(sorted(k) for k in dataset.unique_keys) == [[names["email"]], [names["phone"]]]
    assert dataset.enforced_not_null == [names["email"]]


class NonNullIngestionChecks:
    """The per-database scenario as tests; a server suite subclasses it as ``Test<Db>NonNullIngestion`` beside a
    module fixture ``non_null_ds``: a datasource whose server holds ``seed``'s table."""

    seed: ClassVar[NonNullSeed] = NonNullSeed()

    async def test_reflection_reports_nullability(self, non_null_ds: DatasourceConfig) -> None:
        await check_reflected(non_null_ds, seed=self.seed)

    async def test_ingestion_records_enforced_non_null_members(self, non_null_ds: DatasourceConfig,
                                                              tmp_path: Path) -> None:
        """Scenario: A NOT NULL unique column is recorded (narrowed where the database holds no unique key)."""
        await check_ingested(non_null_ds, storage_dir=str(tmp_path), seed=self.seed)


class NonNullFamilyChecks:
    """The scenario on a DuckDB-family provider (fixture ``family``): DuckDB files and MotherDuck."""

    async def test_not_null_unique_column_is_recorded(self, family: FamilyProvider, tmp_path: Path) -> None:
        """Scenario: A NOT NULL unique column is recorded."""
        namespace = fresh_namespace("non_null")
        family.run(namespace, [non_null_ddl("nn_people", text="VARCHAR")])
        ds = family.datasource(namespace, name="non_null")
        seed = NonNullSeed(schema_name=ds.schema_name)
        await check_reflected(ds, seed=seed)
        await check_ingested(ds, storage_dir=str(tmp_path), seed=seed)
