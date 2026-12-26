"""A schema whose name holds a dot, checked alike on every database (spec: database/client-contract,
models/table-names › Every Tier-1 database that allows a dotted schema).

Each database seeds a ``Seed``: schema ``sales.v1`` with ``customers(id PK, name)``, ``orders(id PK, customer_id FK
→ customers.id, code UNIQUE, amount)`` holding ``ORDER_ROWS`` rows and commented ``TABLE_COMMENT`` where it records
them, and a view ``orders_v`` over ``orders`` (a shared server: a unique schema name and table prefix).
"""

from __future__ import annotations

import importlib
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, ClassVar

import pytest
from pydantic import BaseModel
from sqlglot import exp

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database.client import SlayerSQLClient, SqlClient
from slayer.database.errors import ObjectNotFound
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.reflection import TableLocation
from slayer.sql.render.parse import parse_table
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._engine_helpers import owned_query_engine
from tests._multi_row_insert import insert_rows

DOTTED = "sales.v1"
QUOTED = '"sales.v1"'
ORDER_ROWS = 2
TABLE_COMMENT = "dotted orders"


class Seed(BaseModel):
    """The seeded objects' names, and what the database records for them."""

    schema_name: str = DOTTED
    prefix: str = ""
    keys: bool = True
    table_comment: bool = True
    view: bool = True

    @property
    def quoted(self) -> str:
        return f'"{self.schema_name}"'

    @property
    def orders(self) -> str:
        return f"{self.prefix}orders"

    @property
    def customers(self) -> str:
        return f"{self.prefix}customers"

    @property
    def orders_view(self) -> str:
        return f"{self.prefix}orders_v"


SEED = Seed()


def seed_statements(*, schema: str | None = QUOTED, comment: bool = True, dialect: str = "") -> list[str]:
    """ANSI DDL seeding the dotted schema (DuckDB, Postgres); ``schema=None`` seeds the current database (an
    attached SQLite file). On Oracle the schema is a user, created beforehand."""
    q = f"{schema}." if schema else ""
    return [
        *([f"CREATE SCHEMA {schema}"] if schema and dialect != "oracle" else []),
        f"CREATE TABLE {q}customers (id INTEGER PRIMARY KEY, name VARCHAR(20))",
        f"CREATE TABLE {q}orders (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES {q}customers(id), "
        f"code VARCHAR(20) UNIQUE, amount INTEGER)",
        insert_rows(f"{q}customers", ["(1, 'a')", "(2, 'b')"], dialect=dialect),
        insert_rows(f"{q}orders", ["(1, 1, 'x', 10)", "(2, 2, 'y', 20)"], dialect=dialect),
        *([f"COMMENT ON TABLE {q}orders IS '{TABLE_COMMENT}'"] if comment else []),
        f"CREATE VIEW {q}orders_v AS SELECT * FROM {q}orders",
    ]


def schema_location(*, name: str, catalog: str | None = None) -> Any:
    """``SchemaLocation(name, catalog)``, resolved lazily so each test fails on its own until it exists."""
    return importlib.import_module("slayer.sql.dialects.reflection").SchemaLocation(name=name, catalog=catalog)


def names(values: Sequence[str]) -> set[str]:
    return {str(v).lower() for v in values}


async def listed_dotted_location(client: SqlClient, *, catalog: str | None = None, any_catalog: bool = False,
                                 seed: Seed = SEED) -> Any:
    """The one listed location named as the seeded schema."""
    locations = await client.list_schema_locations()
    dotted = [loc for loc in locations if loc.name == seed.schema_name]
    assert len(dotted) == 1, locations
    if not any_catalog:
        assert dotted[0].catalog == catalog, dotted
    return dotted[0]


async def check_objects(client: SqlClient, location: Any, *, seed: Seed = SEED) -> None:
    objects = await client.list_schema_objects(location)
    assert seed.orders in names(objects.tables), objects
    if seed.view:
        assert seed.orders_view in names(objects.views), objects


async def check_reflected(client: SqlClient, *, catalog: str | None = None, seed: Seed = SEED) -> None:
    """Columns, keys, comment and existence of the seeded ``orders`` each read the dotted schema as one name."""
    at = TableLocation(name=seed.orders, schema_name=seed.schema_name, catalog=catalog)
    assert {"id", "customer_id", "code", "amount"} <= names([c.name for c in await client.reflect_columns(at)])
    if seed.keys:
        keys = await client.reflect_table_keys(at)
        assert names(keys.primary_key) == {"id"}, keys
        assert any(names(fk.columns) == {"customer_id"} and fk.referred_table.lower() == seed.customers
                   for fk in keys.foreign_keys), keys
        assert {"code"} in [names(s) for s in keys.unique_key_sets], keys
    if seed.table_comment:
        assert await client.table_comment(at) == TABLE_COMMENT
    missing = TableLocation(name="no_such_table", schema_name=seed.schema_name, catalog=catalog)
    with pytest.raises(ObjectNotFound):
        await client.reflect_columns(missing)


def is_dotted_orders(sql_table: str | None, *, ds: DatasourceConfig, seed: Seed = SEED) -> bool:
    if not sql_table:
        return False
    table = parse_table(name=sql_table, dialect=dialect_for_ds_type(ds.type))
    schema = table.args.get("db")
    return isinstance(schema, exp.Identifier) and schema.name == seed.schema_name and table.name.lower() == seed.orders


async def stored_datasets(storage: YAMLStorage, *, ds: DatasourceConfig) -> list[SlayerDataset]:
    loaded, failed = await storage.load_datasets(data_source=ds.name)
    assert not failed, failed
    return list(loaded)


async def dotted_orders(storage: YAMLStorage, *, ds: DatasourceConfig, seed: Seed = SEED) -> SlayerDataset:
    datasets = await stored_datasets(storage, ds=ds)
    found = [d for d in datasets if is_dotted_orders(d.source_table(), ds=ds, seed=seed)]
    assert len(found) == 1, [(d.name, d.source_table()) for d in datasets]
    return found[0]


def cli_ingest(ds: DatasourceConfig, *, storage_dir: str, scope: Sequence[str]) -> str:
    """``slayer ingest`` of ``ds`` with the ``scope`` flags; its stdout."""
    result = run_cli_in_process(["ingest", "--datasource", ds.name, *scope, "--storage", storage_dir])
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


async def check_answers_without_drift(storage: YAMLStorage, *, ds: DatasourceConfig, dataset: SlayerDataset) -> None:
    """A count over ``dataset`` returns its rows, and validation reports nothing for it."""
    async with owned_query_engine(storage=storage) as engine:
        response = await engine.execute(SlayerQuery.model_validate({
            "population": dataset.name, "metrics": [{"metric": f"count({dataset.name}.*)", "alias": "n"}],
        }))
        entries = await engine.validate_datasets(data_source=ds.name)
    assert [next(iter(row.values())) for row in response.data] == [ORDER_ROWS], response.data
    assert not [e for e in entries if e.dataset_name == dataset.name], entries


async def check_ingests_and_answers(ds: DatasourceConfig, *, storage_dir: str, scope: Sequence[str],
                                    seed: Seed = SEED) -> SlayerDataset:
    """Ingest by the CLI with ``scope``: the dotted ``orders`` is modelled, answers a query and shows no drift."""
    storage = YAMLStorage(base_dir=storage_dir)
    await storage.save_datasource(ds)
    cli_ingest(ds, storage_dir=storage_dir, scope=scope)
    dataset = await dotted_orders(storage, ds=ds, seed=seed)
    await check_answers_without_drift(storage, ds=ds, dataset=dataset)
    return dataset


@asynccontextmanager
async def sql_client(ds: DatasourceConfig) -> AsyncGenerator[SlayerSQLClient]:
    client = SlayerSQLClient(datasource=ds)
    try:
        yield client
    finally:
        await client.aclose()
        client.close()


class DottedSchemaChecks:
    """The per-database scenario as tests; a server suite subclasses it as ``Test<Db>DottedSchema`` beside a
    module fixture ``dotted_ds``: a datasource whose server holds ``seed`` and whose own default schema holds no
    ``orders``."""

    seed: ClassVar[Seed] = SEED

    async def test_listed_as_one_location(self, dotted_ds: DatasourceConfig) -> None:
        """Spec: database/client-contract › A dotted schema's objects are listed."""
        async with sql_client(dotted_ds) as client:
            await check_objects(client, await listed_dotted_location(client, any_catalog=True, seed=self.seed),
                                seed=self.seed)

    async def test_reflected(self, dotted_ds: DatasourceConfig) -> None:
        """Spec: database/client-contract › A dotted schema's table is reflected."""
        async with sql_client(dotted_ds) as client:
            await check_reflected(client, seed=self.seed)

    async def test_all_schemas_ingests_it(self, dotted_ds: DatasourceConfig, tmp_path: Path) -> None:
        """Spec: models/table-names › Every Tier-1 database that allows a dotted schema."""
        await check_ingests_and_answers(dotted_ds, storage_dir=str(tmp_path), scope=["--all-schemas"],
                                        seed=self.seed)

    async def test_its_quoted_spelling_ingests_it(self, dotted_ds: DatasourceConfig, tmp_path: Path) -> None:
        """Spec: models/table-names › A quoted dotted schema is one schema on every database."""
        await check_ingests_and_answers(dotted_ds, storage_dir=str(tmp_path), scope=["--schema", self.seed.quoted],
                                        seed=self.seed)


async def check_every_surface(ds: DatasourceConfig, *, client: SqlClient, storage_root: str, seed: Seed = SEED,
                              catalog: str | None = None) -> None:
    """The whole per-database scenario: listed, reflected, ingested by ``--all-schemas`` and by ``--schema
    '"sales.v1"'``, each model answering a query with no drift."""
    location = await listed_dotted_location(client, any_catalog=True, seed=seed)
    await check_objects(client, location, seed=seed)
    await check_reflected(client, catalog=catalog, seed=seed)
    await check_ingests_and_answers(ds, storage_dir=f"{storage_root}/all", scope=["--all-schemas"], seed=seed)
    await check_ingests_and_answers(ds, storage_dir=f"{storage_root}/quoted", scope=["--schema", seed.quoted],
                                    seed=seed)
