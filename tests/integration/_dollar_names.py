"""Live scenarios of a name holding ``$`` on Oracle and Snowflake (spec: models/table-names)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.names import spelled_name
from slayer.core.query import SlayerQuery
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.live_schema.schema_drift import IdempotentIngestResult
from slayer.storage.yaml_storage import YAMLStorage
from tests._dotted_schema import sql_client, stored_datasets
from tests._engine_helpers import owned_query_engine

#: Rows each seeded table holds, so a count tells which table a query read.
FOLDED_ROWS, EXACT_ROWS, UNDERSCORE_ROWS, DOLLAR_SCHEMA_ROWS = 3, 2, 1, 4


class DollarSeed(BaseModel, frozen=True):
    """The seeded names, as the database holds them: ``sales`` holds ``ORDERS$HIST`` (and on Oracle ``"_X"``),
    ``archive`` holds ``"orders$hist"``, ``dollar_schema`` holds ``orders``."""

    sales: str
    archive: str
    dollar_schema: str
    orders: str = "ORDERS"

    @property
    def folded(self) -> str:
        return f"{self.sales.lower()}.orders$hist"

    @property
    def exact(self) -> str:
        return f'{self.archive.lower()}."orders$hist"'

    @property
    def underscore(self) -> str:
        return f'{self.sales.lower()}."_X"'

    @property
    def dollar_orders(self) -> str:
        return f"{self.dollar_schema.lower()}.{self.orders.lower()}"


async def ingest(ds: DatasourceConfig, storage: YAMLStorage, **scope: Any) -> IdempotentIngestResult:
    async with sql_client(ds) as client:
        return await ingest_datasource_idempotent(datasource=ds, storage=storage, client=client, **scope)


async def new_storage(ds: DatasourceConfig, path: str) -> YAMLStorage:
    storage = YAMLStorage(base_dir=path)
    await storage.save_datasource(ds)
    return storage


async def stored(storage: YAMLStorage, *, ds: DatasourceConfig, sql_table: str) -> SlayerDataset:
    """The one stored model whose ``sql_table`` is ``sql_table``."""
    datasets = await stored_datasets(storage, ds=ds)
    found = [d for d in datasets if d.source_table() == sql_table]
    assert len(found) == 1, [(d.name, d.source_table()) for d in datasets]
    return found[0]


async def count(storage: YAMLStorage, dataset: str) -> int:
    async with owned_query_engine(storage=storage) as engine:
        response = await engine.execute(SlayerQuery.model_validate(
            {"population": dataset, "metrics": [{"metric": f"count({spelled_name(dataset)}.*)", "alias": "n"}]}))
    (row,) = response.data
    return int(next(iter(row.values())))


async def drift(storage: YAMLStorage, *, ds: DatasourceConfig, dataset: str) -> list[Any]:
    async with owned_query_engine(storage=storage) as engine:
        entries = await engine.validate_datasets(data_source=ds.name)
    return [e for e in entries if e.dataset_name == dataset]


def _names_dollar_schema(token: str, *, seed: DollarSeed) -> bool:
    return token.strip('"').upper() == seed.dollar_schema.upper()


async def check_dollar_table(ds: DatasourceConfig, *, path: str, seed: DollarSeed) -> None:
    """A table name holding a dollar sign."""
    storage = await new_storage(ds, path)
    await ingest(ds, storage, schemas=[seed.sales.lower()])
    dataset = await stored(storage, ds=ds, sql_table=seed.folded)
    assert await count(storage, dataset.name) == FOLDED_ROWS
    assert await drift(storage, ds=ds, dataset=dataset.name) == []
    again = await ingest(ds, storage, schemas=[seed.sales.lower()])
    assert again.errors == []
    assert [a for a in again.additions if a.created or a.has_changes] == []
    assert again.to_delete == []
    assert (await stored(storage, ds=ds, sql_table=seed.folded)).model_dump() == dataset.model_dump()


async def check_quoted_dollar_name(ds: DatasourceConfig, *, path: str, seed: DollarSeed) -> None:
    """A quoted lower-case name holding a dollar sign stays exact."""
    storage = await new_storage(ds, path)
    await ingest(ds, storage, schemas=[seed.archive.lower()])
    dataset = await stored(storage, ds=ds, sql_table=seed.exact)
    assert await count(storage, dataset.name) == EXACT_ROWS


async def check_dollar_schema(ds: DatasourceConfig, *, path: str, seed: DollarSeed) -> None:
    """A schema name holding a dollar sign, by ``all_schemas`` and by name."""
    for i, scope in enumerate([{"all_schemas": True}, {"schemas": [seed.dollar_schema.lower()]}]):
        storage = await new_storage(ds, f"{path}/{i}")
        result = await ingest(ds, storage, **scope)
        assert not [s for s in result.skipped_schemas if _names_dollar_schema(s.token, seed=seed)], scope
        if "schemas" in scope:
            assert result.skipped_schemas == []
        dataset = await stored(storage, ds=ds, sql_table=seed.dollar_orders)
        assert await count(storage, dataset.name) == DOLLAR_SCHEMA_ROWS


async def check_underscore_table(ds: DatasourceConfig, *, path: str, seed: DollarSeed) -> None:
    """A name Oracle reads only quoted."""
    storage = await new_storage(ds, path)
    await ingest(ds, storage, schemas=[seed.sales.lower()])
    dataset = await stored(storage, ds=ds, sql_table=seed.underscore)
    assert await count(storage, dataset.name) == UNDERSCORE_ROWS


async def check_dollar_default_schema(ds: DatasourceConfig, *, path: str, seed: DollarSeed) -> None:
    """A persisted default schema holding a dollar sign: ``ds.schema_name`` is ``seed.dollar_schema`` lower-cased."""
    async with sql_client(ds) as client:
        default = await client.default_schema()
    assert default is not None
    assert str(default).upper() == seed.dollar_schema.upper()
    bare = SlayerDataset(name="bare_orders", source=seed.orders.lower(), data_source=ds.name,
                         fields=[DatasetField(name="id", expression="id", datatype=DataType.INTEGER)])
    storage = await new_storage(ds, path)
    await storage.save_dataset(bare)
    assert await count(storage, bare.name) == DOLLAR_SCHEMA_ROWS
