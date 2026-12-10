"""How a table's schema is spelled never decides drift (spec: models/schema-drift), on DuckDB. Postgres is in
``test_dotted_schema_postgres.py``."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event
from sqlalchemy.exc import SQLAlchemyError

from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database import engine_factory
from slayer.database.client import DelegatingSqlClient, SlayerSQLClient, SqlClient
from slayer.live_schema.schema_drift import EditDatasetDelete, WholeDatasetDelete, validate_datasource
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._dotted_schema import DOTTED
from tests._dotted_schema_local import client_for, duck_datasource
from tests._engine_helpers import owned_query_engine


def _orders(sql_table: str, *, name: str = "orders", extra: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name=name, sql_table=sql_table, data_source="ds", fields=[
        DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
        DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
        DatasetField(name="code", expression="code", datatype=DataType.STRING),
        DatasetField(name="amount", expression="amount", datatype=DataType.INTEGER),
        *(extra or []),
    ])


def _in_main(sql_table: str) -> SlayerDataset:
    return SlayerDataset(name="in_main", sql_table=sql_table, data_source="ds",
                         fields=[DatasetField(name="x", expression="x", datatype=DataType.INTEGER)])


async def _validate(ds: DatasourceConfig, datasets: list[SlayerDataset], *, client: SqlClient | None = None) -> list:
    if client is not None:
        return await validate_datasource(datasource=ds, datasets=datasets, client=client)
    async with client_for(ds) as own:
        return await validate_datasource(datasource=ds, datasets=datasets, client=own)


def _deletes(entries: list) -> list[str]:
    return [e.dataset_name for e in entries if isinstance(e, WholeDatasetDelete)]


async def _stored(tmp_path: Path, ds: DatasourceConfig, *datasets: SlayerDataset) -> tuple[YAMLStorage, str]:
    store = str(tmp_path / "store")
    storage = YAMLStorage(base_dir=store)
    await storage.save_datasource(ds)
    for dataset in datasets:
        await storage.save_dataset(dataset)
    return storage, store


def _force_clean(store: str) -> None:
    result = run_cli_in_process(["validate-datasets", "--datasource", "ds", "--force-clean", "--yes",
                                 "--storage", store])
    assert result.returncode == 0, result.stdout + result.stderr


class _UnlistableSchemas(DelegatingSqlClient):
    """A client whose schema list cannot be read."""

    async def list_schema_locations(self) -> list:
        raise RuntimeError("metadata permission revoked")

    async def list_schemas(self) -> list[str]:
        raise RuntimeError("metadata permission revoked")


class _DottedObjectsUnlistable(DelegatingSqlClient):
    """A client that cannot list the dotted schema's objects."""

    async def list_schema_objects(self, location: Any) -> Any:
        if location is not None and location.name == DOTTED:
            raise RuntimeError("transient failure")
        return await self.inner.list_schema_objects(location)  # type: ignore[attr-defined]

    async def list_objects(self, schema: str | None) -> Any:
        if schema is not None and DOTTED in schema:
            raise RuntimeError("transient failure")
        return await self.inner.list_objects(schema)  # pyright: ignore[reportAttributeAccessIssue]  # the deprecated method, deliberately


@contextmanager
def _attaching(ds: DatasourceConfig, *, path: str, alias: str) -> Generator[None]:
    """Every connection of ``ds``'s factory engine attaches the DuckDB file ``path`` as catalog ``alias``."""
    engine_factory.invalidate_engine(ds)
    engine = engine_factory.get_engine(ds)

    @event.listens_for(engine, "connect")
    def _attach(dbapi_conn: Any, _rec: Any) -> None:
        dbapi_conn.execute(f"ATTACH '{path}' AS {alias} (READ_ONLY)")

    try:
        yield
    finally:
        engine_factory.invalidate_engine(ds)


class TestDottedSqlTable:
    async def test_a_hand_written_dotted_sql_table_is_not_dropped(self, tmp_path: Path) -> None:
        """Spec: models/schema-drift › A hand-written dotted sql_table is not dropped."""
        ds = duck_datasource(tmp_path / "db")
        model = _orders('"sales.v1".orders')
        assert await _validate(ds, [model]) == []
        storage, store = await _stored(tmp_path, ds, model)
        _force_clean(store)
        assert await storage.get_dataset("orders", data_source="ds") is not None

    async def test_a_catalog_qualified_spelling_is_the_same_table(self, tmp_path: Path) -> None:
        """Spec: models/schema-drift › A catalog-qualified spelling is the same table."""
        assert await _validate(duck_datasource(tmp_path), [_orders('memory."sales.v1".orders')]) == []

    @pytest.mark.parametrize("sql_table", ["in_main", "main.in_main", '"main".in_main', 'memory."main".in_main',
                                           "memory.main.in_main"])
    async def test_every_spelling_of_a_default_schema_table_is_that_table(self, tmp_path: Path,
                                                                           sql_table: str) -> None:
        assert await _validate(duck_datasource(tmp_path), [_in_main(sql_table)]) == []

    async def test_column_drift_on_a_dotted_schemas_table_is_still_reported(self, tmp_path: Path) -> None:
        """Spec: models/schema-drift › Column drift on a dotted schema's table is still reported."""
        ds = duck_datasource(tmp_path, extra=['ALTER TABLE "sales.v1".orders DROP COLUMN amount'])
        entries = await _validate(ds, [_orders('"sales.v1".orders')])
        assert _deletes(entries) == []
        edits = [e for e in entries if isinstance(e, EditDatasetDelete)]
        assert [(e.dataset_name, e.remove.fields) for e in edits] == [("orders", ["amount"])]

    async def test_a_dropped_dotted_table_is_still_reported(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path, extra=['DROP VIEW "sales.v1".orders_v', 'DROP TABLE "sales.v1".orders'])
        assert _deletes(await _validate(ds, [_orders('"sales.v1".orders')])) == ["orders"]


class TestScopeOfASpelling:
    async def test_a_bare_sql_table_resolves_only_in_the_default_schema(self, tmp_path: Path) -> None:
        """A bare ``orders`` is not the dotted schema's ``orders``."""
        assert _deletes(await _validate(duck_datasource(tmp_path), [_orders("orders")])) == ["orders"]

    async def test_a_qualified_sql_table_never_resolves_to_another_schemas_table(self, tmp_path: Path) -> None:
        assert _deletes(await _validate(duck_datasource(tmp_path), [_in_main('"sales.v1".in_main')])) == ["in_main"]


class TestNoVerdict:
    async def test_an_unreadable_schema_list_never_deletes_a_dotted_schemas_model(self, tmp_path: Path) -> None:
        """Spec: models/schema-drift › An unreadable schema list never deletes a dotted schema's model."""
        ds = duck_datasource(tmp_path / "db")
        model = _orders('"sales.v1".orders')
        async with client_for(ds) as inner:
            assert _deletes(await _validate(ds, [model], client=_UnlistableSchemas(inner))) == []

    async def test_force_clean_on_an_unreadable_schema_list_deletes_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        ds = duck_datasource(tmp_path / "db")
        storage, store = await _stored(tmp_path, ds, _orders('"sales.v1".orders'))

        async def _revoked(self: Any) -> list:
            raise RuntimeError("metadata permission revoked")

        monkeypatch.setattr(SlayerSQLClient, "list_schema_locations", _revoked, raising=False)
        monkeypatch.setattr(SlayerSQLClient, "list_schemas", _revoked)
        _force_clean(store)
        assert await storage.get_dataset("orders", data_source="ds") is not None

    async def test_a_partial_listing_failure_gives_no_verdict(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path / "db")
        async with client_for(ds) as inner:
            entries = await _validate(ds, [_orders('"sales.v1".orders')], client=_DottedObjectsUnlistable(inner))
        assert _deletes(entries) == []

    async def test_an_unreachable_catalog_gives_no_verdict(self, tmp_path: Path) -> None:
        """Spec: models/schema-drift › An unreachable catalog gives no verdict (DuckDB: an unattached catalog)."""
        entries = await _validate(duck_datasource(tmp_path), [_orders('nosuch."sales.v1".orders')])
        assert _deletes(entries) == []

    async def test_an_attached_catalog_is_judged_when_the_schema_list_is_unreadable(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path / "db")
        attached = duck_datasource(tmp_path / "extra", extra=['ALTER TABLE "sales.v1".orders DROP COLUMN amount'])
        with _attaching(ds, path=str(attached.database), alias="extra"):
            async with client_for(ds) as inner:
                entries = await _validate(ds, [_orders('extra."sales.v1".orders')], client=_UnlistableSchemas(inner))
        edits = [(e.dataset_name, e.remove.fields) for e in entries if isinstance(e, EditDatasetDelete)]
        assert edits == [("orders", ["amount"])]

    async def test_an_unattached_catalog_gives_no_verdict_when_the_schema_list_is_unreadable(
        self, tmp_path: Path,
    ) -> None:
        ds = duck_datasource(tmp_path / "db")
        async with client_for(ds) as inner:
            entries = await _validate(ds, [_orders('nosuch."sales.v1".orders'), _in_main("in_main")],
                                      client=_UnlistableSchemas(inner))
        assert _deletes(entries) == []

    @pytest.mark.parametrize("sql_table", ['"sales.v1', 'a.b.c.d'])
    async def test_an_unreadable_sql_table_gives_no_verdict(self, tmp_path: Path, sql_table: str) -> None:
        assert _deletes(await _validate(duck_datasource(tmp_path), [_orders(sql_table)])) == []


class TestQueryTimeAttribution:
    async def test_an_unrelated_failure_on_a_dotted_schemas_table_propagates(self, tmp_path: Path) -> None:
        """Spec: models/schema-drift › Query-time attribution reads a dotted schema."""
        ds = duck_datasource(tmp_path / "db")
        bad = DatasetField(name="bad", datatype=DataType.FLOAT, expression=ExpressionObject(
            nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="no_such_fn(id)")]))
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
            await storage.save_dataset(_orders('"sales.v1".orders', extra=[bad]))
            query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.bad)"}]})
            with pytest.raises(SQLAlchemyError) as err:
                await engine.execute(query)
        assert not isinstance(err.value, SchemaDriftError)
        assert "no_such_fn" in str(err.value).lower()
