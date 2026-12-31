"""A datasource's ``${NAME}`` references resolve only where a connection is made (spec: storage/datasource-references)."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import duckdb
import pytest
import sqlglot
from pydantic import BaseModel

from slayer.core.enums import DataType
from slayer.core.errors import UnresolvedEnvironmentVariableError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.engine import unknown_types
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.service import InspectService
from slayer.live_schema import schema_drift
from slayer.live_schema.schema_drift import LiveSnapshotCache
from slayer.mcp.server import create_mcp_server
from slayer.sql.dialects.reflection import SchemaLocation, TableLocation
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import dataset, document_text, field
from tests._engine_helpers import owned_query_engine
from tests._gateway_harness import RecordingClient, no_direct_access, orders_dataset, seed_shop
from tests.search_helpers import call_mcp_tool

COUNT_ORDERS = {"population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}]}
COUNT_SQL = "SELECT COUNT(*) AS n FROM orders"
SUM_AMOUNT = {"population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}]}
#: ``orders`` as a document declaring no field types, so a query probes them.
_UNTYPED_ORDERS = document_text(name="untyped", datasets=[dataset(
    "orders", primary_key=["id"], fields=[field("id", datatype=None), field("amount", datatype=None)])])


class TwoShops(BaseModel):
    first: str
    second: str


class RecordingFactory:
    """A ``client_factory`` recording what it receives and every client call."""

    def __init__(self) -> None:
        self.received: list[DatasourceConfig] = []
        self.clients: list[RecordingClient] = []

    def __call__(self, datasource: DatasourceConfig) -> RecordingClient:
        self.received.append(datasource)
        client = RecordingClient(inner=SlayerSQLClient(datasource=datasource), datasource=datasource)
        self.clients.append(client)
        return client

    def args_of(self, op: str) -> list[object]:
        return [call.args[0] for client in self.clients for call in client.calls if call.op == op and call.args]


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture(params=["yaml", "sqlite"])
def storage(request: pytest.FixtureRequest, tmp_path: Path) -> StorageBackend:
    if request.param == "yaml":
        return YAMLStorage(base_dir=str(tmp_path / "store"))
    return SQLiteStorage(db_path=str(tmp_path / "slayer.db"))


@pytest.fixture
def shops(tmp_path: Path) -> TwoShops:
    """Two shop databases: 4 orders in the first, 5 in the second."""
    first, second = str(tmp_path / "first.db"), str(tmp_path / "second.db")
    seed_shop(first)
    seed_shop(second)
    with transaction(second) as cur:
        cur.execute("INSERT INTO orders VALUES (5, 1, 50.0, 5, 'paid', 'acme')")
    return TwoShops(first=first, second=second)


@pytest.fixture
def tenant_db(tmp_path: Path) -> str:
    """A DuckDB file: ``main.orders`` plus schema ``tenant`` holding ``orders`` and ``accounts``."""
    path = str(tmp_path / "warehouse.duckdb")
    con = duckdb.connect(path)
    try:
        con.execute("CREATE TABLE orders (id INTEGER, org VARCHAR, amount DOUBLE)")
        con.execute("INSERT INTO orders VALUES (1, 'a', 1.0), (2, 'b', 2.0)")
        con.execute("CREATE SCHEMA tenant")
        con.execute("CREATE TABLE tenant.orders (id INTEGER, org VARCHAR, amount DOUBLE)")
        con.execute("CREATE TABLE tenant.accounts (id INTEGER, org VARCHAR)")
    finally:
        con.close()
    return path


def _shop_ref() -> DatasourceConfig:
    return DatasourceConfig(name="shop", type="sqlite", database="${DB_PATH}")


def _tenant_ref(db: str) -> DatasourceConfig:
    return DatasourceConfig(name="ten", type="duckdb", database=db, schema_name="${SCHEMA}")


def _pg(*, password: str) -> DatasourceConfig:
    return DatasourceConfig(name="pg", type="postgres", host="db.invalid", database="d", username="u",
                            password=password)


def _tenant_orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="orders", data_source="ten",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="org", expression="org", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        ],
    )


def _pg_orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="orders", data_source="pg",
        fields=[DatasetField(name="id", expression="id", datatype=DataType.INTEGER)],
    )


async def _close(client: SlayerSQLClient) -> None:
    await client.aclose()
    client.close()


class TestReferencesAreResolvedWhereAConnectionIsMade:
    async def test_the_connection_uses_the_variable(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_PATH", shops.first)
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        await store.save_dataset(orders_dataset(), _validate=False)
        async with owned_query_engine(storage=store, datasources=[_shop_ref()]) as engine:
            response = await engine.execute(COUNT_ORDERS)
        assert response.data[0]["n"] == 4

    async def test_a_new_value_gives_a_new_client(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_PATH", shops.first)
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        await store.save_dataset(orders_dataset(), _validate=False)
        async with owned_query_engine(storage=store, datasources=[_shop_ref()]) as engine:
            first = await engine.execute(COUNT_ORDERS)
            monkeypatch.setenv("DB_PATH", shops.second)
            second = await engine.execute(COUNT_ORDERS)
        assert (first.data[0]["n"], second.data[0]["n"]) == (4, 5)

    async def test_a_cached_query_reads_its_variables_once(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A change during the cache lookup reaches neither the query nor the entry it stores."""
        monkeypatch.setenv("DB_PATH", shops.first)
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        await store.save_dataset(orders_dataset(), _validate=False)
        async with owned_query_engine(storage=store, datasources=[_shop_ref()]) as engine:
            lookup = engine._cache.get

            async def switching(key: str) -> object:
                monkeypatch.setenv("DB_PATH", shops.second)
                return await lookup(key)

            monkeypatch.setattr(engine._cache, "get", switching)
            missed = await engine.execute(COUNT_ORDERS, cache=True)
            monkeypatch.setattr(engine._cache, "get", lookup)
            monkeypatch.setenv("DB_PATH", shops.first)
            hit = await engine.execute(COUNT_ORDERS, cache=True)
        assert (missed.data[0]["n"], hit.data[0]["n"]) == (4, 4)

    async def test_a_query_reads_its_variables_once_from_prepare_to_execute(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A change after the policy's column check reaches neither the statement's run nor a second client."""
        monkeypatch.setenv("DB_PATH", shops.first)
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        await store.save_dataset(orders_dataset(), _validate=False)
        factory = RecordingFactory()
        policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="org", value="acme"))
        async with owned_query_engine(
            storage=store, datasources=[_shop_ref()], client_factory=factory, policy=policy,
        ) as engine:
            apply_policy = engine._apply_policy

            async def switching(**kwargs: Any) -> Any:
                scoped = await apply_policy(**kwargs)
                monkeypatch.setenv("DB_PATH", shops.second)
                return scoped

            monkeypatch.setattr(engine, "_apply_policy", switching)
            response = await engine.execute(COUNT_ORDERS)
        assert response.data[0]["n"] == 3
        assert [ds.database for ds in factory.received] == [shops.first]

    async def test_the_type_probe_shares_the_statements_reading(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A change after the unknown-type probe reaches neither the statement's run nor a second client."""
        monkeypatch.setenv("DB_PATH", shops.first)
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        factory = RecordingFactory()
        async with owned_query_engine(storage=store, datasources=[_shop_ref()], client_factory=factory) as engine:
            await store.save_semantic_model_text(data_source="shop", name="untyped", text=_UNTYPED_ORDERS)
            resolve = engine._unknown_types.resolve

            async def switching(*args: Any, **kwargs: Any) -> Any:
                typed = await resolve(*args, **kwargs)
                monkeypatch.setenv("DB_PATH", shops.second)
                return typed

            monkeypatch.setattr(engine._unknown_types, "resolve", switching)
            response = await engine.execute(SUM_AMOUNT)
        assert response.data[0]["s"] == pytest.approx(100.5)
        assert [ds.database for ds in factory.received] == [shops.first]

    async def test_a_new_value_probes_unknown_types_again(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        probed: list[str | None] = []
        probe = unknown_types._probe

        async def counted(*args: Any, **kwargs: Any) -> Any:
            probed.append(kwargs["datasource"].resolve_env_vars().database if "datasource" in kwargs else None)
            return await probe(*args, **kwargs)

        monkeypatch.setattr(unknown_types, "_probe", counted)
        monkeypatch.setenv("DB_PATH", shops.first)
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        async with owned_query_engine(storage=store, datasources=[_shop_ref()]) as engine:
            await store.save_semantic_model_text(data_source="shop", name="untyped", text=_UNTYPED_ORDERS)
            await engine.execute(SUM_AMOUNT)
            monkeypatch.setenv("DB_PATH", shops.second)
            await engine.execute(SUM_AMOUNT)
        assert probed == [shops.first, shops.second]

    async def test_datasources_sharing_a_connection_keep_their_own_fields(
        self, tmp_path: Path, shops: TwoShops,
    ) -> None:
        sources = {name: DatasourceConfig(name=name, type="sqlite", database=shops.first) for name in ("a", "b")}
        store = YAMLStorage(base_dir=str(tmp_path / "store"))

        async def datasource_for(name: str) -> DatasourceConfig | None:
            return sources.get(name)

        def untyped(*, data_source: str, expression: str) -> SlayerDataset:
            return SlayerDataset(name="orders", source="orders", data_source=data_source,
                                 fields=[DatasetField(name="x", expression=expression, datatype=None)])

        async with owned_query_engine(storage=store, datasources=list(sources.values())) as engine:
            resolver = unknown_types.UnknownTypes()
            typed = [
                await resolver.resolve(
                    untyped(data_source=name, expression=expression), storage=store, datasource_for=datasource_for,
                    client_for=engine.client_for, identity_of=engine._ds_fingerprint,
                )
                for name, expression in (("a", "amount"), ("b", "status"))
            ]
        assert [(d.fields[0].expression, d.fields[0].datatype) for d in typed] == [
            ("amount", DataType.FLOAT), ("status", DataType.STRING)]

    def test_a_pinned_datasource_keeps_its_first_reading(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DB_PATH", "first.db")
        stored = _shop_ref()
        pinned = stored.pinned()
        first = pinned.resolve_env_vars()
        monkeypatch.setenv("DB_PATH", "second.db")
        assert pinned.resolve_env_vars() is first
        assert stored.resolve_env_vars().database == "second.db"
        assert first.resolve_env_vars() is first

    def test_a_pinned_datasource_rereads_after_a_setting_changes(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DB_PATH", "first.db")
        pinned = _shop_ref().pinned()
        pinned.resolve_env_vars()
        pinned.schema_name = "main"
        assert pinned.resolve_env_vars().schema_name == "main"

    async def test_a_zone_check_is_keyed_by_its_clients_connection(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_PATH", shops.first)
        ds = _shop_ref()
        keys: list[tuple] = []

        async def recorded(*, key: tuple, **_: object) -> None:
            keys.append(key)

        async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store"))) as engine:
            client = engine.client_for(ds)
            monkeypatch.setenv("DB_PATH", shops.second)
            monkeypatch.setattr(engine, "_zone_check", recorded)
            prepared = SimpleNamespace(datasource=ds, dialect="sqlite", zones=["America/New_York"])
            await engine._check_zones(prepared=cast(Any, prepared), client=client)
            assert keys == [engine._client_identity(client.datasource)]

    async def test_a_new_value_gives_the_engine_a_new_client(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        ds = _shop_ref()
        monkeypatch.setenv("DB_PATH", shops.first)
        async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store"))) as engine:
            first = engine.client_for(ds)
            first_rows = (await first.execute(COUNT_SQL)).rows
            monkeypatch.setenv("DB_PATH", shops.second)
            second = engine.client_for(ds)
            second_rows = (await second.execute(COUNT_SQL)).rows
        assert second is not first
        assert (first_rows[0]["n"], second_rows[0]["n"]) == (4, 5)

    async def test_a_directly_built_client_holds_the_resolved_datasource(
        self, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_PATH", shops.first)
        client = SlayerSQLClient(datasource=_shop_ref())
        try:
            assert client.datasource.database == shops.first
            assert (await client.execute(COUNT_SQL)).rows[0]["n"] == 4
        finally:
            await _close(client)

    def test_a_database_engine_is_built_from_the_variable(
        self, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_PATH", shops.first)
        assert engine_factory.get_engine(_shop_ref()).url.database == shops.first

    def test_invalidating_a_referenced_datasource_drops_its_engine(
        self, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_PATH", shops.first)
        engine_factory.get_engine(DatasourceConfig(name="shop", type="sqlite", database=shops.first))
        assert engine_factory.invalidate_engine(_shop_ref()) is True


class TestAClientFactoryReceivesResolvedSettings:
    async def test_a_client_factory_receives_resolved_settings(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("PW", "s3cret")
        received: list[DatasourceConfig] = []

        def factory(datasource: DatasourceConfig) -> RecordingClient:
            received.append(datasource)
            return RecordingClient(inner=None, datasource=datasource)

        engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(tmp_path / "store")), client_factory=factory)
        engine.client_for(_pg(password="${PW}"))
        (datasource,) = received
        assert datasource.password == "s3cret"


class TestASchemaReferenceNamesTheVariablesSchema:
    async def test_ingestion_scans_that_schema(
        self, tmp_path: Path, tenant_db: str, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("SCHEMA", "tenant")
        async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store"))) as engine:
            found = await engine.ingest(_tenant_ref(tenant_db))
        assert sorted(m.source or "" for m in found) == ["tenant.accounts", "tenant.orders"]

    async def test_the_policy_column_check_reads_that_schema(
        self, tmp_path: Path, tenant_db: str, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("SCHEMA", "tenant")
        factory = RecordingFactory()
        policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="org", value="a"))
        async with owned_query_engine(
            storage=YAMLStorage(base_dir=str(tmp_path / "store")), client_factory=factory, policy=policy,
        ) as engine:
            scoped = await engine._apply_policy(
                statement=sqlglot.parse_one("SELECT * FROM orders", dialect="duckdb"), dialect="duckdb",
                datasource=_tenant_ref(tenant_db),
            )
        reflected = factory.args_of("reflect_columns")
        assert reflected
        assert all(isinstance(at, TableLocation) and at.schema_name == "tenant" for at in reflected)
        assert "org = 'a'" in scoped.sql(dialect="duckdb")

    async def test_a_query_under_a_column_policy_finds_the_column(
        self, tmp_path: Path, tenant_db: str, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("SCHEMA", "tenant")
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        await store.save_dataset(_tenant_orders(), _validate=False)
        policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="org", value="a"))
        async with owned_query_engine(storage=store, datasources=[_tenant_ref(tenant_db)], policy=policy) as engine:
            response = await engine.execute(COUNT_ORDERS)
        assert response.data[0]["n"] == 1

    async def test_drift_reads_that_schema(
        self, tmp_path: Path, tenant_db: str, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("SCHEMA", "tenant")
        factory = RecordingFactory()
        ds = _tenant_ref(tenant_db)
        async with owned_query_engine(
            storage=YAMLStorage(base_dir=str(tmp_path / "store")), client_factory=factory,
        ) as engine:
            await schema_drift.validate_datasource(
                datasource=ds, datasets=[_tenant_orders()], client=engine.client_for(ds),
            )
        listed = {at.name for at in factory.args_of("list_schema_objects") if isinstance(at, SchemaLocation)}
        assert "tenant" in listed
        assert "${SCHEMA}" not in listed


class TestTheDescriptionIsNotResolved:
    async def test_a_read_keeps_the_description(
        self, storage: StorageBackend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("HOME", str(tmp_path))
        await storage.save_datasource(DatasourceConfig(
            name="shop", type="sqlite", database=str(tmp_path / "shop.db"), description="Reads ${HOME}",
        ))
        read = await storage.get_datasource("shop")
        assert read is not None
        assert read.description == "Reads ${HOME}"

    async def test_search_keeps_the_description(
        self, storage: StorageBackend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("HOME", str(tmp_path))
        await storage.save_datasource(DatasourceConfig(
            name="shop", type="sqlite", database=str(tmp_path / "shop.db"), description="Reads ${HOME} ledgers",
        ))
        await storage.save_dataset(orders_dataset(data_source="shop"))
        payload = json.loads(await call_mcp_tool(
            mcp=create_mcp_server(storage=storage), name="search", arguments={"question": "ledgers"},
        ))
        described = [hit["description"] for hit in payload["results"] if hit["kind"] == "datasource"]
        assert described == ["Reads ${HOME} ledgers"]

    async def test_inspect_keeps_the_description(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("HOME", str(tmp_path))
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        await store.save_datasource(DatasourceConfig(
            name="shop", type="sqlite", database=shops.first, description="Reads ${HOME}",
        ))
        payload = json.loads(await InspectService(storage=store).inspect(
            reference="shop", entity_type="datasource", compact=False, format="json",
        ))
        assert payload["description"] == "Reads ${HOME}"

    async def test_a_client_keeps_the_description(
        self, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.setenv("DB_PATH", shops.first)
        ds = _shop_ref().model_copy(update={"description": "Reads ${HOME}"})
        direct = SlayerSQLClient(datasource=ds)
        try:
            async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store"))) as engine:
                through_engine = engine.client_for(ds)
                assert through_engine.datasource.description == "Reads ${HOME}"
            assert direct.datasource.description == "Reads ${HOME}"
        finally:
            await _close(direct)


def _literal_and_referenced(*, shop_db: str) -> list[tuple[DatasourceConfig, DatasourceConfig]]:
    return [
        (DatasourceConfig(name="shop", type="sqlite", database=shop_db), _shop_ref()),
        (_pg(password="s3cret"), _pg(password="${PW}")),
    ]


class TestConnectionIdentityTakesResolvedValues:
    @pytest.mark.parametrize("case", [0, 1], ids=["sqlite-database", "postgres-password"])
    async def test_engine_identities_equal_the_literal_datasources(
        self, case: int, tmp_path: Path, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_PATH", shops.first)
        monkeypatch.setenv("PW", "s3cret")
        literal, referenced = _literal_and_referenced(shop_db=shops.first)[case]
        engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(tmp_path / "store")))
        assert engine._ds_fingerprint(referenced) == engine._ds_fingerprint(literal)
        assert engine._client_identity(referenced) == engine._client_identity(literal)
        assert engine._client_key(referenced) == engine._client_key(literal)

    @pytest.mark.parametrize("case", [0, 1], ids=["sqlite-database", "postgres-password"])
    async def test_the_drift_snapshot_key_equals_the_literal_datasources(
        self, case: int, shops: TwoShops, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_PATH", shops.first)
        monkeypatch.setenv("PW", "s3cret")
        literal, referenced = _literal_and_referenced(shop_db=shops.first)[case]
        snapshots = LiveSnapshotCache()
        async with snapshots.acquire(literal) as of_literal:
            pass
        async with snapshots.acquire(referenced) as of_referenced:
            pass
        assert of_referenced is of_literal


class TestAnUnsetVariableFailsWhereAConnectionIsMade:
    async def test_a_query_names_the_missing_variable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("UNSET_PW", "set-while-storing")
        store = YAMLStorage(base_dir=str(tmp_path / "store"))
        await store.save_datasource(_pg(password="${UNSET_PW}"))
        await store.save_dataset(_pg_orders(), _validate=False)
        monkeypatch.delenv("UNSET_PW")
        engine = SlayerQueryEngine(storage=store)
        try:
            with no_direct_access() as guard, pytest.raises(UnresolvedEnvironmentVariableError) as raised:
                await engine.execute(COUNT_ORDERS)
        finally:
            await engine.aclose()
            engine.close()
        assert raised.value.datasource_name == "pg"
        assert raised.value.variables == ["UNSET_PW"]
        assert guard.attempts == []

    async def test_the_client_factory_is_not_called_for_an_unset_variable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv("UNSET_PW", raising=False)
        factory = RecordingFactory()
        engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(tmp_path / "store")), client_factory=factory)
        ds = _pg(password="${UNSET_PW}")
        with no_direct_access() as guard, pytest.raises(UnresolvedEnvironmentVariableError) as raised:
            engine.client_for(ds)
        assert raised.value.datasource_name == "pg"
        assert raised.value.variables == ["UNSET_PW"]
        assert factory.received == []
        assert guard.attempts == []
