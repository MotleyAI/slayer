"""Listings and search isolate a datasource that fails to load; secrets are shown by one rule.

Spec: storage/datasource-references › A datasource that fails to load breaks no listing or search; › Secrets are
shown by one rule.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.mcp.server import create_mcp_server
from slayer.search.graph import clear_cache, get_filtered_ids, is_available
from slayer.storage.base import StorageBackend, resolve_storage
from slayer.storage.migrations import CURRENT_VERSIONS
from slayer.storage.sqlite_conn import transaction
from tests._cli_inprocess import run_cli_in_process
from tests._integrator_1x import raw_documents
from tests._storage_upgrade_cli import OLD_DATASOURCE_VERSION, store_path, upgrade, warehouse_store
from tests.search_helpers import call_mcp_tool

pytestmark = pytest.mark.filterwarnings("ignore::slayer.core.warnings.SlayerUnreadConnectionFieldWarning")

BACKENDS = ["yaml", "sqlite"]
UNSET_VAR = "UNSET_PW"
NAME_VAR = "DS_NAME"
SEARCH_QUESTION = "quokka ledger"
LEDGER_HIT = ("dataset", "locked.ledger")

#: Stored datasource documents that fail to load, each with the backend it is stored on.
BROKEN_DOCUMENTS = [
    pytest.param(("yaml", {"name": "broken", "type": "postgres", "port": "not_a_number"}), id="yaml-port"),
    pytest.param(("yaml", {"name": "${DS_NAME}", "type": "postgres"}), id="yaml-referenced-name"),
    pytest.param(("sqlite", {"name": "broken", "type": "postgres", "port": "not_a_number"}), id="sqlite-port"),
]


# ---- stores ---------------------------------------------------------------


def _store_location(*, backend: str, tmp_path: Path, label: str) -> str:
    return str(tmp_path / (f"{label}.db" if backend == "sqlite" else label))


async def _seed_warehouse(storage: StorageBackend) -> None:
    await storage.save_datasource(DatasourceConfig(name="warehouse", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="warehouse", description="Checkout orders.",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=["id"],
    ))


async def _seed_locked(storage: StorageBackend) -> None:
    await storage.save_datasource(DatasourceConfig(
        name="locked", type="postgres", host="db.example", database="app", username="u", password="${UNSET_PW}",
    ))
    await storage.save_dataset(SlayerDataset(
        name="ledger", source="ledger", data_source="locked", description="Quokka ledger entries.",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=["id"],
    ))


def _write_raw_datasource(*, backend: str, location: str, row_name: str, document: dict[str, Any]) -> None:
    """Store ``document`` verbatim as datasource ``row_name``."""
    stored = {"version": CURRENT_VERSIONS["DatasourceConfig"], **document}
    if backend == "yaml":
        Path(location, "datasources", f"{row_name}.yaml").write_text(yaml.safe_dump(stored))
        return
    with transaction(location) as conn:
        conn.execute("INSERT INTO datasources (name, data) VALUES (?, ?)", (row_name, json.dumps(stored)))


@pytest.fixture(params=BACKENDS)
def unset_store(request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    """A store with ``locked`` (``password: ${UNSET_PW}``, unset) and ``warehouse``."""
    monkeypatch.delenv(UNSET_VAR, raising=False)
    location = _store_location(backend=request.param, tmp_path=tmp_path, label="store")
    storage = resolve_storage(location)
    with pytest.MonkeyPatch.context() as seeding:
        seeding.setenv(UNSET_VAR, "seed-only")  # today's save_dataset reads the datasource
        asyncio.run(_seed_warehouse(storage))
        asyncio.run(_seed_locked(storage))
    assert UNSET_VAR not in os.environ
    return location


@pytest.fixture(params=BROKEN_DOCUMENTS)
def broken_stores(request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[str, str]:
    """``(store with an unloadable ``broken`` and ``warehouse``, the same store without ``broken``)``."""
    monkeypatch.delenv(NAME_VAR, raising=False)
    backend, document = request.param
    with_broken = _store_location(backend=backend, tmp_path=tmp_path, label="with_broken")
    without = _store_location(backend=backend, tmp_path=tmp_path, label="without")
    for location in (with_broken, without):
        asyncio.run(_seed_warehouse(resolve_storage(location)))
    _write_raw_datasource(backend=backend, location=with_broken, row_name="broken", document=document)
    return with_broken, without


# ---- surfaces ---------------------------------------------------------------


def _rest(location: str) -> TestClient:
    return TestClient(create_app(storage=resolve_storage(location)), raise_server_exceptions=False)


def _mcp(*, location: str, tool: str, arguments: dict[str, Any]) -> str:
    return asyncio.run(call_mcp_tool(mcp=create_mcp_server(storage=resolve_storage(location)), name=tool,
                                     arguments=arguments))


def _cli(*args: str) -> str:
    result = run_cli_in_process(list(args), uncaught_exit=True)
    assert result.returncode == 0, result.stderr
    return result.stdout


def _hits(text: str) -> list[tuple[str, str]]:
    assert text.lstrip().startswith("{"), text
    return [(hit["kind"], hit["id"]) for hit in json.loads(text)["results"]]


def _mcp_search(*, location: str, **arguments: Any) -> list[tuple[str, str]]:
    return _hits(_mcp(location=location, tool="search", arguments=arguments))


def _cli_search(location: str) -> list[tuple[str, str]]:
    return _hits(_cli("search", "--storage", location, SEARCH_QUESTION, "--format", "json"))


# ---- Scenario: Listing with an unset variable ------------------------------------


class TestListingWithAnUnsetVariable:
    def test_rest_get_datasources_lists_both_with_types(self, unset_store: str) -> None:
        resp = _rest(unset_store).get("/datasources")
        assert resp.status_code == 200, resp.text
        assert resp.json() == [{"name": "locked", "type": "postgres"}, {"name": "warehouse", "type": "sqlite"}]

    def test_rest_get_datasource_shows_the_first(self, unset_store: str) -> None:
        resp = _rest(unset_store).get("/datasources/locked")
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert (data["name"], data["type"], data["host"]) == ("locked", "postgres", "db.example")
        assert data["password"] == "${UNSET_PW}"

    def test_rest_get_datasets_lists_every_datasource_datasets(self, unset_store: str) -> None:
        resp = _rest(unset_store).get("/datasets")
        assert resp.status_code == 200, resp.text
        listed = {(d["data_source"], d["name"]) for d in resp.json()}
        assert {("locked", "ledger"), ("warehouse", "orders")} <= listed

    def test_mcp_list_datasources_lists_both_with_types(self, unset_store: str) -> None:
        out = _mcp(location=unset_store, tool="list_datasources", arguments={})
        assert out.splitlines() == ["- locked (postgres)", "- warehouse (sqlite)"]

    @pytest.mark.parametrize("datasource", ["locked", "warehouse"])
    def test_mcp_datasets_summary_answers(self, unset_store: str, datasource: str) -> None:
        out = _mcp(location=unset_store, tool="datasets_summary",
                   arguments={"datasource_name": datasource, "format": "json"})
        assert out.lstrip().startswith("{"), out
        names = {d["name"] for d in json.loads(out)["datasets"]}
        assert ("ledger" if datasource == "locked" else "orders") in names

    def test_mcp_inspect_datasource_collection_lists_both_with_types(self, unset_store: str) -> None:
        out = _mcp(location=unset_store, tool="inspect", arguments={"entity_type": "datasource", "format": "json"})
        assert json.loads(out)["datasources"] == [
            {"name": "locked", "type": "postgres"}, {"name": "warehouse", "type": "sqlite"},
        ]

    def test_mcp_inspect_the_datasource(self, unset_store: str) -> None:
        out = _mcp(location=unset_store, tool="inspect",
                   arguments={"entity_type": "datasource", "reference": "locked", "compact": False})
        assert "locked" in out
        assert "invalid config" not in out

    def test_mcp_inspect_dataset_collection_lists_its_datasets(self, unset_store: str) -> None:
        out = _mcp(location=unset_store, tool="inspect", arguments={"entity_type": "dataset", "format": "json"})
        groups = {g["data_source"]: g for g in json.loads(out)["datasources"]}
        assert "error" not in groups["locked"]
        assert "ledger" in {d["name"] for d in groups["locked"]["datasets"]}

    def test_cli_datasources_list_lists_both_with_types(self, unset_store: str) -> None:
        out = _cli("datasources", "--storage", unset_store, "list")
        assert out.splitlines() == ["locked  (postgres)", "warehouse  (sqlite)"]

    def test_cli_datasources_show_shows_the_first(self, unset_store: str) -> None:
        data = yaml.safe_load(_cli("datasources", "--storage", unset_store, "show", "locked"))
        assert (data["name"], data["type"], data["host"]) == ("locked", "postgres", "db.example")
        assert data["password"] == "${UNSET_PW}"

    def test_help_topics_inspect(self, unset_store: str) -> None:
        assert "SLayer" in _mcp(location=unset_store, tool="inspect",
                                arguments={"entity_type": "help", "reference": "help:intro"})
        assert "help:intro" in _mcp(location=unset_store, tool="inspect", arguments={"entity_type": "help"})

    def test_help_topics_search(self, unset_store: str) -> None:
        hits = _mcp_search(location=unset_store, question="aggregations", kinds=["help"])
        assert hits
        assert {kind for kind, _ in hits} == {"help"}


# ---- Scenario: Search with an unset variable ------------------------------------


class TestSearchWithAnUnsetVariable:
    def test_mcp_search_finds_the_described_dataset(self, unset_store: str) -> None:
        assert LEDGER_HIT in _mcp_search(location=unset_store, question=SEARCH_QUESTION)

    def test_cli_search_finds_the_described_dataset(self, unset_store: str) -> None:
        assert LEDGER_HIT in _cli_search(unset_store)


# ---- Scenario: Listing and search with a datasource that fails to load ------------


class TestListingAndSearchWithADatasourceThatFailsToLoad:
    def test_rest_get_datasources_marks_it(self, broken_stores: tuple[str, str]) -> None:
        resp = _rest(broken_stores[0]).get("/datasources")
        assert resp.status_code == 200, resp.text
        assert resp.json() == [{"name": "broken", "error": "invalid config"}, {"name": "warehouse", "type": "sqlite"}]

    def test_rest_get_datasets_answers_as_without_it(self, broken_stores: tuple[str, str]) -> None:
        with_broken, without = broken_stores
        resp = _rest(with_broken).get("/datasets")
        assert resp.status_code == 200, resp.text
        assert resp.json() == _rest(without).get("/datasets").json()

    def test_mcp_datasets_summary_answers_as_without_it(self, broken_stores: tuple[str, str]) -> None:
        with_broken, without = broken_stores
        arguments = {"datasource_name": "warehouse", "format": "json"}
        assert (_mcp(location=with_broken, tool="datasets_summary", arguments=arguments)
                == _mcp(location=without, tool="datasets_summary", arguments=arguments))

    def test_mcp_search_answers_as_without_it(self, broken_stores: tuple[str, str]) -> None:
        with_broken, without = broken_stores
        assert (_mcp_search(location=with_broken, question="checkout orders")
                == _mcp_search(location=without, question="checkout orders"))

    def test_cli_search_answers_as_without_it(self, broken_stores: tuple[str, str]) -> None:
        with_broken, without = broken_stores
        assert _cli_search(with_broken) == _cli_search(without)

    def test_help_search_answers_as_without_it(self, broken_stores: tuple[str, str]) -> None:
        with_broken, without = broken_stores
        assert (_mcp_search(location=with_broken, question="aggregations", kinds=["help"])
                == _mcp_search(location=without, question="aggregations", kinds=["help"]))

    def test_mcp_list_datasources_marks_it(self, broken_stores: tuple[str, str]) -> None:
        out = _mcp(location=broken_stores[0], tool="list_datasources", arguments={})
        assert out.splitlines() == ["- broken (ERROR: invalid datasource config)", "- warehouse (sqlite)"]

    def test_mcp_inspect_datasource_collection_marks_it(self, broken_stores: tuple[str, str]) -> None:
        out = _mcp(location=broken_stores[0], tool="inspect", arguments={"entity_type": "datasource", "format": "json"})
        assert json.loads(out)["datasources"] == [
            {"name": "broken", "error": "invalid config"}, {"name": "warehouse", "type": "sqlite"},
        ]

    def test_mcp_inspect_the_valid_datasource_answers_as_without_it(self, broken_stores: tuple[str, str]) -> None:
        with_broken, without = broken_stores
        arguments = {"entity_type": "datasource", "reference": "warehouse"}
        assert (_mcp(location=with_broken, tool="inspect", arguments=arguments)
                == _mcp(location=without, tool="inspect", arguments=arguments))

    def test_cli_datasources_list_prints_an_error_in_place_of_its_type(self, broken_stores: tuple[str, str]) -> None:
        lines = _cli("datasources", "--storage", broken_stores[0], "list").splitlines()
        assert len(lines) == 2, lines
        assert lines[0].startswith("broken"), lines
        assert "error" in lines[0].lower(), lines
        assert "postgres" not in lines[0], lines
        assert lines[1] == "warehouse  (sqlite)"


async def _seed_broken_with_a_dataset(storage: StorageBackend) -> None:
    await _seed_warehouse(storage)
    await storage.save_datasource(DatasourceConfig(name="broken", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(
        name="things", source="things", data_source="broken",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=["id"],
    ))


@pytest.fixture(params=BROKEN_DOCUMENTS)
def broken_with_datasets(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> tuple[str, str]:
    """``(store whose unloadable ``broken`` holds dataset ``things``, the same store with ``broken`` deleted)``."""
    monkeypatch.delenv(NAME_VAR, raising=False)
    backend, document = request.param
    with_broken = _store_location(backend=backend, tmp_path=tmp_path, label="with_broken")
    deleted = _store_location(backend=backend, tmp_path=tmp_path, label="deleted")
    for location in (with_broken, deleted):
        asyncio.run(_seed_broken_with_a_dataset(resolve_storage(location)))
    asyncio.run(resolve_storage(deleted).delete_datasource("broken"))
    if backend == "sqlite":
        with transaction(with_broken) as conn:
            conn.execute("DELETE FROM datasources WHERE name = 'broken'")
    _write_raw_datasource(backend=backend, location=with_broken, row_name="broken", document=document)
    return with_broken, deleted


async def _graph_dataset_ids(location: str) -> list[str]:
    clear_cache()
    return sorted(await get_filtered_ids("MATCH (m:Dataset) RETURN m.id AS id", resolve_storage(location)))


class TestADatasourceThatFailsToLoadHoldingDatasets:
    """A datasource that fails to load reads as one that was deleted, its datasets kept."""

    def test_rest_get_datasets_answers_as_when_deleted(self, broken_with_datasets: tuple[str, str]) -> None:
        with_broken, deleted = broken_with_datasets
        resp = _rest(with_broken).get("/datasets")
        assert resp.status_code == 200, resp.text
        assert resp.json() == _rest(deleted).get("/datasets").json()

    def test_mcp_datasets_summary_answers_as_when_deleted(self, broken_with_datasets: tuple[str, str]) -> None:
        with_broken, deleted = broken_with_datasets
        arguments = {"datasource_name": "warehouse", "format": "json"}
        assert (_mcp(location=with_broken, tool="datasets_summary", arguments=arguments)
                == _mcp(location=deleted, tool="datasets_summary", arguments=arguments))

    def test_mcp_search_answers_as_when_deleted(self, broken_with_datasets: tuple[str, str]) -> None:
        with_broken, deleted = broken_with_datasets
        assert (_mcp_search(location=with_broken, question="checkout orders")
                == _mcp_search(location=deleted, question="checkout orders"))

    @pytest.mark.skipif(not is_available(), reason="ladybug not installed")
    def test_the_search_graph_keeps_its_datasets(self, broken_with_datasets: tuple[str, str]) -> None:
        with_broken, deleted = broken_with_datasets
        kept = asyncio.run(_graph_dataset_ids(deleted))
        assert "broken.things" in kept
        assert asyncio.run(_graph_dataset_ids(with_broken)) == kept


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_live_datasource_entity_loads_only_that_datasource(
    backend: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    location = _store_location(backend=backend, tmp_path=tmp_path, label="store")
    storage = resolve_storage(location)
    for name in ("alpha", "beta", "gamma"):
        asyncio.run(storage.save_datasource(DatasourceConfig(name=name, type="sqlite", database=":memory:")))
    loads: list[str] = []
    get_datasource = storage.get_datasource

    async def counted(name: str) -> DatasourceConfig | None:
        loads.append(name)
        return await get_datasource(name)

    monkeypatch.setattr(storage, "get_datasource", counted)
    assert asyncio.run(storage.live_entity("beta")) == ("datasource", None)
    assert loads == ["beta"]


@pytest.mark.parametrize("broken", BROKEN_DOCUMENTS)
def test_a_datasource_that_fails_to_load_is_no_live_entity(
    broken: tuple[str, dict[str, Any]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(NAME_VAR, raising=False)
    backend, document = broken
    location = _store_location(backend=backend, tmp_path=tmp_path, label="store")
    asyncio.run(_seed_warehouse(resolve_storage(location)))
    _write_raw_datasource(backend=backend, location=location, row_name="broken", document=document)
    assert asyncio.run(resolve_storage(location).live_entity("broken")) is None


# ---- slayer storage upgrade with an unset variable ---------------------------------


@pytest.mark.parametrize("backend", BACKENDS)
def test_storage_upgrade_does_not_report_an_unset_variable_datasource_as_not_upgraded(
    backend: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(UNSET_VAR, raising=False)
    documents = list(raw_documents().values())
    locked = {"version": OLD_DATASOURCE_VERSION, "name": "locked", "type": "postgres", "host": "db.example",
              "password": "${UNSET_PW}"}
    storage = warehouse_store(backend=backend, base=str(tmp_path / "store"), extra_datasources=[locked],
                              datasets=documents + [{**d, "data_source": "locked"} for d in documents])
    result = upgrade(store_path(storage))
    report = result.out + result.err
    assert result.code == 0, report
    assert "datasource locked: upgraded" in result.out.splitlines(), report
    assert "not upgraded" not in report
    assert UNSET_VAR not in report


# ---- Secrets are shown by one rule ------------------------------------------------

SECRET_FIELDS = ["password", "connection_string", "credentials_json", "oauth_credentials_json", "client_secret",
                 "ca_certificate"]
REF_VAR = "SECRET_REF"
REF_VAR_TWO = "SECRET_REF_TWO"
RESOLVED = "RESOLVED_SENTINEL_9f2c"
RESOLVED_TWO = "RESOLVED_SENTINEL_TWO_77ad"
LITERAL = "LITERAL_SENTINEL_b81e"
REST_MASK = "***"
CLI_MASK = "********"

#: Values of a secret field that are not one whole reference, by case id.
MIXED_VALUES = [
    pytest.param(field, value, id=f"{field}-{label}")
    for field in SECRET_FIELDS
    for label, value in (("text-around", "pre-${SECRET_REF}-post"), ("two-references", "${SECRET_REF}${SECRET_REF_TWO}"))
] + [pytest.param("connection_string", "postgresql://u:${SECRET_REF}@h/db", id="connection_string-url")]


@pytest.fixture
def secret_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(REF_VAR, RESOLVED)
    monkeypatch.setenv(REF_VAR_TWO, RESOLVED_TWO)


def _vault(secrets: dict[str, str]) -> DatasourceConfig:
    """A datasource ``vault`` of a type that takes every secret field, holding ``secrets``."""
    return DatasourceConfig.model_validate({"name": "vault", "type": "bigquery", **secrets})


def _stored_secret_store(*, tmp_path: Path, datasource: DatasourceConfig) -> str:
    location = str(tmp_path / "secrets")
    asyncio.run(resolve_storage(location).save_datasource(datasource))
    return location


def _shown(*, surface: str, location: str, name: str) -> tuple[dict[str, Any], str]:
    """The datasource as ``surface`` shows it, parsed and as raw text."""
    if surface == "rest":
        resp = _rest(location).get(f"/datasources/{name}")
        assert resp.status_code == 200, resp.text
        return resp.json(), resp.text
    out = _cli("datasources", "--storage", location, "show", name)
    return yaml.safe_load(out), out


def _mask(surface: str) -> str:
    return REST_MASK if surface == "rest" else CLI_MASK


@pytest.mark.parametrize("surface", ["rest", "cli"])
class TestSecretsAreShownByOneRule:
    @pytest.mark.parametrize("field", SECRET_FIELDS)
    def test_a_whole_value_reference_is_shown_as_written(
        self, surface: str, field: str, tmp_path: Path, secret_env: None,
    ) -> None:
        location = _stored_secret_store(
            tmp_path=tmp_path, datasource=_vault({field: "${SECRET_REF}"}),
        )
        data, text = _shown(surface=surface, location=location, name="vault")
        assert data[field] == "${SECRET_REF}"
        assert RESOLVED not in text

    @pytest.mark.parametrize("field", SECRET_FIELDS)
    def test_a_literal_secret_is_masked(self, surface: str, field: str, tmp_path: Path) -> None:
        location = _stored_secret_store(
            tmp_path=tmp_path, datasource=_vault({field: LITERAL}),
        )
        data, text = _shown(surface=surface, location=location, name="vault")
        assert data[field] == _mask(surface)
        assert LITERAL not in text

    def test_every_literal_secret_is_masked_at_once(self, surface: str, tmp_path: Path) -> None:
        location = _stored_secret_store(
            tmp_path=tmp_path,
            datasource=_vault({f: f"{LITERAL}-{f}" for f in SECRET_FIELDS}),
        )
        data, text = _shown(surface=surface, location=location, name="vault")
        assert {f: data[f] for f in SECRET_FIELDS} == dict.fromkeys(SECRET_FIELDS, _mask(surface))
        assert LITERAL not in text

    @pytest.mark.parametrize(("field", "value"), MIXED_VALUES)
    def test_a_value_mixing_a_reference_with_text_is_masked(
        self, surface: str, field: str, value: str, tmp_path: Path, secret_env: None,
    ) -> None:
        location = _stored_secret_store(
            tmp_path=tmp_path, datasource=_vault({field: value}),
        )
        data, text = _shown(surface=surface, location=location, name="vault")
        assert data[field] == _mask(surface)
        assert RESOLVED not in text
        assert RESOLVED_TWO not in text

    def test_a_referenced_non_secret_field_is_shown_as_stored(
        self, surface: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("HOST_REF", "resolved-host.example")
        location = _stored_secret_store(
            tmp_path=tmp_path,
            datasource=DatasourceConfig(name="pg", type="postgres", host="${HOST_REF}", database="app"),
        )
        data, text = _shown(surface=surface, location=location, name="pg")
        assert (data["host"], data["database"]) == ("${HOST_REF}", "app")
        assert "resolved-host.example" not in text
