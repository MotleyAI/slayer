"""The MCP dataset tools take Ossie's keys; ``sql_table`` / ``sql`` are old argument names.

Spec: compatibility/ossie-vocabulary › Dataset tools take Ossie's keys.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.mcp.server import create_mcp_server
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._dataset_access_fixtures import mcp_text
from tests._deprecated_input_helpers import recorded

duckdb = pytest.importorskip("duckdb")

DS = "lines_db"
#: ``public.orders`` needs a ``public`` schema, which SQLite has no way to hold.
TABLE = "public.orders"
OTHER_TABLE = "public.orders_archive"
QUERY = f"SELECT * FROM {TABLE} WHERE line_no = 1"
ENFORCED = [["order_id", "line_no"]]
FIELDS: list[dict[str, Any]] = [
    {"name": "order_id", "datatype": "Integer"}, {"name": "line_no", "datatype": "Integer"},
    {"name": "email", "datatype": "String"}, {"name": "first_name", "datatype": "String"},
    {"name": "last_name", "datatype": "String"},
]
ROWS = [(1, 1, "a@x.io", "Ann", "Lee"), (1, 2, "b@x.io", "Bob", "Kim"), (2, 1, "c@x.io", "Cy", "Lee")]
AI_CONTEXT = {"synonyms": ["order lines"]}
META = {"owner": "finance"}
OSSIE_ARGUMENTS = ("source", "primary_key", "unique_keys", "ai_context", "nonportable_extensions")


async def lines_store(base: Path) -> StorageBackend:
    """A YAML store with a DuckDB datasource holding ``public.orders`` and its copy ``public.orders_archive``."""
    db = os.path.join(str(base), "lines.duckdb")
    con = duckdb.connect(db)
    try:
        con.execute("CREATE SCHEMA public")
        for table in (TABLE, OTHER_TABLE):
            con.execute(f"CREATE TABLE {table} (order_id INTEGER, line_no INTEGER, email TEXT, first_name TEXT, "
                        "last_name TEXT)")
            con.executemany(f"INSERT INTO {table} VALUES (?,?,?,?,?)", ROWS)
    finally:
        con.close()
    storage = YAMLStorage(base_dir=str(base))
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=db))
    return storage


async def keyed_lines(storage: StorageBackend, *, enforced: list[list[str]] | None = None) -> None:
    """Stores ``lines`` with primary key ``[order_id, line_no]``, unique keys ``[[email]]`` and ``enforced``."""
    flags = {"order_id": {"primary_key": True}, "line_no": {"primary_key": True}, "email": {"unique": True}}
    with recorded():
        dataset = SlayerDataset.model_validate({
            "name": "lines", "sql_table": TABLE, "data_source": DS, "enforced_keys": enforced or [],
            "fields": [{**f, **flags.get(f["name"], {})} for f in FIELDS],
        })
    await storage.save_dataset(dataset)


async def stored(storage: StorageBackend, *, reply: str) -> dict[str, Any]:
    """``lines`` as stored, dumped; ``reply`` explains its absence."""
    dataset = await storage.get_dataset("lines", data_source=DS)
    assert dataset is not None, reply
    return dataset.model_dump(mode="json")


def reply_of(text: str) -> dict[str, Any]:
    """``edit_dataset``'s JSON reply, or its plain text under ``text``."""
    try:
        return json.loads(text)
    except ValueError:
        return {"text": text}


def deprecations_naming(text: str, old: str) -> list[str]:
    """The reply lines reporting ``old`` as deprecated."""
    return [line for line in text.splitlines() if old in line and "deprecated" in line]


@pytest.fixture
async def tools(tmp_path: Path) -> dict[str, Any]:
    server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)), _seed_help=False)
    try:
        return {t.name: t for t in await server.list_tools()}
    finally:
        await getattr(server, "_slayer_engine").aclose()


class TestToolSchemas:
    @pytest.mark.parametrize("tool", ["create_dataset", "edit_dataset"])
    def test_the_ossie_keys_are_declared(self, tools: dict[str, Any], tool: str) -> None:
        """Each Ossie key is a declared argument."""
        declared = set(tools[tool].input_schema["properties"])
        assert set(OSSIE_ARGUMENTS) <= declared, set(OSSIE_ARGUMENTS) - declared

    def test_create_dataset_declares_meta(self, tools: dict[str, Any]) -> None:
        assert "meta" in tools["create_dataset"].input_schema["properties"]

    @pytest.mark.parametrize("tool", ["create_dataset", "edit_dataset"])
    def test_the_old_source_arguments_are_not_declared(self, tools: dict[str, Any], tool: str) -> None:
        declared = set(tools[tool].input_schema["properties"])
        assert not {"sql_table", "sql"} & declared, {"sql_table", "sql"} & declared


class TestCreateDataset:
    async def test_create_dataset_takes_the_ossie_keys(self, tmp_path: Path) -> None:
        """Spec scenario: create_dataset takes the Ossie keys."""
        storage = await lines_store(tmp_path)
        text = await mcp_text(
            storage, "create_dataset", name="lines", data_source=DS, source=TABLE, fields=FIELDS,
            primary_key=["order_id", "line_no"], unique_keys=[["email"]], ai_context=AI_CONTEXT, meta=META,
        )
        dataset = await stored(storage, reply=text)
        assert dataset.get("source") == TABLE, text
        assert dataset.get("primary_key") == ["order_id", "line_no"], text
        assert dataset.get("unique_keys") == [["email"]], text
        assert dataset.get("ai_context") == AI_CONTEXT, text
        assert dataset.get("meta") == META, text

    async def test_an_old_tool_argument_converts(self, tmp_path: Path) -> None:
        """Spec scenario: An old tool argument converts."""
        storage = await lines_store(tmp_path)
        with recorded():
            text = await mcp_text(storage, "create_dataset", name="lines", data_source=DS, sql_table=TABLE,
                                  fields=FIELDS)
        assert (await stored(storage, reply=text)).get("source") == TABLE, text
        assert len(deprecations_naming(text, "sql_table")) == 1, text


class TestEditDataset:
    async def test_edit_dataset_replaces_a_key(self, tmp_path: Path) -> None:
        """Spec scenario: edit_dataset replaces a key."""
        storage = await lines_store(tmp_path)
        await keyed_lines(storage)
        first = reply_of(await mcp_text(storage, "edit_dataset", dataset_name="lines", data_source=DS,
                                        unique_keys=[["first_name", "last_name"]]))
        second = reply_of(await mcp_text(storage, "edit_dataset", dataset_name="lines", data_source=DS,
                                         primary_key=[]))
        dataset = await stored(storage, reply=json.dumps([first, second]))
        assert dataset.get("unique_keys") == [["first_name", "last_name"]], (first, dataset)
        assert "primary_key" in dataset, (second, dataset)
        assert not dataset["primary_key"], (second, dataset)
        assert any("unique_keys" in change for change in first.get("changes", [])), first
        assert any("primary_key" in change for change in second.get("changes", [])), second

    @pytest.mark.parametrize(("source", "kind"), [(OTHER_TABLE, "table"), (QUERY, "sql")], ids=["table", "query"])
    async def test_source_switches_the_dataset_and_drops_enforced_keys(
        self, tmp_path: Path, source: str, kind: str,
    ) -> None:
        """``source`` on edit_dataset repoints the dataset to that table or query and drops its enforced keys."""
        storage = await lines_store(tmp_path)
        await keyed_lines(storage, enforced=ENFORCED)
        assert (await stored(storage, reply="seed")).get("enforced_keys") == ENFORCED
        reply = await mcp_text(storage, "edit_dataset", dataset_name="lines", data_source=DS, source=source)
        dataset = await stored(storage, reply=reply)
        assert dataset.get("source") == source, reply
        inspected = json.loads(await mcp_text(storage, "inspect", entity_type="dataset", reference=f"{DS}.lines",
                                              format="json", compact=False))
        assert inspected["source_type"] == kind, reply
        assert dataset.get("enforced_keys") == [], reply
