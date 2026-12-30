"""Spec: models/semantic-model-documents › A mapping key always reads as a string, in every YAML text SLayer owns;
SLayer quotes a key a YAML 1.1 reader would retype."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.errors import StoredDocumentLoadError
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.storage.base import StorageBackend
from slayer.storage.v4_migration import migrate_yaml_layout
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._composite_shop import SHOP_DS, composite, customer_def, plain_datasets, shop_engine
from tests._stored_entry_fixtures import write_text
from tests._stored_format_fixtures import STORAGES, make_storage, reopen, texts

MEMBERS = {"profiles": {"id": "id"}, "acquisition": {"id": "customer_id"}, "delivery": {"id": "customer_id"}}
JOINED = {"dataset": "orders", "alias": "o",
          "joins": [{"type": "inner", "dataset": "customers", "alias": "c", "on": "o.customer_id = c.id"}]}
RETYPED = {"on": 1, "no": 2, "2024": 3, "null": 4}
BAD = ["invalid", "duplicate", "tagged"]
#: What the refusal of each kind of unreadable text says.
REASON = {"invalid": "", "duplicate": "duplicate key", "tagged": "a mapping key must be a string"}


def dumped(model: Any) -> dict[str, Any]:
    assert model is not None
    return model.model_dump(mode="json", exclude_none=True, by_alias=True)


def bindings(dataset: SlayerDataset | None) -> dict[str, Any]:
    """Each composite member's ``on``, by dataset."""
    return {m["dataset"]: m.get("on") for m in dumped(dataset)["composite"]["members"]}


def bare(text: str, *keys: str) -> str:
    """``text`` with each of ``keys``, written quoted, written plain."""
    out = text
    for key in keys:
        out = out.replace(f"'{key}':", f"{key}:")
    assert out != text, text
    return out


def spoiled(text: str, kind: str, *, line: str) -> str:
    """``text`` made unreadable next to its ``line``: broken YAML, a quoted repeat of the line's key, or an
    ``!!int``-tagged key."""
    indent = line[:len(line) - len(line.lstrip())]
    key, _, value = line.strip().partition(": ")
    extra = {"invalid": "broken: [unclosed", "duplicate": f"'{key}': {value}", "tagged": f"!!int 1: {value}"}[kind]
    assert f"{line}\n" in text, text
    return text.replace(f"{line}\n", f"{line}\n{indent}{extra}\n", 1)


async def shop_store(kind: str, base: Path) -> StorageBackend:
    """A store holding the shop datasource and its plain datasets."""
    storage = make_storage(kind, base)
    await storage.save_datasource(DatasourceConfig(name=SHOP_DS, type="duckdb", database=str(base / "shop.duckdb")))
    for dataset in plain_datasets():
        await storage.save_dataset(dataset, _validate=False)
    return storage


def rewrite(kind: str, base: Path, *, file: str, change: Any) -> None:
    """A hand edit of stored document ``file``: its text through ``change``."""
    write_text(kind, base, file=file, text=change(texts(kind, base, data_source=SHOP_DS)[file]), data_source=SHOP_DS)


# --------------------------------------------------------------------------- #
# A mapping key always reads as a string
# --------------------------------------------------------------------------- #
CLI_COMPOSITE = """\
name: customer
data_source: shop
composite:
  key: [id]
  members:
    - {dataset: profiles, on: {id: id}}
    - {dataset: acquisition, on: {id: customer_id}}
    - {dataset: delivery, on: {id: customer_id}}
fields:
  - {name: plan, expression: profiles.plan}
  - {name: channel, expression: acquisition.channel}
  - {name: zone, expression: delivery.zone}
"""


async def test_a_composite_with_a_bare_on_from_a_cli_file(tmp_path: Path) -> None:
    """Spec scenario: A composite with a bare ``on:`` from a CLI file."""
    async with shop_engine(backend="sqlite", base=tmp_path, composites=[]):
        (tmp_path / "customer.yaml").write_text(CLI_COMPOSITE, encoding="utf-8")
        done = run_cli_in_process(["datasets", "create", str(tmp_path / "customer.yaml")],
                                  env={**os.environ, "SLAYER_STORAGE": str(tmp_path / "engine" / "store")})
    assert done.returncode == 0, done.stderr
    stored = await YAMLStorage(base_dir=str(tmp_path / "engine" / "store")).get_dataset("customer", data_source=SHOP_DS)
    assert bindings(stored) == MEMBERS


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_hand_edited_stored_composite_with_a_bare_on(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A hand-edited stored composite with a bare ``on:``."""
    storage = await shop_store(kind, tmp_path)
    await storage.save_dataset(composite(customer_def()), _validate=False)
    rewrite(kind, tmp_path, file="customer.dataset.yaml", change=lambda text: bare(text, "on"))
    assert bindings(await reopen(kind, tmp_path).get_dataset("customer", data_source=SHOP_DS)) == MEMBERS


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_joined_relation_with_a_bare_on_in_a_query_backed_dataset(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A joined relation with a bare ``on:`` in a query-backed dataset."""
    storage = await shop_store(kind, tmp_path)
    await storage.save_dataset(SlayerDataset.model_validate({
        "name": "od", "data_source": SHOP_DS, "source_queries": [{"population": JOINED, "dimensions": ["c.name"]}],
        "fields": [{"name": "name", "datatype": "String"}]}), _validate=False)
    saved = dumped(await reopen(kind, tmp_path).get_dataset("od", data_source=SHOP_DS))
    rewrite(kind, tmp_path, file="od.dataset.yaml", change=lambda text: bare(text, "on"))
    loaded = dumped(await reopen(kind, tmp_path).get_dataset("od", data_source=SHOP_DS))
    assert loaded == saved
    assert "o.customer_id = c.id" in json.dumps(loaded["source_queries"])


async def test_a_joined_relation_with_a_bare_on_in_a_memorys_query(tmp_path: Path) -> None:
    """Spec scenario: A joined relation with a bare ``on:`` in a memory's query."""
    storage = await shop_store("yaml", tmp_path)
    memory = await storage.save_memory(learning="x", entities=["shop.orders"],
                                       query=SlayerQuery.model_validate({"population": JOINED,
                                                                         "metrics": ["count(*)"]}))
    saved = dumped((await reopen("yaml", tmp_path).get_memory(memory.id)).query)
    path = tmp_path / "store" / "memories" / f"{memory.id}.md"
    path.write_text(bare(path.read_text(encoding="utf-8"), "on"), encoding="utf-8")
    loaded = dumped((await reopen("yaml", tmp_path).get_memory(memory.id)).query)
    assert loaded == saved
    assert "o.customer_id = c.id" in json.dumps(loaded["population"])


def ticket_def() -> dict[str, Any]:
    """A ``key`` composite whose key field is named ``no``."""
    return {"name": "ticket", "data_source": SHOP_DS,
            "composite": {"key": ["no"], "members": [{"dataset": "tickets", "on": {"no": "no"}},
                                                     {"dataset": "ticket_notes", "on": {"no": "order_no"}}]}}


async def ticket_store(kind: str, base: Path) -> StorageBackend:
    storage = await shop_store(kind, base)
    for name, key in (("tickets", "no"), ("ticket_notes", "order_no")):
        await storage.save_dataset(SlayerDataset.model_validate({
            "name": name, "source": name, "data_source": SHOP_DS,
            "fields": [{"name": key, "datatype": "Integer"}, {"name": "note", "datatype": "String"}]}),
            _validate=False)
    await storage.save_dataset(composite(ticket_def()), _validate=False)
    return storage


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_binding_for_a_field_named_no(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A binding for a field named ``no``."""
    await ticket_store(kind, tmp_path)
    expected = {"tickets": {"no": "no"}, "ticket_notes": {"no": "order_no"}}
    assert bindings(await reopen(kind, tmp_path).get_dataset("ticket", data_source=SHOP_DS)) == expected
    rewrite(kind, tmp_path, file="ticket.dataset.yaml", change=lambda text: bare(text, "on", "no"))
    assert bindings(await reopen(kind, tmp_path).get_dataset("ticket", data_source=SHOP_DS)) == expected


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_new_stored_document_writes_a_key_named_no_quoted(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A new document holding the key ``no``."""
    await ticket_store(kind, tmp_path)
    text = texts(kind, tmp_path, data_source=SHOP_DS)["ticket.dataset.yaml"]
    assert re.search(r"(['\"])no\1: order_no", text), text
    assert '"no": "order_no"' in json.dumps(yaml.safe_load(text))


def meta_dataset(meta: dict[str, Any]) -> SlayerDataset:
    return SlayerDataset.model_validate({"name": "orders", "source": "orders", "data_source": SHOP_DS,
                                         "fields": [{"name": "id", "datatype": "Integer"}], "meta": meta})


@pytest.mark.parametrize("edited", [True, False], ids=["edit", "new"])
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stored_document_writes_its_retyped_keys_quoted(tmp_path: Path, kind: str, edited: bool) -> None:
    """Spec scenarios: An edit adding the key ``on``; A new document holding the key ``no``."""
    storage = await shop_store(kind, tmp_path)
    if edited:
        await storage.save_dataset(meta_dataset({"owner": "x"}), _validate=False)
    await storage.save_dataset(meta_dataset({"owner": "x", **RETYPED}), _validate=False)
    stored = yaml.safe_load(texts(kind, tmp_path, data_source=SHOP_DS)["orders.dataset.yaml"])
    [entry] = stored["dataset"]["nonportable_extensions"]
    assert entry["data"]["meta"] == {"owner": "x", **RETYPED}


async def test_yaml_and_sqlite_forms_of_one_document_load_equal(tmp_path: Path) -> None:
    """Spec scenario: YAML and SQLite forms of one document."""
    loaded: dict[str, Any] = {}
    for kind, spelling in (("yaml", "yaml"), ("sqlite", "yaml"), ("yaml", "json"), ("sqlite", "json")):
        base = tmp_path / f"{kind}-{spelling}"
        base.mkdir()
        storage = await shop_store(kind, base)
        await storage.save_dataset(meta_dataset(RETYPED), _validate=False)
        written = (lambda text: bare(text, *RETYPED)) if spelling == "yaml" else (
            lambda text: json.dumps(yaml.safe_load(text)))
        rewrite(kind, base, file="orders.dataset.yaml", change=written)
        loaded[f"{kind}-{spelling}"] = dumped(await reopen(kind, base).get_dataset("orders", data_source=SHOP_DS))
    first = next(iter(loaded.values()))
    assert all(form == first for form in loaded.values()), loaded
    assert list(first["meta"]) == list(RETYPED)
    assert all(isinstance(k, str) for k in first["meta"])


async def test_a_datasource_config_that_repeats_a_key(tmp_path: Path) -> None:
    """Spec scenario: A datasource config that repeats a key."""
    storage = await shop_store("yaml", tmp_path)
    assert isinstance(storage, YAMLStorage)
    path = Path(storage.datasources_dir) / f"{SHOP_DS}.yaml"
    path.write_text(spoiled(path.read_text(encoding="utf-8"), "duplicate", line="type: duckdb"), encoding="utf-8")
    reopened = reopen("yaml", tmp_path)
    with pytest.raises(ValueError, match=f"Datasource '{SHOP_DS}': invalid YAML"):
        await reopened.get_datasource(SHOP_DS)


# --------------------------------------------------------------------------- #
# Every read site keeps its contract on unreadable text
# --------------------------------------------------------------------------- #
DATASOURCE_TEXT = "name: bad\ntype: duckdb\ndatabase: x.duckdb\n"
LEGACY_DATASET = {"version": 32, "name": "legacy", "sql_table": "orders", "data_source": SHOP_DS,
                  "fields": [{"name": "id", "datatype": "Integer"}]}


async def bad_datasource_store(base: Path, text: str) -> YAMLStorage:
    storage = await shop_store("yaml", base)
    assert isinstance(storage, YAMLStorage)
    (Path(storage.datasources_dir) / "bad.yaml").write_text(text, encoding="utf-8")
    return YAMLStorage(base_dir=storage.base_dir)


@pytest.mark.parametrize("bad", BAD)
async def test_an_unreadable_datasource_config(tmp_path: Path, bad: str) -> None:
    clean = await bad_datasource_store(tmp_path / "clean", DATASOURCE_TEXT)
    assert await clean.get_datasource("bad") is not None
    assert "bad" in await clean._raw_datasource_dicts()
    assert clean._config_raw("bad") is not None
    storage = await bad_datasource_store(tmp_path / "bad", spoiled(DATASOURCE_TEXT, bad, line="type: duckdb"))
    with pytest.raises(ValueError, match="Datasource 'bad': invalid YAML") as refused:
        await storage.get_datasource("bad")
    assert REASON[bad] in str(refused.value)
    assert "bad" not in await storage._raw_datasource_dicts()
    assert storage._config_raw("bad") is None


PRIORITY_TEXT = f"priority: [{SHOP_DS}]\n"


@pytest.mark.parametrize("bad", BAD)
async def test_an_unreadable_priority_file_fails_loud(tmp_path: Path, bad: str) -> None:
    storage = await shop_store("yaml", tmp_path)
    assert isinstance(storage, YAMLStorage)
    path = Path(storage.base_dir) / "priority.yaml"
    path.write_text(PRIORITY_TEXT, encoding="utf-8")
    assert await YAMLStorage(base_dir=storage.base_dir).get_datasource_priority() == [SHOP_DS]
    path.write_text(spoiled(PRIORITY_TEXT, bad, line=PRIORITY_TEXT.strip()), encoding="utf-8")
    reopened = YAMLStorage(base_dir=storage.base_dir)
    with pytest.raises((yaml.YAMLError, ValueError)) as refused:
        await reopened.get_datasource_priority()
    assert REASON[bad] in str(refused.value)


async def legacy_store(base: Path, text: str) -> YAMLStorage:
    storage = await shop_store("yaml", base)
    assert isinstance(storage, YAMLStorage)
    folder = Path(storage.models_dir) / SHOP_DS
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "legacy.yaml").write_text(text, encoding="utf-8")
    return YAMLStorage(base_dir=storage.base_dir)


LEGACY_TEXT = yaml.safe_dump(LEGACY_DATASET)


@pytest.mark.parametrize("bad", BAD)
async def test_an_unreadable_legacy_dataset_file(tmp_path: Path, bad: str) -> None:
    clean = await legacy_store(tmp_path / "clean", LEGACY_TEXT)
    assert await clean._load_raw_dataset_dict(name="legacy", data_source=SHOP_DS) is not None
    assert clean._legacy_raw(data_source=SHOP_DS, name="legacy") is not None
    assert await clean.get_dataset("legacy", data_source=SHOP_DS) is not None
    storage = await legacy_store(tmp_path / "bad", spoiled(LEGACY_TEXT, bad, line="name: legacy"))
    assert await storage._load_raw_dataset_dict(name="legacy", data_source=SHOP_DS) is None
    assert storage._legacy_raw(data_source=SHOP_DS, name="legacy") is None
    with pytest.raises(StoredDocumentLoadError, match="invalid YAML in") as refused:
        await storage.get_dataset("legacy", data_source=SHOP_DS)
    assert REASON[bad] in str(refused.value)


@pytest.mark.parametrize("bad", BAD)
async def test_an_unreadable_legacy_dataset_file_is_never_sampled_over(tmp_path: Path, bad: str) -> None:
    clean = await legacy_store(tmp_path / "clean", LEGACY_TEXT)
    await clean.update_field_sampled(data_source=SHOP_DS, dataset_name="legacy", field_name="id", sampled="1",
                                     sampled_values=["1"], distinct_count=1)
    text = spoiled(LEGACY_TEXT, bad, line="name: legacy")
    storage = await legacy_store(tmp_path / "bad", text)
    with pytest.raises(ValueError) as refused:
        await storage.update_field_sampled(data_source=SHOP_DS, dataset_name="legacy", field_name="id", sampled="1",
                                           sampled_values=["1"], distinct_count=1)
    assert REASON[bad] in str(refused.value)
    assert (Path(storage.models_dir) / SHOP_DS / "legacy.yaml").read_text(encoding="utf-8") == text


async def memory_store(base: Path, *, bad: str | None) -> tuple[YAMLStorage, str]:
    storage = await shop_store("yaml", base)
    assert isinstance(storage, YAMLStorage)
    memory = await storage.save_memory(learning="x", entities=["shop.orders"])
    if bad is not None:
        path = Path(storage.base_dir) / "memories" / f"{memory.id}.md"
        text = path.read_text(encoding="utf-8")
        line = next(t for t in text.splitlines() if t.startswith("created_at: "))
        path.write_text(spoiled(text, bad, line=line), encoding="utf-8")
    return YAMLStorage(base_dir=storage.base_dir), memory.id


@pytest.mark.parametrize("bad", BAD)
async def test_an_unreadable_memory_front_matter(tmp_path: Path, bad: str) -> None:
    clean, clean_id = await memory_store(tmp_path / "clean", bad=None)
    assert (await clean.get_memory(clean_id)).learning == "x"
    assert clean_id in await clean._raw_memory_dicts()
    storage, memory_id = await memory_store(tmp_path / "bad", bad=bad)
    with pytest.raises(StoredDocumentLoadError) as refused:
        await storage.get_memory(memory_id)
    assert REASON[bad] in str(refused.value)
    assert memory_id not in await storage._raw_memory_dicts()


LEGACY_MEMORIES = "- id: 1\n  learning: x\n  entities:\n  - shop.orders\n"


@pytest.mark.parametrize("bad", BAD)
def test_an_unreadable_legacy_memories_file_fails_loud(tmp_path: Path, bad: str) -> None:
    (tmp_path / "clean").mkdir()
    (tmp_path / "clean" / "memories.yaml").write_text(LEGACY_MEMORIES, encoding="utf-8")
    with pytest.warns(FutureWarning):
        YAMLStorage(base_dir=str(tmp_path / "clean"))
    legacy = tmp_path / "bad" / "memories.yaml"
    legacy.parent.mkdir()
    text = spoiled(LEGACY_MEMORIES, bad, line="  learning: x")
    legacy.write_text(text, encoding="utf-8")
    bad_dir = str(tmp_path / "bad")
    with pytest.raises((yaml.YAMLError, ValueError)) as refused:
        YAMLStorage(base_dir=bad_dir)
    assert REASON[bad] in str(refused.value)
    assert legacy.read_text(encoding="utf-8") == text


FLAT_TEXT = f"name: flat\ndata_source: {SHOP_DS}\nsql_table: orders\n"


@pytest.mark.parametrize("bad", BAD)
def test_an_unreadable_flat_dataset_file_fails_loud(tmp_path: Path, bad: str) -> None:
    (tmp_path / "clean" / "models").mkdir(parents=True)
    (tmp_path / "clean" / "models" / "flat.yaml").write_text(FLAT_TEXT, encoding="utf-8")
    migrate_yaml_layout(str(tmp_path / "clean"))
    assert (tmp_path / "clean" / "models" / SHOP_DS / "flat.yaml").exists()
    flat = tmp_path / "bad" / "models" / "flat.yaml"
    flat.parent.mkdir(parents=True)
    text = spoiled(FLAT_TEXT, bad, line=f"data_source: {SHOP_DS}")
    flat.write_text(text, encoding="utf-8")
    bad_dir = str(tmp_path / "bad")
    with pytest.raises((yaml.YAMLError, ValueError)) as refused:
        migrate_yaml_layout(bad_dir)
    assert REASON[bad] in str(refused.value)
    assert flat.read_text(encoding="utf-8") == text


@pytest.mark.parametrize("bad", BAD)
async def test_an_unreadable_cli_dataset_file_fails(tmp_path: Path, bad: str) -> None:
    await shop_store("yaml", tmp_path)
    path = tmp_path / "orders2.yaml"
    path.write_text(spoiled("name: orders2\ndata_source: shop\nsource: orders\n", bad, line="source: orders"),
                    encoding="utf-8")
    done = run_cli_in_process(["datasets", "create", str(path)],
                              env={**os.environ, "SLAYER_STORAGE": str(tmp_path / "store")})
    assert done.returncode == 1, done.stdout
    assert REASON[bad] in done.stderr, done.stderr
    assert await reopen("yaml", tmp_path).get_dataset("orders2", data_source=SHOP_DS) is None


@pytest.mark.parametrize("bad", BAD)
async def test_an_unreadable_cli_metrics_file_fails(tmp_path: Path, bad: str) -> None:
    storage = await shop_store("yaml", tmp_path)
    await storage.create_semantic_model(data_source=SHOP_DS, name="sales", datasets=["orders"])
    path = tmp_path / "metrics.yaml"
    path.write_text(spoiled("- name: n\n  expression: count(*)\n", bad, line="  expression: count(*)"),
                    encoding="utf-8")
    done = run_cli_in_process(["semantic-models", "edit", "sales", "--datasource", SHOP_DS, "--metrics", str(path),
                               "--storage", str(tmp_path / "store")])
    assert done.returncode == 1, done.stdout
    assert REASON[bad] in done.stderr, done.stderr
    assert await reopen("yaml", tmp_path).list_model_scoped_metrics(SHOP_DS) == []


# --------------------------------------------------------------------------- #
# Memory files stay byte-stable
# --------------------------------------------------------------------------- #
async def test_a_memory_with_retyped_keys_round_trips_byte_identically(tmp_path: Path) -> None:
    storage = await shop_store("yaml", tmp_path)
    query = SlayerQuery.model_validate({"population": JOINED, "metrics": ["count(*)"], "variables": RETYPED})
    memory = await storage.save_memory(learning="x\n", entities=["shop.orders"], query=query)
    path = tmp_path / "store" / "memories" / f"{memory.id}.md"
    written = path.read_bytes()
    loaded = await reopen("yaml", tmp_path).get_memory(memory.id)
    assert loaded.query is not None
    assert loaded.query.variables == RETYPED
    await reopen("yaml", tmp_path).save_memory(id=loaded.id, learning=loaded.learning, entities=loaded.entities,
                                               query=loaded.query, description=loaded.description)
    assert path.read_bytes() == written
