"""Spec: models/composite-datasets › A composite is stored as written; importers/osi-export › A composite dataset
exports with its definition in the extension."""

from __future__ import annotations

import contextlib
import json
import re
import shutil
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.composite import resolve
from slayer.core.enums import DataType
from slayer.core.errors import CompositeDatasetInvalidError
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import OsiExportResult, export_osi
from slayer.osi.importer import import_osi
from slayer.sql.ossie_source import parse_source
from slayer.storage.sqlite_conn import transaction
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._composite_shop import (
    SHOP_DS, Backend, composite, customer_def, edited, order_desk_def, plain_datasets, plain_definitions, sales_def,
    shop_engine, shop_fixtures, shop_provider,
)
from tests._engine_helpers import owned_query_engine
from tests._osi_export_helpers import export_text, mentions, payload, slayer_entries, validate
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows
from tests._stored_format_fixtures import (
    STORAGES, folder, make_storage, model_documents, model_file, recorded, reopen, sqlite_path, texts,
    upgrade_warning_names, validate_document,
)

backend, shop = shop_fixtures()

CORPUS = Path(__file__).parent / "fixtures" / "format_freeze"
MEMBERS = {"profiles": {"id": "id"}, "acquisition": {"id": "customer_id"}, "delivery": {"id": "customer_id"}}
OWN_FIELDS = {"id", "plan", "channel", "zone"}
DOC = "crm"
HAND_EDITED = "SELECT id, plan, NULL AS channel, NULL AS zone FROM profiles"


def dumped(dataset: SlayerDataset | None) -> dict[str, Any]:
    assert dataset is not None
    return dataset.model_dump(mode="json", exclude_none=True, by_alias=True)


def bindings(shape: dict[str, Any]) -> dict[str, Any]:
    """Each member's ``on``, by alias."""
    return {m.get("alias", m.get("dataset")): m.get("on") for m in shape["members"]}


def core_entry(document: dict[str, Any], name: str) -> dict[str, Any]:
    [entry] = [d for d in document["datasets"] if d["name"] == name]
    return entry


@contextlib.asynccontextmanager
async def shop_store(kind: str, base: Path, *, db: Backend = "duckdb") -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over the shop database with storage ``kind`` under ``base`` and the plain datasets stored."""
    provider = shop_provider(backend=db, base=base)
    storage = make_storage(kind=kind, base=base)
    async with owned_query_engine(storage=storage, datasources=[provider.datasource(SHOP_DS)]) as engine:
        for dataset in plain_datasets():
            await storage.save_dataset(dataset, _validate=False)
        yield engine


async def customer_document(kind: str, base: Path) -> dict[str, Any]:
    """``customer`` saved, then moved with its members into the flat document ``crm``; the stored document."""
    async with shop_store(kind=kind, base=base) as engine:
        await engine.save_dataset(composite(customer_def()))
        await engine.storage.create_semantic_model(data_source=SHOP_DS, name=DOC, layout="flat",
                                                   datasets=[*MEMBERS, "customer"])
    return model_documents(kind=kind, base=base, data_source=SHOP_DS)[DOC]


def overwrite(kind: str, base: Path, *, file: str, document: dict[str, Any]) -> None:
    """A hand edit of stored document ``file``, kept in its stored syntax."""
    old = texts(kind=kind, base=base, data_source=SHOP_DS)[file]
    text = json.dumps(document) if old.lstrip().startswith("{") else yaml.safe_dump(document, sort_keys=False)
    if kind == "yaml":
        (folder(base, data_source=SHOP_DS) / file).write_text(text, encoding="utf-8")
        return
    with transaction(str(sqlite_path(base))) as con:
        con.execute("UPDATE documents SET text = ? WHERE data_source = ? AND file_name = ?", (text, SHOP_DS, file))


# --------------------------------------------------------------------------- #
# Stored as written
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_composite_round_trips_as_a_file(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Round trip as a file."""
    given = composite(sales_def())
    async with shop_store(kind=kind, base=tmp_path) as engine:
        await engine.save_dataset(given)
        saved = await engine.storage.get_dataset("sales", data_source=SHOP_DS)
    loaded = await reopen(kind=kind, base=tmp_path).get_dataset("sales", data_source=SHOP_DS)
    assert dumped(loaded) == dumped(saved)
    assert loaded is not None
    # ``semantic_model`` is runtime-only: a load names the document it read the dataset from.
    assert loaded.model_copy(update={"semantic_model": None}) == given


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("stated, want", [
    ({"name": "tier", "expression": "customers.tier", "datatype": "String"}, DataType.STRING),
    ({"name": "amt", "expression": "orders.amount", "datatype": "Float"}, DataType.FLOAT),
], ids=["string_over_a_string", "another_type"])
async def test_an_own_field_has_one_type_before_and_after_a_reload(tmp_path: Path, kind: str, stated: dict[str, Any],
                                                                  want: DataType) -> None:
    """Spec scenarios: String stated over a string; Another type stated."""
    given = composite(edited(order_desk_def(), fields=[stated]))
    async with shop_store(kind=kind, base=tmp_path) as engine:
        await engine.save_dataset(given)
    loaded = await reopen(kind=kind, base=tmp_path).get_dataset("order_desk", data_source=SHOP_DS)
    assert loaded is not None
    peers = {d.name: d for d in plain_datasets()}
    types = [[f.datatype for f in resolve(d, peers=peers).fields if f.name == stated["name"]] for d in (given, loaded)]
    assert types == [[want], [want]]


async def test_string_stated_over_a_variable_with_no_value_saves(tmp_path: Path) -> None:
    # the save's read stands a number in for ``k``; its type is not the definition's
    stated = {"name": "scaled", "expression": "orders.amount * {k}", "datatype": "String"}
    async with shop_store(kind="yaml", base=tmp_path) as engine:
        await engine.save_dataset(composite(edited(order_desk_def(), fields=[stated])))
        assert await engine.storage.get_dataset("order_desk", data_source=SHOP_DS) is not None


@pytest.mark.parametrize("kind", STORAGES)
async def test_string_stated_over_a_number_is_refused(tmp_path: Path, kind: str) -> None:
    """Spec scenario: String stated over a number."""
    stated = {"name": "amt", "expression": "orders.amount", "datatype": "String"}
    given = composite(edited(order_desk_def(), fields=[stated]))
    async with shop_store(kind=kind, base=tmp_path) as engine:
        with pytest.raises(CompositeDatasetInvalidError, match="'amt' states String.*Decimal"):
            await engine.save_dataset(given)
        assert await engine.storage.get_dataset("order_desk", data_source=SHOP_DS) is None


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_composite_keeps_its_document_index(tmp_path: Path, kind: str) -> None:
    given = composite(edited(customer_def(),
                             document_index={"content": "plan", "title": "channel", "url": "zone", "id": "plan"}))
    assert given.document_index is not None
    async with shop_store(kind=kind, base=tmp_path) as engine:
        await engine.storage.save_dataset(given)
        reread = await reopen(kind=kind, base=tmp_path).get_dataset("customer", data_source=SHOP_DS)
        assert reread is not None
        assert reread.document_index == given.document_index
        await engine.storage.save_dataset(reread.model_copy(update={"semantic_model": None}))
    again = await reopen(kind=kind, base=tmp_path).get_dataset("customer", data_source=SHOP_DS)
    assert again is not None
    assert again.document_index == given.document_index


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_extension_save_of_a_composite_keeps_its_document_index(tmp_path: Path, kind: str) -> None:
    given = composite(edited(customer_def(),
                             document_index={"content": "plan", "title": "channel", "url": "zone", "id": "plan"}))
    async with shop_store(kind=kind, base=tmp_path) as engine:
        await engine.storage.save_dataset(given)
    store = reopen(kind=kind, base=tmp_path)
    loaded = await store.get_dataset("customer", data_source=SHOP_DS)
    assert loaded is not None
    await store.save_dataset_extensions(loaded.model_copy(update={"hidden": True}))
    reloaded = await reopen(kind=kind, base=tmp_path).get_dataset("customer", data_source=SHOP_DS)
    assert reloaded is not None
    assert (reloaded.hidden, reloaded.document_index) == (True, given.document_index)


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_composites_query_variables_round_trip(tmp_path: Path, kind: str) -> None:
    given = composite(edited(order_desk_def(), filters=["customers.tier = '{tier}'"], query_variables={"tier": "gold"}))
    async with shop_store(kind=kind, base=tmp_path) as engine:
        await engine.save_dataset(given)
    loaded = await reopen(kind=kind, base=tmp_path).get_dataset("order_desk", data_source=SHOP_DS)
    assert loaded is not None
    assert loaded.query_variables == {"tier": "gold"}


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_composite_round_trips_in_a_document(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Round trip in a document."""
    document = await customer_document(kind=kind, base=tmp_path)
    validate_document(document)
    core = core_entry(document, "customer")
    assert core["source"] == "customer"
    assert {f["name"] for f in core.get("fields") or []} == OWN_FIELDS
    assert slayer_entries(core)
    loaded = dumped(await reopen(kind=kind, base=tmp_path).get_dataset("customer", data_source=SHOP_DS))
    assert loaded["composite"]["key"] == ["id"]
    assert bindings(loaded["composite"]) == MEMBERS


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_composites_aggregations_round_trip(tmp_path: Path, kind: str) -> None:
    given = composite(edited(sales_def(), aggregations=[{"name": "sum_sq", "expression": "SUM({value} * {value})"}]))
    async with shop_store(kind=kind, base=tmp_path) as engine:
        await engine.save_dataset(given)
    loaded = await reopen(kind=kind, base=tmp_path).get_dataset("sales", data_source=SHOP_DS)
    assert loaded is not None
    assert [a.name for a in loaded.aggregations] == ["sum_sq"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_extension_save_of_a_composite_keeps_its_core(tmp_path: Path, kind: str) -> None:
    document = await customer_document(kind=kind, base=tmp_path)
    core_entry(document, "customer")["description"] = "kept"
    core_entry(document, "customer")["ai_context"] = "kept too"
    overwrite(kind=kind, base=tmp_path, document=document,
              file=model_file(kind=kind, base=tmp_path, name=DOC, data_source=SHOP_DS))
    store = reopen(kind=kind, base=tmp_path)
    loaded = await store.get_dataset("customer", data_source=SHOP_DS)
    assert loaded is not None
    await store.save_dataset_extensions(loaded.model_copy(update={"description": "changed", "hidden": True}))
    after = core_entry(model_documents(kind=kind, base=tmp_path, data_source=SHOP_DS)[DOC], "customer")
    assert {k: v for k, v in after.items() if k != "nonportable_extensions"} == {
        k: v for k, v in core_entry(document, "customer").items() if k != "nonportable_extensions"}
    reloaded = await reopen(kind=kind, base=tmp_path).get_dataset("customer", data_source=SHOP_DS)
    assert reloaded is not None
    assert reloaded.hidden is True


def _versions(entity: dict[str, Any]) -> list[Any]:
    """The payload version of each ``SLAYER`` entry on ``entity`` and its fields, metrics and relationships."""
    members = [m for key in ("fields", "metrics", "relationships") for m in entity.get(key) or []]
    return [e["data"]["version"] for item in (entity, *members) for e in slayer_entries(item)]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_composites_payload_is_version_5(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A composite's payload is version 5."""
    async with shop_store(kind=kind, base=tmp_path) as engine:
        profiles = await engine.storage.get_dataset("profiles", data_source=SHOP_DS)
        assert profiles is not None
        # A row filter is SLayer-only, so ``profiles`` gets a ``SLAYER`` entry.
        await engine.save_dataset(profiles.model_copy(update={"filters": ["id IS NOT NULL"]}))
        await engine.save_dataset(composite(customer_def()))
        await engine.storage.create_semantic_model(data_source=SHOP_DS, name=DOC, layout="flat",
                                                   datasets=[*MEMBERS, "customer"])
    document = model_documents(kind=kind, base=tmp_path, data_source=SHOP_DS)[DOC]
    assert payload(core_entry(document, "customer"))["version"] == 5
    assert _versions(core_entry(document, "profiles")) == [4]
    store = reopen(kind=kind, base=tmp_path)
    for name in ["customer", *MEMBERS]:
        loaded = await store.get_dataset(name, data_source=SHOP_DS)
        assert loaded is not None, name
        assert loaded.extension_notes == [], name


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_hand_edited_core_loads_as_an_sql_backed_dataset(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A hand-edited core."""
    document = await customer_document(kind=kind, base=tmp_path)
    core_entry(document, "customer")["source"] = HAND_EDITED
    overwrite(kind=kind, base=tmp_path, document=document,
              file=model_file(kind=kind, base=tmp_path, name=DOC, data_source=SHOP_DS))
    loaded = await reopen(kind=kind, base=tmp_path).get_dataset("customer", data_source=SHOP_DS)
    assert loaded is not None
    assert "composite" not in dumped(loaded)
    assert loaded.source is not None
    assert parse_source(loaded.source).is_query
    assert [n for n in loaded.extension_notes if (n.kind, n.entity) == ("dataset", "customer")], loaded.extension_notes


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_stored_before_composites_loads_unchanged(tmp_path: Path, kind: str) -> None:
    if kind == "yaml":
        shutil.copytree(CORPUS / "yaml", tmp_path / "store")
        storage: Any = YAMLStorage(base_dir=str(tmp_path / "store"))
    else:
        shutil.copyfile(CORPUS / "store.db", tmp_path / "store.db")
        storage = SQLiteStorage(db_path=str(tmp_path / "store.db"))
    sources = await storage.list_datasources()
    before = {ds: texts(kind=kind, base=tmp_path, data_source=ds) for ds in sources}
    loaded = 0
    with recorded() as record:
        for ds in sources:
            for name in await storage.list_datasets(data_source=ds):
                assert "composite" not in dumped(await storage.get_dataset(name, data_source=ds))
                loaded += 1
    assert loaded
    assert upgrade_warning_names(record) == []
    assert {ds: texts(kind=kind, base=tmp_path, data_source=ds) for ds in sources} == before


# --------------------------------------------------------------------------- #
# Export
# --------------------------------------------------------------------------- #
@contextlib.asynccontextmanager
async def imported(source: SlayerQueryEngine, result: OsiExportResult,
                   base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over a fresh store holding ``source``'s datasource, ``result`` imported into it."""
    config = await source.storage.get_datasource(SHOP_DS)
    assert config is not None
    path = base / "shop.osi.yaml"
    path.write_text(export_text(result), encoding="utf-8")
    storage = YAMLStorage(base_dir=str(base / "target"))
    async with owned_query_engine(storage=storage, datasources=[config]) as engine:
        await import_osi(storage=engine.storage, path=path, data_source=SHOP_DS, engine=engine)
        yield engine


@MODULE_LOOP
async def test_a_key_composite_exports_with_extensions(shop: SlayerQueryEngine, backend: Backend,
                                                       tmp_path: Path) -> None:
    """Spec scenario: A key composite with extensions."""
    result = await export_osi(engine=shop, datasource=SHOP_DS)
    assert slayer_entries(core_entry(result.document, "customer"))
    assert len(mentions(result, "customer", category="extension_only")) == 1, result.entries
    assert not [e for e in mentions(result, "customer") if re.match(r"Field ", e.message)], result.entries
    async with imported(source=shop, result=result, base=tmp_path) as engine:
        loaded = dumped(await engine.storage.get_dataset("customer", data_source=SHOP_DS))
        assert loaded["composite"]["key"] == ["id"]
        assert set(bindings(loaded["composite"])) == set(MEMBERS)
        response = await engine.execute({"population": "customer", "metrics": ["count(customer.*)"]})
    assert_rows(response, [(5,)], backend=backend)


@MODULE_LOOP
async def test_a_composite_exports_without_extensions_as_an_sql_backed_dataset(shop: SlayerQueryEngine) -> None:
    """Spec scenario: Without extensions."""
    result = await export_osi(engine=shop, datasource=SHOP_DS, extensions=False)
    core = core_entry(result.document, "customer")
    assert not slayer_entries(core)
    assert parse_source(core["source"]).is_query, core["source"]
    assert {f["name"] for f in core.get("fields") or []} == OWN_FIELDS
    left_out = " ".join(e.message for e in mentions(result, "customer"))
    for part in (r"member", r"bind", r"expos"):
        assert re.search(part, left_out, re.IGNORECASE), result.entries
    validate(result.document)


@MODULE_LOOP
async def test_every_row_is_exported_without_extensions(shop: SlayerQueryEngine, backend: Backend,
                                                        tmp_path: Path) -> None:
    """Spec scenario: Every row without extensions."""
    result = await export_osi(engine=shop, datasource=SHOP_DS, extensions=False)
    async with imported(source=shop, result=result, base=tmp_path) as engine:
        for name, rows in (("customer", 5), ("sales", 8)):
            exported = await engine.storage.get_dataset(name, data_source=SHOP_DS)
            assert exported is not None
            assert exported.composite is None
            response = await engine.execute({"population": name, "metrics": [f"count({name}.*)"]})
            assert_rows(response, [(rows,)], backend=backend)


async def test_flattened_fields_are_exported_without_extensions(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: Flattened fields without extensions."""
    desk = edited(order_desk_def(), name="flat_desk")
    desk["composite"]["members"][0]["flatten"] = True
    async with shop_engine(backend, tmp_path / "source", composites=[desk]) as source:
        result = await export_osi(engine=source, datasource=SHOP_DS, extensions=False)
        fields = core_entry(result.document, "flat_desk").get("fields") or []
        assert [f["name"] for f in fields] == ["id", "name", "tier", "region_id"]
        assert [f.get("datatype") for f in fields] == ["Integer", "String", "String", "Integer"], fields
        (tmp_path / "target").mkdir()
        async with imported(source=source, result=result, base=tmp_path / "target") as engine:
            response = await engine.execute({"population": "flat_desk", "metrics": ["count(flat_desk.*)"]})
    assert_rows(response, [(3,)], backend=backend)


@MODULE_LOOP
async def test_a_composite_with_no_fields_is_left_out_without_extensions(shop: SlayerQueryEngine) -> None:
    """Spec scenario: A composite with no fields of its own."""
    result = await export_osi(engine=shop, datasource=SHOP_DS, extensions=False)
    assert "order_desk" not in {d["name"] for d in result.document["datasets"]}
    assert mentions(result, "order_desk"), result.entries
    validate(result.document)


async def test_a_tagged_composite_is_left_out_without_extensions(backend: Backend, tmp_path: Path) -> None:
    tagged = edited(customer_def(), name="tagged", access_tags=["ops"])
    async with shop_engine(backend, tmp_path, composites=[tagged]) as source:
        result = await export_osi(engine=source, datasource=SHOP_DS, extensions=False)
    assert "tagged" not in {d["name"] for d in result.document["datasets"]}
    assert any(e.category == "access" for e in mentions(result, "tagged")), result.entries


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_document_that_changes_a_composite_it_breaks_is_refused(tmp_path: Path, kind: str) -> None:
    """A replacement text changes ``customer`` and drops a field it reads: refused as the composite's own save is."""
    clean, scratch = tmp_path / "clean", tmp_path / "scratch"
    await customer_document(kind=kind, base=clean)
    await customer_document(kind=kind, base=scratch)
    edits = reopen(kind=kind, base=scratch)
    await edits.delete_dataset("customer", data_source=SHOP_DS)
    acquisition = plain_definitions()["acquisition"]
    acquisition["fields"] = [f for f in acquisition["fields"] if f["name"] != "channel"]
    await edits.save_dataset(SlayerDataset.model_validate({**acquisition, "semantic_model": DOC}), _validate=False)
    changed = composite(edited(customer_def(), description="changed")).model_copy(update={"semantic_model": DOC})
    await edits.save_dataset(changed, _validate=False)
    text = texts(kind=kind, base=scratch, data_source=SHOP_DS)[model_file(kind, scratch, DOC, data_source=SHOP_DS)]
    target = reopen(kind=kind, base=clean)
    before = await target.get_dataset("customer", data_source=SHOP_DS)
    with pytest.raises(Exception, match=r"channel") as refused:
        await target.save_semantic_model_text(data_source=SHOP_DS, name=DOC, text=text)
    assert "CompositeDatasetInvalidError" in type(refused.value).__name__
    assert await reopen(kind=kind, base=clean).get_dataset("customer", data_source=SHOP_DS) == before
