"""Non-bypass writes through an AccessFilteredStorage merge onto the full documents and never reveal hidden parts."""

from __future__ import annotations

import warnings

import yaml
from collections.abc import AsyncGenerator, Callable
from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import AccessTagsEditError, HiddenContentConflictError, MemoryNotFoundError, SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.embeddings import client as embedding_client
from slayer.embeddings.models import Embedding, EntityKind
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from tests._dataset_access_fixtures import (
    ACCESS_PARAMS,
    DS,
    FIN_MEMORY,
    HIDDEN_TOKEN,
    HR_ONLY_MEMORY,
    MIXED_MEMORY,
    PRUNED_EDGE,
    UNLOADABLE,
    AccessStore,
    access_store,
    mcp_text,
    must_get,
    outcome,
)

from tests._stored_format_fixtures import STORAGES, store_with_datasource, table_dataset

SAVERS = ["storage", "engine"]


@pytest.fixture(params=ACCESS_PARAMS)
async def store(request) -> AsyncGenerator[AccessStore]:
    backend, dialect = request.param
    async with access_store(backend=backend, dialect=dialect) as s:
        yield s


def view(store: AccessStore, *tags: str, bypass: bool = False) -> AccessFilteredStorage:
    return AccessFilteredStorage(store.storage, tags=set(tags), bypass=bypass)


async def save(storage: AccessFilteredStorage, dataset: SlayerDataset, *, saver: str) -> None:
    if saver == "storage":
        await storage.save_dataset(dataset)
        return
    engine = SlayerQueryEngine(storage=storage)
    try:
        await engine.save_dataset(dataset)
    finally:
        engine.close()


def foreign_leaks(text: str, *, own: str | None = None) -> list[str]:
    """Hidden names in ``text`` other than the caller's own ``own`` token."""
    return [t for t in HIDDEN_TOKEN.findall(text) if t != own]


def test_errors_are_typed() -> None:
    assert issubclass(HiddenContentConflictError, SlayerError)
    assert issubclass(AccessTagsEditError, SlayerError)


@pytest.mark.parametrize("saver", SAVERS)
@pytest.mark.parametrize("name", ["pub", "fin"], ids=["nothing-withheld", "pruned-join-reattached"])
async def test_save_warns_about_no_model_outside_the_view(store: AccessStore, saver: str, name: str) -> None:
    fin = view(store, "fin")
    model = await must_get(fin, name)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        await save(fin, model.model_copy(update={"description": "edited"}), saver=saver)
    assert [str(w.message) for w in caught if UNLOADABLE in str(w.message)] == []


async def test_save_warns_about_no_hidden_dependent_it_breaks(store: AccessStore) -> None:
    pub_link = await must_get(store.storage, "pub_link")
    extra = DatasetRelationship(to="pub", name="extra", from_columns=["id"], to_columns=["id"])
    await store.storage.save_dataset(pub_link.model_copy(update={"relationships": [*pub_link.relationships, extra]}), _validate=False)
    secret = SlayerDataset(
        name="secret", sql_table="pub_items", data_source=DS, access_tags=["hr"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True), DatasetField(name="lbl", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="pub_link.extra.label"), DialectEntry(dialect="SQLITE", expression="pub_link.extra.label")]))],
        relationships=[DatasetRelationship(to="pub_link", from_columns=["id"], to_columns=["id"])],
    )
    await store.storage.save_dataset(secret, _validate=False)
    fin = view(store, "fin")
    edited = (await must_get(fin, "pub_link")).model_copy(update={"relationships": []})
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        await fin.save_dataset(edited)
    assert [str(w.message) for w in caught if "secret" in str(w.message)] == []


@pytest.mark.parametrize("name", ["pub", "fin"], ids=["nothing-withheld", "pruned-join-reattached"])
async def test_backend_failure_propagates_unchanged(
    store: AccessStore, monkeypatch: pytest.MonkeyPatch, name: str,
) -> None:
    async def broken_save(*_args, **_kwargs) -> None:  # NOSONAR(S7503) — stub matches the awaited hook
        raise OSError("disk full")

    fin = view(store, "fin")
    model = await must_get(fin, name)
    monkeypatch.setattr(store.storage, "save_dataset", broken_save)
    with pytest.raises(OSError, match="disk full"):
        await fin.save_dataset(model)


@pytest.mark.parametrize("saver", SAVERS)
class TestMergedModelWrites:
    async def test_edit_keeps_pruned_join(self, store: AccessStore, saver: str) -> None:
        fin = view(store, "fin")
        model = await must_get(fin, "fin")
        assert model.relationships == []
        doubled = DatasetField(name="doubled", datatype=DataType.FLOAT, expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="amount * 2"), DialectEntry(dialect="SQLITE", expression="amount * 2")]))
        await save(fin, model.model_copy(update={"fields": [*model.fields, doubled]}), saver=saver)
        stored = await must_get(store.storage, "fin")
        assert stored.get_field("doubled") is not None
        assert [j.to for j in stored.relationships] == ["hr"]
        assert (await must_get(fin, "fin")).relationships == []

    async def test_edit_keeps_pruned_named_edge(self, store: AccessStore, saver: str) -> None:
        fin = view(store, "fin")
        model = await must_get(fin, "pub_link")
        await save(fin, model.model_copy(update={"description": "linked items"}), saver=saver)
        stored = await must_get(store.storage, "pub_link")
        assert stored.description == "linked items"
        assert [j.name for j in stored.relationships] == [PRUNED_EDGE]


def _new_dataset_named_hr(_: SlayerDataset, __: SlayerDataset) -> SlayerDataset:
    return SlayerDataset(name="hr", sql_table="pub_items", data_source=DS,
                       fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)])


def _edge_named_like_pruned_edge(_: SlayerDataset, pub_link: SlayerDataset) -> SlayerDataset:
    return pub_link.model_copy(update={"relationships": [DatasetRelationship(to="fin", name=PRUNED_EDGE, from_columns=["id"], to_columns=["id"])]})


def _without_key_field(fin: SlayerDataset, _: SlayerDataset) -> SlayerDataset:
    return fin.model_copy(update={"fields": [c for c in fin.fields if c.name != "staff_id"]})


def _key_field(fin: SlayerDataset, **update) -> SlayerDataset:
    columns = [c.model_copy(update=update) if c.name == "staff_id" else c for c in fin.fields]
    return fin.model_copy(update={"fields": columns})


CONFLICTS: dict[str, tuple[Callable[[SlayerDataset, SlayerDataset], SlayerDataset], str | None, str]] = {
    "hidden-model-name": (_new_dataset_named_hr, "hr", "hr"),
    "edge-named-like-pruned-edge": (_edge_named_like_pruned_edge, None, "pub_link"),
    "removed-key-column": (_without_key_field, None, "fin"),
    "field-reading-key-column": (lambda fin, _: _key_field(fin, expression="fin.id"), None, "fin"),
    "filtered-key-column": (lambda fin, _: _key_field(fin, filter="staff_id > 0"), None, "fin"),
}


@pytest.mark.parametrize("saver", SAVERS)
@pytest.mark.parametrize("case", sorted(CONFLICTS))
async def test_conflict_with_hidden_content_is_refused(store: AccessStore, saver: str, case: str) -> None:
    build, own, stored_name = CONFLICTS[case]
    fin = view(store, "fin")
    before = await store.storage.get_dataset(stored_name, data_source=DS)
    edited = build(await must_get(fin, "fin"), await must_get(fin, "pub_link"))
    with pytest.raises(HiddenContentConflictError) as excinfo:
        await save(fin, edited, saver=saver)
    assert foreign_leaks(str(excinfo.value), own=own) == []
    assert await store.storage.get_dataset(stored_name, data_source=DS) == before


@pytest.mark.parametrize("saver", SAVERS)
async def test_join_to_hidden_model_fails_like_join_to_missing_one(store: AccessStore, saver: str) -> None:
    fin = view(store, "fin")
    pub = await must_get(fin, "pub")
    before = await store.storage.get_dataset("pub", data_source=DS)

    def joined_to(target: str) -> SlayerDataset:
        return pub.model_copy(update={"relationships": [DatasetRelationship(to=target, from_columns=["id"], to_columns=["id"])]})

    hidden = await outcome(save(fin, joined_to("hr"), saver=saver))
    missing = await outcome(save(fin, joined_to("nosuch"), saver=saver))
    assert hidden[0] != "ok"
    assert hidden[0] != HiddenContentConflictError.__name__
    assert (hidden[0], hidden[1].replace("hr", "X")) == (missing[0], missing[1].replace("nosuch", "X"))
    assert await store.storage.get_dataset("pub", data_source=DS) == before


@pytest.mark.parametrize("saver", SAVERS)
@pytest.mark.parametrize("unwrapped", [True, False], ids=["unwrapped", "bypass"])
async def test_editors_still_save_dangling_joins(store: AccessStore, saver: str, unwrapped: bool) -> None:
    pub = await must_get(store.storage, "pub")
    dangling = pub.model_copy(update={"relationships": [DatasetRelationship(to="nosuch", from_columns=["id"], to_columns=["id"])]})
    target = store.storage if unwrapped else view(store, bypass=True)
    if saver == "storage":
        await target.save_dataset(dangling)
    else:
        engine = SlayerQueryEngine(storage=target)
        try:
            await engine.save_dataset(dangling)
        finally:
            engine.close()
    assert [j.to for j in (await must_get(store.storage, "pub")).relationships] == ["nosuch"]


@pytest.mark.parametrize("saver", SAVERS)
class TestAccessTags:
    async def test_retag_is_refused(self, store: AccessStore, saver: str) -> None:
        fin = view(store, "fin")
        model = await must_get(fin, "fin")
        for tags in (["fin", "hr"], []):
            retagged = model.model_copy(update={"access_tags": tags})
            with pytest.raises(AccessTagsEditError):
                await save(fin, retagged, saver=saver)
        assert (await must_get(store.storage, "fin")).access_tags == ["fin"]

    async def test_access_tags_error_comes_first(self, store: AccessStore, saver: str) -> None:
        fin = view(store, "fin")
        model = await must_get(fin, "fin")
        conflicting = _without_key_field(model, model).model_copy(update={"access_tags": ["hr"]})
        with pytest.raises(AccessTagsEditError):
            await save(fin, conflicting, saver=saver)

    async def test_tagged_create_is_refused(self, store: AccessStore, saver: str) -> None:
        fresh = SlayerDataset(name="fresh", sql_table="pub_items", data_source=DS, access_tags=["fin"],
                            fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)])
        fin = view(store, "fin")
        with pytest.raises(AccessTagsEditError):
            await save(fin, fresh, saver=saver)
        assert await store.storage.get_dataset("fresh", data_source=DS) is None

    async def test_tagged_copy_into_another_datasource_is_refused(self, store: AccessStore, saver: str) -> None:
        ledger = SlayerDataset(name="ledger", sql_table="fin_ledger", data_source=DS, access_tags=["fin"],
                             fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)])
        await store.storage.save_dataset(ledger, _validate=False)
        ds = await store.storage.get_datasource(DS)
        assert ds is not None
        await store.storage.save_datasource(ds.model_copy(update={"name": "acme2"}))
        copy = ledger.model_copy(update={"data_source": "acme2"})
        fin = view(store, "fin")
        with pytest.raises(AccessTagsEditError):
            await save(fin, copy, saver=saver)
        assert await store.storage.get_dataset("ledger", data_source="acme2") is None

    async def test_bypass_may_retag(self, store: AccessStore, saver: str) -> None:
        everything = view(store, bypass=True)
        model = await must_get(everything, "pub")
        await save(everything, model.model_copy(update={"access_tags": ["ops"]}), saver=saver)
        assert (await must_get(store.storage, "pub")).access_tags == ["ops"]


class TestDeletes:
    async def test_deleting_hidden_model_is_a_miss(self, store: AccessStore) -> None:
        assert await view(store, "fin").delete_dataset("hr", data_source=DS) is False
        assert await view(store, "fin").delete_dataset("hr") is False
        assert await store.storage.get_dataset("hr", data_source=DS) is not None

    async def test_deleting_hidden_memory_is_not_found(self, store: AccessStore) -> None:
        fin = view(store, "fin")
        with pytest.raises(MemoryNotFoundError):
            await fin.delete_memory(HR_ONLY_MEMORY)
        assert await store.storage.get_memory_row(HR_ONLY_MEMORY) is not None

    async def test_deleting_visible_model_cascades_over_the_full_store(self, store: AccessStore) -> None:
        assert await view(store, "fin").delete_dataset("fin", data_source=DS) is True
        mixed = await store.storage.get_memory(MIXED_MEMORY)
        assert mixed.entities == [f"{DS}.hr"]
        assert mixed.query is not None
        rows = await store.storage.list_embeddings(embedding_model_name=embedding_client.current_model())
        assert not any(r.canonical_id.startswith(f"{DS}.fin") for r in rows)

    async def test_deleting_datasource_cascades_over_the_full_store(self, store: AccessStore) -> None:
        assert await view(store, "fin").delete_datasource(DS) is True
        assert (await store.storage.get_memory(HR_ONLY_MEMORY)).entities == []
        rows = await store.storage.list_embeddings(embedding_model_name=embedding_client.current_model())
        assert not any(r.canonical_id == DS or r.canonical_id.startswith(f"{DS}.") for r in rows)

    async def test_deleting_visible_memory_strips_it_from_hidden_memories(self, store: AccessStore) -> None:
        await store.storage.save_memory(id="hrref", learning="see the ledger note",
                                        entities=[f"{DS}.hr", f"memory:{FIN_MEMORY}"])
        await view(store, "fin").delete_memory(FIN_MEMORY)
        assert (await store.storage.get_memory("hrref")).entities == [f"{DS}.hr"]


class TestMergedMemoryWrites:
    async def test_upsert_keeps_withheld_entities_and_query(self, store: AccessStore) -> None:
        fin = view(store, "fin")
        seen = await fin.get_memory(MIXED_MEMORY)
        await fin.save_memory(id=MIXED_MEMORY, learning="Updated ledger note", entities=seen.entities, query=seen.query)
        stored = await store.storage.get_memory(MIXED_MEMORY)
        assert stored.learning == "Updated ledger note"
        assert set(stored.entities) == {f"{DS}.hr", f"{DS}.fin"}
        assert stored.query is not None

    async def test_entity_cleanup_keeps_withheld_parts(self, store: AccessStore) -> None:
        assert await view(store, "fin").strip_dangling_entities_from_memories(canonical_id=f"{DS}.fin") >= 1
        stored = await store.storage.get_memory(MIXED_MEMORY)
        assert stored.entities == [f"{DS}.hr"]
        assert stored.query is not None

    async def test_upsert_on_hidden_id_is_refused(self, store: AccessStore) -> None:
        fin = view(store, "fin")
        with pytest.raises(HiddenContentConflictError) as excinfo:
            await fin.save_memory(id=HR_ONLY_MEMORY, learning="overwrite", entities=[])
        assert foreign_leaks(str(excinfo.value), own="hr") == []
        assert (await store.storage.get_memory(HR_ONLY_MEMORY)).learning != "overwrite"


class TestEmbeddingWrites:
    def row(self, canonical_id: str, kind: EntityKind = "dataset") -> Embedding:
        return Embedding(canonical_id=canonical_id, embedding_model_name=embedding_client.current_model(),
                         entity_kind=kind, content_hash="new", embedding=[0.0, 1.0])

    @pytest.mark.parametrize(("canonical_id", "kind"), [
        (f"{DS}.hr", "model"), (f"{DS}.hr.dept", "column"), (f"memory:{HR_ONLY_MEMORY}", "memory"),
    ])
    async def test_write_for_hidden_id_is_refused(self, store: AccessStore, canonical_id: str, kind: EntityKind) -> None:
        fin = view(store, "fin")
        row = self.row(canonical_id, kind)
        rows = [self.row(f"{DS}.fin"), self.row(canonical_id, kind)]
        with pytest.raises(HiddenContentConflictError):
            await fin.save_embedding(row)
        with pytest.raises(HiddenContentConflictError):
            await fin.save_embeddings(rows)
        stored = await store.storage.get_embedding(canonical_id=canonical_id, embedding_model_name=embedding_client.current_model())
        assert stored is not None
        assert stored.content_hash != "new"

    async def test_prefix_delete_over_hidden_rows_is_refused(self, store: AccessStore) -> None:
        fin = view(store, "fin")
        with pytest.raises(HiddenContentConflictError):
            await fin.delete_embeddings_for_canonical(canonical_id_prefix=DS)
        name = embedding_client.current_model()
        assert await store.storage.get_embedding(canonical_id=f"{DS}.hr", embedding_model_name=name) is not None
        assert await store.storage.get_embedding(canonical_id=f"{DS}.fin", embedding_model_name=name) is not None

    async def test_prefix_delete_of_a_visible_subtree_lands(self, store: AccessStore) -> None:
        assert await view(store, "fin").delete_embeddings_for_canonical(canonical_id_prefix=f"{DS}.fin") == 2
        name = embedding_client.current_model()
        assert await store.storage.get_embedding(canonical_id=f"{DS}.fin.amount", embedding_model_name=name) is None

    async def test_write_for_visible_id_lands(self, store: AccessStore) -> None:
        await view(store, "fin").save_embedding(self.row(f"{DS}.fin"))
        stored = await store.storage.get_embedding(canonical_id=f"{DS}.fin", embedding_model_name=embedding_client.current_model())
        assert stored is not None
        assert stored.content_hash == "new"


class TestMcpEdits:
    async def call(self, storage: AccessFilteredStorage, **arguments) -> str:
        return await mcp_text(storage, "edit_dataset", **arguments)

    async def test_editing_hidden_model_reads_like_missing(self, store: AccessStore) -> None:
        fin = view(store, "fin")
        hidden = await self.call(fin, dataset_name="hr", description="x")
        missing = await self.call(fin, dataset_name="nosuch", description="x")
        assert hidden.replace("hr", "X") == missing.replace("nosuch", "X")
        assert (await must_get(store.storage, "hr")).description != "x"

    async def test_moving_model_with_pruned_join_is_refused(self, store: AccessStore) -> None:
        await store.storage.save_datasource(DatasourceConfig(name="acme2", type=store.dialect, database=store.db_path))
        before = await store.storage.get_dataset("pub_link", data_source=DS)
        text = await self.call(view(store, "fin"), dataset_name="pub_link", data_source=DS, new_data_source="acme2")
        assert "conflict" in text.lower()
        assert foreign_leaks(text) == []
        assert await store.storage.get_dataset("pub_link", data_source=DS) == before
        assert await store.storage.get_dataset("pub_link", data_source="acme2") is None


# --------------------------------------------------------------------------- #
# A model stored as a model document plus dataset documents
# --------------------------------------------------------------------------- #
SHOP = "shop"


async def _split_model(kind: str, base: Path) -> tuple[StorageBackend, AccessFilteredStorage]:
    """Datasource model ``shop`` holding visible ``orders`` and ``salaries``, hidden from a caller with no tags."""
    inner = await store_with_datasource(kind, base, data_source=SHOP)
    await inner.save_dataset(table_dataset("orders", data_source=SHOP, fields=["id", "staff_id"]), _validate=False)
    await inner.save_dataset(table_dataset("salaries", data_source=SHOP, access_tags=["hr"]), _validate=False)
    return inner, AccessFilteredStorage(inner, tags=frozenset(), bypass=False)


def _orders_only() -> dict:
    return {"version": "0.3.0.dev0", "name": SHOP, "datasets": [
        {"name": "orders", "source": "orders", "description": "replaced",
         "fields": [{"name": "id", "expression": {"sql": "id"}}]}]}


@pytest.mark.parametrize("kind", STORAGES)
class TestSplitModel:
    async def test_the_text_names_no_hidden_dataset(self, tmp_path: Path, kind: str) -> None:
        inner, restricted = await _split_model(kind, tmp_path)
        full = await inner.get_semantic_model_text(SHOP, data_source=SHOP)
        text = await restricted.get_semantic_model_text(SHOP, data_source=SHOP)
        assert full is not None
        assert "salaries" in full
        assert text is not None
        assert "orders" in text
        assert "salaries" not in text
        found = await restricted.semantic_model_document(SHOP, data_source=SHOP)
        assert found is not None
        assert "salaries" not in found[0]

    async def test_a_replacement_keeps_the_hidden_datasets(self, tmp_path: Path, kind: str) -> None:
        inner, restricted = await _split_model(kind, tmp_path)
        await restricted.store_split_model(data_source=SHOP, document=_orders_only())
        assert sorted(await inner.list_datasets(data_source=SHOP)) == ["orders", "salaries"]
        orders = await inner.get_dataset("orders", data_source=SHOP)
        assert orders is not None
        assert orders.description == "replaced"

    async def test_saving_the_text_read_keeps_the_hidden_datasets(self, tmp_path: Path, kind: str) -> None:
        inner, restricted = await _split_model(kind, tmp_path)
        text = await restricted.get_semantic_model_text(SHOP, data_source=SHOP)
        assert text is not None
        await restricted.save_semantic_model_text(data_source=SHOP, name=SHOP, text=text)
        assert sorted(await inner.list_datasets(data_source=SHOP)) == ["orders", "salaries"]

    async def test_deleting_a_model_holding_a_hidden_dataset_is_refused(self, tmp_path: Path, kind: str) -> None:
        inner, restricted = await _split_model(kind, tmp_path)
        with pytest.raises(HiddenContentConflictError):
            await restricted.delete_semantic_model(SHOP, data_source=SHOP)
        assert sorted(await inner.list_datasets(data_source=SHOP)) == ["orders", "salaries"]

    async def test_a_document_naming_a_hidden_dataset_document_is_refused(self, tmp_path: Path, kind: str) -> None:
        inner, restricted = await _split_model(kind, tmp_path)
        full = await inner.get_semantic_model_text(SHOP, data_source=SHOP)
        assert full is not None
        with pytest.raises(HiddenContentConflictError):
            await restricted.save_semantic_model_text(data_source=SHOP, name=SHOP, text=full)


@pytest.mark.parametrize("kind", STORAGES)
async def test_ignored_entities_name_no_hidden_dataset(tmp_path: Path, kind: str) -> None:
    inner = await store_with_datasource(kind, tmp_path, data_source=SHOP)
    fields = [{"name": "id", "expression": {"sql": "id"}}, {"name": "__slayer_ab", "expression": {"sql": "id"}}]
    await inner.save_semantic_model_text(data_source=SHOP, name="staff", text=yaml.safe_dump({
        "version": "0.3.0.dev0", "name": "staff", "datasets": [
            {"name": "orders", "source": "orders", "fields": fields},
            {"name": "salaries", "source": "salaries", "fields": fields}]}))
    salaries = await inner.get_dataset("salaries", data_source=SHOP)
    assert salaries is not None
    await inner.save_dataset(salaries.model_copy(update={"access_tags": ["hr"]}), _validate=False)
    full = await inner.ignored_entities(SHOP)
    assert any("salaries" in m for m in full), full
    seen = await AccessFilteredStorage(inner, tags=frozenset(), bypass=False).ignored_entities(SHOP)
    assert any("orders" in m for m in seen), seen
    assert not any("salaries" in m for m in seen), seen
