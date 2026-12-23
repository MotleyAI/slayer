"""A store opened read-only refuses every write with ``ReadOnlyStorageError``, directly, through every view and in every
cascade, and persists nothing."""

from __future__ import annotations

import inspect
import re
from collections.abc import Awaitable, Callable, Generator
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.deprecation import DeprecatedInputFutureWarning
from slayer.core.errors import ReadOnlyStorageError
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.database.client import SqlClient
from slayer.embeddings.models import Embedding
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.memories.models import Memory
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import _STORAGE_REGISTRY, StorageBackend, register_storage, resolve_storage
from slayer.storage.engine_view import EngineStorage
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import dataset, document_text, field
from tests._dev2474_fixtures import concept, ontology_text, order_mapping
from tests._read_only_storage_fixtures import (
    DS,
    KINDS,
    MEMORY_ID,
    changed,
    read_only,
    seed_store,
    snapshot,
    store_root,
    unsampled_customers,
    writable,
)

Write = Callable[[StorageBackend], Awaitable[Any]]


def _embedding(canonical_id: str = f"{DS}.orders") -> Embedding:
    return Embedding(canonical_id=canonical_id, embedding_model_name="probe-model", entity_kind="dataset",
                     content_hash="h", embedding=[0.1, 0.2])


def _new_model(name: str, dataset_name: str) -> str:
    return document_text(name=name, datasets=[
        dataset(dataset_name, source="products", fields=[field("product_id", datatype="Integer")]),
    ])


async def _store_upgraded_model(storage: StorageBackend) -> Any:
    found = await storage.semantic_model_document("catalog", DS)
    assert found is not None
    _, read = found
    return await storage.store_upgraded_model("catalog", data_source=DS, read=read,
                                              upgraded={**read, "description": "upgraded"})


async def _save_dataset_extensions(storage: StorageBackend) -> Any:
    products = await storage.get_dataset("products", DS)
    assert products is not None
    return await storage.save_dataset_extensions(products.model_copy(update={"description": "extended"}))


async def _resave_datasource(storage: StorageBackend) -> Any:
    config = await storage.get_datasource(DS)
    assert config is not None
    return await storage.save_datasource(config.model_copy(update={"description": "resaved"}))


def _changed_customers() -> SlayerDataset:
    return unsampled_customers().model_copy(update={"description": "changed"})


async def _save_datasets(storage: StorageBackend) -> Any:
    failures = await storage.save_datasets([_changed_customers()])
    for failure in failures:  # a batch reports each dataset's failure instead of raising it
        raise failure.error
    return failures


#: Every public write of the storage interface, with arguments that write on a writable copy of the seeded store.
PUBLIC_WRITES: dict[str, Write] = {
    "save_dataset": lambda s: s.save_dataset(_changed_customers()),
    "save_datasets": _save_datasets,
    "delete_dataset": lambda s: s.delete_dataset("customer_totals", data_source=DS),
    "save_dataset_extensions": _save_dataset_extensions,
    "save_datasource": _resave_datasource,
    "delete_datasource": lambda s: s.delete_datasource(DS),
    "set_datasource_priority": lambda s: s.set_datasource_priority([DS]),
    "update_field_sampled": lambda s: s.update_field_sampled(
        data_source=DS, dataset_name="customers", field_name="name", sampled="Ann, Bob",
        sampled_values=["Ann", "Bob"], distinct_count=2),
    "save_semantic_model_text": lambda s: s.save_semantic_model_text(
        data_source=DS, name="added", text=_new_model("added", "widgets")),
    "create_semantic_model": lambda s: s.create_semantic_model(
        data_source=DS, name="created", content=_new_model("created", "gadgets")),
    "adopt_semantic_model": lambda s: s.adopt_semantic_model(
        data_source=DS, name="adopted", text=_new_model("adopted", "gizmos"), replacing=[]),
    "store_split_model": lambda s: s.store_split_model(
        data_source=DS, document=yaml.safe_load(_new_model("split", "doohickeys"))),
    "store_upgraded_model": _store_upgraded_model,
    "edit_semantic_model": lambda s: s.edit_semantic_model("catalog", data_source=DS, description="edited"),
    "delete_semantic_model": lambda s: s.delete_semantic_model("catalog", data_source=DS),
    "save_ontology_text": lambda s: s.save_ontology_text(name="extra",
                                                         text=ontology_text(concept("Thing"), name="extra")),
    "edit_ontology": lambda s: s.edit_ontology("spare", description="edited"),
    "delete_ontology": lambda s: s.delete_ontology("spare"),
    "save_ontology_mapping_text": lambda s: s.save_ontology_mapping_text(
        data_source=DS, name="shop_mapping", text=order_mapping(semantic_model=DS)),
    "edit_ontology_mapping": lambda s: s.edit_ontology_mapping("shop_mapping", data_source=DS, description="edited"),
    "delete_ontology_mapping": lambda s: s.delete_ontology_mapping("shop_mapping", DS),
    "save_memory": lambda s: s.save_memory(learning="new", entities=[], id="kb.new"),
    "delete_memory": lambda s: s.delete_memory(MEMORY_ID),
    "strip_dangling_entities_from_memories": lambda s: s.strip_dangling_entities_from_memories(
        canonical_id=f"{DS}.orders.amount"),
    "save_embedding": lambda s: s.save_embedding(_embedding()),
    "save_embeddings": lambda s: s.save_embeddings([_embedding(), _embedding(f"{DS}.customers")]),
    "replace_embeddings": lambda s: s.replace_embeddings(rows=[_embedding()], delete=[]),
}

#: The write hooks every write reaches, each refused before it reads its arguments.
PRIMITIVES = (
    "_save_dataset_impl", "_delete_dataset_row", "_save_datasource_impl", "_delete_datasource_row",
    "_set_datasource_priority_raw", "_save_memory_row", "_delete_memory_row", "_next_memory_seq",
    "_save_semantic_model_text_impl", "_delete_semantic_model_row", "_patch_semantic_model_text",
    "_save_ontology_text_impl", "_delete_ontology_row", "_save_ontology_mapping_text_impl",
    "_delete_ontology_mapping_row", "_write_folder", "_complete_pending", "_write_raw_dataset_dict",
    "_write_raw_datasource_dict", "_write_raw_memory_dict", "_write_raw_if_unchanged",
    "_write_ontology_text_if_unchanged", "update_field_sampled", "save_embedding", "save_embeddings", "delete_embeddings_for_canonical",
    "replace_embeddings",
)

#: Write-named members that are not write primitives: each runs only inside a guarded primitive or public write, or
#: under a writable open, or persists nothing.
NOT_PRIMITIVES = frozenset({
    # composites of the public writes, reaching storage only through a primitive
    "_save_dataset", "_save_in_turn", "_save_run", "_write_document_dataset", "_write_folder_dataset", "_edit_folder",
    "_adopt_into_folder", "_store_semantic_model_text", "_drop_document", "_drop_inbound_relationships",
    "_delete_document_dataset", "_move_into", "_create_from_content", "_create_from_datasets", "_edit_stored_model",
    "_write_documents", "_store_document_upgrades", "_strip_dropped_metrics",
    # deprecated twins of public writes
    "save_model", "delete_model", "update_column_sampled",
    # validation, load-time upgrades and in-memory bookkeeping
    "validate_for_save", "_validated_for_save", "_apply_refinement_or_raise", "_migrate_and_refine_on_load",
    "_forget_granularity_renames", "_forget_raw", "_unmark", "_with_stored_rename_records", "_write_pending",
    # backend bodies below a primitive, or run by a writable open
    "_ensure_folder", "_perform", "_complete_journal", "_record", "_remove", "_init_db", "_migrate_memories_to_text_pk",
    "_save_dataset_sync", "_delete_dataset_sync", "_save_datasource_sync", "_delete_datasource_sync",
    "_set_priority_sync", "_save_memory_sync", "_save_memory_atomic_sync", "_delete_memory_sync",
    "_next_memory_seq_sync", "_next_memory_seq_sync_from_conn", "_update_field_sampled_sync", "_update_sync",
    "_write_sync", "_write_folder_sync", "_write_if_unchanged_sync",
})

_WRITE_NAME = re.compile(
    r"(^|_)(save|write|delete|set|update|store|adopt|edit|create|drop|forget|strip|upsert|insert|put|rename|remove|"
    r"replace|clear|complete|record|perform|migrate|move|patch|ensure|init|next|unmark|apply|seed|refresh)(_|$)"
)


def _write_named_members() -> set[str]:
    """Every write-named function the bundled backends define or inherit from SLayer's storage classes."""
    names: set[str] = set()
    for backend in (YAMLStorage, SQLiteStorage):
        for cls in backend.__mro__:
            if not cls.__module__.startswith("slayer.storage"):
                continue
            for name, member in vars(cls).items():
                if not name.startswith("__") and _WRITE_NAME.search(name) and (
                        callable(member) or isinstance(member, staticmethod | classmethod)):
                    names.add(name)
    return names


def _dummy_call(method: Any) -> Any:
    """``method`` called with a placeholder for each parameter."""
    params = [p for p in inspect.signature(method).parameters.values()
              if p.kind not in (p.VAR_POSITIONAL, p.VAR_KEYWORD) and p.default is p.empty]
    positional = [object() for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
    keyword = {p.name: object() for p in params if p.kind is p.KEYWORD_ONLY}
    return method(*positional, **keyword)


def _no_client(datasource: DatasourceConfig) -> SqlClient:
    raise AssertionError(f"no client expected for {datasource.name!r}")


Views = Callable[[StorageBackend], StorageBackend]
VIEWS: dict[str, Views] = {
    "direct": lambda s: s,
    "engine": lambda s: EngineStorage(s, client_source=_no_client),
    "access_filtered": lambda s: AccessFilteredStorage(s, tags=frozenset(), bypass=True),
}


@pytest.fixture(params=KINDS)
def kind(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def seeded(tmp_path: Path, kind: str) -> Path:
    return await seed_store(kind, tmp_path)


# --------------------------------------------------------------------------- #
# The error
# --------------------------------------------------------------------------- #
def test_refusal_is_not_a_validation_error() -> None:
    assert not issubclass(ReadOnlyStorageError, ValueError)


# --------------------------------------------------------------------------- #
# Every write is refused
# --------------------------------------------------------------------------- #
class TestEnumeration:
    def test_every_write_named_member_is_classified(self) -> None:
        """A write member added without a guard (or a classification here) fails this test."""
        classified = set(PUBLIC_WRITES) | set(PRIMITIVES) | NOT_PRIMITIVES
        assert _write_named_members() - classified == set()

    def test_classifications_are_disjoint_and_current(self) -> None:
        members = _write_named_members()
        assert not set(PRIMITIVES) & NOT_PRIMITIVES
        assert not set(PUBLIC_WRITES) & NOT_PRIMITIVES
        assert (set(PUBLIC_WRITES) | set(PRIMITIVES) | NOT_PRIMITIVES) - members == set()

    @pytest.mark.parametrize("name", sorted(PUBLIC_WRITES))
    async def test_each_public_write_writes_on_a_writable_store(self, tmp_path: Path, kind: str, name: str) -> None:
        """The arguments of ``PUBLIC_WRITES`` really write, so a refusal below is the guard's."""
        path = await seed_store(kind, tmp_path)
        before = snapshot(store_root(kind, tmp_path))
        await PUBLIC_WRITES[name](writable(kind, path))
        assert changed(before, snapshot(store_root(kind, tmp_path))) != []


class TestRefusals:
    @pytest.mark.parametrize("view", sorted(VIEWS))
    @pytest.mark.parametrize("name", sorted(PUBLIC_WRITES))
    async def test_public_write_is_refused(self, tmp_path: Path, kind: str, seeded: Path, view: str,
                                           name: str) -> None:
        before = snapshot(store_root(kind, tmp_path))
        storage = VIEWS[view](read_only(kind, seeded))
        with pytest.raises(ReadOnlyStorageError) as raised:
            await PUBLIC_WRITES[name](storage)
        assert str(seeded) in str(raised.value)
        assert changed(before, snapshot(store_root(kind, tmp_path))) == []

    @pytest.mark.parametrize("name", PRIMITIVES)
    async def test_primitive_is_refused_before_its_arguments(self, tmp_path: Path, kind: str, seeded: Path,
                                                             name: str) -> None:
        before = snapshot(store_root(kind, tmp_path))
        primitive = getattr(read_only(kind, seeded), name)
        with pytest.raises(ReadOnlyStorageError):
            await _dummy_call(primitive)
        assert changed(before, snapshot(store_root(kind, tmp_path))) == []

    async def test_cascading_datasource_delete_through_a_filtered_view(self, tmp_path: Path, kind: str,
                                                                       seeded: Path) -> None:
        await writable(kind, seeded).save_embedding(_embedding())
        before = snapshot(store_root(kind, tmp_path))
        storage = read_only(kind, seeded)
        mapped = await storage.list_ontology_mappings(DS)
        memory = await storage.get_memory(MEMORY_ID)
        view = AccessFilteredStorage(storage, tags=frozenset(), bypass=False)
        with pytest.raises(ReadOnlyStorageError):
            await view.delete_datasource(DS)
        again = read_only(kind, seeded)
        assert await again.get_datasource(DS) is not None
        assert await again.list_ontology_mappings(DS) == mapped
        assert (await again.get_memory(MEMORY_ID)).entities == memory.entities
        assert await again.get_embedding(canonical_id=f"{DS}.orders", embedding_model_name="probe-model") is not None
        assert changed(before, snapshot(store_root(kind, tmp_path))) == []

    async def test_refusal_through_an_engine(self, kind: str, seeded: Path) -> None:
        engine = SlayerQueryEngine(storage=read_only(kind, seeded))
        changed_customers = _changed_customers()
        try:
            with pytest.raises(ReadOnlyStorageError):
                await engine.save_dataset(changed_customers)
        finally:
            await engine.aclose()
            engine.close()

    async def test_reads_still_answer(self, tmp_path: Path, kind: str, seeded: Path) -> None:
        before = snapshot(store_root(kind, tmp_path))
        storage = read_only(kind, seeded)
        for view in VIEWS.values():
            seen = view(storage)
            assert await seen.list_datasources() == [DS]
            assert await seen.get_dataset("orders", DS) is not None
            assert isinstance(await seen.get_memory(MEMORY_ID), Memory)
            assert await seen.get_semantic_model_text("catalog", DS) is not None
        assert changed(before, snapshot(store_root(kind, tmp_path))) == []


# --------------------------------------------------------------------------- #
# Writes a backend reaches without the bundled classes
# --------------------------------------------------------------------------- #
#: The pre-2.0 spellings of write operations a 1.x backend may still override.
LEGACY_WRITES = ("save_model", "delete_model", "update_column_sampled", "_save_model_impl", "_delete_model_row")


def _marker(base_dir: str) -> Path:
    return Path(base_dir) / "legacy-write"


def _legacy_backend(name: str) -> type[YAMLStorage]:
    """A YAML backend whose 1.x override ``name`` writes a marker file."""

    async def write(self: YAMLStorage, *_args: Any, **_kwargs: Any) -> None:
        _marker(self.base_dir).write_text("written")

    with pytest.warns(DeprecatedInputFutureWarning):
        return type("Legacy1xYAML", (YAMLStorage,), {name: write})


@pytest.mark.parametrize("name", LEGACY_WRITES)
async def test_a_legacy_write_override_is_refused(tmp_path: Path, name: str) -> None:
    seeded = await seed_store("yaml", tmp_path)
    store = _legacy_backend(name)(base_dir=str(seeded), read_only=True)
    method = getattr(store, name)
    with pytest.raises(ReadOnlyStorageError):
        await method()
    assert not _marker(str(seeded)).exists()


@pytest.fixture
def registered_view(tmp_path: Path) -> Generator[str]:
    """``rofilter://`` resolves to an access-filtered view over a writable YAML store."""
    register_storage("rofilter", lambda rest: AccessFilteredStorage(writable("yaml", Path(rest)), tags=frozenset(),
                                                                    bypass=True))
    try:
        yield "rofilter://"
    finally:
        _STORAGE_REGISTRY.pop("rofilter", None)


async def test_a_registered_view_opened_read_only_refuses_writes(tmp_path: Path, registered_view: str) -> None:
    seeded = await seed_store("yaml", tmp_path)
    before = snapshot(store_root("yaml", tmp_path))
    storage = resolve_storage(f"{registered_view}{seeded}", read_only=True)
    with pytest.raises(ReadOnlyStorageError):
        await storage.set_datasource_priority([DS])
    assert changed(before, snapshot(store_root("yaml", tmp_path))) == []
