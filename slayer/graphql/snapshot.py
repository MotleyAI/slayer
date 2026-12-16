"""The loaded models as a read-only store, so a schema build plans them on a thread of its own. A read it does not
hold raises rather than answering empty."""

from __future__ import annotations

from typing import Any, NoReturn

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.semantic_model import ModelScopedMetric
from slayer.embeddings.models import Embedding
from slayer.memories.models import Memory
from slayer.ontology.use import StoredUse
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import Loaded


_SEMANTIC_DOCUMENTS = "the semantic model documents"


def _read_only(what: str) -> NoReturn:
    raise RuntimeError(f"a schema build writes nothing: {what}")


def _not_held(what: str) -> NoReturn:
    raise RuntimeError(f"a schema build reads only what it loaded, and it did not load {what}")


class StoredSnapshot(StorageBackend):
    """Datasources, datasets, model-scoped metrics, the datasource priority, ontology names and mappings, and the
    ontology use of each datasource with a concept query, as loaded; every write refused."""

    def __init__(
        self, *, datasources: dict[str, DatasourceConfig], datasets: dict[str, list[SlayerDataset]],
        model_scoped: dict[str, list[ModelScopedMetric]], priority: list[str], ontologies: list[str],
        mappings: list[tuple[str, str]], uses: dict[str, StoredUse],
    ) -> None:
        self._datasources = datasources
        self._datasets = {ds: {d.name: d for d in found} for ds, found in datasets.items()}
        self._model_scoped = model_scoped
        self._priority = priority
        self._ontologies = ontologies
        self._mappings = mappings
        self._uses = uses

    async def _list_all_dataset_identities(self) -> list[tuple[str, str]]:
        return [(ds, name) for ds, found in self._datasets.items() for name in found]

    async def get_dataset(self, name: str, data_source: str | None = None) -> SlayerDataset | None:
        if data_source is not None:
            return self._datasets.get(data_source, {}).get(name)
        identity = await self.resolve_dataset_identity(name)
        return None if identity is None else self._datasets[identity[0]].get(identity[1])

    async def get_datasource(self, name: str) -> DatasourceConfig | None:
        return self._datasources.get(name)

    async def list_datasources(self) -> list[str]:
        return list(self._datasources)

    async def get_datasource_priority(self) -> list[str]:
        return list(self._priority)

    async def list_model_scoped_metrics(self, data_source: str) -> list[ModelScopedMetric]:
        return [m.model_copy(deep=True) for m in self._model_scoped.get(data_source, [])]

    async def list_ontologies(self) -> list[str]:
        return list(self._ontologies)

    async def list_ontology_mappings(self, data_source: str | None = None) -> list[tuple[str, str]]:
        return [m for m in self._mappings if data_source in (None, m[0])]

    async def ontology_use(self, data_source: str) -> StoredUse:
        if data_source not in self._uses:
            _not_held(f"the ontology use of {data_source!r}")
        return self._uses[data_source].model_copy(deep=True)

    async def _document_data_sources(self) -> list[str]:
        return []  # the documents' datasets are held, decomposed, as standalone datasets

    async def _folder_data_sources(self) -> list[str]:
        return []  # as _document_data_sources

    async def _write_pending(self, data_source: str) -> bool:
        _read_only("completing a pending write")

    async def _complete_pending(self, data_source: str) -> None:
        _read_only("completing a pending write")

    async def ignored_entities(self, data_source: str) -> list[str]:
        _not_held("the ignored entities")

    async def _owner_of(self, name: str, *, data_source: str) -> str | None:
        _not_held(_SEMANTIC_DOCUMENTS)

    async def list_semantic_models(self, data_source: str | None = None) -> list[tuple[str, str]]:
        _not_held(_SEMANTIC_DOCUMENTS)

    async def _list_semantic_model_identities(self) -> list[tuple[str, str]]:
        _not_held(_SEMANTIC_DOCUMENTS)

    async def _list_ontology_names(self) -> list[str]:
        _not_held("the ontology documents")

    async def _list_ontology_mapping_identities(self) -> list[tuple[str, str]]:
        _not_held("the mapping documents")

    async def _load_raw_dataset_dict(self, *, name: str, data_source: str) -> dict | None:
        _not_held("the stored dataset documents")

    async def _raw_datasource_dicts(self) -> dict[str, dict]:
        _not_held("the stored datasource documents")

    async def _stored_below(self, data_source: str, version: int) -> bool:
        _not_held("the stored datasource documents")

    async def _raw_memory_dicts(self) -> dict[str, dict]:
        _not_held("the stored memories")

    async def graph_fingerprint(self) -> str | None:
        _not_held("the storage fingerprint")

    async def _save_dataset_impl(self, dataset: SlayerDataset) -> None:
        _read_only("saving a dataset")

    async def _delete_dataset_row(self, *, data_source: str, name: str) -> bool:
        _read_only("deleting a dataset")

    async def update_field_sampled(self, **_: Any) -> None:
        _read_only("recording a field sample")

    async def _save_datasource_impl(self, datasource: DatasourceConfig) -> None:
        _read_only("saving a datasource")

    async def _delete_datasource_row(self, name: str) -> bool:
        _read_only("deleting a datasource")

    async def _set_datasource_priority_raw(self, priority: list[str]) -> None:
        _read_only("setting the datasource priority")

    async def _save_memory_row(self, memory: Memory) -> None:
        _read_only("saving a memory")

    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        _not_held("the memories")

    async def _list_memories_rows(self, *, entities: list[str] | None) -> Loaded[Memory]:
        _not_held("the memories")

    async def _delete_memory_row(self, memory_id: str) -> bool:
        _read_only("deleting a memory")

    async def _next_memory_seq(self) -> str:
        _read_only("allocating a memory id")

    async def save_embedding(self, row: Embedding) -> None:
        _read_only("saving an embedding")

    async def get_embedding(self, *, canonical_id: str, embedding_model_name: str) -> Embedding | None:
        _not_held("the embeddings")

    async def list_embeddings(self, *, embedding_model_name: str) -> list[Embedding]:
        _not_held("the embeddings")

    async def delete_embeddings_for_canonical(self, *, canonical_id_prefix: str) -> int:
        _read_only("deleting embeddings")
