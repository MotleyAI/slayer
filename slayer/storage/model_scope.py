"""A read-only view of a store as one semantic model reads it, for answering a query over that model alone."""

from __future__ import annotations

import json
from collections.abc import Hashable, Iterable

from slayer.core.models import SlayerDataset
from slayer.core.semantic_model import ModelScopedMetric
from slayer.engine.dataset_reads import Identity
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures


class ModelScopedStorage(AccessFilteredStorage):
    """``backend`` with every dataset but model ``model``'s ``datasets`` of ``data_source`` read as deleted, and every
    other model's metrics absent; it never writes or closes ``backend``."""

    def __init__(self, backend: StorageBackend, *, data_source: str, model: str, datasets: Iterable[str]) -> None:
        super().__init__(backend, tags=(), bypass=False)
        self._model = model
        self._members = frozenset((data_source, name) for name in datasets)

    def _admits(self, identity: Identity, dataset: SlayerDataset) -> bool:  # noqa: ARG002 — the hook's signature
        return identity in self._members

    async def list_model_scoped_metrics(self, data_source: str) -> list[ModelScopedMetric]:
        return [m for m in await super().list_model_scoped_metrics(data_source) if m.semantic_model == self._model]

    async def graph_fingerprint(self) -> str | None:
        fingerprint = await self._inner.graph_fingerprint()
        return None if fingerprint is None else json.dumps([fingerprint, self._model, sorted(self._members)])

    async def cache_identity(self) -> Hashable:
        return (await self._inner.cache_identity(), self._model, self._members)

    async def aclose(self) -> None:
        """No-op: the backend outlives the view."""

    async def save_dataset(
        self, dataset: SlayerDataset, *, _validate: bool = True, failures: DocumentLoadFailures | None = None,
    ) -> None:
        raise PermissionError(f"a model's view is read-only: cannot save {dataset.name!r}")

    async def _save_dataset_impl(self, dataset: SlayerDataset) -> None:
        raise PermissionError(f"a model's view is read-only: cannot save {dataset.name!r}")
