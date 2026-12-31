"""Queries through composite datasets: references checked against each composite's boundary, and the store as a
query reads it, every composite its reading (``queries/composite-datasets``)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from slayer.core.composite import Resolution, is_composite, is_copy, resolve
from slayer.core.errors import AmbiguousDatasetError, CompositeBoundaryError, UnresolvedCompositeError
from slayer.core.minting import may_be_minted
from slayer.core.models import SlayerDataset
from slayer.core.query import JoinedRelation, SetQuery, SlayerQuery
from slayer.core.syntax import DottedRef
from slayer.core.time_spine import TIME_SPINE_DATASET
from slayer.engine.composite_reading import reduced, references, written_casts, written_list_casts
from slayer.engine.statement_loads import statement_load
from slayer.sql.dialects import dialect_for_ds_type
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures

Entry = SlayerQuery | SetQuery


class _Store:
    """The datasets of the datasources a query list reads, as stored, with each composite resolved once."""

    def __init__(self, storage: StorageBackend) -> None:
        self.storage = storage
        self.peers: dict[str, dict[str, SlayerDataset]] = {}
        self.resolutions: dict[tuple[str, str], Resolution] = {}
        self.found: dict[tuple[str, str], SlayerDataset | None] = {}

    async def datasets(self, data_source: str) -> dict[str, SlayerDataset]:
        if data_source not in self.peers:
            loaded = DocumentLoadFailures(report=False).skip(
                await statement_load(storage=self.storage, data_source=data_source))
            self.peers[data_source] = {d.name: d for d in loaded}
        return self.peers[data_source]

    async def dataset(self, name: str, *, data_source: str | None) -> SlayerDataset | None:
        """Only a composite loads its datasource's datasets: it resolves against them."""
        key = (data_source or "", name)
        if key not in self.found:
            try:
                found = await self.storage.get_dataset(name, data_source=data_source)
            except AmbiguousDatasetError as error:
                found = await self.ambiguous(name, error=error)
            if found is not None and is_composite(found):
                found = (await self.datasets(found.data_source)).get(found.name, found)
            self.found[key] = found
        return self.found[key]

    async def ambiguous(self, name: str, *, error: AmbiguousDatasetError) -> SlayerDataset | None:
        """A name several datasources hold is the engine's to scope, unless one is a composite: the boundary check cannot
        choose among them."""
        for data_source in error.candidates:
            if is_composite(await self.storage.get_dataset(name, data_source=data_source)):
                raise error
        return None

    async def resolution(self, dataset: SlayerDataset) -> Resolution:
        """The stored composite of ``dataset``'s name resolved: a member's flattened copy resolves as its original."""
        key = (dataset.data_source, dataset.name)
        if key not in self.resolutions:
            peers = await self.datasets(dataset.data_source)
            self.resolutions[key] = resolve(peers.get(dataset.name, dataset), peers=peers)
        return self.resolutions[key]


class _BoundaryCheck:
    """One entry's references through composites, each checked against its composite's boundary."""

    def __init__(self, store: _Store, *, data_source: str | None, siblings: set[str]) -> None:
        self.store = store
        self.data_source = data_source
        self.siblings = siblings
        self.aliases: dict[str, str] = {}

    async def text(self, text: str) -> None:
        for node in references(text):  # a template not yet bound, or text that does not parse: binding reports it
            if isinstance(node, DottedRef):
                await self.reference(node.parts)

    async def reference(self, parts: tuple[str, ...]) -> None:
        if parts[0] in self.siblings or parts[0] == TIME_SPINE_DATASET:
            return
        head_name = self.aliases.get(parts[0], parts[0])
        dataset = await self.store.dataset(head_name, data_source=self.data_source)
        if dataset is not None:
            await self.walk(dataset, parts=parts, at=1)

    async def walk(self, dataset: SlayerDataset, *, parts: tuple[str, ...], at: int) -> None:
        """Checks ``parts`` read from ``dataset`` at segment ``at``."""
        while at < len(parts):
            if is_composite(dataset):
                await self.composite(dataset, parts=parts, at=at)
                return
            if at == len(parts) - 1:
                return
            segment = parts[at]
            edge = next((r for r in dataset.relationships if (r.name or r.to) == segment or r.to == segment), None)
            if edge is None:
                return
            target = await self.store.dataset(edge.to, data_source=dataset.data_source)
            if target is None:
                return
            dataset, at = target, at + 1

    async def composite(self, dataset: SlayerDataset, *, parts: tuple[str, ...], at: int) -> None:
        resolution = await self.store.resolution(dataset)
        if resolution.problems:
            raise UnresolvedCompositeError(composite=dataset.name, problems=resolution.problems)
        prefix, rest = parts[:at], parts[at:]
        place = ".".join(prefix)
        segment = rest[0]
        if segment == "*":
            return
        name = resolution.name(segment)
        if name is None:
            raise self.boundary(dataset.name, place, segment, resolution.reachable())
        if name.kind == "member":
            await self.through_member(dataset, resolution=resolution, parts=parts, at=at)
        elif name.kind == "shared" and name.target is not None and len(rest) > 1:
            await self.through_shared(dataset, target_name=name.target, parts=parts, at=at)
        elif name.kind == "relationship":
            target = await self.store.dataset(name.target or "", data_source=dataset.data_source)
            if target is not None:
                await self.walk(target, parts=parts, at=at + 1)
        elif len(rest) > 1:
            raise self.boundary(dataset.name, f"{place}.{segment}", rest[1], [])

    async def through_member(self, dataset: SlayerDataset, *, resolution: Resolution, parts: tuple[str, ...],
                             at: int) -> None:
        place, rest = ".".join(parts[:at]), parts[at:]
        segment = rest[0]
        member = resolution.member(segment)
        assert member is not None
        if len(rest) == 1:
            return
        leaf = rest[1]
        if leaf != "*" and leaf not in member.fields + member.metrics:
            raise self.boundary(dataset.name, f"{place}.{segment}", leaf, [*member.fields, *member.metrics])
        if len(rest) > 2:
            raise self.boundary(dataset.name, f"{place}.{segment}.{leaf}", rest[2], [])
        if member.dataset is not None and is_composite(member.dataset):
            await self.composite(member.dataset, parts=parts, at=at + 1)

    async def through_shared(self, dataset: SlayerDataset, *, target_name: str, parts: tuple[str, ...],
                             at: int) -> None:
        place, rest = ".".join(parts[:at]), parts[at:]
        target = await self.store.dataset(target_name, data_source=dataset.data_source)
        if target is None:
            return
        if is_composite(target):
            await self.composite(target, parts=parts, at=at + 1)
        elif len(rest) > 2:
            offered = [f.name for f in target.fields] + [m.name for m in target.metrics if m.name]
            raise self.boundary(dataset.name, f"{place}.{rest[0]}", rest[2] if rest[1] in offered else rest[1],
                                offered)

    @staticmethod
    def boundary(composite: str, place: str, segment: str, reachable: Sequence[str]) -> CompositeBoundaryError:
        return CompositeBoundaryError(composite=composite, place=place, segment=segment, reachable=reachable)

    async def entry(self, query: SlayerQuery) -> None:
        await self.enter_population(query.population)
        for text in entry_texts(query):
            await self.text(text)

    async def enter_population(self, population: Any) -> None:
        """Takes the entry's population; a composite one left unresolved fails the read."""
        if isinstance(population, JoinedRelation):
            self.aliases = {population.alias or population.dataset: population.dataset,
                            **{(j.alias or j.dataset): j.dataset for j in population.joins if j.dataset}}
        if not isinstance(population, str):
            return
        dataset = await self.store.dataset(population, data_source=self.data_source)
        if dataset is None or not is_composite(dataset):
            return
        resolution = await self.store.resolution(dataset)
        if resolution.problems:
            raise UnresolvedCompositeError(composite=dataset.name, problems=resolution.problems)


def entry_texts(query: SlayerQuery) -> list[str]:
    """Every text of ``query`` holding references: its items, filters, order and main time dimension."""
    out = [d.field for d in query.dimensions or []]
    out += [t.field for t in query.time_dimensions or []]
    out += [m.metric for m in query.metrics or []]
    out += list(query.filter_conditions)
    out += [o.field for o in query.order or []]
    return [*out, *([query.main_time_dimension] if query.main_time_dimension else [])]


async def checked(entries: Sequence[Any], *, storage: StorageBackend, data_source: str | None) -> list[Any]:
    """``entries``, each reference through a composite checked against its boundary; a composite left unresolved
    fails the read."""
    store = _Store(storage)
    siblings = {e.name for e in entries if getattr(e, "name", None)}
    for entry in entries:
        if isinstance(entry, SlayerQuery):
            await _BoundaryCheck(store, data_source=data_source, siblings=siblings - {entry.name or ""}).entry(entry)
    return list(entries)


class CompositeReadView:
    """``inner`` as a query reads it: each resolved composite as its reading, each member copy by its name; an
    unresolved composite reads as absent. Every other call goes to ``inner``."""

    def __init__(self, inner: StorageBackend) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    @property
    def inner(self) -> StorageBackend:
        return self._inner

    async def _readings(self, data_source: str) -> dict[str, SlayerDataset]:
        loaded, _ = await statement_load(storage=self._inner, data_source=data_source)
        peers = {d.name: d for d in loaded}
        datasource = await self._inner.get_datasource(data_source)
        dialect = dialect_for_ds_type(datasource.type if datasource is not None else None)
        casts, lists = written_casts(dialect), written_list_casts(dialect)
        out: dict[str, SlayerDataset] = {}
        for dataset in loaded:
            if not is_composite(dataset):
                continue
            resolution = resolve(dataset, peers=peers)
            if resolution.problems:
                continue
            for reading in reduced(resolution, peers=peers, casts=casts, lists=lists):
                if out.setdefault(reading.name, reading) != reading:
                    raise ValueError(f"two composites read through one private dataset '{reading.name}'")
        return out

    async def get_dataset(self, name: str, data_source: str | None = None) -> SlayerDataset | None:
        """A stored dataset first; only a name no stored dataset has can be a member's private reading."""
        found = await self._inner.get_dataset(name, data_source=data_source)
        if found is not None:
            return (await self._readings(found.data_source)).get(found.name) if is_composite(found) else found
        if not may_be_minted(name):
            return None
        for ds in [data_source] if data_source else await self._inner.list_datasources():
            reading = (await self._readings(ds)).get(name)
            if is_copy(reading):
                return reading
        return None

    async def load_datasets(self, *, data_source: str | None = None, exclude: str | None = None) -> Any:
        loaded, failures = await statement_load(storage=self._inner, data_source=data_source, exclude=exclude)
        if not any(is_composite(d) for d in loaded):
            return loaded, failures
        sources = sorted({d.data_source for d in loaded if is_composite(d)})
        readings = {(ds, n): r for ds in sources for n, r in (await self._readings(ds)).items()}
        out = [readings[(d.data_source, d.name)] if is_composite(d) else d for d in loaded
               if not is_composite(d) or (d.data_source, d.name) in readings]
        out += [r for r in readings.values() if is_copy(r)]
        return out, failures

    async def list_datasets(self, data_source: str | None = None) -> list[str]:
        return await self._inner.list_datasets(data_source)

