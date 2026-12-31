"""Queries through composite datasets: references checked against each composite's boundary and respelled onto its
reading, and the store as a query reads it, every composite its reading (``queries/composite-datasets``)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from slayer.core.composite import Resolution, is_composite, is_copy, resolve
from slayer.core.errors import AmbiguousDatasetError, CompositeBoundaryError, UnresolvedCompositeError
from slayer.core.minting import may_be_minted
from slayer.core.models import SlayerDataset
from slayer.core.query import JoinedRelation, SetQuery, SlayerQuery
from slayer.core.syntax import DottedRef, Ref, parse_expr, respell_references, variable_names
from slayer.core.time_spine import TIME_SPINE_DATASET
from slayer.core.written import Written, WrittenSpellings
from slayer.engine.composite_reading import own_field_expressions, reduced, under, written_casts, written_list_casts
from slayer.engine.statement_loads import statement_load
from slayer.sql.dialects import dialect_for_ds_type
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures

Entry = SlayerQuery | SetQuery
_ITEMS = (("dimensions", "field"), ("time_dimensions", "field"), ("metrics", "metric"))
#: Two composites default one variable differently: neither default holds.
_CLASH = object()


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
        """A name several datasources hold is the engine's to scope, unless one is a composite: the respelling cannot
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


class _Respeller:
    """One entry's references through composites: checked, then respelled onto their readings."""

    def __init__(self, store: _Store, *, data_source: str | None, siblings: set[str],
                 trusted: tuple[str, ...] = ()) -> None:
        self.store = store
        self.data_source = data_source
        self.siblings = siblings
        #: The path an own field's expansion was made under: its members are the composite's own to read.
        self.trusted = trusted
        self.population: str | None = None
        self.aliases: dict[str, str] = {}
        self.changed = False
        #: The result keys the entry's items set: a bare name naming one reads it, not the composite.
        self.item_aliases: set[str] = set()
        self.columns: dict[tuple[str, tuple[str, ...], str], tuple[str, tuple[str, ...], str]] = {}
        #: The composites' defaults of the variables their respelled own fields read; ``_CLASH`` where two disagree.
        self.defaults: dict[str, Any] = {}

    def default(self, defaults: Mapping[str, Any]) -> None:
        for name, value in defaults.items():
            self.defaults[name] = value if self.defaults.get(name, value) == value else _CLASH

    async def text(self, text: str) -> str:
        found: dict[int, Any] = {}
        nodes: list[Any] = []

        def collect(node: Any) -> Any:
            nodes.append(node)
            return None
        try:
            respell_references(text, respell=collect)
        except ValueError:  # a template not yet bound, or text that does not parse: binding reports it
            return text
        for node in nodes:
            new = await self.reference(node)
            if new is not None:
                found[id(node)] = new
        if not found:
            return text
        self.changed = True
        return respell_references(text, respell=lambda node: found.get(id(node)))

    async def reference(self, node: Any) -> Any:
        if isinstance(node, Ref):
            if self.population is None or node.name in self.siblings or node.name in self.item_aliases:
                return None
            head = await self.store.dataset(self.population, data_source=self.data_source)
            if not is_composite(head):
                return None
            parts: tuple[str, ...] = (self.population, node.name)
        elif isinstance(node, DottedRef):
            parts = node.parts
        else:
            return None
        if parts[0] in self.siblings or parts[0] == TIME_SPINE_DATASET:
            return None
        head_name = self.aliases.get(parts[0], parts[0])
        dataset = await self.store.dataset(head_name, data_source=self.data_source)
        if dataset is None:
            return None
        return await self.walk(dataset, parts=parts, at=1)

    async def walk(self, dataset: SlayerDataset, *, parts: tuple[str, ...], at: int) -> Any:
        """``parts`` read from ``dataset`` at segment ``at``: its respelling, ``None`` when unchanged."""
        while at < len(parts):
            if is_composite(dataset):
                return await self.composite(dataset, parts=parts, at=at)
            if at == len(parts) - 1:
                return None
            segment = parts[at]
            edge = next((r for r in dataset.relationships if (r.name or r.to) == segment or r.to == segment), None)
            if edge is None:
                return None
            target = await self.store.dataset(edge.to, data_source=dataset.data_source)
            if target is None:
                return None
            dataset, at = target, at + 1
        return None

    async def composite(self, dataset: SlayerDataset, *, parts: tuple[str, ...], at: int) -> Any:
        resolution = await self.store.resolution(dataset)
        if resolution.problems:
            raise UnresolvedCompositeError(composite=dataset.name, problems=resolution.problems)
        prefix, rest = parts[:at], parts[at:]
        place = ".".join(prefix)
        segment = rest[0]
        if segment == "*":
            return None
        name = resolution.name(segment)
        if name is None:
            raise self.boundary(dataset.name, place, segment, resolution.reachable())
        if name.kind == "member":
            return await self.through_member(dataset, resolution=resolution, parts=parts, at=at)
        if name.kind == "shared" and name.target is not None and len(rest) > 1:
            return await self.through_shared(dataset, target_name=name.target, parts=parts, at=at)
        if name.kind == "relationship":
            target = await self.store.dataset(name.target or "", data_source=dataset.data_source)
            return None if target is None else await self.walk(target, parts=parts, at=at + 1)
        if len(rest) > 1:
            raise self.boundary(dataset.name, f"{place}.{segment}", rest[1], [])
        if name.kind in ("field", "flat_field"):
            return await self.own_field(dataset, resolution=resolution, prefix=prefix, segment=segment)
        return None

    async def through_member(self, dataset: SlayerDataset, *, resolution: Resolution, parts: tuple[str, ...],
                             at: int) -> Any:
        place, rest = ".".join(parts[:at]), parts[at:]
        segment = rest[0]
        member = resolution.member(segment)
        assert member is not None
        if len(rest) == 1:
            return None
        leaf = rest[1]
        inner = member.dataset if member.dataset is not None and is_composite(member.dataset) else None
        if parts[:at + 1] == self.trusted[:at + 1] and len(self.trusted) > at:
            return await self.composite(inner, parts=parts, at=at + 1) if inner is not None else None
        if leaf != "*" and leaf not in member.fields + member.metrics:
            raise self.boundary(dataset.name, f"{place}.{segment}", leaf, [*member.fields, *member.metrics])
        if len(rest) > 2:
            raise self.boundary(dataset.name, f"{place}.{segment}.{leaf}", rest[2], [])
        if inner is not None:
            return await self.composite(inner, parts=parts, at=at + 1)
        return None

    async def through_shared(self, dataset: SlayerDataset, *, target_name: str, parts: tuple[str, ...],
                             at: int) -> Any:
        place, rest = ".".join(parts[:at]), parts[at:]
        target = await self.store.dataset(target_name, data_source=dataset.data_source)
        if target is None:
            return None
        if is_composite(target):
            return await self.composite(target, parts=parts, at=at + 1)
        if len(rest) > 2:
            offered = [f.name for f in target.fields] + [m.name for m in target.metrics if m.name]
            raise self.boundary(dataset.name, f"{place}.{rest[0]}", rest[2] if rest[1] in offered else rest[1],
                                offered)
        return None

    async def own_field(self, dataset: SlayerDataset, *, resolution: Resolution, prefix: tuple[str, ...],
                        segment: str) -> Any:
        """Own field ``segment`` of the composite read at ``prefix``, respelled onto its reading."""
        expression = own_field_expressions(resolution).get(segment)
        if expression is None:
            return None
        text = under(expression, *prefix)
        self.default({n: dataset.query_variables[n] for n in variable_names(text) if n in dataset.query_variables})
        self.columns[(prefix[0], (*prefix[1:],), segment)] = (prefix[0], (*prefix[1:],), segment)
        inner = _Respeller(self.store, data_source=dataset.data_source, siblings=self.siblings, trusted=prefix)
        text = await inner.text(text)
        self.default(inner.defaults)
        parsed = parse_expr(text)
        if isinstance(parsed, DottedRef):
            self.columns[(parsed.parts[0], parsed.parts[1:-1], parsed.parts[-1])] = (
                prefix[0], (*prefix[1:],), segment)
        return parsed

    @staticmethod
    def boundary(composite: str, place: str, segment: str, reachable: Sequence[str]) -> CompositeBoundaryError:
        return CompositeBoundaryError(composite=composite, place=place, segment=segment, reachable=reachable)

    async def entry(self, query: SlayerQuery) -> SlayerQuery:
        await self.enter_population(query.population)
        data = query.model_dump(mode="json", exclude_none=True)
        self.item_aliases = {i["alias"] for key, _ in _ITEMS for i in data.get(key) or []
                             if isinstance(i, dict) and i.get("alias")}
        written = {key: await self.respell_items(data, key=key, field=field) for key, field in _ITEMS}
        await self.respell_clauses(data)
        if not self.changed:
            return query
        out = SlayerQuery.model_validate(data)
        spellings = WrittenSpellings(relations={}, columns=self.columns)
        for key, texts in written.items():
            for item, text in zip(getattr(out, key) or [], texts):
                if text is not None:
                    item._written = Written(text=text, spellings=spellings)
        defaults = {k: v for k, v in self.defaults.items() if v is not _CLASH}
        return out.with_definition_variables({**defaults, **query.definition_variables}) if defaults else out

    async def enter_population(self, population: Any) -> None:
        """Takes the entry's population; a composite one left unresolved fails the read."""
        self.population = population if isinstance(population, str) else None
        if isinstance(population, JoinedRelation):
            self.aliases = {population.alias or population.dataset: population.dataset,
                            **{(j.alias or j.dataset): j.dataset for j in population.joins if j.dataset}}
        if self.population is None:
            return
        dataset = await self.store.dataset(self.population, data_source=self.data_source)
        if dataset is None or not is_composite(dataset):
            return
        resolution = await self.store.resolution(dataset)
        if resolution.problems:
            raise UnresolvedCompositeError(composite=dataset.name, problems=resolution.problems)

    async def respell_items(self, data: dict[str, Any], *, key: str, field: str) -> list[str | None]:
        """Respells ``data[key]``'s items in place; returns each item's written text where respelled."""
        items: list[Any] = []
        texts: list[str | None] = []
        for item in data.get(key) or []:
            text = item if isinstance(item, str) else item[field]
            new = await self.text(text)
            texts.append(text if new != text and (isinstance(item, str) or not item.get("alias")) else None)
            items.append(new if isinstance(item, str) else {**item, field: new})
        if items:
            data[key] = items
        return texts

    async def respell_clauses(self, data: dict[str, Any]) -> None:
        """Respells ``data``'s filters, order and main time dimension in place."""
        if data.get("filters") is not None:
            filters = data["filters"] if isinstance(data["filters"], list) else [data["filters"]]
            data["filters"] = [await self.text(f) for f in filters]
        if data.get("order"):
            data["order"] = [{k: v for k, v in o.items() if k != "raw_expression"} | {
                "field": await self.text(o["field"])} for o in data["order"]]
        if data.get("main_time_dimension"):
            data["main_time_dimension"] = await self.text(data["main_time_dimension"])


async def respelled(entries: Sequence[Any], *, storage: StorageBackend, data_source: str | None) -> list[Any]:
    """``entries`` with each reference through a composite checked against its boundary and respelled onto its
    reading; a composite left unresolved fails the read."""
    store = _Store(storage)
    siblings = {e.name for e in entries if getattr(e, "name", None)}
    out: list[Any] = []
    for entry in entries:
        if not isinstance(entry, SlayerQuery):
            out.append(entry)
            continue
        out.append(await _Respeller(store, data_source=data_source, siblings=siblings - {entry.name or ""}).entry(
            entry))
    return out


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

