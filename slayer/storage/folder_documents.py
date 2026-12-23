"""Semantic-model documents of a store keeping each datasource's documents in one folder (the stored format): the text
hooks over the folder, and the edits that move datasets between its models."""

from __future__ import annotations

import contextlib
import copy
import itertools
import json
import threading
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

from slayer.core.composite import members_first
from slayer.core import slayer_extension as ext
from slayer.core.errors import ModelResolutionError, OssieDocumentInvalidError, UnreadableDocumentError
from slayer.core.granularity import CustomGranularity
from slayer.core.models import SlayerDataset
from slayer.core.document_text import edit_text
from slayer.core.semantic_model import OSSIE_VERSION, ossie_validity_errors
from slayer.storage.document_mapping import (
    dataset_named, document_payload, validity_errors, with_dataset, with_document_payload,
)
from slayer.storage.semantic_models import checked_document, document_decomposition
from slayer.storage.stored_layout import (
    DATASET_SUFFIX, MODEL_SUFFIX, Folder, FolderWrite, ModelEdit, Resolved, Workspace, applied, classify, file_name,
    file_of, folder_layout, held_dataset_names, iri_of, model_document, parsed_shared, referenced_files, resolve,
    rewritten, shared_model,
)

__all__ = ["BATCH", "Batch", "FileVersion", "FolderDocuments", "Reading", "Snapshot", "StaleBatch", "crossing_owners",
           "dataset_file_patch", "document_text", "merged_document", "move_datasets", "placed_split", "replaced_model",
           "replacement",
           "settle_crossing"]


class FileVersion(BaseModel):
    """A stored document as last read or written, and what proves it unchanged since."""

    text: str
    #: YAML: the file's stat key; SQLite: the row's revision.
    stamp: Any
    #: When it was read (YAML: before the read): a file changed this close to it is read again.
    read_at_ns: int = 0


class Snapshot(BaseModel):
    """A datasource's documents as one read or write saw them; never changed once published."""

    folder: Folder
    versions: dict[str, FileVersion] = {}
    #: SQLite: the datasource's revision counter.
    revision: Any = None
    #: Orders reads and writes: a snapshot replaces only an older one.
    generation: int = 0


class _Snapshots:
    """A storage instance's current snapshot of each datasource."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.held: dict[str, Snapshot] = {}
        self.generation = 0

    def begin(self) -> int:
        with self.lock:
            self.generation += 1
            return self.generation

    def get(self, data_source: str) -> Snapshot | None:
        with self.lock:
            return self.held.get(data_source)

    def publish(self, data_source: str, snapshot: Snapshot) -> Snapshot:
        """``snapshot``, unless a newer one is held already (then that one)."""
        with self.lock:
            held = self.held.get(data_source)
            if held is not None and held.generation > snapshot.generation:
                return held
            self.held[data_source] = snapshot
            return snapshot


_CREATING = threading.Lock()


class StaleBatch(Exception):
    """The folder changed since a batch read it: the batch is planned again."""


class Batch:
    """One bulk save of a datasource: each save's write applied to the folder in memory, written once at the end."""

    def __init__(self, *, owner: object, data_source: str, base: Folder) -> None:
        self.owner = owner
        self.data_source = data_source
        self.base = base
        self.folder = base
        self.writes: list[FolderWrite] = []

    def holds(self, owner: object, data_source: str) -> bool:
        return owner is self.owner and data_source == self.data_source

    def apply(self, plan: Callable[[Folder], FolderWrite]) -> None:
        write = plan(self.folder)
        if not write.empty():
            self.folder = applied(self.folder, write)
            self.writes.append(write)

    def combined(self) -> FolderWrite:
        """The one write taking the folder from where the batch read it to where its saves left it."""
        final, base = self.folder, self.base
        document_files = {f for w in self.writes for f in w.model_writes}
        out = FolderWrite()
        for write in self.writes:
            for file, _ in write.ordered_writes():
                text = final.texts.get(file)
                if text is not None and base.texts.get(file) != text:
                    (out.model_writes if file in document_files else out.writes)[file] = text
            out.deletes += [f for f in write.deletes if f not in final.entries() and f in base.entries()
                            and f not in out.deletes]
            out.retired += [n for n in write.retired if n not in out.retired]
        return out

    def checked(self, folder: Folder) -> FolderWrite:
        """:meth:`combined`, as the plan of the write; ``StaleBatch`` when ``folder`` is no longer the one read."""
        if (folder.texts, folder.problems, folder.legacy_files) != (
                self.base.texts, self.base.problems, self.base.legacy_files) or folder.pending:
            raise StaleBatch(self.data_source)
        return self.combined()


#: The bulk save in progress in this context, if any.
BATCH: ContextVar[Batch | None] = ContextVar("BATCH", default=None)


class Reading:
    """What decomposing a model needs about its datasource."""

    def __init__(self, *, data_source: str, ds_type: str | None, granularities: Sequence[CustomGranularity],
                 reader: str) -> None:
        self.data_source = data_source
        self.ds_type = ds_type
        self.granularities = granularities
        self.reader = reader

    def held(self, resolved: Resolved) -> list[SlayerDataset]:
        """A stored model's datasets as a load reads them; shared, never to be changed."""
        return document_decomposition(document=resolved.document, name=resolved.name, data_source=self.data_source,
                                      ds_type=self.ds_type, granularities=self.granularities, shared=True,
                                      stored=True).datasets

    def datasets(self, edit: ModelEdit) -> dict[str, SlayerDataset]:
        """``edit``'s datasets as a load reads them, by case-folded name; shared, never to be changed."""
        if not edit.datasets():
            return {}
        decomposed = document_decomposition(document=edit.document, name=edit.name, data_source=self.data_source,
                                            ds_type=self.ds_type, granularities=self.granularities, stored=True)
        return {d.name.casefold(): d for d in decomposed.datasets}


def document_text(document: dict[str, Any]) -> str:
    """A resolved document as the text decomposition reads."""
    return json.dumps(document, ensure_ascii=False)


def _free(file: str | None, taken: Iterable[str]) -> str | None:
    return file if file is not None and file.casefold() not in {t.casefold() for t in taken} else None


def replacement(folder: Folder, *, name: str, text: str, file: str | None = None,
                datasets: Mapping[str, str] | None = None) -> tuple[str, Resolved]:
    """The file model ``name`` stored as ``text`` takes (its own, else ``file`` when free, else a new one) and the
    model resolved, its references read from ``datasets`` (dataset documents by file name) before the folder's own;
    ``OssieDocumentInvalidError`` when it does not resolve to a valid document."""
    _, reasons = parsed_shared(text)
    if reasons:
        raise OssieDocumentInvalidError(name=name, reasons=reasons)
    layout = classify(folder)
    file = layout.models.get(name) or layout.unreadable_files.get(name) or _free(file, folder.entries()) or file_name(
        name, suffix=MODEL_SUFFIX, taken=folder.entries())
    trial = folder.model_copy(update={"texts": {**folder.texts, **(datasets or {}), file: text}})
    try:
        resolved = resolve(trial, file)
    except ModelResolutionError as exc:
        raise OssieDocumentInvalidError(name=name, reasons=exc.reasons) from exc
    checked_document(text=document_text(resolved.document), name=name)
    return file, resolved


def replaced_model(folder: Folder, *, name: str, text: str, file: str | None = None,
                   datasets: Mapping[str, str] | None = None) -> FolderWrite:
    """Model ``name`` stored as ``text`` with the dataset documents ``datasets`` (texts by file name); the dataset
    documents it no longer lists are deleted."""
    layout = classify(folder)
    file, resolved = replacement(folder, name=name, text=text, file=file, datasets=datasets)
    old: set[str] = set()
    if name in layout.models:
        try:
            old = {r.file for r in resolve(folder, file).refs.values()}
        except ModelResolutionError:
            old = set()
    kept = {r.file for r in resolved.refs.values()}
    others = set()
    for other, other_file in layout.models.items():
        if other != name:
            data, _ = parsed_shared(folder.texts[other_file])
            others |= referenced_files(data)
    return FolderWrite(writes=dict(datasets or {}), model_writes={file: text},
                       deletes=sorted(old - kept - others - set(datasets or {})))


def placed_split(folder: Folder, *, name: str, text: str,
                 datasets: Mapping[str, str]) -> tuple[str, dict[str, str]]:
    """Split model ``name``'s ``text`` and dataset documents (texts by file name) as ``folder`` stores them: a file
    name the folder holds for another document gets a store-derived name, its reference's ``iri`` rewritten."""
    renames = _renames(folder, name=name, datasets=datasets)
    if not renames:
        return text, dict(datasets)

    def rewritten_refs(doc: Any) -> Any:
        entries = []
        for entry in doc.get("datasets") or []:
            target = _target(entry)
            entries.append({**entry, "iri": iri_of(renames[target])} if target in renames else entry)
        return {**doc, "datasets": entries}

    return edit_text(text, rewritten_refs), {renames.get(f, f): t for f, t in datasets.items()}


def _held_by(folder: Folder, *, name: str) -> set[str]:
    """The files of ``folder`` model ``name`` holds (its model document and dataset documents), case-folded."""
    layout = classify(folder)
    if name not in layout.models:
        return set()
    own = {layout.models[name].casefold()}
    with contextlib.suppress(ModelResolutionError):
        own |= {r.file.casefold() for r in resolve(folder, layout.models[name]).refs.values()}
    return own


def _renames(folder: Folder, *, name: str, datasets: Mapping[str, str]) -> dict[str, str]:
    """Each of ``datasets``' file names ``folder`` holds for a document model ``name`` does not, to a free one."""
    held = {e.casefold() for e in folder.entries()} - _held_by(folder, name=name)
    taken = {*folder.entries(), *datasets}
    renames: dict[str, str] = {}
    for file, dataset_text in datasets.items():
        if file.casefold() in held:
            data, _ = parsed_shared(dataset_text)
            entity = data.get("dataset") if isinstance(data, dict) else None
            renames[file] = file_name(str(entity.get("name")) if isinstance(entity, dict) else file,
                                      suffix=DATASET_SUFFIX, taken=taken)
            taken.add(renames[file])
    return renames


def _target(entry: Any) -> str | None:
    if not isinstance(entry, dict) or "iri" not in entry:
        return None
    try:
        return file_of(entry["iri"])
    except ValueError:
        return None


class FolderDocuments:
    """The semantic-model text hooks of a store whose datasource folders hold its documents."""

    if TYPE_CHECKING:  # ``StorageBackend``'s, which every store mixing this in derives from
        async def _write_documents(self, data_source: str, plan: Callable[[Folder], FolderWrite], *,
                                   legacy: Sequence[str] = ()) -> None: ...

    def _snapshots(self) -> _Snapshots:
        """This instance's snapshots (memory only: a load never writes)."""
        found = self.__dict__.get("_folder_snapshots")
        if found is None:
            with _CREATING:
                found = self.__dict__.setdefault("_folder_snapshots", _Snapshots())
        return found

    async def _folder_data_sources(self) -> list[str]:
        """Every datasource with stored documents."""
        raise NotImplementedError

    async def _read_folder(self, data_source: str) -> Folder:
        """``data_source``'s documents as a load reads them (a pending journal read as completed); inside a bulk save,
        as its saves so far left them."""
        batch = BATCH.get()
        if batch is not None and batch.holds(self, data_source):
            return batch.folder
        return await self._read_stored_folder(data_source)

    async def save_datasets(self, datasets: Sequence[Any], *, failures: Any = None,
                            stop_at_first_failure: bool = False) -> list[Any]:
        """As ``save_dataset`` for each in turn; each run of one datasource's datasets written in one folder
        transaction."""
        out: list[Any] = []
        for _, group in itertools.groupby(members_first(datasets), key=lambda d: d.data_source):
            run = list(group)
            save = self._save_run if len(run) > 1 else self._save_in_turn  # type: ignore[attr-defined]
            found = await save(run, failures=failures, stop=stop_at_first_failure)
            out += found
            if found and stop_at_first_failure:
                break
        return out

    async def _read_stored_folder(self, data_source: str) -> Folder:
        raise NotImplementedError

    async def _write_folder(self, data_source: str, plan: Callable[[Folder], FolderWrite], *,
                            legacy: Sequence[str] = ()) -> None:
        """Apply ``plan(folder)`` under the datasource's write serialisation, after completing any pending journal;
        ``folder.legacy`` holds the raw stored dicts of the 2.0 standalone datasets ``legacy``, read under it."""
        raise NotImplementedError

    async def _list_semantic_model_identities(self) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        sources = await self._folder_data_sources()
        batch = BATCH.get()
        if batch is not None and batch.owner is self and batch.data_source not in sources:
            sources = sorted([*sources, batch.data_source])  # a bulk save's first documents, not yet written
        for ds in sources:
            layout = classify(await self._read_folder(ds))
            out += [(ds, n) for n in sorted({*layout.models, *layout.unreadable})]
        return out

    async def _get_semantic_model_text_impl(self, *, data_source: str, name: str) -> str | None:
        folder = await self._read_folder(data_source)
        layout = classify(folder)
        file = layout.models.get(name)
        if file is None and name in layout.unreadable:
            text = folder.texts.get(layout.unreadable_files.get(name, ""))
            if text is None:
                raise UnreadableDocumentError(reasons=[layout.unreadable[name]], name=name)
            return text
        return folder.texts[file] if file is not None else None

    async def _save_semantic_model_text_impl(self, *, data_source: str, name: str, text: str) -> None:
        await self._write_documents(data_source, lambda folder: replaced_model(folder, name=name, text=text))

    async def _delete_semantic_model_row(self, *, data_source: str, name: str) -> bool:
        deleted: list[str] = []

        def plan(folder: Folder) -> FolderWrite:
            ws = Workspace(folder)
            if name not in ws.layout.models and name not in ws.layout.unreadable:
                return FolderWrite()
            ws.delete(name)
            deleted.append(name)
            return ws.plan()

        await self._write_documents(data_source, plan)
        return bool(deleted)

    async def _patch_semantic_model_text(self, *, data_source: str, name: str, patch: Callable[[str], str]) -> str:
        written: list[str] = []

        def plan(folder: Folder) -> FolderWrite:
            file = classify(folder).models.get(name)
            if file is None:
                raise ValueError(f"semantic model {name!r} of datasource {data_source!r} not found")
            written.append(patch(folder.texts[file]))
            return FolderWrite(model_writes={file: written[-1]})

        await self._write_documents(data_source, plan)
        return written[0]


# --------------------------------------------------------------------------- #
# Moves
# --------------------------------------------------------------------------- #
def _fold(name: Any) -> str:
    return str(name).casefold()


def merged_document(stored: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
    """``stored`` with ``incoming``'s datasets and relationships (each replacing a same-named one) and its model-level
    ``SLAYER`` relationships added."""
    out = copy.deepcopy(stored)
    for key in ("datasets", "relationships"):
        names = {_fold(e.get("name")) for e in incoming.get(key) or []}
        kept = [e for e in out.get(key) or [] if _fold(e.get("name")) not in names]
        merged = [*kept, *copy.deepcopy(incoming.get(key) or [])]
        if merged:
            out[key] = merged
    crossing = document_payload(incoming).relationships
    if crossing:
        payload = document_payload(out)
        replaced = {_declaration_key(d) for d in crossing}
        payload.relationships = [*(d for d in payload.relationships if _declaration_key(d) not in replaced), *crossing]
        with_document_payload(out, payload)
    return out


def _declaration_key(declaration: ext.RelationshipDeclaration) -> tuple[str, Any]:
    """A crossing declaration's identity: its declaring dataset and its relationship's name, else target and keys."""
    rel = declaration.relationship
    edge = _fold(rel.name) if rel.name is not None else (_fold(rel.to), tuple(rel.from_columns), tuple(rel.to_columns))
    return _fold(declaration.dataset), edge


def crossing_owners(document: dict[str, Any], *, known: Collection[str] = ()) -> set[str]:
    """The datasets (case-folded) declaring a relationship ``document``'s ``SLAYER`` entry holds whose target the model
    holds, which core should hold instead."""
    members = [str(d.get("name")) for d in document.get("datasets") or []]
    names = [*members, *(k for k in known if k not in members)]
    folded = {_fold(m) for m in members}
    return {_fold(d.dataset) for d in document_payload(document).relationships
            if dataset_named(d.relationship.to, names) in members and _fold(d.dataset) in folded}


def dataset_file_patch(folder: Folder, *, model: str, name: str, reading: Reading,
                       write: Callable[[dict[str, Any], list[SlayerDataset]], dict[str, Any]]) -> FolderWrite | None:
    """Model ``model``'s dataset ``name`` written by ``write`` (the model's document and current datasets to its new
    document) as a write of its own dataset document alone; ``None`` when the write changes anything else of the
    model, or the dataset is not stored in its own document."""
    layout = folder_layout(folder)
    file = layout.models.get(model)
    if file is None or model in layout.clashes:
        return None
    try:
        resolved = shared_model(folder, file)
    except ModelResolutionError:
        return None
    ref = resolved.refs.get(name.casefold())
    held = resolved.document.get("datasets") or []
    if ref is None or not resolved.split or not any(d.get("name") == name for d in held):
        return None
    out = write(resolved.document, reading.held(resolved))
    datasets = out.get("datasets") or []
    if [d.get("name") for d in datasets] != [d.get("name") for d in held] or crossing_owners(
            out, known=held_dataset_names(folder)):
        return None
    entry = next(d for d in datasets if d.get("name") == name)
    if any(after is not entry and after != before for after, before in zip(datasets, held)):
        return None
    entries = [{"name": str(d.get("name")), "iri": found.iri}
               if (found := resolved.refs.get(str(d.get("name")).casefold())) is not None else d for d in datasets]
    if model_document(out, stored=resolved.stored, datasets=entries) != resolved.stored:
        return None
    text = folder.texts[ref.file]
    stored, _ = parsed_shared(text)
    wanted = {"version": str(out.get("version")), "dataset": entry}
    return FolderWrite() if stored == wanted else FolderWrite(
        writes={ref.file: rewritten(text, held=stored, wanted=wanted)})


def settle_crossing(edit: ModelEdit, reading: Reading, *, known: Collection[str] = ()) -> None:
    """Rewrite each relationship ``edit``'s ``SLAYER`` entry holds whose target the model now holds as core, on the
    dataset declaring it; ``known``: the datasource's dataset names, as stored."""
    owners = crossing_owners(edit.document, known=known)
    for owner in sorted(owners):
        current = reading.datasets(edit)[owner]
        edit.document = with_dataset(edit.document, old=current.model_copy(update={"relationships": []}),
                                     new=current, reader=reading.reader, known=known)


def _identity(name: Any, known: Collection[str]) -> str:
    """The dataset of ``known`` that ``name`` means (``name`` itself when none does)."""
    return dataset_named(name, known) or str(name)


def strip_relationships(edit: ModelEdit, moved: set[str], *, known: Collection[str] | None = None) -> None:
    """Remove ``edit``'s relationships touching a dataset of ``moved`` (case-folded names; with ``known``, exact
    names among those datasets), core and crossing."""
    def hit(name: Any) -> bool:
        return _fold(name) in moved if known is None else _identity(name, known) in moved

    rels = [r for r in edit.document.get("relationships") or [] if not hit(r.get("from")) and not hit(r.get("to"))]
    if rels:
        edit.document["relationships"] = rels
    else:
        edit.document.pop("relationships", None)
    payload = document_payload(edit.document)
    kept = [d for d in payload.relationships if not hit(d.dataset) and not hit(d.relationship.to)]
    if kept != payload.relationships:
        payload.relationships = kept
        with_document_payload(edit.document, payload)


def move_datasets(ws: Workspace, *, target: str, names: Sequence[str], legacy: dict[str, SlayerDataset],
                  reading: Reading, create: bool) -> None:
    """Move datasets ``names`` of any model of the datasource (or 2.0 standalone ones, ``legacy`` by case-folded name)
    into model ``target`` (created, split, when absent and ``create``), with the relationships they take part in. A
    moved dataset keeps its stored text; each relationship is rewritten on the model holding its ``from`` dataset."""
    dst = _target_model(ws, target=target, reading=reading, create=create)
    sources = _source_models(ws, target=target, names=names, legacy=legacy, reading=reading)
    retired = [d for f, d in legacy.items() if f in {_fold(n) for n in names}]
    moved = set(sources) | {d.name for d in retired}  # exact names: a case twin is another dataset
    _refuse_case_twins(moved, held=[str(d.get("name")) for d in dst.datasets()], target=target)
    edits = {m: e for m in {target, *sources.values()} if (e := ws.model(m)) is not None}
    known = [str(d.get("name")) for e in edits.values() for d in e.datasets()] + [d.name for d in retired]
    touched: list[SlayerDataset] = [
        d for e in edits.values() for d in reading.datasets(e).values()
        if d.name in moved or any(_identity(r.to, known) in moved for r in d.relationships)]
    touched += retired
    for edit in edits.values():
        strip_relationships(edit, moved, known=known)
    for name, owner in sources.items():
        entry, ref, inline = edits[owner].take(name)
        dst.give(entry, ref=ref, inline=inline)
    for dataset in retired:
        dst.document = with_dataset(dst.document, old=None, new=dataset.model_copy(update={"relationships": []}),
                                    reader=reading.reader)
    for original in touched:
        if original.relationships:
            holder = dst if original.name in moved else next(e for e in edits.values() if _holds(e, original.name))
            _restore_relationships(holder, folded=_fold(original.name), original=original, reading=reading)
    for edit in edits.values():
        _check_valid(edit)


def _holds(edit: ModelEdit, name: str) -> bool:
    return any(d.get("name") == name for d in edit.datasets())


def _refuse_case_twins(moved: set[str], *, held: list[str], target: str) -> None:
    """One model holds no two datasets whose names differ only by case."""
    names = sorted(moved | {h for h in held if h not in moved})
    for i, name in enumerate(names):
        twin = next((n for n in names[i + 1:] if _fold(n) == _fold(name)), None)
        if twin is not None:
            raise ValueError(f"Datasets {name!r} and {twin!r} differ only by case; semantic model {target!r} cannot "
                             "hold both.")


def _target_model(ws: Workspace, *, target: str, reading: Reading, create: bool) -> ModelEdit:
    dst = ws.model(target)
    if dst is not None:
        return dst
    if not create:
        raise ValueError(f"Semantic model {target!r} not found in datasource {reading.data_source!r}")
    return ws.create(target, version=OSSIE_VERSION, split=True)


def _source_models(ws: Workspace, *, target: str, names: Sequence[str], legacy: dict[str, SlayerDataset],
                   reading: Reading) -> dict[str, str]:
    """The model each of ``names`` moves from, by the dataset's stored name (none for one already in ``target``)."""
    sources: dict[str, str] = {}
    for name in names:
        owner = ws.owner(name)
        if owner is None and _fold(name) not in legacy:
            raise ValueError(f"Dataset {name!r} not found in datasource {reading.data_source!r}")
        model = ws.model(owner) if owner is not None and owner != target else None
        held = model.dataset(name) if model is not None else None
        if held is not None and owner is not None:
            sources[str(held.get("name"))] = owner
    return sources


def _restore_relationships(holder: ModelEdit, *, folded: str, original: SlayerDataset, reading: Reading) -> None:
    current = reading.datasets(holder)[folded]
    # Relationships held in the dataset's own entry are re-placed too: a move can make one cross models.
    holder.document = with_dataset(holder.document, old=current.model_copy(update={"relationships": []}),
                                   new=current.model_copy(update={"relationships": list(original.relationships)}),
                                   reader=reading.reader)


def _check_valid(edit: ModelEdit) -> None:
    if not edit.datasets():
        return
    if validity_errors(edit.document):
        raise OssieDocumentInvalidError(name=edit.name, reasons=ossie_validity_errors(edit.document))


def stored_entities(folder: Folder) -> dict[str, dict[str, Any]]:
    """Every dataset entity the folder's resolvable models hold, by name; shared, never to be changed."""
    out: dict[str, dict[str, Any]] = {}
    layout = classify(folder)
    for file in layout.models.values():
        try:
            document = resolve(folder, file, shared=True).document
        except ModelResolutionError:
            continue
        out.update({d["name"]: d for d in document.get("datasets") or [] if isinstance(d, dict) and "name" in d})
    return out

