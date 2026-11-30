"""Semantic-model documents of a store keeping each datasource's documents in one folder (the stored format): the text
hooks over the folder, and the edits that move datasets between its models."""

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Collection, Sequence
from typing import Any

from slayer.core import slayer_extension as ext
from slayer.core.errors import ModelResolutionError, OssieDocumentInvalidError, UnreadableDocumentError
from slayer.core.granularity import CustomGranularity
from slayer.core.models import SlayerDataset
from slayer.core.semantic_model import OSSIE_VERSION, legacy_refs_problem, ossie_validity_errors
from slayer.storage.document_mapping import (
    dataset_named, document_payload, validity_errors, with_dataset, with_document_payload,
)
from slayer.storage.semantic_models import checked_document, shared_decomposition
from slayer.storage.stored_layout import (
    MODEL_SUFFIX, Folder, FolderWrite, ModelEdit, Resolved, Workspace, classify, file_name, parsed_shared, referenced_files,
    resolve,
)

__all__ = ["FolderDocuments", "Reading", "document_text", "merged_document", "move_datasets", "replaced_model",
           "replacement", "settle_crossing"]


class Reading:
    """What decomposing a model needs about its datasource."""

    def __init__(self, *, data_source: str, ds_type: str | None, granularities: Sequence[CustomGranularity],
                 reader: str) -> None:
        self.data_source = data_source
        self.ds_type = ds_type
        self.granularities = granularities
        self.reader = reader

    def datasets(self, edit: ModelEdit) -> dict[str, SlayerDataset]:
        """``edit``'s datasets as a load reads them, by case-folded name; shared, never to be changed."""
        if not edit.datasets():
            return {}
        decomposed = shared_decomposition(text=document_text(edit.document), name=edit.name,
                                          data_source=self.data_source, ds_type=self.ds_type,
                                          granularities=self.granularities)
        return {d.name.casefold(): d for d in decomposed.datasets}


def document_text(document: dict[str, Any]) -> str:
    """A resolved document as the text decomposition reads."""
    return json.dumps(document, ensure_ascii=False)


def replacement(folder: Folder, *, name: str, text: str) -> tuple[str, Resolved]:
    """The file model ``name`` stored as ``text`` takes (its own, else a new one) and the model resolved;
    ``OssieDocumentInvalidError`` when it does not resolve to a valid document."""
    data, reasons = parsed_shared(text)
    legacy = legacy_refs_problem(data)
    if reasons or legacy:
        raise OssieDocumentInvalidError(name=name, reasons=reasons or [str(legacy)])
    layout = classify(folder)
    file = layout.models.get(name) or layout.unreadable_files.get(name) or file_name(
        name, suffix=MODEL_SUFFIX, taken=folder.entries())
    trial = folder.model_copy(update={"texts": {**folder.texts, file: text}})
    try:
        resolved = resolve(trial, file)
    except ModelResolutionError as exc:
        raise OssieDocumentInvalidError(name=name, reasons=exc.reasons) from exc
    checked_document(text=document_text(resolved.document), name=name)
    return file, resolved


def replaced_model(folder: Folder, *, name: str, text: str) -> FolderWrite:
    """Model ``name`` stored as ``text``; the dataset documents it no longer lists are deleted."""
    layout = classify(folder)
    file, resolved = replacement(folder, name=name, text=text)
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
    return FolderWrite(model_writes={file: text}, deletes=sorted(old - kept - others))


class FolderDocuments:
    """The semantic-model text hooks of a store whose datasource folders hold its documents."""

    async def _folder_data_sources(self) -> list[str]:
        """Every datasource with stored documents."""
        raise NotImplementedError

    async def _read_folder(self, data_source: str) -> Folder:
        """``data_source``'s documents as a load reads them (a pending journal read as completed)."""
        raise NotImplementedError

    async def _write_folder(self, data_source: str, plan: Callable[[Folder], FolderWrite], *,
                            legacy: Sequence[str] = ()) -> None:
        """Apply ``plan(folder)`` under the datasource's write serialisation, after completing any pending journal;
        ``folder.legacy`` holds the raw stored dicts of the 2.0 standalone datasets ``legacy``, read under it."""
        raise NotImplementedError

    async def _list_semantic_model_identities(self) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        for ds in await self._folder_data_sources():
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
        await self._write_folder(data_source, lambda folder: replaced_model(folder, name=name, text=text))

    async def _delete_semantic_model_row(self, *, data_source: str, name: str) -> bool:
        deleted: list[str] = []

        def plan(folder: Folder) -> FolderWrite:
            ws = Workspace(folder)
            if name not in ws.layout.models and name not in ws.layout.unreadable:
                return FolderWrite()
            ws.delete(name)
            deleted.append(name)
            return ws.plan()

        await self._write_folder(data_source, plan)
        return bool(deleted)

    async def _patch_semantic_model_text(self, *, data_source: str, name: str, patch: Callable[[str], str]) -> str:
        written: list[str] = []

        def plan(folder: Folder) -> FolderWrite:
            file = classify(folder).models.get(name)
            if file is None:
                raise ValueError(f"semantic model {name!r} of datasource {data_source!r} not found")
            written.append(patch(folder.texts[file]))
            return FolderWrite(model_writes={file: written[-1]})

        await self._write_folder(data_source, plan)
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


def settle_crossing(edit: ModelEdit, reading: Reading, *, known: Collection[str] = ()) -> None:
    """Rewrite each relationship ``edit``'s ``SLAYER`` entry holds whose target the model now holds as core, on the
    dataset declaring it; ``known``: the datasource's dataset names, as stored."""
    members = [str(d.get("name")) for d in edit.datasets()]
    names = [*members, *(k for k in known if k not in members)]
    folded = {_fold(m) for m in members}
    owners = {_fold(d.dataset) for d in document_payload(edit.document).relationships
              if dataset_named(d.relationship.to, names) in members and _fold(d.dataset) in folded}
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
    holder.document = with_dataset(holder.document, old=current,
                                   new=current.model_copy(update={"relationships": list(original.relationships)}),
                                   reader=reading.reader)


def _check_valid(edit: ModelEdit) -> None:
    if not edit.datasets():
        return
    if validity_errors(edit.document):
        raise OssieDocumentInvalidError(name=edit.name, reasons=ossie_validity_errors(edit.document))


def stored_entities(folder: Folder) -> dict[str, dict[str, Any]]:
    """Every dataset entity the folder's resolvable models hold, by name."""
    out: dict[str, dict[str, Any]] = {}
    layout = classify(folder)
    for file in layout.models.values():
        try:
            document = resolve(folder, file).document
        except ModelResolutionError:
            continue
        out.update({d["name"]: d for d in document.get("datasets") or [] if isinstance(d, dict) and "name" in d})
    return out

