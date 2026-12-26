"""Persist stored documents in the current format: ``slayer storage upgrade`` over a store, and ``upgrade_datasets``
over documents SLayer does not own. Both run the upgrade every load applies in memory."""

from __future__ import annotations

import contextlib
import copy
import difflib
import json
import warnings
from collections.abc import Awaitable, Collection, Mapping, Sequence
from typing import Any, Final, Literal, cast

import yaml
from pydantic import BaseModel

from slayer.async_utils import run_sync
from slayer.core.deprecation import deprecations_ignored
from slayer.core.errors import (
    DatasourceNotFoundError, MemoryNotFoundError, ModelResolutionError, OssieDocumentInvalidError,
    UnreadableDocumentError,
)
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.semantic_model import OSSIE_VERSION, ossie_validity_errors
from slayer.core.warnings import SlayerStoredUpgradeNeededWarning
from slayer.embeddings.models import Embedding
from slayer.memories.models import MEMORY_CANONICAL_PREFIX, Memory
from slayer.ontology.documents import upgraded_ontology_text
from slayer.storage.base import (
    CLIENT_SOURCE, DATASOURCE_TYPES, ClientSource, LiveRefinementRequiredError, StorageBackend, _memory_in_datasource,
    one_upgrade_pass, without_none,
)
from slayer.storage.document_loading import Loaded
from slayer.storage.read_only import ReadOnlyBackend
from slayer.storage.instant_field_migration import awaits_datasource_type
from slayer.storage.document_upgrade import expression_key_conflicts, upgraded_document
from slayer.storage.semantic_model_edits import with_datasets
from slayer.storage.semantic_models import checked_document
from slayer.storage.array_agg_documents import held_collect_write
from slayer.storage.label_copy import label_copy_write
from slayer.storage.ontology_documents import is_old_shape, loaded_ontology
from slayer.storage.stored_layout import Folder, FolderWrite, Workspace, applied, classify

DocumentKind = Literal["dataset", "semantic model", "ontology", "memory", "datasource"]
Status = Literal["upgraded", "current", "would upgrade", "not upgraded", "conflict", "deleted", "would delete"]
WOULD_UPGRADE: Final = "would upgrade"
WOULD_DELETE: Final = "would delete"
NOT_UPGRADED: Final = "not upgraded"
SEMANTIC_MODEL: Final = "semantic model"
_LEFT_AS_IS: Final = "changed in the store since the upgrade read it; left as it is"
_KEPT_LINKED: Final = "kept: a memory linking it was not upgraded; run the upgrade again"


class Refusal(BaseModel):
    """A document the upgrade cannot complete, and why."""

    name: str
    reason: str


class UpgradedDatasets(BaseModel):
    """``upgrade_datasets``' result: the completed documents in the current format, and the refused ones."""

    documents: list[dict[str, Any]]
    refused: list[Refusal]


class UpgradedQueries(BaseModel):
    """``upgrade_queries``' result: each completed query in the current form by the host's id, and the refused ids."""

    queries: dict[str, dict[str, Any] | list[dict[str, Any]]]
    refused: list[Refusal]


class DocumentOutcome(BaseModel):
    kind: DocumentKind
    name: str
    status: Status
    detail: str | None = None

    def line(self) -> str:
        return f"{self.kind} {self.name}: {self.status}" + (f": {self.detail}" if self.detail else "")


class StoreUpgradeReport(BaseModel):
    outcomes: list[DocumentOutcome]

    @property
    def complete(self) -> bool:
        return all(o.status in ("upgraded", "current", WOULD_UPGRADE, "deleted", WOULD_DELETE) for o in self.outcomes)


class _Plan(BaseModel):
    """One stored document: its raw form as read, and its upgraded raw form when the upgrade changes it."""

    kind: Literal["dataset", "memory", "datasource"]
    data_source: str | None
    name: str
    shown: str
    raw: dict[str, Any]
    upgraded: dict[str, Any] | None = None
    refused: str | None = None


async def _awaits_type(storage: StorageBackend, *, data: dict[str, Any], data_source: str) -> bool:
    return awaits_datasource_type(data) and await storage._datasource_type(data_source) is None


def _store_dialect_remedy(data_source: str) -> str:
    return f"store the datasource or pass its type (--datasource-type {data_source}=TYPE)"


async def _upgraded_or_refusal(
    upgraded: Awaitable[tuple[BaseModel, bool]], *, data_source: str | None, dialect_remedy: str,
    awaits_type: bool = False,
) -> tuple[BaseModel, bool] | str:
    """One document's upgrade, or why it cannot complete; never raises, so the other documents go on."""
    try:
        document, changes = await upgraded
    except LiveRefinementRequiredError:
        return (f"written below version 8, it needs live type refinement against datasource {data_source!r}; "
                f"run `slayer storage upgrade` with that datasource stored and reachable")
    except Exception as exc:  # noqa: BLE001
        return str(exc)
    if isinstance(document, SlayerDataset) and any(f.sql is not None for f in document.fields):
        return f"its field sql waits for datasource {data_source!r}'s dialect; {dialect_remedy}"
    if awaits_type:
        return f"its DateTime fields' instant typing waits for datasource {data_source!r}'s type; {dialect_remedy}"
    return document, changes


async def _planned(plan: _Plan, upgraded: Awaitable[tuple[BaseModel, bool]], *, awaits_type: bool = False) -> _Plan:
    """``plan`` with its upgrade's outcome: refused on any failure, so the other documents go on."""
    outcome = await _upgraded_or_refusal(upgraded, data_source=plan.data_source,
                                         dialect_remedy=_store_dialect_remedy(str(plan.data_source)),
                                         awaits_type=awaits_type)
    if isinstance(outcome, str):
        return plan.model_copy(update={"refused": outcome})
    document, changes = outcome
    return plan.model_copy(update={"upgraded": without_none(document.model_dump(mode="json"))}) if changes else plan


async def _dataset_plan(storage: StorageBackend, *, data_source: str, name: str, raw: dict[str, Any]) -> _Plan:
    plan = _Plan(kind="dataset", data_source=data_source, name=name, shown=f"{data_source}.{name}", raw=raw)
    return await _planned(plan, storage._upgraded_dataset(name=name, data=copy.deepcopy(raw), data_source=data_source),
                          awaits_type=await _awaits_type(storage, data=raw, data_source=data_source))


async def _memory_plan(storage: StorageBackend, *, memory_id: str, raw: dict[str, Any],
                       links: Mapping[str, str]) -> _Plan:
    plan = _Plan(kind="memory", data_source=None, name=memory_id, shown=memory_id, raw=raw)
    return _relinked(await _planned(plan, storage._upgraded_memory(memory_id=memory_id, data=copy.deepcopy(raw))),
                     links=links)


def _relinked(plan: _Plan, *, links: Mapping[str, str]) -> _Plan:
    """``plan`` with each of its memory's ``entities`` named in ``links`` respelled."""
    data = plan.upgraded if plan.upgraded is not None else plan.raw
    entities = data.get("entities")
    if plan.refused is not None or not isinstance(entities, list) or not any(e in links for e in entities):
        return plan
    respelled: list[Any] = []
    for entity in entities:
        new = links.get(entity)
        if new is None:
            respelled.append(entity)
        elif new not in entities and new not in respelled:  # one link per topic, other entries untouched
            respelled.append(new)
    return plan.model_copy(update={"upgraded": {**data, "entities": respelled}})


async def _datasource_plan(storage: StorageBackend, *, name: str, raw: dict[str, Any]) -> _Plan:
    plan = _Plan(kind="datasource", data_source=None, name=name, shown=name, raw=raw)
    return await _planned(plan, storage._upgraded_datasource(name=name, data=copy.deepcopy(raw)))


async def _semantic_model_outcome(storage: StorageBackend, *, data_source: str, name: str,
                                  dry_run: bool) -> DocumentOutcome:
    """A semantic-model document stored in its current form, each part the upgrade leaves as written; one that does
    not load is reported with its reasons."""
    shown = f"{data_source}.{name}"
    try:
        found = await storage.semantic_model_document(name, data_source=data_source)
        if found is None:  # a datasource model of 2.0 members only exists once upgraded
            return DocumentOutcome(kind=SEMANTIC_MODEL, name=shown, status="current")
        read = found[1]
        conflicts = expression_key_conflicts(read)
        if conflicts:
            raise OssieDocumentInvalidError(name=name, reasons=conflicts)
        upgraded = upgraded_document(read, reader=await storage._reader(data_source))
        checked_document(text=json.dumps(upgraded), name=name)
    except (UnreadableDocumentError, OssieDocumentInvalidError) as exc:
        return DocumentOutcome(kind=SEMANTIC_MODEL, name=shown, status=NOT_UPGRADED, detail=str(exc))
    if upgraded is read:
        return DocumentOutcome(kind=SEMANTIC_MODEL, name=shown, status="current")
    if dry_run:
        def lines(data: dict[str, Any]) -> list[str]:
            return yaml.safe_dump(data, sort_keys=False, allow_unicode=True).splitlines(keepends=True)

        diff = "".join(difflib.unified_diff(lines(read), lines(upgraded), fromfile=f"{shown} (stored)",
                                            tofile=f"{shown} (upgraded)"))
        return DocumentOutcome(kind=SEMANTIC_MODEL, name=shown, status=WOULD_UPGRADE, detail="\n" + diff)
    if not await storage.store_upgraded_model(name, data_source=data_source, read=read, upgraded=upgraded):
        return DocumentOutcome(kind=SEMANTIC_MODEL, name=shown, status="conflict",
                               detail=_LEFT_AS_IS)
    return DocumentOutcome(kind=SEMANTIC_MODEL, name=shown, status="upgraded")


async def _ontology_outcomes(storage: StorageBackend, *, data_source: str | None,
                             dry_run: bool) -> list[DocumentOutcome]:
    """Each ontology stored in the shape before Ossie 0.3.0, on a whole-store run: its two renames written, every
    other byte kept; one failing the current checks reported and left as it is."""
    if data_source is not None or not storage._supports_ontologies():
        return []
    out: list[DocumentOutcome] = []
    for name in await storage.list_ontologies():
        text = await storage._get_ontology_text_impl(name=name)
        if text is None or not is_old_shape(text):
            continue
        reason = loaded_ontology(text)[1]
        if reason is not None:
            out.append(DocumentOutcome(kind="ontology", name=name, status=NOT_UPGRADED, detail=reason))
            continue
        upgraded = upgraded_ontology_text(text)
        if dry_run:
            diff = "".join(difflib.unified_diff(text.splitlines(keepends=True), upgraded.splitlines(keepends=True),
                                                fromfile=f"{name} (stored)", tofile=f"{name} (upgraded)"))
            out.append(DocumentOutcome(kind="ontology", name=name, status=WOULD_UPGRADE, detail="\n" + diff))
        elif await storage._write_ontology_text_if_unchanged(name=name, expected=text, text=upgraded):
            out.append(DocumentOutcome(kind="ontology", name=name, status="upgraded"))
        else:
            out.append(DocumentOutcome(kind="ontology", name=name, status="conflict",
                                       detail=_LEFT_AS_IS))
    return out


class _Baseline(BaseModel):
    """One datasource's datasource-model text and 2.0 standalone dataset dicts, as the upgrade first read them."""

    data_source: str
    model_text: str | None
    raws: dict[str, dict[str, Any] | None]


class _Conflict(Exception):
    def __init__(self, outcomes: list[DocumentOutcome]) -> None:
        super().__init__("; ".join(o.line() for o in outcomes))
        self.outcomes = outcomes


_CHANGED = "changed in the store since the upgrade read it; the datasource's 2.0 form is left as it is"


_LABELS_DETAIL = "field labels copied into display_name"
_COLLECTS_DETAIL = "ARRAY_AGG(DISTINCT x) keeps collect(x)'s meaning in its SLAYER entry"


def _text_diff(stored: str, text: str, *, file: str, change: str) -> str:
    return "\n" + "".join(difflib.unified_diff(stored.splitlines(keepends=True), text.splitlines(keepends=True),
                                               fromfile=f"{file} (stored)", tofile=f"{file} ({change})"))


async def _gated_outcomes(storage: StorageBackend, *, data_source: str | None,
                          dry_run: bool) -> list[DocumentOutcome]:
    """Each in-scope datasource's gated document upgrades (``label_copy``, then ``array_agg_documents``) stored in
    one write that stamps its config, before anything else reads the store; a dry run shows them."""
    out: list[DocumentOutcome] = []
    for ds in await storage._folder_data_sources():
        if data_source not in (None, ds) or not await storage._collects_pending(ds):
            continue
        if not dry_run:  # a dry run reads a pending journal in memory, as every read does
            await storage._complete_pending(ds)
        folder = await storage._read_folder(ds)
        names = {file: name for name, file in classify(folder).models.items()}

        def outcome(file: str, *, status: Status, detail: str, names: dict[str, str] = names, ds: str = ds) -> DocumentOutcome:
            return DocumentOutcome(kind=SEMANTIC_MODEL, name=f"{ds}.{names.get(file, file)}", status=status,
                                   detail=detail)

        if not dry_run:
            written = await storage._store_document_upgrades(ds)
            out += [outcome(f, status="upgraded", detail=_LABELS_DETAIL) for f in written.labels]
            out += [outcome(f, status="upgraded", detail=_COLLECTS_DETAIL) for f in written.collects]
            continue
        copied = label_copy_write(folder) if await storage._labels_pending(ds) else FolderWrite()
        datasource = await storage.get_datasource(ds)
        held = held_collect_write(applied(folder, copied), ds_type=datasource.type if datasource else None,
                                  reader=await storage._reader(ds))
        out += [outcome(f, status=WOULD_UPGRADE, detail=_text_diff(folder.texts[f], t, file=f, change="labels copied"))
                for f, t in copied.ordered_writes()]
        out += [outcome(f, status=WOULD_UPGRADE, detail=_text_diff(applied(folder, copied).texts[f], t, file=f,
                                                                    change="ARRAY_AGG readings held"))
                for f, t in held.ordered_writes()]
    return out


async def _baselines(storage: StorageBackend, *, data_source: str | None, dry_run: bool) -> list[_Baseline]:
    """Each in-scope datasource's stored-format upgrade baseline, read before anything else reads it; a write a crash
    left pending is completed first, but for a dry run, which writes nothing."""
    if not storage._supports_stored_format():
        return []
    legacy: dict[str, list[str]] = {}
    for ds, name in await storage._standalone_identities():
        if data_source in (None, ds):
            legacy.setdefault(ds, []).append(name)
    folders = [ds for ds in await storage._folder_data_sources() if data_source in (None, ds)]
    for ds in folders if not dry_run else []:
        await storage._complete_pending(ds)
    out = []
    for ds in sorted({*legacy, *folders}):
        text = None
        with contextlib.suppress(UnreadableDocumentError):
            text = await storage._get_semantic_model_text_impl(data_source=ds, name=ds)
        raws = {n: await storage._load_raw_dataset_dict(name=n, data_source=ds) for n in legacy.get(ds, [])}
        out.append(_Baseline(data_source=ds, model_text=text, raws=raws))
    return out


async def _upgraded_members(storage: StorageBackend, baseline: _Baseline,
                            outcomes: list[DocumentOutcome]) -> dict[str, SlayerDataset]:
    """Each 2.0 standalone dataset of ``baseline`` upgraded; the ones that cannot be reported in ``outcomes``."""
    ds = baseline.data_source
    index = await storage._document_index(ds)
    out: dict[str, SlayerDataset] = {}
    for name, raw in baseline.raws.items():
        shown = f"{ds}.{name}"
        if raw is None:
            outcomes.append(DocumentOutcome(kind="dataset", name=shown, status=NOT_UPGRADED,
                                            detail=await _unreadable(storage.get_dataset(name, data_source=ds))))
            continue
        if name not in index.legacy:
            outcomes.append(DocumentOutcome(kind="dataset", name=shown, status=NOT_UPGRADED,
                                            detail="a semantic model declares a dataset of this name; rename one"))
            continue
        result = await _upgraded_or_refusal(
            storage._upgraded_dataset(name=name, data=copy.deepcopy(raw), data_source=ds), data_source=ds,
            dialect_remedy=_store_dialect_remedy(ds), awaits_type=await _awaits_type(storage, data=raw, data_source=ds))
        if isinstance(result, str):
            outcomes.append(DocumentOutcome(kind="dataset", name=shown, status=NOT_UPGRADED, detail=result))
        else:
            out[name] = cast(SlayerDataset, result[0])
    return out


def _stored_form(folder: Folder, *, baseline: _Baseline, members: dict[str, SlayerDataset], reader: str) -> FolderWrite:
    """The write storing ``members`` in the datasource model and moving every 2.0 document row; ``_Conflict`` when a
    participating artifact differs from what the upgrade read."""
    ds = baseline.data_source
    file = classify(folder).models.get(ds)
    model_text = folder.texts.get(file) if file else None
    changed = [] if model_text == baseline.model_text else [
        DocumentOutcome(kind=SEMANTIC_MODEL, name=f"{ds}.{ds}", status="conflict", detail=_CHANGED)]
    changed += [DocumentOutcome(kind="dataset", name=f"{ds}.{n}", status="conflict", detail=_CHANGED)
                for n in members if folder.legacy.get(n) != baseline.raws[n]]
    ws = Workspace(folder)
    changed += [DocumentOutcome(kind="dataset", name=f"{ds}.{n}", status="conflict",
                                detail=f"semantic model {owner!r} declares it since the upgrade read it")
                for n in members if (owner := ws.owner(n)) not in (None, ds)]
    if changed:
        raise _Conflict(changed)
    if members:
        model = ws.model(ds) or ws.create(ds, version=OSSIE_VERSION, split=True)
        model.document = with_datasets(model.document, list(members.values()), reader=reader)
        reasons = ossie_validity_errors(model.document)
        if reasons:
            raise OssieDocumentInvalidError(name=ds, reasons=reasons)
    write = ws.plan(retired=list(members))
    for legacy_file in folder.legacy_files:
        if legacy_file not in write.model_writes and legacy_file not in write.deletes:
            write.model_writes[legacy_file] = folder.texts[legacy_file]
    return write


async def _into_documents(storage: StorageBackend, baseline: _Baseline, *, dry_run: bool) -> list[DocumentOutcome]:
    """``baseline``'s datasource in the stored format: its 2.0 standalone datasets in its datasource model."""
    ds = baseline.data_source
    outcomes: list[DocumentOutcome] = []
    members = await _upgraded_members(storage, baseline, outcomes)
    shown = [f"{ds}.{n}" for n in members]
    if dry_run:
        return outcomes + [DocumentOutcome(kind="dataset", name=s, status=WOULD_UPGRADE,
                                           detail="into the datasource model") for s in shown]
    if not members and not (await storage._read_folder(ds)).legacy_files:
        return outcomes
    reader = (await storage._reading(ds)).reader
    try:
        await storage._write_documents(ds, lambda folder: _stored_form(folder, baseline=baseline, members=members,
                                                                    reader=reader), legacy=list(members))
    except _Conflict as exc:
        return outcomes + exc.outcomes
    except (OssieDocumentInvalidError, ModelResolutionError) as exc:
        return outcomes + [DocumentOutcome(kind="dataset", name=s, status=NOT_UPGRADED, detail=str(exc))
                           for s in shown]
    return outcomes + [DocumentOutcome(kind="dataset", name=s, status="upgraded") for s in shown]


async def _unreadable(load: Awaitable[Any]) -> str:
    """Why a listed document has no readable stored dict: its load error."""
    try:
        await load
    except Exception as exc:  # noqa: BLE001
        return str(exc)
    return "its stored document cannot be read"


async def _unreadable_outcomes(storage: StorageBackend, *, data_source: str | None, memories: Mapping[str, Any],
                               datasources: Mapping[str, Any]) -> list[DocumentOutcome]:
    """Each listed memory and datasource without a readable stored dict that fails to load; a memory only on a
    whole-store run, since an unreadable one names no datasource."""
    out: list[DocumentOutcome] = []
    for name in await storage.list_datasources():
        if data_source not in (None, name) or name in datasources:
            continue
        try:  # a backend without raw access lists datasources that load
            await storage.get_datasource(name)
        except Exception as exc:  # noqa: BLE001
            out.append(DocumentOutcome(kind="datasource", name=name, status=NOT_UPGRADED, detail=str(exc)))
    if data_source is None:
        _, failures = await storage._list_memories_rows(entities=None)
        out += [DocumentOutcome(kind="memory", name=f.name, status=NOT_UPGRADED, detail=f.cause_text)
                for f in failures if f.name not in memories]
    return out


def _diff(plan: _Plan) -> str:
    def text(data: dict[str, Any]) -> list[str]:
        return yaml.safe_dump(data, sort_keys=False, allow_unicode=True).splitlines(keepends=True)

    assert plan.upgraded is not None
    return "".join(difflib.unified_diff(text(plan.raw), text(plan.upgraded), fromfile=f"{plan.shown} (stored)",
                                        tofile=f"{plan.shown} (upgraded)"))


async def _plans(storage: StorageBackend, *, data_source: str | None, skipped_memories: Collection[str] = (),
                 memory_links: Mapping[str, str] | None = None) -> tuple[list[_Plan], list[DocumentOutcome]]:
    """Every in-scope document but ``skipped_memories`` read first, then upgraded in memory, memory links respelled
    per ``memory_links``; the unreadable ones as outcomes."""
    identities = await storage._list_all_dataset_identities()
    # A semantic-model document's datasets are its own; the document is reported whole.
    datasets = [(d, n) for d, n in identities
                if data_source in (None, d) and await storage._owner_of(n, data_source=d) is None]
    raws = {(d, n): await storage._load_raw_dataset_dict(name=n, data_source=d) for d, n in datasets}
    priority = await storage.get_datasource_priority()
    memories = {m: raw for m, raw in (await storage._raw_memory_dicts()).items() if m not in skipped_memories and (
        data_source is None or _memory_in_datasource(raw, data_source=data_source, identities=identities,
                                                     priority=priority))}
    datasources = {n: raw for n, raw in (await storage._raw_datasource_dicts()).items() if data_source in (None, n)}
    plans: list[_Plan] = []
    unreadable: list[DocumentOutcome] = []
    for (d, n), raw in raws.items():
        if raw is None:
            unreadable.append(DocumentOutcome(kind="dataset", name=f"{d}.{n}", status=NOT_UPGRADED,
                                              detail=await _unreadable(storage.get_dataset(n, data_source=d))))
        else:
            plans.append(await _dataset_plan(storage, data_source=d, name=n, raw=raw))
    plans += [await _memory_plan(storage, memory_id=m, raw=raw, links=memory_links or {}) for m, raw in memories.items()]
    plans += [await _datasource_plan(storage, name=n, raw=raw) for n, raw in datasources.items()]
    unreadable += await _unreadable_outcomes(storage, data_source=data_source, memories=memories,
                                             datasources=datasources)
    return plans, unreadable


async def _outcome(storage: StorageBackend, plan: _Plan, *, dry_run: bool) -> DocumentOutcome:
    if plan.refused is not None:
        return DocumentOutcome(kind=plan.kind, name=plan.shown, status=NOT_UPGRADED, detail=plan.refused)
    if plan.upgraded is None:
        return DocumentOutcome(kind=plan.kind, name=plan.shown, status="current")
    if dry_run:
        return DocumentOutcome(kind=plan.kind, name=plan.shown, status=WOULD_UPGRADE, detail="\n" + _diff(plan))
    written = await storage._write_raw_if_unchanged(kind=plan.kind, data_source=plan.data_source, name=plan.name,
                                                    expected=plan.raw, data=plan.upgraded)
    if not written:
        return DocumentOutcome(kind=plan.kind, name=plan.shown, status="conflict",
                               detail=_LEFT_AS_IS)
    return DocumentOutcome(kind=plan.kind, name=plan.shown, status="upgraded")


async def _still_linked(storage: StorageBackend, *, links: Mapping[str, str], skipped: Collection[str]) -> set[str]:
    """The memory ids a stored memory but ``skipped`` still links under a spelling ``links`` respells, read after the
    upgrade's writes."""
    held: set[str] = set()
    for memory_id, raw in (await storage._raw_memory_dicts()).items():
        entities = raw.get("entities") if isinstance(raw, dict) and memory_id not in skipped else None
        if isinstance(entities, list):
            held.update(e.removeprefix(MEMORY_CANONICAL_PREFIX) for e in entities if isinstance(e, str) and e in links)
    return held


async def _deleted_memory(storage: StorageBackend, memory_id: str, *, reason: str, dry_run: bool) -> DocumentOutcome:
    """Delete the memory ``memory_id`` and its embeddings, unless ``dry_run``."""
    if not dry_run:
        try:
            await storage.delete_memory(memory_id)
        except MemoryNotFoundError:
            pass
    return DocumentOutcome(kind="memory", name=memory_id, status=WOULD_DELETE if dry_run else "deleted", detail=reason)


async def upgrade_store(
    storage: StorageBackend, *, data_source: str | None = None, dry_run: bool = False,
    datasource_types: Mapping[str, str] | None = None, client_source: ClientSource | None = None,
    retired_memories: Collection[str] = (), retired_reason: str = "retired",
    memory_links: Mapping[str, str] | None = None,
) -> StoreUpgradeReport:
    """Store every in-scope document the upgrade changes in the current format, in no particular order, each only if
    unchanged since read; ``client_source`` refines documents below v8 against their live datasource. Memory links
    named in ``memory_links`` are respelled. An unscoped upgrade then deletes the ``retired_memories`` and their
    embeddings, reported with ``retired_reason``."""
    retired = list(retired_memories) if data_source is None else []
    types_token = DATASOURCE_TYPES.set(dict(datasource_types or {}))
    client_token = CLIENT_SOURCE.set(client_source)
    try:
        with warnings.catch_warnings(), one_upgrade_pass():
            warnings.simplefilter("ignore", SlayerStoredUpgradeNeededWarning)
            ontologies = await _ontology_outcomes(storage, data_source=data_source, dry_run=dry_run)
            copied = ontologies + await _gated_outcomes(storage, data_source=data_source, dry_run=dry_run)
            baselines = await _baselines(storage, data_source=data_source, dry_run=dry_run)
            plans, unreadable = await _plans(storage, data_source=data_source, skipped_memories=retired,
                                             memory_links=memory_links)
            written = [await _outcome(storage, plan, dry_run=dry_run) for plan in plans]
            # After the writes: a deletion strips its row's links from every memory not yet respelled.
            linked = (set() if dry_run or not retired
                      else await _still_linked(storage, links=memory_links or {}, skipped=retired))
            deleted = [DocumentOutcome(kind="memory", name=m, status=NOT_UPGRADED, detail=_KEPT_LINKED) if m in linked
                       else await _deleted_memory(storage, m, reason=retired_reason, dry_run=dry_run) for m in retired]
            outcomes = copied + deleted + unreadable + written
            for baseline in baselines:
                outcomes += await _into_documents(storage, baseline, dry_run=dry_run)
            outcomes += [await _semantic_model_outcome(storage, data_source=d, name=n, dry_run=dry_run)
                         for d, n in await storage.list_semantic_models(data_source=data_source)]
    finally:
        CLIENT_SOURCE.reset(client_token)
        DATASOURCE_TYPES.reset(types_token)
    return StoreUpgradeReport(outcomes=outcomes)


class _Snapshot(ReadOnlyBackend):
    """One datasource's stored dataset documents, read as a store holding only them; every write refused."""

    reader = "upgrade_datasets"

    def __init__(self, *, documents: Mapping[str, dict[str, Any]], data_source: str,
                 datasource: DatasourceConfig | None) -> None:
        self._documents = documents
        self._data_source = data_source
        self._datasource = datasource

    async def _load_raw_dataset_dict(self, *, name: str, data_source: str) -> dict | None:
        raw = self._documents.get(name) if data_source == self._data_source else None
        return copy.deepcopy(raw)

    async def _raw_datasource_dicts(self) -> dict[str, dict]:
        datasource = self._datasource
        return {datasource.name: without_none(datasource.model_dump(mode="json"))} if datasource is not None else {}

    async def _list_all_dataset_identities(self) -> list[tuple[str, str]]:
        return [(self._data_source, name) for name in self._documents]

    async def get_dataset(self, name: str, data_source: str | None = None) -> SlayerDataset | None:
        raw = await self._load_raw_dataset_dict(name=name, data_source=data_source or self._data_source)
        if raw is None:
            return None
        return (await self._upgraded_dataset(name=name, data=raw, data_source=self._data_source))[0]

    async def get_datasource(self, name: str) -> DatasourceConfig | None:
        return self._datasource if self._datasource is not None and self._datasource.name == name else None

    async def list_datasources(self) -> list[str]:
        return [self._datasource.name] if self._datasource is not None else []

    async def get_datasource_priority(self) -> list[str]:
        return []

    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        return None

    async def _list_memories_rows(self, *, entities: list[str] | None) -> Loaded[Memory]:
        return [], []

    async def get_embedding(self, *, canonical_id: str, embedding_model_name: str) -> Embedding | None:
        return None

    async def list_embeddings(self, *, embedding_model_name: str) -> list[Embedding]:
        return []


def _data_source_of(documents: Sequence[dict[str, Any]], datasource: DatasourceConfig | None) -> str:
    if datasource is not None:
        return datasource.name
    return next((d["data_source"] for d in documents if isinstance(d.get("data_source"), str)), "default")


async def _upgrade_datasets(snapshot: _Snapshot, documents: Sequence[dict[str, Any]],
                            data_source: str) -> UpgradedDatasets:
    out: list[dict[str, Any]] = []
    refused: list[Refusal] = []
    for document in documents:
        name = str(document.get("name"))
        outcome = await _upgraded_or_refusal(
            snapshot._upgraded_dataset(name=name, data=copy.deepcopy(document), data_source=data_source),
            data_source=data_source, dialect_remedy="pass datasource_type or datasource",
            awaits_type=await _awaits_type(snapshot, data=document, data_source=data_source))
        if isinstance(outcome, str):
            refused.append(Refusal(name=name, reason=outcome))
        else:
            out.append(without_none(outcome[0].model_dump(mode="json")))
    return UpgradedDatasets(documents=out, refused=refused)


def upgrade_datasets(
    *, documents: Sequence[dict[str, Any]], datasource_type: str | None = None,
    datasource: DatasourceConfig | None = None,
) -> UpgradedDatasets:
    """One datasource's stored dataset documents in the current format, as ``slayer storage upgrade`` would store
    them; opens no store and writes nothing."""
    data_source = _data_source_of(documents, datasource)
    snapshot = _Snapshot(documents={str(d.get("name")): d for d in documents}, data_source=data_source,
                         datasource=datasource)
    types_token = DATASOURCE_TYPES.set({data_source: datasource_type} if datasource_type else {})
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", SlayerStoredUpgradeNeededWarning)
            return run_sync(_upgrade_datasets(snapshot, documents, data_source))
    finally:
        DATASOURCE_TYPES.reset(types_token)


async def upgrade_queries(
    *, queries: Mapping[str, dict[str, Any] | list[dict[str, Any]]], storage: StorageBackend,
    data_source: str | None = None,
) -> UpgradedQueries:
    """Stored queries a host keeps, each one query or a stage list as written, upgraded as a memory's query loads, in
    the current form; reads ``storage``, writes nothing. With ``data_source`` every query reads only that datasource
    (``DatasourceNotFoundError`` when it holds no dataset), else its population's."""
    upgraded: dict[str, dict[str, Any] | list[dict[str, Any]]] = {}
    refused: list[Refusal] = []
    with warnings.catch_warnings(), deprecations_ignored(), one_upgrade_pass():
        warnings.simplefilter("ignore", SlayerStoredUpgradeNeededWarning)
        if data_source is not None and all(ds != data_source
                                           for ds, _ in await storage._list_all_dataset_identities()):
            raise DatasourceNotFoundError(data_source=data_source)
        for key, value in queries.items():
            stages = value if isinstance(value, list) else [value]
            try:
                validated = await storage._upgraded_stored_stages(copy.deepcopy(stages), data_source=data_source,
                                                                  document=key)
            except Exception as exc:  # noqa: BLE001
                refused.append(Refusal(name=key, reason=str(exc)))
                continue
            dumped = [without_none(q.model_dump(mode="json")) for q in validated]
            upgraded[key] = dumped if isinstance(value, list) else dumped[0]
    return UpgradedQueries(queries=upgraded, refused=refused)
