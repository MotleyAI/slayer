"""A datasource's stored documents as Ossie multi-file models: model documents (flat, or split: some ``datasets``
entries reference dataset documents) and dataset documents in one folder, recognised by content.

Pure: backends read a :class:`Folder` and apply the :class:`FolderWrite` a :class:`Workspace` plans.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterable
from typing import Any
from urllib.parse import quote, unquote

import yaml
from pydantic import BaseModel

from slayer.core.document_text import edit_text, parse_document_text
from slayer.core.ossie_validity import MISSING, Memo
from slayer.core.errors import ModelResolutionError, UnreadableDocumentError

__all__ = ["DATASET_SUFFIX", "JOURNAL", "LAYOUTS", "MODEL_SUFFIX", "Folder", "FolderWrite", "Layout", "ModelEdit", "Ref",
           "Resolved", "Workspace", "applied", "classify", "dump", "file_name", "file_of", "files_datasets",
           "folder_layout", "held_dataset_names", "iri_of", "is_split", "journal_text", "listed_datasets", "merged",
           "model_document", "parsed",
           "pending_journal", "readable_stem", "referenced_files", "resolve", "rewritten", "shared_model",
           "upgraded_first"]

MODEL_SUFFIX = ".semantic_model.yaml"
DATASET_SUFFIX = ".dataset.yaml"
JOURNAL = ".journal.json"
#: The layouts a stored model is written in.
LAYOUTS = ("flat", "split")
DOCUMENT_SUFFIXES = (".yaml", ".yml", ".json")
_STEM_BYTES = 120
_DEVICES = frozenset({"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
                      *(f"LPT{i}" for i in range(1, 10))})
_PLAIN = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-")
_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")
_ESCAPE = re.compile(r"%(?![0-9A-Fa-f]{2})")


# --------------------------------------------------------------------------- #
# File names
# --------------------------------------------------------------------------- #
def readable_stem(name: str) -> str:
    """``name`` when made of ASCII letters, digits, ``_`` and ``-``; else with every other UTF-8 byte percent-encoded."""
    return "".join(chr(b) if b in _PLAIN else f"%{b:02X}" for b in name.encode("utf-8"))


def _hashed(name: str, stem: str) -> str:
    suffix = "-" + hashlib.sha256(name.encode("utf-8")).hexdigest()[:12]
    cut = stem[:_STEM_BYTES - len(suffix)]
    escape = cut.rfind("%")
    if escape >= 0 and len(cut) - escape < 3:
        cut = cut[:escape]
    return cut + suffix


def file_name(name: str, *, suffix: str, taken: Iterable[str]) -> str:
    """A new file name for entity ``name``: its readable stem, cut and hashed when too long, a device name, or equal
    (ignoring case) to a ``taken`` entry; ``ValueError`` when the hashed name is taken too."""
    stem = readable_stem(name)
    folded = {t.casefold() for t in taken}
    if not (len(stem) > _STEM_BYTES or stem.upper() in _DEVICES or f"{stem}{suffix}".casefold() in folded):
        return stem + suffix
    hashed = _hashed(name, stem) + suffix
    if hashed.casefold() in folded:
        raise ValueError(f"{name!r} has no free file name: {hashed!r} is taken. Rename the entity stored there.")
    return hashed


def iri_of(file: str) -> str:
    """``file`` as a reference's ``iri``: one percent-encoded path segment."""
    return quote(file, safe="")


def file_of(iri: Any) -> str:
    """The file name an ``iri`` names in its model's folder; ``ValueError`` (the reason) when it breaks the same-folder
    rule."""
    if not isinstance(iri, str) or not iri:
        raise ValueError("is not a non-empty string")
    if "/" in iri or "\\" in iri:
        raise ValueError("is not one path segment of the folder")
    if _SCHEME.match(iri) or "?" in iri or "#" in iri:
        raise ValueError("is not a relative reference (it has a scheme, query or fragment)")
    if _ESCAPE.search(iri):
        raise ValueError("has a % not followed by two hexadecimal digits")
    try:
        decoded = unquote(iri, errors="strict")
    except UnicodeDecodeError as exc:
        raise ValueError("does not percent-decode to UTF-8 text") from exc
    if decoded in ("", ".", "..") or any(c in decoded for c in "\0/\\"):
        raise ValueError("does not name a file of the folder")
    return decoded


def stem_name(file: str) -> str:
    """The entity name a file name spells, for a document whose content declares none."""
    stem = file.removesuffix(MODEL_SUFFIX) if file.endswith(MODEL_SUFFIX) else file.rsplit(".", 1)[0]
    return unquote(stem, errors="replace")


def dump(data: Any) -> str:
    """A new stored document's text; its parse is ``data``."""
    text = _dumped(data)
    _remember_canonical(text, canonical=True)
    _PARSES.put(text, (copy.deepcopy(data), ()))
    return text


_FAST_DUMPER: Any = getattr(yaml, "CSafeDumper", None)


def _dumped(data: Any) -> str:
    """``data`` as canonical YAML: libyaml's emitter where it writes PyYAML's bytes, else pure PyYAML."""
    if _FAST_DUMPER is not None:
        try:
            text = yaml.dump(data, Dumper=_FAST_DUMPER, sort_keys=False, allow_unicode=True, width=1 << 16)
        except (UnicodeEncodeError, yaml.YAMLError):
            pass
        else:
            if "\\U" not in text and "\\N" not in text:  # libyaml escapes astral characters and NEL; PyYAML does not
                return text
    return yaml.dump(data, Dumper=yaml.SafeDumper, sort_keys=False, allow_unicode=True, width=1 << 16)


_CANONICAL_SIZE = 512
_canonical: OrderedDict[str, bool] = OrderedDict()
_canonical_lock = threading.Lock()


def _remember_canonical(text: str, *, canonical: bool) -> None:
    with _canonical_lock:
        _canonical[text] = canonical
        _canonical.move_to_end(text)
        while len(_canonical) > _CANONICAL_SIZE:
            _canonical.popitem(last=False)


def _is_canonical(text: str, held: Any) -> bool:
    """Whether ``text`` (read as ``held``) is exactly its own :func:`dump`: no comment or formatting of its own."""
    with _canonical_lock:
        found = _canonical.get(text)
    if found is None:
        found = _dumped(held) == text
        _remember_canonical(text, canonical=found)
    return found


def rewritten(text: str, *, held: Any, wanted: Any) -> str:
    """``text`` (read as ``held``) made to hold ``wanted``: a canonical text is dumped afresh, any other is merged keeping
    its comments and formatting."""
    return dump(wanted) if _is_canonical(text, held) else edit_text(text, lambda _doc: wanted)


# --------------------------------------------------------------------------- #
# Reading
# --------------------------------------------------------------------------- #
class Folder(BaseModel):
    """One datasource's stored documents as read: each entry's text, or why it cannot be read."""

    data_source: str
    texts: dict[str, str] = {}
    problems: dict[str, str] = {}
    #: Legacy standalone datasets a pending journal retires (read as gone).
    retired: list[str] = []
    #: Whether a pending journal was applied in memory.
    pending: bool = False
    #: Entries read from a 2.0 location (SQLite's ``semantic_models`` table); writing one moves it.
    legacy_files: list[str] = []
    #: The raw stored dicts of the 2.0 standalone datasets a write asked for, read under its serialisation.
    legacy: dict[str, Any] = {}
    #: The datasource's raw stored config, read under a write's serialisation; ``None`` on a read.
    datasource: dict[str, Any] | None = None

    def entries(self) -> set[str]:
        return set(self.texts) | set(self.problems)


#: Each stored text's parse and why it does not read, by text; a text SLayer wrote holds the data it dumped.
_PARSES = Memo(16384)


def _parse(text: str) -> tuple[Any, tuple[str, ...]]:
    found = _PARSES.get(text)
    if found is not MISSING:
        return found
    try:
        parse = (parse_document_text(text), ())
    except UnreadableDocumentError as exc:
        parse = (None, tuple(exc.reasons))
    return _PARSES.put(text, parse)


def parsed(text: str) -> tuple[Any, list[str]]:
    """``text`` parsed (a private copy) and the reasons it does not read, if so."""
    data, reasons = _parse(text)
    return copy.deepcopy(data), list(reasons)


def parsed_shared(text: str) -> tuple[Any, list[str]]:
    """:func:`parsed` without the copy: the parse every reader shares, never to be mutated."""
    data, reasons = _parse(text)
    return data, list(reasons)


def _is_document_file(file: str) -> bool:
    return file.endswith(DOCUMENT_SUFFIXES)


class Layout(BaseModel):
    """A folder's documents by kind."""

    #: Model name → its file (the first, when several declare one name).
    models: dict[str, str] = {}
    #: Model name → every file declaring it, when more than one does.
    clashes: dict[str, list[str]] = {}
    #: Dataset-document file → the dataset name it declares.
    datasets: dict[str, str] = {}
    #: Model name → why its file does not read.
    unreadable: dict[str, str] = {}
    #: Model name → its file, for a model whose file does not read.
    unreadable_files: dict[str, str] = {}
    #: Files the model documents reference.
    referenced: set[str] = set()


def _listed(data: Any, key: str) -> list[Any]:
    found = data.get(key) if isinstance(data, dict) else None
    return found if isinstance(found, list) else []


def _stored_entries(data: Any) -> list[tuple[str, Any, bool]]:
    """A model document's dataset entries in order: each one's label, the entry, and whether it is a reference."""
    return [(f"datasets entry {i}", e, isinstance(e, dict) and "iri" in e)
            for i, e in enumerate(_listed(data, "datasets"), start=1)]


def is_split(data: Any) -> bool:
    """Whether model document ``data`` references a dataset document."""
    return isinstance(data, dict) and any(ref for _, _, ref in _stored_entries(data))


def _with_datasets(data: dict[str, Any], datasets: list[Any], *, shared: bool = False) -> dict[str, Any]:
    """``data`` with ``datasets`` in place of its ``datasets``; ``shared``: its other values are ``data``'s own."""
    return {key: datasets if key == "datasets" else value if shared else copy.deepcopy(value)
            for key, value in data.items()}


def listed_datasets(content: Any) -> list[str]:
    """The dataset names model document ``content`` (data or text) lists, inline or by reference."""
    data = parsed_shared(content)[0] if isinstance(content, str) else content
    return [e["name"] for e in _listed(data, "datasets") if isinstance(e, dict) and isinstance(e.get("name"), str)]


def files_datasets(folder: Folder, files: Iterable[str]) -> list[str]:
    """The union, in order, of the dataset names the model documents ``files`` of ``folder`` list."""
    out: dict[str, None] = {}
    for file in files:
        out.update(dict.fromkeys(listed_datasets(folder.texts.get(file, ""))))
    return list(out)


def referenced_files(data: Any) -> set[str]:
    out: set[str] = set()
    for _, entry, ref in _stored_entries(data):
        try:
            out.add(file_of(entry.get("iri") if ref and isinstance(entry, dict) else None))
        except ValueError:
            continue
    return out


def classify(folder: Folder) -> Layout:
    """``folder``'s model and dataset documents; a file a model references is never a model itself, and a document
    file that does not read is an unloadable model unless it is named like a dataset document."""
    layout = Layout()
    unread: dict[str, str] = {}
    candidates: list[tuple[str, Any]] = []
    for file in sorted(folder.entries()):
        data, reasons = _entry_data(folder, file)
        if reasons:
            if _is_document_file(file) and not file.endswith(DATASET_SUFFIX):
                unread[file] = "; ".join(r for r in reasons if r)
        elif isinstance(data, dict) and "dataset" in data:
            layout.datasets[file] = _dataset_name(file, data)
        elif _is_document_file(file):
            candidates.append((file, data))
            layout.referenced |= referenced_files(data)
    for file, data in candidates:
        if file not in layout.referenced:
            _place_model(layout, file=file, data=data)
    _place_unreadable(layout, unread=unread)
    return layout


def _entry_data(folder: Folder, file: str) -> tuple[Any, list[str]]:
    problem = folder.problems.get(file)
    return (None, [problem]) if problem is not None else parsed_shared(folder.texts[file])


def _place_unreadable(layout: Layout, *, unread: dict[str, str]) -> None:
    """Record each unreadable document file no model references as an unloadable model, unless its name is taken."""
    for file, reason in unread.items():
        name = stem_name(file)
        if file not in layout.referenced and name not in layout.models and name not in layout.unreadable:
            layout.unreadable[name] = reason
            layout.unreadable_files[name] = file


def _dataset_name(file: str, data: dict[str, Any]) -> str:
    entry = data.get("dataset")
    return str(entry.get("name")) if isinstance(entry, dict) else stem_name(file)


def _place_model(layout: Layout, *, file: str, data: Any) -> None:
    """Record model document ``file`` under its declared name (else its file's), as a clash when one already is."""
    declared = data.get("name") if isinstance(data, dict) else None
    name = declared if isinstance(declared, str) and declared else stem_name(file)
    if name in layout.models:
        layout.clashes.setdefault(name, [layout.models[name]]).append(file)
    else:
        layout.models[name] = file


# --------------------------------------------------------------------------- #
# Resolution
# --------------------------------------------------------------------------- #
class Ref(BaseModel):
    """A reference to a dataset document and the file it names."""

    name: str
    iri: str
    file: str


class Resolved(BaseModel):
    """A model document resolved: the flat document every consumer reads, and where each dataset is stored."""

    name: str
    file: str
    #: The stored model document, parsed.
    stored: Any
    document: dict[str, Any]
    #: Case-folded names of the datasets declared inline.
    inline: list[str] = []
    #: Case-folded dataset name → its reference.
    refs: dict[str, Ref] = {}
    split: bool = False


def _entry_problem(folder: Folder, file: str) -> str | None:
    if file in folder.problems:
        return folder.problems[file]
    if file in folder.texts:
        return None
    twin = next((e for e in sorted(folder.entries()) if e.casefold() == file.casefold()), None)
    if twin is not None:
        return f"differs in case from the folder's entry {twin!r}"
    return "does not exist in the folder"


def _names(entries: Any) -> list[str]:
    return [str(d.get("name")) for d in entries if isinstance(d, dict)] if isinstance(entries, list) else []


def _is_reference(ref: Any) -> bool:
    """Exactly a non-empty ``name`` and an ``iri``."""
    return isinstance(ref, dict) and set(ref) == {"name", "iri"} and isinstance(ref["name"], str) and bool(ref["name"])


def _referenced_dataset(folder: Folder, *, ref: dict[str, Any], version: Any, involved: list[str],
                        files: set[str]) -> tuple[str, dict[str, Any]] | str:
    """The file reference ``ref`` names and the dataset it holds, else why it does not resolve."""
    iri = ref.get("iri")
    try:
        target = file_of(iri)
    except ValueError as exc:
        involved.append(str(iri))
        return f"the reference {iri!r} {exc}"
    involved.append(target)
    problem = _entry_problem(folder, target)
    if problem is not None:
        return f"{target!r} (reference {iri!r}) {problem}"
    if target in files:
        return f"{target!r} is referenced twice"
    files.add(target)
    doc, errors = parsed_shared(folder.texts[target])
    if errors:
        return f"{target!r} is not YAML or JSON text: {'; '.join(errors)}"
    if not isinstance(doc, dict) or set(doc) != {"version", "dataset"} or not isinstance(doc["dataset"], dict):
        return f"{target!r} is not a dataset document (exactly version and dataset)"
    if doc["version"] != version:
        return f"{target!r} has version {doc['version']!r}, its model {version!r}"
    declared = doc["dataset"].get("name")
    if declared != ref["name"]:
        return f"{target!r} holds dataset {declared!r}, where its reference names {ref['name']!r}"
    return target, doc["dataset"]


def _resolved_flat(*, name: str, file: str, data: Any, shared: bool) -> Resolved:
    """A model document referencing no dataset document: its own flat document."""
    if not isinstance(data, dict):
        return Resolved(name=name, file=file, stored=data, document={}, inline=[])
    return Resolved(name=name, file=file, stored=data, document=data if shared else copy.deepcopy(data),
                    inline=[n.casefold() for n in _names(data.get("datasets"))])


class _Resolution:
    """One split model document's entries resolved in place, every problem collected."""

    def __init__(self, folder: Folder, *, file: str, version: Any, shared: bool) -> None:
        self.folder = folder
        self.copy: Any = (lambda value: value) if shared else copy.deepcopy
        self.file = file
        self.version = version
        self.reasons: list[str] = []
        self.involved = [file]
        self.files: set[str] = set()
        self.held: dict[str, list[str]] = {}
        self.datasets: list[Any] = []
        self.inline: list[str] = []
        self.refs: dict[str, Ref] = {}

    def add(self, label: str, entry: Any, *, ref: bool) -> None:
        if not ref:
            if isinstance(entry, dict):
                folded = str(entry.get("name")).casefold()
                self.held.setdefault(folded, []).append(self.file)
                self.inline.append(folded)
            self.datasets.append(self.copy(entry))
            return
        if not _is_reference(entry):
            iri = entry.get("iri") if isinstance(entry, dict) else None
            extra = sorted(set(entry) - {"name", "iri"}) if isinstance(entry, dict) else []
            also = f"; it also holds {', '.join(map(repr, extra))}" if extra else ""
            self.reasons.append(f"{label} ({iri!r}) is not a reference: exactly a non-empty name and an iri{also}")
            return
        found = _referenced_dataset(self.folder, ref=entry, version=self.version, involved=self.involved,
                                    files=self.files)
        if isinstance(found, str):
            self.reasons.append(found)
            return
        target, dataset = found
        folded = str(dataset.get("name")).casefold()
        self.held.setdefault(folded, []).append(target)
        self.refs[folded] = Ref(name=entry["name"], iri=str(entry["iri"]), file=target)
        self.datasets.append(self.copy(dataset))

    def problems(self) -> list[str]:
        held_twice = [f"dataset {folded!r} is held more than once ({', '.join(map(repr, holders))})"
                      for folded, holders in self.held.items() if len(holders) > 1]
        return [f"{self.file}: {r}" for r in [*self.reasons, *held_twice]]


def resolve(folder: Folder, file: str, *, shared: bool = False) -> Resolved:
    """Model document ``file`` of ``folder`` resolved, each reference in its entry's place; ``ModelResolutionError``
    naming every file involved when its references do not resolve. ``shared``: its document holds the stored parses
    themselves, never to be changed."""
    data, _ = parsed_shared(folder.texts[file])
    declared = data.get("name") if isinstance(data, dict) else None
    name = declared if isinstance(declared, str) else stem_name(file)
    if not isinstance(data, dict) or not is_split(data):
        return _resolved_flat(name=name, file=file, data=data, shared=shared)
    resolution = _Resolution(folder, file=file, version=data.get("version"), shared=shared)
    for label, entry, ref in _stored_entries(data):
        resolution.add(label, entry, ref=ref)
    problems = resolution.problems()
    if problems:
        raise ModelResolutionError(model=name, files=list(dict.fromkeys(resolution.involved)), reasons=problems)
    return Resolved(name=name, file=file, stored=data, document=_with_datasets(data, resolution.datasets,
                                                                                  shared=shared),
                    inline=resolution.inline, refs=resolution.refs, split=True)


class _FolderReads:
    """What one folder state reads as: its layout, its models resolved and its dataset names, each read once."""

    def __init__(self, folder: Folder) -> None:
        self.texts = folder.texts
        self.problems = folder.problems
        self.layout = classify(folder)
        self.models: dict[str, Resolved | ModelResolutionError] = {}
        self.names: list[str] | None = None


#: Recent folder states' reads, by their texts' and problems' identity (snapshots share both while unchanged).
_READS = Memo(16)


def _reads(folder: Folder) -> _FolderReads:
    key = (id(folder.texts), id(folder.problems))
    found = _READS.get(key)
    if found is not MISSING and found.texts is folder.texts and found.problems is folder.problems:
        return found
    return _READS.put(key, _FolderReads(folder))


def folder_layout(folder: Folder) -> Layout:
    """:func:`classify`, once per folder state; shared, never to be changed."""
    return _reads(folder).layout


def shared_model(folder: Folder, file: str) -> Resolved:
    """``resolve(folder, file, shared=True)``, once per folder state; never to be changed."""
    reads = _reads(folder)
    found = reads.models.get(file)
    if found is None:
        try:
            found = resolve(folder, file, shared=True)
        except ModelResolutionError as exc:
            found = exc
        reads.models[file] = found
    if isinstance(found, ModelResolutionError):
        raise found
    return found


def held_dataset_names(folder: Folder) -> list[str]:
    """Every dataset name the folder's resolving models hold, as stored."""
    reads = _reads(folder)
    if reads.names is None:
        names: list[str] = []
        for file in reads.layout.models.values():
            try:
                document = shared_model(folder, file).document
            except ModelResolutionError:
                continue
            names += [str(d.get("name")) for d in document.get("datasets") or []]
        reads.names = names
    return list(reads.names)


# --------------------------------------------------------------------------- #
# Writing
# --------------------------------------------------------------------------- #
class FolderWrite(BaseModel):
    """The file changes of one write to a folder, in order: dataset documents, model documents, deletions, then the
    retired legacy standalone datasets."""

    writes: dict[str, str] = {}
    model_writes: dict[str, str] = {}
    deletes: list[str] = []
    retired: list[str] = []
    #: The datasource's stored config to write last (its version stamped), when the write upgrades it.
    datasource: dict[str, Any] | None = None

    def ordered_writes(self) -> list[tuple[str, str]]:
        return [*self.writes.items(), *self.model_writes.items()]

    def steps(self) -> int:
        return (len(self.writes) + len(self.model_writes) + len(self.deletes) + len(self.retired)
                + (self.datasource is not None))

    def empty(self) -> bool:
        return self.steps() == 0

    def against(self, folder: Folder) -> FolderWrite:
        """This write without the documents ``folder`` already holds as written (a 2.0 document file still moves)."""

        def changed(writes: dict[str, str]) -> dict[str, str]:
            return {f: t for f, t in writes.items() if folder.texts.get(f) != t or f in folder.legacy_files}

        return self.model_copy(update={"writes": changed(self.writes), "model_writes": changed(self.model_writes)})


def journal_text(write: FolderWrite) -> str:
    return json.dumps({"writes": dict(write.ordered_writes()), "deletes": write.deletes, "retired": write.retired,
                       "datasource": write.datasource}, ensure_ascii=False)


def pending_journal(text: str) -> FolderWrite | None:
    """A journal's write; ``None`` when it does not read (a crash while writing it leaves no journal)."""
    try:
        data = json.loads(text)
        return FolderWrite(writes=dict(data["writes"]), deletes=list(data["deletes"]), retired=list(data["retired"]),
                           datasource=data.get("datasource"))
    except (ValueError, KeyError, TypeError):
        return None


def applied(folder: Folder, write: FolderWrite) -> Folder:
    """``folder`` as it reads once ``write`` completes."""
    texts = {**folder.texts, **dict(write.ordered_writes())}
    for file in write.deletes:
        texts.pop(file, None)
    problems = {f: p for f, p in folder.problems.items() if f not in texts and f not in write.deletes}
    return folder.model_copy(update={"texts": texts, "problems": problems,
                                     "retired": sorted({*folder.retired, *write.retired})})


def merged(first: FolderWrite, then: FolderWrite) -> FolderWrite:
    """``first`` then ``then`` as one write: a file either writes is written as ``then`` leaves it, and ``then``'s
    deletions, retirements and datasource config win."""
    gone = set(then.deletes)
    return FolderWrite(
        writes={**{f: t for f, t in first.writes.items() if f not in gone and f not in then.model_writes},
                **then.writes},
        model_writes={**{f: t for f, t in first.model_writes.items() if f not in gone and f not in then.writes},
                      **then.model_writes},
        deletes=then.deletes, retired=[*first.retired, *then.retired],
        datasource=then.datasource if then.datasource is not None else first.datasource)


def upgraded_first(plan: Callable[[Folder], FolderWrite], *,
                   upgrade: Callable[[Folder], FolderWrite]) -> Callable[[Folder], FolderWrite]:
    """``plan`` run on the folder as ``upgrade`` leaves it, both in one write, ``upgrade``'s datasource config
    stamped last."""

    def planned(folder: Folder) -> FolderWrite:
        first = upgrade(folder)
        return merged(first, plan(applied(folder, first)).model_copy(update={"datasource": first.datasource}))

    return planned


class ModelEdit:
    """A model being edited: its resolved document (edit ``document`` in place) and where each dataset is stored."""

    def __init__(self, *, resolved: Resolved | None, name: str, version: str, split: bool) -> None:
        self.name = name
        self.resolved = resolved
        self.file = resolved.file if resolved is not None else None
        self.document: dict[str, Any] = copy.deepcopy(resolved.document) if resolved is not None else {
            "version": version, "name": name, "datasets": []}
        self.inline: set[str] = set(resolved.inline) if resolved is not None else set()
        self.refs: dict[str, Ref] = dict(resolved.refs) if resolved is not None else {}
        self.split = split

    @property
    def version(self) -> str:
        return str(self.document.get("version"))

    def datasets(self) -> list[dict[str, Any]]:
        return self.document.setdefault("datasets", [])

    def dataset(self, name: str) -> dict[str, Any] | None:
        """Dataset ``name``: the one spelled exactly so, else the one matching it ignoring case."""
        return next((d for d in self.datasets() if d.get("name") == name), None) or next(
            (d for d in self.datasets() if str(d.get("name")).casefold() == name.casefold()), None)

    def take(self, name: str) -> tuple[dict[str, Any], Ref | None, bool]:
        """Remove dataset ``name``: its entry, its reference and whether it was inline."""
        entry = self.dataset(name)
        assert entry is not None, name
        self.document["datasets"] = [d for d in self.datasets() if d is not entry]
        folded = name.casefold()
        inline = folded in self.inline
        self.inline.discard(folded)
        return entry, self.refs.pop(folded, None), inline

    def set_layout(self, layout: str) -> None:
        """Store every dataset inline (``flat``) or as its own dataset document (``split``), from the next plan on."""
        if layout not in LAYOUTS:
            raise ValueError(f"layout {layout!r} is not one of {', '.join(LAYOUTS)}")
        self.split = layout == "split"
        if self.split:
            self.inline = set()
        else:
            self.refs = {}
            self.inline = {str(d.get("name")).casefold() for d in self.datasets()}

    def give(self, entry: dict[str, Any], *, ref: Ref | None, inline: bool) -> None:
        """Add a dataset moved from another model, stored as it was there."""
        folded = str(entry.get("name")).casefold()
        self.datasets().append(entry)
        if ref is not None:
            self.refs[folded] = ref
        elif inline and not self.split:
            self.inline.add(folded)


class Workspace:
    """A folder's models edited together, planned as one :class:`FolderWrite`."""

    def __init__(self, folder: Folder) -> None:
        self.folder = folder
        self.layout = folder_layout(folder)
        self._models: dict[str, ModelEdit] = {}
        self._deleted: dict[str, Resolved] = {}

    def names(self) -> list[str]:
        return [n for n in self.layout.models if n not in self._deleted] + [
            n for n in self._models if n not in self.layout.models]

    def dataset_names(self) -> list[str]:
        """Every dataset name the folder's resolving models hold, as stored; reading a model does not edit it."""
        if not self._models and not self._deleted:
            return held_dataset_names(self.folder)
        out: list[str] = []
        for name in self.names():
            held = self._models.get(name)
            try:
                document = held.document if held is not None else shared_model(
                    self.folder, self.layout.models[name]).document
            except ModelResolutionError:
                continue
            out += [str(d.get("name")) for d in document.get("datasets") or []]
        return out

    def model(self, name: str) -> ModelEdit | None:
        """Model ``name`` for editing; ``ModelResolutionError`` when it does not resolve."""
        if name in self._models:
            return self._models[name]
        if name in self._deleted or name not in self.layout.models:
            return None
        resolved = shared_model(self.folder, self.layout.models[name])
        found = ModelEdit(resolved=resolved, name=name, version="", split=resolved.split)
        self._models[name] = found
        return found

    def create(self, name: str, *, version: str, split: bool) -> ModelEdit:
        edit = ModelEdit(resolved=None, name=name, version=version, split=split)
        self._models[name] = edit
        return edit

    def delete(self, name: str) -> None:
        """Delete model ``name`` with its dataset documents (only its model document when it does not resolve)."""
        if name in self.layout.unreadable_files:
            file = self.layout.unreadable_files[name]
            self._deleted[name] = Resolved(name=name, file=file, stored=None, document={})
            return
        try:
            edit = self.model(name)
        except ModelResolutionError:
            file = self.layout.models[name]
            self._deleted[name] = Resolved(name=name, file=file, stored=None, document={})
            return
        if edit is not None and edit.resolved is not None:
            self._deleted[name] = edit.resolved
        self._models.pop(name, None)

    def owner(self, dataset: str) -> str | None:
        """The model holding ``dataset``, among the models that resolve: the one spelling it exactly so, else the one
        matching it ignoring case."""
        folded: str | None = None
        for name in self.names():
            try:
                edit = self.model(name)
            except ModelResolutionError:
                continue
            held = edit.dataset(dataset) if edit is not None else None
            if held is not None and held.get("name") == dataset:
                return name
            if held is not None and folded is None:
                folded = name
        return folded

    def plan(self, *, retired: Iterable[str] = ()) -> FolderWrite:
        write = FolderWrite(retired=list(retired))
        taken = set(self.folder.entries())
        kept_files: set[str] = set()
        dropped_files: list[str] = []
        for name, resolved in self._deleted.items():
            write.deletes.append(resolved.file)
            dropped_files += [r.file for r in resolved.refs.values()]
        for edit in self._models.values():
            if not edit.datasets():
                if edit.resolved is not None:
                    write.deletes.append(edit.resolved.file)
                    dropped_files += [r.file for r in edit.resolved.refs.values()]
                continue
            self._plan_model(edit, write=write, taken=taken)
            kept_files |= {r.file for r in edit.refs.values()}
            if edit.resolved is not None:
                dropped_files += [r.file for r in edit.resolved.refs.values()]
        write.deletes += [f for f in dict.fromkeys(dropped_files) if f not in kept_files and f in self.folder.texts]
        write.deletes = list(dict.fromkeys(write.deletes))
        return write

    def _plan_model(self, edit: ModelEdit, *, write: FolderWrite, taken: set[str]) -> None:
        present = {str(d.get("name")).casefold() for d in edit.datasets()}
        edit.refs = {k: r for k, r in edit.refs.items() if k in present}
        edit.inline &= present
        entries: list[dict[str, Any]] = []
        for entry in edit.datasets():
            name = str(entry.get("name"))
            folded = name.casefold()
            ref = edit.refs.get(folded)
            if ref is None and (folded in edit.inline or not edit.split):
                edit.inline.add(folded)
                entries.append(entry)
                continue
            if ref is None:
                file = file_name(name, suffix=DATASET_SUFFIX, taken=taken)
                taken.add(file)
                ref = edit.refs[folded] = Ref(name=name, iri=iri_of(file), file=file)
            entries.append({"name": name, "iri": ref.iri})
            self._plan_dataset(ref.file, entry, version=edit.version, write=write)
        stored = edit.resolved.stored if edit.resolved is not None else None
        model = model_document(edit.document, stored=stored, datasets=entries)
        if edit.resolved is None:
            file = file_name(edit.name, suffix=MODEL_SUFFIX, taken=taken)
            taken.add(file)
            edit.file = file
            write.model_writes[file] = dump(model)
        elif model != stored:
            write.model_writes[edit.resolved.file] = rewritten(self.folder.texts[edit.resolved.file], held=stored,
                                                               wanted=model)

    def _plan_dataset(self, file: str, entry: dict[str, Any], *, version: str, write: FolderWrite) -> None:
        text = self.folder.texts.get(file)
        held, _ = parsed_shared(text) if text is not None else (None, [])
        wanted = {"version": version, "dataset": entry}
        if text is None:
            write.writes[file] = dump(wanted)
        elif held != wanted:
            write.writes[file] = rewritten(text, held=held, wanted=wanted)


def model_document(document: dict[str, Any], *, stored: Any, datasets: list[dict[str, Any]]) -> dict[str, Any]:
    """The model document holding ``document``'s model-level content and ``datasets`` (inline and reference entries);
    its keys keep the stored document's places."""
    order = list(stored) if isinstance(stored, dict) else list(document)
    if "datasets" not in order:
        order.append("datasets")
    out: dict[str, Any] = {}
    for key in dict.fromkeys([*order, *document]):
        if key == "datasets":
            out[key] = datasets
        elif key in document:
            out[key] = document[key]
    return out
