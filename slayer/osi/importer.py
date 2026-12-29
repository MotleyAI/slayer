"""``slayer import-osi``: store each valid Ossie semantic-model, ontology and mapping document natively, as written.

Earlier shapes are upgraded as Ossie's migration guidance prescribes; a legacy wrapper is split into flat documents,
its datasets' introspected columns declared as fields, and embedded ``ontology_mappings`` become standalone mappings.
Nothing is converted: an entity SLayer cannot evaluate yet is stored and reported.
"""

from __future__ import annotations

import contextlib
import json
from pathlib import Path
from typing import Any

from pydantic import BaseModel
from sqlglot import exp

from slayer.core import slayer_extension as ext
from slayer.core.document_text import edit_text, parse_document_text
from slayer.core.enums import DataType
from slayer.core.errors import ModelResolutionError, OssieDocumentInvalidError, UnreadableDocumentError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.ossie_validity import columns, parse_ossie_sql, validity_warnings
from slayer.core.portable_sql import portable_entity_expression
from slayer.core.semantic_model import OSSIE_VERSION, OssieRelationship, ossie_validity_errors
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.ingestion import introspect_table_to_dataset
from slayer.ontology.documents import DocumentKind, document_kind, ontology_reasons
from slayer.ontology.ontology import CONCEPTS
from slayer.osi.yaml_writer import dump_yaml
from slayer.sql.ossie_source import parse_source
from slayer.storage.document_extensions import restored_relationship
from slayer.storage.semantic_models import ossie_attributes
from slayer.storage.stored_layout import Folder, is_split, resolve

__all__ = ["ImportEntry", "ImportRefusal", "OsiImportResult", "import_osi"]

EARLIER_VERSIONS = ("1.0", "0.1.0", "0.1.1", "0.2.0.dev0")
_SUFFIXES = (".yaml", ".yml", ".json")
_EXTENSIBLE = ("datasets", "fields", "metrics", "relationships")
_RESPELLED = "expression key `dialects` read as `nonportable_dialects`"


class ImportEntry(BaseModel):
    """One report entry: what the import changed, moved or cannot evaluate yet."""

    kind: str
    document: str | None = None
    entity: str | None = None
    message: str


class ImportRefusal(BaseModel):
    """A file the import refused, with every reason."""

    file: str
    reasons: list[str]


class OsiImportResult(BaseModel):
    stored: list[str] = []
    ontologies: list[str] = []
    mappings: list[str] = []
    refused: list[ImportRefusal] = []
    entries: list[ImportEntry] = []

    def render_report(self) -> str:
        lines = [f"Refused {Path(r.file).name}:\n" + "\n".join(f"  - {reason}" for reason in r.reasons)
                 for r in self.refused]
        lines += [f"[{e.kind}] {e.document or ''}{'.' + e.entity if e.entity else ''}: {e.message}"
                  for e in self.entries]
        return "\n".join(lines) or "No import issues."


class _Refused(Exception):
    def __init__(self, *reasons: str) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = list(reasons)


def _files(path: Path) -> list[Path]:
    if path.is_dir():
        return sorted(p for p in path.iterdir() if p.suffix in _SUFFIXES and p.is_file())
    if not path.exists():
        raise FileNotFoundError(f"{path} does not exist")
    return [path]


# ---- legacy custom_extensions -------------------------------------------------

def _decoded_legacy_entries(legacy: Any, *, owner: str) -> list[dict[str, Any]]:
    """``legacy`` ``custom_extensions`` as ``nonportable_extensions`` entries."""
    entries: list[dict[str, Any]] = []
    for raw in legacy if isinstance(legacy, list) else [legacy]:
        vendor = raw.get("vendor_name") if isinstance(raw, dict) else None
        data = ext.decoded_legacy(raw.get("data")) if isinstance(raw, dict) else None
        if ext.checked(vendor_name=vendor, data=data) is None:
            raise _Refused(f"{owner}: the legacy custom_extensions entry of vendor {vendor!r} does not decode to "
                           f"a JSON object")
        entries.append({"vendor_name": vendor, "data": data})
    return entries


def _list_shapes(node: dict[str, Any], *, owner: str) -> None:
    """Refuse ``node`` when a member list of it, at any depth, is no list."""
    for key in _EXTENSIBLE:
        items = node.get(key)
        if items is not None and not isinstance(items, list):
            raise _Refused(f"{owner}: `{key}` is a {type(items).__name__}, not a list")
        for item in items or []:
            if isinstance(item, dict):
                _list_shapes(item, owner=f"{key[:-1]} {item.get('name')!r}")


def _legacy_extensions(node: dict[str, Any], *, owner: str) -> bool:
    """Move ``node``'s and its members' legacy ``custom_extensions`` into ``nonportable_extensions``; ``True`` when any
    was found. Raises ``_Refused`` for a legacy entry whose string is not a JSON object."""
    legacy = node.pop("custom_extensions", None)
    found = legacy is not None
    if found:
        existing = list(node.get("nonportable_extensions") or [])
        node["nonportable_extensions"] = existing + _decoded_legacy_entries(legacy, owner=owner)
    for key in _EXTENSIBLE:
        for item in node.get(key) or []:
            if isinstance(item, dict):
                label = f"{key[:-1]} {item.get('name')!r}"
                found = _legacy_extensions(item, owner=label) or found
    return found


# ---- legacy model-level metrics -----------------------------------------------

def _metric_text(expression: dict[str, Any]) -> tuple[str, str] | None:
    """The slot (``sql`` or a dialect token) and text a legacy metric is read from: ``sql``, then an ``ANSI_SQL``,
    then an ``OSSIE_SQL_2026`` entry, as the metric runs."""
    if expression.get("sql"):
        return "sql", expression["sql"]
    entries = expression.get("nonportable_dialects") or []
    for wanted in ("ANSI_SQL", "OSSIE_SQL_2026"):
        for entry in entries:
            if str(entry.get("dialect", "")).upper() == wanted:
                return entry["dialect"], entry["expression"]
    return None


def _declared_owners(doc: dict[str, Any]) -> dict[str, list[str]]:
    """Each casefolded field name to the datasets that declare it."""
    declared: dict[str, list[str]] = {}
    for dataset in doc.get("datasets") or []:
        for field in dataset.get("fields") or []:
            declared.setdefault(str(field.get("name")).casefold(), []).append(dataset["name"])
    return declared


def _write_metric_text(metric: dict[str, Any], *, slot: str, text: str) -> None:
    """Write ``text`` back into the metric's ``sql`` or its ``slot`` dialect entry."""
    if slot == "sql":
        metric["expression"]["sql"] = text
        return
    for entry in metric["expression"]["nonportable_dialects"]:
        if entry["dialect"] == slot:
            entry["expression"] = text


def _qualified(text: str, *, declared: dict[str, list[str]]) -> tuple[str | None, list[str], list[str]]:
    """``text`` with each bare column a single dataset declares written ``dataset.column``; the rewrites and the
    offenders (ambiguous or unresolvable bare columns). ``None`` when nothing changes or an offender remains."""
    tree, _ = parse_ossie_sql(text, "OSSIE_SQL_2026")
    if tree is None:
        return None, [], []
    rewrites, offenders = [], []
    for column in columns(tree, "OSSIE_SQL_2026"):
        if column.table:
            continue
        owners = declared.get(column.name.casefold(), [])
        if len(owners) != 1:
            offenders.append(column.name)
            continue
        column.set("table", exp.to_identifier(owners[0]))
        rewrites.append(f"{column.name} → {owners[0]}.{column.name}")
    if offenders or not rewrites:
        return None, rewrites, offenders
    return tree.sql(), rewrites, offenders


# ---- merged exports -----------------------------------------------------------

def _document_payload(data: dict[str, Any]) -> ext.DocumentPayload | None:
    found = [e for e in data.get("nonportable_extensions") or [] if isinstance(e, dict) and ext.is_slayer(e)]
    if len(found) != 1:
        return None
    raw = found[0].get("data")
    if not isinstance(raw, dict):
        return None
    try:
        payload = ext.decode(raw)
    except ValueError:
        return None
    return payload if isinstance(payload, ext.DocumentPayload) else None


def _boundaries(data: dict[str, Any]) -> list[ext.DocumentBoundary]:
    """The stored documents a merged export records in its document-level ``SLAYER`` entry."""
    payload = _document_payload(data)
    return list(payload.documents) if payload is not None else []


def _datasource_document(data: dict[str, Any], *, home: ext.DocumentBoundary | None, rest: list[dict[str, Any]],
                         boundaries: list[ext.DocumentBoundary], name: str) -> dict[str, Any]:
    """The datasource model of a merged export: datasets ``rest`` and the metrics no other recorded model claims."""
    datasource: dict[str, Any] = _sub_document(data, home) if home is not None else {"version": OSSIE_VERSION}
    datasource["name"] = name
    datasource["datasets"] = rest
    datasource.pop("relationships", None)
    claimed = {m.casefold() for b in boundaries if b is not home for m in b.metrics}
    metrics = [m for m in data.get("metrics") or [] if str(m.get("name")).casefold() not in claimed]
    if metrics:
        datasource["metrics"] = metrics
    return datasource


def _sub_document(data: dict[str, Any], boundary: ext.DocumentBoundary) -> dict[str, Any]:
    """The document ``boundary`` records, its members taken from the merged ``data`` as written."""

    def members(key: str, names: list[str]) -> list[dict[str, Any]]:
        wanted = {n.casefold() for n in names}
        return [e for e in data.get(key) or [] if str(e.get("name")).casefold() in wanted]

    doc: dict[str, Any] = {"version": OSSIE_VERSION, "name": boundary.name}
    for key, value in (("description", boundary.description), ("ai_context", boundary.ai_context),
                       ("datasets", members("datasets", boundary.datasets)),
                       ("relationships", members("relationships", boundary.relationships)),
                       ("metrics", members("metrics", boundary.metrics)),
                       ("nonportable_extensions", boundary.nonportable_extensions)):
        if value or (key == "ai_context" and value is not None):  # an empty ai_context is kept as written
            doc[key] = value
    return doc


def _stored_names(boundaries: list[ext.DocumentBoundary]) -> dict[str, str]:
    """The stored name of each relationship a merged export renamed, by its exported name."""
    return {r.exported: r.stored for b in boundaries for r in b.renamed_relationships or []}


def _restored_name(rel: dict[str, Any], *, stored: dict[str, str]) -> dict[str, Any]:
    name = stored.get(str(rel.get("name")))
    return ext.renamed_relationship(rel, name=name) if name is not None else rel


def _place(rel: dict[str, Any], *, docs: dict[str, dict[str, Any]], holders: dict[str, str]) -> None:
    """Put ``rel`` in core of the model holding both its datasets, else in the ``SLAYER`` entry of the model holding
    the dataset it restores on, restored as a stored document's relationship is."""
    home = holders.get(str(rel.get("from")).casefold())
    if home is not None and home == holders.get(str(rel.get("to")).casefold()):
        docs[home].setdefault("relationships", []).append(rel)
        return
    core = OssieRelationship.model_validate(rel)
    owner, relationship = restored_relationship(
        core, datasets=[d["name"] for doc in docs.values() for d in doc["datasets"]], notes=[])
    relationship = relationship.model_copy(update=ossie_attributes(
        relationship.meta, core))  # core has no place for its own Ossie content
    holder = holders.get(owner.casefold())
    if holder is None:
        return
    doc = docs[holder]
    payload = _document_payload(doc) or ext.DocumentPayload(entity=str(doc["name"]))
    payload.relationships = [*payload.relationships, ext.RelationshipDeclaration(dataset=owner,
                                                                                relationship=relationship)]
    kept = [e for e in doc.get("nonportable_extensions") or [] if not (isinstance(e, dict) and ext.is_slayer(e))]
    doc["nonportable_extensions"] = [*kept, ext.encode(payload, ossie=doc["name"])]


def _carried_fields(*, current: SlayerDataset, old: SlayerDataset) -> list[DatasetField]:
    """``current``'s fields, each with its ``old`` counterpart's SLayer-only settings."""
    fields = []
    for field in current.fields:
        before = old.get_field(field.name)
        if before is None:
            fields.append(field)
            continue
        fields.append(field.model_copy(update={
            "format": before.format, "hidden": before.hidden, "allowed_aggregations": before.allowed_aggregations,
            "granularity": before.granularity,
            "time_zone": before.time_zone if field.datatype is DataType.DATETIME and field.is_base else None,
            "meta": {k: v for k, v in (before.meta or {}).items() if not k.startswith("osi_")} or None,
        }))
    return fields


# ---- the import ---------------------------------------------------------------

def _portable_document(doc: dict[str, Any]) -> None:
    """Respell every field and metric expression of ``doc`` in place with the canonical portable-SQL writer."""
    entities = [e for d in doc.get("datasets") or [] if isinstance(d, dict)
                for e in [*(d.get("fields") or []), *(d.get("metrics") or [])]]
    for entity in [*entities, *(doc.get("metrics") or [])]:
        if isinstance(entity, dict) and "expression" in entity:
            entity["expression"] = portable_entity_expression(entity["expression"])


_REFERENCES: tuple[tuple[DocumentKind, str], ...] = (("ontology", "ontology_ref"),
                                                     ("semantic_model", "semantic_model_ref"))


def _reasons(exc: Exception) -> list[str]:
    reasons = getattr(exc, "reasons", None)
    return [str(r) for r in reasons] if reasons else [str(exc).splitlines()[0]]


def _sibling_texts(siblings: dict[str, Path]) -> tuple[dict[str, str], dict[str, str]]:
    """Each sibling file's text, and why each that does not read cannot; only a model referencing one is refused."""
    texts: dict[str, str] = {}
    problems: dict[str, str] = {}
    for name, path in siblings.items():
        try:
            texts[name] = path.read_text(encoding="utf-8")  # NOSONAR(S8707) — the folder the user imports
        except (OSError, UnicodeDecodeError) as exc:
            problems[name] = f"{name} cannot be read: {exc}"
    return texts, problems


def _read(file: Path) -> tuple[str, dict[str, Any], DocumentKind] | None:
    """A file's text, data and document kind; ``None`` for a dataset document (its model reads it); raises
    ``_Refused`` for anything else."""
    try:
        text = file.read_text(encoding="utf-8")  # NOSONAR(S8707) — reading the file the CLI user names is the feature
    except UnicodeDecodeError as exc:
        raise _Refused(f"the file is not UTF-8 text: {exc}") from None
    try:
        data = parse_document_text(text)
    except UnreadableDocumentError as exc:
        raise _Refused(*exc.reasons) from exc
    except RecursionError:
        raise _Refused("the document nests too deeply to read") from None
    if isinstance(data, dict) and "dataset" in data and "datasets" not in data:
        return None
    kind = document_kind(data)
    if kind is None or not isinstance(data, dict):
        raise _Refused("the file is none of a semantic-model document (root `datasets` or a legacy "
                       f"`semantic_model`), an ontology document (root `{CONCEPTS}`) or a mapping document (root "
                       "`concept_mappings`, `ontology_ref` and `semantic_model_ref`)")
    return text, data, kind


class _Undo:
    """Restores the ontology, semantic models and mappings an embedded-mapping upgrade wrote."""

    def __init__(self, *, storage: Any, data_source: str) -> None:
        self.storage = storage
        self.data_source = data_source
        self.steps: list[tuple[str, str, str | None]] = []

    async def ontology(self, name: str) -> None:
        held = await self.storage.get_ontology_text(name) if name in await self.storage.list_ontologies() else None
        self.steps.append(("ontology", name, held))

    async def semantic_model(self, name: str) -> None:
        self.steps.append(("semantic_model", name, await self.storage.get_semantic_model_text(
            name, data_source=self.data_source)))

    async def mapping(self, name: str) -> None:
        held = await self.storage.get_ontology_mapping_text(name, self.data_source) if (
            self.data_source, name) in await self.storage.list_ontology_mappings(self.data_source) else None
        self.steps.append(("mapping", name, held))

    async def run(self) -> None:
        for kind, name, held in reversed(self.steps):
            with contextlib.suppress(Exception):
                await self._restore(kind, name, held)

    async def _restore(self, kind: str, name: str, held: str | None) -> None:
        if kind == "mapping":
            if held is None:
                await self.storage.delete_ontology_mapping(name, self.data_source)
            else:
                await self.storage.save_ontology_mapping_text(data_source=self.data_source, name=name, text=held)
        elif kind == "semantic_model":
            if held is None:
                await self.storage.delete_semantic_model(name, data_source=self.data_source)
            else:
                await self.storage.save_semantic_model_text(data_source=self.data_source, name=name, text=held)
        elif held is None:
            await self.storage.delete_ontology(name)
        else:
            await self.storage.save_ontology_text(name=name, text=held)


class _Importer:
    def __init__(self, *, storage: Any, data_source: str, engine: SlayerQueryEngine | None) -> None:
        self.storage = storage
        self.data_source = data_source
        self.engine = engine
        self.result = OsiImportResult()
        self.refused_names: dict[DocumentKind, set[str]] = {"ontology": set(), "semantic_model": set(),
                                                            "mapping": set()}
        #: The dataset documents a model of this import references, resolved.
        self.referenced: set[Path] = set()

    def entry(self, kind: str, message: str, *, document: str | None = None, entity: str | None = None) -> None:
        self.result.entries.append(ImportEntry(kind=kind, document=document, entity=entity, message=message))

    def _read_all(self, path: Path) -> tuple[list[tuple[Path, str, dict[str, Any], DocumentKind]], list[Path]]:
        """Every document of ``path`` read, and the dataset documents among them (their models read them)."""
        read: list[tuple[Path, str, dict[str, Any], DocumentKind]] = []
        dataset_files: list[Path] = []
        for file in _files(path):
            try:
                found = _read(file)
            except _Refused as refused:
                self._refuse(file, refused)
                continue
            if found is None:
                dataset_files.append(file)
            else:
                read.append((file, *found))
        return read, dataset_files

    async def run(self, path: Path) -> OsiImportResult:
        read, dataset_files = self._read_all(path)
        for phase, step in (("ontology", self._ontology), ("semantic_model", self._semantic_model),
                            ("mapping", self._mapping)):
            for file, text, data, kind in read:
                if kind != phase:
                    continue
                try:
                    await step(file, text, data)
                except _Refused as refused:
                    self._refuse(file, refused)
                    self.refused_names[kind].add(str(data.get("name")))
        for file in dataset_files:
            if file.resolve() not in self.referenced:
                self.entry("not_imported", f"{file.name}: a dataset document no imported semantic model references; "
                           "not imported")
        return self.result

    def _refuse(self, file: Path, refused: _Refused) -> None:
        self.result.refused.append(ImportRefusal(file=str(file), reasons=refused.reasons))

    async def _semantic_model(self, file: Path, text: str, data: dict[str, Any]) -> None:
        _list_shapes(data, owner=f"semantic model {data.get('name')!r}")
        if "datasets" in data and "semantic_model" in data:
            raise _Refused("the document mixes the flat shape (`datasets` at its root) with a legacy `semantic_model` "
                           "wrapper")
        if "semantic_model" in data:
            await self._wrapper(data)
        elif is_split(data):
            await self._split_model(file, text, data)
        else:
            await self._flat(text, data)

    async def _split_model(self, file: Path, text: str, data: dict[str, Any]) -> None:
        """A split model document resolved against its own folder as Ossie's multi-file models define it, stored with
        the dataset documents it references; any resolution error refuses it whole."""
        if str(data.get("version")) != OSSIE_VERSION:
            raise _Refused(f"{file.name}: a split model document is of Ossie version {OSSIE_VERSION}, not "
                           f"{data.get('version')!r}")
        siblings = {p.name: p for p in file.parent.iterdir() if p.is_file() and p.suffix in _SUFFIXES}
        texts, problems = _sibling_texts(siblings)
        try:
            resolved = resolve(Folder(data_source=self.data_source, texts={**texts, file.name: text},
                                      problems=problems), file.name)
        except ModelResolutionError as exc:
            raise _Refused(*exc.reasons) from exc
        reasons = ossie_validity_errors(resolved.document)
        if reasons:
            raise _Refused(*(f"{file.name}: {r}" for r in reasons))
        files = {ref.file: texts[ref.file] for ref in resolved.refs.values()}
        self.referenced |= {siblings[f].resolve() for f in files}
        await self._store(str(data.get("name")), text, resolved.document, file=file.name, datasets=files)

    async def _flat(self, text: str, data: dict[str, Any]) -> None:
        version = str(data.get("version")) if data.get("version") is not None else None
        name = str(data.get("name"))
        if version not in (OSSIE_VERSION, *EARLIER_VERSIONS):
            raise _Refused(f"version {version!r} is not a known Ossie version (current: {OSSIE_VERSION}; earlier: "
                           f"{', '.join(EARLIER_VERSIONS)})")
        changes: list[str] = []
        if version != OSSIE_VERSION:
            changes.append(f"version {version} upgraded to {OSSIE_VERSION}")
            changes += [f"root-level `{k}` removed" for k in ("dialects", "vendors") if k in data]
        upgraded = json.loads(json.dumps(data, default=str))
        legacy = _legacy_extensions(upgraded, owner=f"semantic model {name!r}")
        respelled = await self._respelled(upgraded)
        if respelled is not None:
            upgraded = respelled
            changes.append(_RESPELLED)
        if changes or legacy:
            _portable_document(upgraded)
            upgraded["version"] = OSSIE_VERSION
            for key in ("dialects", "vendors"):
                upgraded.pop(key, None)
            text = edit_text(text, lambda _plain: upgraded)
        for change in changes:
            self.entry("upgraded", change, document=name)
        if legacy:
            self.entry("legacy_extensions", "legacy `custom_extensions` entries read as `nonportable_extensions`",
                       document=name)
        data = parse_document_text(text)
        boundaries = _boundaries(data)
        if boundaries:
            await self._split(data, boundaries)
        else:
            await self._store(name, text, data)

    async def _split(self, data: dict[str, Any], boundaries: list[ext.DocumentBoundary]) -> None:
        """A merged export: each stored model it records split back out, the other datasets into the datasource model,
        each relationship on the model holding its ``from`` dataset."""
        reasons = ossie_validity_errors(data)
        if reasons:
            raise _Refused(*reasons)
        home = next((b for b in boundaries if b.name == self.data_source), None)
        # A model none of whose datasets the document holds (a subset export) is not restored.
        docs = {b.name: doc for b in boundaries if b is not home and (doc := _sub_document(data, b)).get("datasets")}
        stored = _stored_names(boundaries)
        for doc in docs.values():
            if doc.get("relationships"):
                doc["relationships"] = [_restored_name(r, stored=stored) for r in doc["relationships"]]
        holders = {d["name"].casefold(): name for name, doc in docs.items() for d in doc["datasets"]}
        rest = [d for d in data["datasets"] if d["name"].casefold() not in holders]
        if rest:
            docs[self.data_source] = _datasource_document(data, home=home, rest=rest, boundaries=boundaries,
                                                          name=self.data_source)
            holders.update({d["name"].casefold(): self.data_source for d in rest})
        recorded = {r.casefold() for b in boundaries if b is not home for r in b.relationships}
        for rel in data.get("relationships") or []:
            if str(rel.get("name")).casefold() not in recorded:
                _place(_restored_name(rel, stored=stored), docs=docs, holders=holders)
        for name, doc in docs.items():
            if name != self.data_source:
                self.entry("split", f"semantic model {name!r} split out of the merged document", document=name)
                await self._store(name, dump_yaml(doc), doc)
        if rest:
            await self._store_datasource_model(docs[self.data_source], rest=rest, merge=home is None)

    async def _store_datasource_model(self, document: dict[str, Any], *, rest: list[dict[str, Any]],
                                      merge: bool) -> None:
        try:
            await self.storage.store_split_model(data_source=self.data_source, document=document, merge=merge)
        except Exception as exc:  # noqa: BLE001 — a store refusal (a name collision) refuses the export
            raise _Refused(str(exc).splitlines()[0]) from exc
        self.result.stored.append(self.data_source)
        for dataset in rest:
            self.entry("datasource_model", f"dataset {dataset['name']!r} stored in the datasource model "
                       f"{self.data_source!r}", entity=dataset["name"])

    async def _wrapper(self, data: dict[str, Any]) -> None:
        version = data.get("version")
        if version is not None and str(version) == OSSIE_VERSION:
            raise _Refused(f"a {OSSIE_VERSION} document is flat: its semantic model sits at the root, not under "
                           "`semantic_model`")
        models = data["semantic_model"]
        models = [models] if isinstance(models, dict) else models
        if not isinstance(models, list) or not models or not all(isinstance(m, dict) for m in models):
            raise _Refused("the legacy `semantic_model` wrapper holds no models (it must be a model or a non-empty "
                           "list of models)")
        for model in models:
            doc = {"version": OSSIE_VERSION, **{k: v for k, v in model.items() if k != "version"}}
            name = str(doc.get("name"))
            _list_shapes(doc, owner=f"semantic model {name!r}")
            respelled = await self._respelled(doc)
            if respelled is not None:
                doc = respelled
                self.entry("upgraded", _RESPELLED, document=name)
            if _legacy_extensions(doc, owner=f"semantic model {name!r}"):
                self.entry("legacy_extensions", "legacy `custom_extensions` entries read as `nonportable_extensions`",
                           document=name)
            self.entry("split", f"model {name!r} of the legacy wrapper stored as its own flat document",
                       document=name)
            self.entry("upgraded", f"legacy version {version or 'unset'} upgraded to {OSSIE_VERSION}", document=name)
            await self._declare_columns(doc)
            self._qualify_metrics(doc)
            _portable_document(doc)
            await self._store(name, dump_yaml(doc), doc)

    async def _respelled(self, doc: dict[str, Any]) -> dict[str, Any] | None:
        """``doc`` with the earlier expression key ``dialects`` spelled ``nonportable_dialects`` (``None`` when it uses
        none); refused when one expression spells it both ways."""
        try:
            upgraded, respelled = await self.storage.respelled_document(doc, data_source=self.data_source)
        except OssieDocumentInvalidError as exc:
            raise _Refused(*exc.reasons) from exc
        return upgraded if respelled else None

    async def _declare_columns(self, doc: dict[str, Any]) -> None:
        """Declare each introspected source column no field declares (a legacy dataset exposed them all)."""
        name = str(doc.get("name"))
        datasource = await self.storage.get_datasource(self.data_source)
        if datasource is None:
            raise _Refused(f"upgrading legacy model {name!r} introspects its sources, and datasource "
                           f"{self.data_source!r} does not exist")
        engine = self.engine or SlayerQueryEngine(storage=self.storage)
        client = engine.client_for(datasource)
        for dataset in doc.get("datasets") or []:
            live = await self._introspected(client=client, dataset=dataset)
            if live is None:
                continue
            self._declare_missing_fields(dataset=dataset, live=live, document=name)

    def _declare_missing_fields(self, *, dataset: dict[str, Any], live: SlayerDataset, document: str) -> None:
        declared = {str(f.get("name")).casefold() for f in dataset.get("fields") or []}
        for column in live.fields:
            if column.name.casefold() in declared:
                continue
            field: dict[str, Any] = {"name": column.name, "expression": {"sql": column.name}}
            if column.datatype is not None and column.datatype.value != "Array":
                field["datatype"] = column.datatype.value
            dataset.setdefault("fields", []).append(field)
            self.entry("field_added", f"source column {column.name!r} declared as a field of "
                       f"{dataset['name']!r}", document=document, entity=f"{dataset['name']}.{column.name}")

    async def _introspected(self, *, client: Any, dataset: dict[str, Any]) -> SlayerDataset | None:
        """The legacy dataset's introspected source table; ``None`` for a query source."""
        parsed = parse_source(dataset.get("source", ""))
        if parsed.is_query or parsed.table is None:
            return None
        try:
            return await introspect_table_to_dataset(client=client, table_name=parsed.table, ref=None,
                                                     data_source=self.data_source, dataset_name=dataset["name"])
        except Exception as exc:  # noqa: BLE001 — the upgrade needs the source; refused with the reason
            raise _Refused(f"dataset {dataset['name']!r}: its source {dataset['source']!r} does not introspect "
                           f"({exc}); a legacy document needs a reachable datasource to upgrade") from exc

    def _qualify_metrics(self, doc: dict[str, Any]) -> None:
        name = str(doc.get("name"))
        declared = _declared_owners(doc)
        for metric in doc.get("metrics") or []:
            slot = _metric_text(metric.get("expression") or {})
            if slot is None:
                continue
            text, rewrites, offenders = _qualified(slot[1], declared=declared)
            if offenders:
                self.entry("not_evaluable", f"metric {metric['name']!r} reads {', '.join(map(repr, offenders))}, "
                           "which no single dataset declares; stored as written", document=name,
                           entity=metric["name"])
            if text is None:
                continue
            _write_metric_text(metric, slot=slot[0], text=text)
            self.entry("qualified", f"metric {metric['name']!r}: {'; '.join(rewrites)}", document=name,
                       entity=metric["name"])

    async def _store(self, name: str, text: str, data: dict[str, Any], *, file: str | None = None,
                     datasets: dict[str, str] | None = None) -> None:
        """Store document ``name`` (``data``: its resolved form); a split one with its dataset documents ``datasets``
        under their file names and its own ``file``."""
        reasons = ossie_validity_errors(data)
        if reasons:
            raise _Refused(*reasons)
        if (self.data_source, name) in await self.storage.list_semantic_models(self.data_source):
            self.entry("replaced", f"semantic model {name!r} replaced", document=name)
        replaced = await self._converted(name, data)
        try:
            await self.storage.adopt_semantic_model(data_source=self.data_source, name=name, text=text,
                                                    replacing=[d.name for d in replaced],
                                                    **({"datasets": datasets, "file": file} if datasets else {}))
        except Exception as exc:  # noqa: BLE001 — a store refusal (a name collision) refuses this document only
            raise _Refused(str(exc).splitlines()[0]) from exc
        self.result.stored.append(name)
        for warning in validity_warnings(data):
            self.entry("validity_warning", warning, document=name)
        for old in replaced:
            await self._carry(name, data, old)
        await self._report_unevaluable(name)

    async def _converted(self, name: str, data: dict[str, Any]) -> list[SlayerDataset]:
        """The standalone datasets a 1.x import stored from document ``name`` that this document declares."""
        out = []
        for member in data.get("datasets") or []:
            if await self.storage.semantic_model_owner(member["name"], data_source=self.data_source) not in (
                    None, self.data_source):
                continue
            dataset = await self.storage.get_dataset(member["name"], data_source=self.data_source)
            origin = ((dataset.meta or {}).get("osi_semantic_model") or {}) if dataset is not None else {}
            if dataset is not None and isinstance(origin, dict) and origin.get("name") == name:
                out.append(dataset)
        return out

    async def _carry(self, name: str, data: dict[str, Any], old: SlayerDataset) -> None:
        """Carry ``old``'s SLayer-only content onto its document dataset; list what the document no longer declares."""
        current = await self.storage.get_dataset(old.name, data_source=self.data_source)
        if current is None:
            return
        model_metrics = {str(m["name"]).casefold() for m in data.get("metrics") or []}
        fields = _carried_fields(current=current, old=old)
        for field in old.fields:
            if current.get_field(field.name) is None:
                self.entry("unexpressed", f"field {field.name!r} of the replaced dataset {old.name!r} is not declared "
                           "by the document; its settings were not carried", document=name,
                           entity=f"{old.name}.{field.name}")
        metrics = list(current.metrics)
        held = {m.name.casefold() for m in current.metrics}
        for metric in old.metrics:
            if metric.name.casefold() in model_metrics:
                self.entry("moved_metric", f"metric {metric.name!r} anchored on {old.name!r} is now the document's "
                           f"model-scoped metric {metric.name!r}", document=name, entity=metric.name)
            elif metric.name.casefold() not in held:
                metrics.append(metric.model_copy(update={"meta": None}))
        meta = {k: v for k, v in (old.meta or {}).items() if not k.startswith("osi_")} or None
        carried = current.model_copy(update={
            "fields": fields, "metrics": metrics, "hidden": old.hidden, "access_tags": list(old.access_tags),
            "aggregations": list(old.aggregations), "filters": list(old.filters), "meta": meta,
        })
        if carried != current:
            await self.storage.save_dataset_extensions(carried)

    # ---- ontology and mapping documents -------------------------------------

    async def _ontology(self, file: Path, text: str, data: dict[str, Any]) -> None:
        if "ontology_mappings" in data:
            await self._embedded(file, text, data)
            return
        await self._store_ontology(name=str(data.get("name")), text=text)

    async def _store_ontology(self, *, name: str, text: str) -> None:
        replacing = name in await self.storage.list_ontologies()
        try:
            await self.storage.save_ontology_text(name=name, text=text)
        except ValueError as exc:
            raise _Refused(*_reasons(exc)) from exc
        if replacing:
            self.entry("replaced", f"ontology {name!r} replaced", document=name)
        self.result.ontologies.append(name)

    async def _mapping(self, _file: Path, text: str, data: dict[str, Any]) -> None:
        name = str(data.get("name"))
        for kind, key in _REFERENCES:
            reference = data.get(key)
            referenced = str(reference.get("name")) if isinstance(reference, dict) else None
            if referenced in self.refused_names[kind]:
                raise _Refused(f"{key}: {kind.replace('_', '-')} document {referenced!r} was refused in this import")
        await self._store_mapping(name=name, text=text)

    async def _store_mapping(self, *, name: str, text: str) -> None:
        replacing = (self.data_source, name) in await self.storage.list_ontology_mappings(self.data_source)
        try:
            notes = await self.storage.save_ontology_mapping_text(data_source=self.data_source, name=name, text=text)
        except ValueError as exc:
            raise _Refused(*_reasons(exc)) from exc
        if replacing:
            self.entry("replaced", f"mapping {name!r} replaced", document=name)
        self.result.mappings.append(name)
        for note in notes:
            self.entry("not_checked", note, document=name)

    async def _embedded(self, file: Path, text: str, data: dict[str, Any]) -> None:
        """An ontology with the deprecated ``ontology_mappings``: its inline semantic models and standalone mappings
        stored too, or nothing of it."""
        name = str(data.get("name"))
        reasons = ontology_reasons(data)
        if reasons:
            raise _Refused(*reasons)
        entries = [e for e in data.get("ontology_mappings") or [] if isinstance(e, dict)]
        undo = _Undo(storage=self.storage, data_source=self.data_source)
        reported = self.result.model_copy(deep=True)
        await undo.ontology(name)
        await self._store_ontology(name=name, text=edit_text(text, lambda doc: {
            k: v for k, v in doc.items() if k != "ontology_mappings"}))
        try:
            for entry in entries:
                model = {"version": OSSIE_VERSION, **(entry.get("semantic_model") or {})}
                model_name = str(model.get("name"))
                await undo.semantic_model(model_name)
                await self._store(model_name, dump_yaml(model), model)
                mapping = {"version": OSSIE_VERSION, "name": entry.get("name"),
                           **({"description": entry["description"]} if "description" in entry else {}),
                           "ontology_ref": {"name": name}, "semantic_model_ref": {"name": model_name},
                           "concept_mappings": entry.get("concept_mappings") or []}
                await undo.mapping(str(entry.get("name")))
                await self._store_mapping(name=str(entry.get("name")), text=dump_yaml(mapping))
        except _Refused:
            await undo.run()
            self.result = reported
            raise
        self.entry("upgraded", f"{file.name}: the deprecated embedded `ontology_mappings` stored as the standalone "
                   f"mapping(s) {', '.join(repr(e.get('name')) for e in entries)}", document=name)

    async def _report_unevaluable(self, name: str) -> None:
        loaded, _ = await self.storage.load_datasets(data_source=self.data_source)
        for dataset in loaded:
            if dataset.semantic_model != name:
                continue
            for entity in [*dataset.fields, *dataset.metrics]:
                if entity.load_warning is not None:
                    self.entry("not_evaluable", f"{entity.name!r} {entity.load_warning}", document=name,
                               entity=entity.name)
        for metric in await self.storage.list_model_scoped_metrics(self.data_source):
            known = {e.entity for e in self.result.entries if e.kind == "not_evaluable" and e.document == name}
            if metric.semantic_model == name and metric.load_warning is not None and metric.name not in known:
                self.entry("not_evaluable", f"{metric.name!r} {metric.load_warning}", document=name,
                           entity=metric.name)


async def import_osi(*, storage: Any, path: Path | str, data_source: str,
                     engine: SlayerQueryEngine | None = None) -> OsiImportResult:
    """Import the Ossie document(s) at ``path`` (a file or a folder) into ``data_source``."""
    return await _Importer(storage=storage, data_source=data_source, engine=engine).run(Path(path))

