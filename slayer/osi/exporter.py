"""Export one datasource's SLayer datasets as a current-spec Ossie document.

Everything Ossie defines with SLayer's meaning goes out as Ossie; SLayer-only
content travels in one ``SLAYER`` non-portable extension per entity; everything else
is reported (entity, reason, workaround), never silently dropped.
"""

from __future__ import annotations

import itertools
import warnings
from pathlib import Path
from typing import Any

from pydantic import Field
import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.document_text import edit_text, parse_document_text, without_vendor
from slayer.core.deprecation import outside_stacklevel
from slayer.core.errors import (
    AmbiguousReferenceError, OssieDocumentInvalidError, StoredDocumentLoadError, UnreadableDocumentError,
)
from slayer.core.names import match_name
from slayer.core.warnings import SlayerUnloadableDocumentWarning, UnloadableDocumentWarning
from slayer.core.field_expression import OSSIE_SQL, token
from slayer.core.enums import JoinType, RelationshipCardinality
from slayer.core.models import (
    DatasetRelationship,
    DatasourceConfig,
    SlayerDataset,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ingest_report import ConversionReport, ConversionWarning
from slayer.core import slayer_extension as ext
from slayer.sql.ossie_dialects import expression_digest, source_digest
from slayer.sql.ossie_source import ossie_source, source_table, table_identifier
from slayer.osi.yaml_writer import dump_yaml
from slayer.core.ossie_expression import OSIExpression
from slayer.core.ossie_validity import parse_ossie_sql
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import SqlDialect
from slayer.storage.document_mapping import same_expression
from slayer.storage.ossie_render import Admission, OssieRenderer, RenderedDataset, RenderedMetric, admission, slayer_meta
from slayer.storage.stored_layout import DATASET_SUFFIX, MODEL_SUFFIX, file_name, iri_of, is_split

OSSIE_VERSION = "0.3.0.dev0"


class OsiExportError(Exception):
    """An export request names an unknown datasource or dataset, or nothing is exportable."""


class OsiExportResult(ConversionReport):
    """The exported Ossie document, its text and its report; a split export's files by name, as written."""
    document: dict[str, Any] = Field(default_factory=dict)
    text: str = ""
    files: dict[str, str] = Field(default_factory=dict)


def split_files(document: dict[str, Any]) -> dict[str, str]:
    """``document`` as Ossie's multi-file models split it: one model document referencing one dataset document per
    dataset, in order; file names by the stored file-name rule."""
    taken: list[str] = []
    model_file = file_name(str(document.get("name")), suffix=MODEL_SUFFIX, taken=taken)
    taken.append(model_file)
    files: dict[str, str] = {}
    references: list[dict[str, Any]] = []
    for dataset in document.get("datasets") or []:
        name = str(dataset.get("name"))
        file = file_name(name, suffix=DATASET_SUFFIX, taken=taken)
        taken.append(file)
        files[file] = dump_yaml({"version": document.get("version"), "dataset": dataset})
        references.append({"name": name, "iri": iri_of(file)})
    model = {k: references if k == "datasets" else v for k, v in document.items()}
    return {model_file: dump_yaml(model), **files}


def write_split(files: dict[str, str], *, out: Path) -> None:
    """Write ``files`` into the folder ``out``; ``OsiExportError`` naming any that exists, writing nothing."""
    existing = [f for f in files if (out / f).exists()]
    if existing:
        raise OsiExportError(f"{out} already holds {', '.join(existing)}; a split export never overwrites a file. "
                             "Export into an empty folder.")
    out.mkdir(parents=True, exist_ok=True)
    for file, text in files.items():
        (out / file).write_text(text, encoding="utf-8")  # NOSONAR(S8707) — the folder the user names is the feature


def _payload_of(entity: dict[str, Any]) -> Any:
    """``entity``'s sole ``SLAYER`` payload, decoded; ``None`` when it has none or it does not decode."""
    found = [e for e in entity.get("nonportable_extensions") or [] if isinstance(e, dict) and ext.is_slayer(e)]
    if len(found) != 1 or not isinstance(found[0].get("data"), dict):
        return None
    try:
        return ext.decode(found[0]["data"])
    except ValueError:
        return None


def _holds_composite(entity: dict[str, Any]) -> bool:
    """Whether stored ``entity``'s ``SLAYER`` entry defines a composite."""
    payload = _payload_of(entity)
    return isinstance(payload, ext.DatasetPayload) and payload.source.composite is not None


def _field_changes_core(field: dict[str, Any]) -> bool:
    payload = _payload_of(field)
    if not isinstance(payload, ext.FieldPayload):
        return False
    content = payload.field
    return content.filter is not None or content.sql is not None or (
        content.expression is not None and not same_expression(content.expression, field.get("expression")))


def _metric_changes_core(metric: dict[str, Any]) -> bool:
    """Whether a stored metric's ``SLAYER`` entry restores a definition other than core's text."""
    payload = _payload_of(metric)
    return isinstance(payload, ext.MetricPayload) and not same_expression(payload.metric.expression,
                                                                           metric.get("expression"))


def _source_changes_core(source: ext.SourceStructure, *, core: Any, dialect: SqlDialect) -> bool:
    """Whether a dataset's ``SLAYER`` source structure means anything but its core ``source``."""
    if source.filters or source.source_queries or source.sql or source.query_variables:
        return True
    core_table = source_table(core, dialect=dialect) if table_identifier(core) is not None else str(core or "")
    return source.sql_table is not None and ossie_source(source.sql_table, dialect=dialect) != ossie_source(
        core_table, dialect=dialect)


def _dataset_changes_core(entity: dict[str, Any], *, dialect: SqlDialect, members: bool = True) -> bool:
    """Whether a stored dataset's own ``SLAYER`` entry changes what its core means (a row filter, a query-backed or
    ``sql``-structured source) or, with ``members``, adds SLayer-only fields, metrics or relationships."""
    payload = _payload_of(entity)
    return isinstance(payload, ext.DatasetPayload) and (
        _source_changes_core(payload.source, core=entity.get("source"), dialect=dialect)
        or (members and bool(payload.fields or payload.metrics or payload.relationships)))


def changes_core(entity: dict[str, Any], *, dialect: SqlDialect) -> bool:
    """Whether a stored dataset's ``SLAYER`` content may change what its core means: its own entry does, or a field
    or metric entry restores another definition than core's text (which the export then checks by rendering it)."""
    return _dataset_changes_core(entity, dialect=dialect) or any(
        _field_changes_core(f) for f in entity.get("fields") or []) or any(
        _metric_changes_core(m) for m in entity.get("metrics") or [])


def _without_crossing(extensions: list[dict[str, Any]], *, name: str) -> list[dict[str, Any]]:
    """A model's extension entries without the relationships its ``SLAYER`` entry holds into other models (an
    export writes them as core relationships)."""
    out = []
    for entry in extensions:
        payload = _payload_of({"nonportable_extensions": [entry]}) if ext.is_slayer(entry) else None
        if isinstance(payload, ext.DocumentPayload) and payload.relationships:
            kept = payload.model_copy(update={"relationships": []})
            if kept.model_copy(update={"fingerprint": ""}) != ext.DocumentPayload(entity=kept.entity):
                out.append(ext.encode(kept, ossie=name))
            continue
        out.append(entry)
    return out


def _names_one(identifier: exp.Identifier, names: set[str]) -> bool:
    """Whether a dataset reference reaches one of ``names``: exactly when quoted, else in any case."""
    try:
        return match_name(name=identifier.name, declared=names, quoted=bool(identifier.quoted)) is not None
    except AmbiguousReferenceError:
        return True


class _Exporter(OssieRenderer):
    """Exports a datasource: its stored datasets as stored where their ``SLAYER`` content changes no core, the rest
    rendered."""

    def __init__(self, *, config: DatasourceConfig, datasets: dict[str, SlayerDataset], selected: list[str],
                 virtual: dict[str, SlayerDataset | Exception], extensions: bool,
                 resolved: dict[str, SlayerDataset | Exception] | None = None,
                 documents: list[dict[str, Any]] | None = None,
                 crossing: list[ext.RelationshipDeclaration] | None = None, subset: bool = False) -> None:
        super().__init__(config=config, datasets=datasets, selected=selected, virtual=virtual, extensions=extensions,
                         resolved=resolved)
        #: The stored models (resolved), merged.
        self.documents = documents or []
        entities = {d["name"]: d for doc in self.documents for d in doc["datasets"]}
        #: Whether the export is a ``--datasets`` selection.
        self.subset = subset
        #: Each exported loaded dataset's stored entity; a composite exported without extensions has none: it renders
        #: as the dataset of its rows.
        self.stored = {n: e for n, e in entities.items()
                       if n in datasets and n in selected and (extensions or not _holds_composite(e))}
        #: Stored datasets SLayer loads inert: exported as written (a subset holds none).
        self.inert = {} if self.subset else {n: e for n, e in entities.items() if n not in datasets}
        self._entities = entities
        self._admissions: dict[str, Admission] = {}
        #: Stored datasets whose SLAYER content changes nothing in their core, and composites: exported as stored.
        self.fixed = {n: e for n, e in self.stored.items() if _holds_composite(e) or not self._changes_core(n, e)}
        #: Relationships the stored models hold from one model's dataset into another's.
        self.crossing = crossing or []
        #: The exported name of each stored relationship a merged export renames, by ``(model, stored name)``.
        self._renamed: dict[tuple[str, str], str] = {}

    def _admission(self, name: str) -> Admission:
        """What core holds of loaded dataset ``name`` as the export renders it."""
        if name not in self._admissions:
            self._admissions[name] = admission(
                self.datasets[name], config=self.config, source=self._entities[name].get("source"),
                peers=self.datasets, stored=self._entities)
        return self._admissions[name]

    def _report_members(self, name: str, entity: dict[str, Any]) -> None:
        """Report a stored dataset's SLayer-only fields and metrics, which travel in its stored entry, and each key of
        its entry over core fields, which Ossie cannot hold; a composite once, as held in its entry."""
        payload = _payload_of(entity)
        if not isinstance(payload, ext.DatasetPayload):
            return
        if payload.source.composite is not None:
            self._report(f"Composite dataset {name!r} is held in its SLAYER entry: its members, bindings and what "
                         "they expose; its core source is its name.", severity="info", category="extension_only",
                         suggestion="Re-import the document with `slayer import-osi` to restore it; other Ossie "
                                    "tools do not see it.", dataset=name)
            return
        core = {str(f.get("name")) for f in entity.get("fields") or []}
        keys = [("primary key", list(payload.primary_key))] if payload.primary_key else []
        for kind, key in [*keys, *(("unique key", list(k)) for k in payload.unique_keys)]:
            if set(key) <= core:
                self._report(f"The {kind} {key} of {name!r} names fields that are not plain, unfiltered fields; "
                             f"not exported.", severity="dropped", category="key",
                             suggestion="Key on plain, unfiltered fields of the dataset.", dataset=name)
        self._report_range_keys(self.datasets[name])
        if not (payload.fields or payload.metrics):
            return
        members = {f.name for f in payload.fields} | {m.name for m in payload.metrics}
        self.notes += [n for n in self._admission(name).notes
                       if n.category == "extension_only" and (n.metric_name in members or n.field_name in members)]

    def _renders_members(self, name: str, entity: dict[str, Any]) -> bool:
        """Whether the rendering puts one of a stored dataset's SLayer-only members into core."""
        payload = _payload_of(entity)
        if not isinstance(payload, ext.DatasetPayload) or not (
                payload.fields or payload.metrics or payload.relationships):
            return False
        admitted = self._admission(name)
        placed = {n for _, n in admitted.placed.keys()} | set(admitted.model_scoped)
        own = self.datasets[name].relationships
        return any(f.name in admitted.fields for f in payload.fields) or any(
            m.name in placed for m in payload.metrics) or any(
            i in admitted.relationships for i, r in enumerate(own) if r in payload.relationships)

    def _field_restated(self, home: str, field: dict[str, Any]) -> bool:
        """Whether a stored field means what its ``SLAYER`` entry restores: its core is that definition rendered."""
        if not _field_changes_core(field):
            return True
        rendered = self._admission(home).fields.get(str(field.get("name")))
        return rendered is not None and same_expression(rendered, field.get("expression"), on=self.token)

    def _metric_restated(self, holder: str, metric: dict[str, Any]) -> bool:
        """Whether a stored metric means what its ``SLAYER`` entry restores: its core is that definition rendered,
        on its home dataset or relocated here."""
        payload = _payload_of(metric)
        if not _metric_changes_core(metric) or not isinstance(payload, ext.MetricPayload):
            return True
        if payload.dataset not in self.datasets or payload.dataset not in self._entities:
            return False
        rendered = self._admission(payload.dataset).placed.get((holder, payload.metric.name))
        return rendered is not None and same_expression(rendered, metric.get("expression"), on=self.token)

    def _changes_core(self, name: str, entity: dict[str, Any]) -> bool:
        # SLayer-only members ride in the stored entry unless the rendering puts one in core, or must be reported.
        if _dataset_changes_core(entity, dialect=self.dialect, members=not self.extensions or self.subset):
            return True
        if self._renders_members(name, entity):
            return True
        return not all(self._field_restated(name, f) for f in entity.get("fields") or []) or not all(
            self._metric_restated(name, m) for m in entity.get("metrics") or [])

    @property
    def entries(self) -> list[ConversionWarning]:
        return [ConversionWarning.model_validate(n.model_dump(exclude={"field_name"})) for n in self.notes]

    # ---- top level ----

    def run(self) -> OsiExportResult:
        self._collect_datasets()
        own = [n for n in self.osi_datasets if n not in self.fixed]
        for name in own:
            self._fields(name)
        for name in own:
            self._keys(name)
        self._collect_relationships(own)
        metrics = [m for name in own for m in self._metrics(name)]
        self._name_entities(metrics)
        self.exported = {(m.home.casefold(), (m.metric.name or "").casefold()): (m.dataset, m.name)
                         for m in metrics if m.scope == "dataset" and m.name}
        for metric in metrics:
            self._place(metric)
        return OsiExportResult(document=self._document(), warnings=self.entries)

    def _collect_datasets(self) -> None:
        for name, entity in self.fixed.items():
            if not self._refused_access(name):
                self._fixed_dataset(name, entity)
                self._report_members(name, entity)
        for name in self.selected:
            if name not in self.fixed:
                self._dataset(name)
        if not self.osi_datasets:
            reasons = "; ".join(e.message for e in self.entries) or "it has no datasets"
            raise OsiExportError(f"Nothing to export from datasource {self.config.name!r}: {reasons}")

    def _collect_relationships(self, own: list[str]) -> None:
        for name in own:
            if name not in self.stored:  # a stored dataset's relationships are its models' own, exported with them
                for relationship in self.datasets[name].relationships:
                    self._relationship(name, relationship)
        for declaration in self.crossing:  # a target left out is reported by the rendering
            if declaration.dataset in self.osi_datasets:
                self._relationship(declaration.dataset, declaration.relationship)
        for name in self.stored:  # the SLayer-only ones: reported, or exported where they now render
            for relationship in self._slayer_only_relationships(name):
                self._relationship(name, relationship)

    def _slayer_only_relationships(self, name: str) -> list[DatasetRelationship]:
        payload = _payload_of(self.stored[name])
        held = isinstance(payload, ext.DatasetPayload) and name in self.osi_datasets
        return list(payload.relationships) if held else []

    # ---- datasets and sources ----

    # ---- document ----

    def _shared_semantic_model(self) -> dict[str, Any] | None:
        shared = [(ds.dataset.meta or {}).get("osi_semantic_model") for ds in self.osi_datasets.values()]
        first = shared[0]
        if isinstance(first, dict) and first.get("name") and all(s == first for s in shared):
            return first
        return None

    def _document_header(self, semantic: dict[str, Any] | None) -> dict[str, Any]:
        """Version, name, description and AI context: the shared semantic model's, else the datasource's."""
        document: dict[str, Any] = {"version": OSSIE_VERSION}
        if semantic is None:
            document["name"] = self.config.name
            if self.config.description:
                document["description"] = self.config.description
            return document
        document["name"] = semantic["name"]
        if semantic.get("description"):
            document["description"] = semantic["description"]
        if semantic.get("ai_context"):
            document["ai_context"] = semantic["ai_context"]
        return document

    def _entity(self, name: str, ds: RenderedDataset) -> dict[str, Any]:
        if name in self.fixed:
            return self._fixed_entity(name, ds)
        return self._overlaid(name, ds) if name in self.stored else self._dataset_entity(ds)

    def _root(self) -> tuple[dict[str, Any] | None, list[Any]]:
        """The document root's semantic model (``None``: the datasource's) and foreign extensions."""
        semantic = self._shared_semantic_model()
        if semantic is not None or len(self.documents) != 1:
            return semantic, []
        only = self.documents[0]  # the export is that one stored model: its own root
        root = [e for e in only.get("nonportable_extensions") or [] if not ext.is_slayer(e)]
        if only.get("name") != self.config.name:  # the datasource model's root is the datasource's
            semantic = {k: only.get(k) for k in ("name", "description", "ai_context")}
        return semantic, root

    def _inert_entities(self) -> dict[str, dict[str, Any]]:
        """Each inert stored dataset as written; one whose access tags would not travel is left out and reported."""
        out: dict[str, dict[str, Any]] = {}
        for name, entity in self.inert.items():
            if self.extensions or not _access_tags(entity):
                out[name] = self._verbatim(entity)
            else:
                self._report_refused_access(name)
        return out

    def _merged_relationships(self, held: set[str]) -> list[dict[str, Any]]:
        """The stored models' relationships among the exported datasets, then the rendered ones; a stored name an
        earlier model's relationship holds is made unique."""
        stored = [(str(doc["name"]), r) for doc in self.documents for r in doc.get("relationships") or []
                  if self._holds_ends(r, held=held)]
        rendered = [self._relationship_entity(r) for r in sorted(
            self.relationships, key=lambda r: (r.from_dataset, r.to, r.from_columns, r.to_columns))]
        taken = {str(r["name"]).casefold() for r in [*(r for _, r in stored), *rendered]}
        seen: set[str] = set()
        out: list[dict[str, Any]] = []
        for model, rel in stored:
            name = str(rel["name"])
            if name.casefold() in seen:
                rel = self._renamed_relationship(rel, model=model, taken=taken)
            seen.add(name.casefold())
            out.append(self._stored_relationship(rel))
        return [*out, *rendered]

    def _renamed_relationship(self, rel: dict[str, Any], *, model: str, taken: set[str]) -> dict[str, Any]:
        """Stored relationship ``rel`` of ``model`` under the first free ``<name>_<n>``, reported."""
        name = str(rel["name"])
        fresh = next(c for n in itertools.count(2) if (c := f"{name}_{n}").casefold() not in taken)
        taken.add(fresh.casefold())
        self._renamed[(model, name)] = fresh
        restored = "importing the export restores its name" if self.extensions else "it imports back under that name"
        self._report(f"Relationship {name!r} of semantic model {model!r} is exported as {fresh!r}, because another "
                     f"model's relationship holds its name; {restored}.", severity="info", category="relationship",
                     suggestion="Give the relationships of the datasource's models different names.",
                     dataset=str(rel.get("from")))
        return ext.renamed_relationship(rel, name=fresh)

    def _document(self) -> dict[str, Any]:
        semantic, root = self._root()
        document = self._document_header(semantic)
        entities = {name: self._entity(name, ds) for name, ds in self.osi_datasets.items()}
        entities.update(self._inert_entities())
        document["datasets"] = [entities[name] for name in sorted(entities)]
        held = set(entities)
        merged_rels = self._merged_relationships(held)
        if merged_rels:
            document["relationships"] = merged_rels
        merged_metrics = [self._verbatim(m) for doc in self.documents for m in doc.get("metrics") or []
                          if self._reads_held(m, held=held)]
        merged_metrics += self.model_metrics
        if merged_metrics:
            document["metrics"] = merged_metrics
        foreign = self._foreign((semantic or {}).get("nonportable_extensions") or root, owner="the document",
                                dataset=None)
        if self.documents and self.extensions:
            foreign.append(ext.encode(ext.DocumentPayload(entity=document["name"], documents=[
                self._boundary(doc, held=held) for doc in self.documents]), ossie=document["name"]))
        if foreign:
            document["nonportable_extensions"] = foreign
        return document

    def _verbatim(self, entity: dict[str, Any]) -> dict[str, Any]:
        """A stored document's entity as written, its ``SLAYER`` entries without sampled values or the ``osi_*``
        stash; without ``SLAYER`` entries when extensions are off."""
        if not self.extensions:
            return without_vendor(entity, ext.VENDOR)
        if "source" not in entity:
            return entity
        self._report_stash(entity)
        return exported_dataset(entity, reader=self.target)

    def _report_stash(self, entity: dict[str, Any]) -> None:
        """Report the Ossie content a stored dataset's ``SLAYER`` entries keep because core rejected it."""
        name = str(entity.get("name"))
        payload = _payload_of(entity)
        meta = payload.meta if isinstance(payload, ext.DatasetPayload) else None
        for key in (meta or {}).get("osi_unique_keys") or []:
            self._report(f"The unique key {key} of {name!r} names fields that are not plain, unfiltered fields; "
                         f"not exported.", severity="dropped", category="key",
                         suggestion="Key on plain, unfiltered fields of the dataset.", dataset=name)
        members = [(f"{name!r}", meta), *((repr(f.get("name")), _member_meta(f)) for f in entity.get("fields") or []),
                   *((repr(m.get("name")), _member_meta(m)) for m in entity.get("metrics") or [])]
        for owner, held in members:
            self._foreign((held or {}).get("osi_nonportable_extensions") or [], owner=owner, dataset=name)

    def _stored_relationship(self, entity: dict[str, Any]) -> dict[str, Any]:
        """A stored relationship as written; its SLayer-only join semantics reported lossy when extensions are off."""
        payload = _payload_of(entity)
        if isinstance(payload, ext.RelationshipPayload):
            for declaration in payload.declarations:
                rel = declaration.relationship
                if (rel.cardinality not in (None, RelationshipCardinality.MANY_TO_ONE)
                        or rel.join_type is not JoinType.LEFT or rel.trusted):
                    arity = rel.cardinality.value if rel.cardinality else "no cardinality"
                    self._lossy(f"Relationship {entity.get('name')!r} ({arity}, {rel.join_type.value}"
                                f"{', trusted' if rel.trusted else ''}) imports back as a plain untrusted many-to-one left join from {entity.get('from')!r}.",
                                dataset=declaration.dataset)
        return self._verbatim(entity)

    def _place(self, metric: RenderedMetric) -> None:
        if metric.scope == "dataset" and metric.dataset != metric.home and self._holds_relocated(metric):
            return  # exported with the stored dataset that already holds it
        super()._place(metric)

    def _holds_relocated(self, metric: RenderedMetric) -> bool:
        """Whether the stored entity of the dataset a metric relocates to already holds it, restored to its home."""
        for held in (self.stored.get(metric.dataset) or {}).get("metrics") or []:
            payload = _payload_of(held)
            if isinstance(payload, ext.MetricPayload) and payload.dataset == metric.home and (
                    payload.metric.name == metric.metric.name):
                return True
        return False

    def _holds_ends(self, relationship: dict[str, Any], *, held: set[str]) -> bool:
        """Whether the export holds both datasets of a stored relationship; one it does not is reported."""
        missing = sorted({str(relationship.get(k)) for k in ("from", "to")} - held)
        if any(m in self.datasets and m not in self.selected for m in missing):  # a refused one is reported already
            self._report(f"Relationship {relationship.get('name')!r} from {relationship.get('from')!r} to "
                         f"{relationship.get('to')!r}: {', '.join(map(repr, missing))} not exported; not exported.",
                         severity="dropped", category="subset", suggestion=self._needs_suggestion(missing),
                         dataset=str(relationship.get("from")))
        return not missing

    def _reads_held(self, metric: dict[str, Any], *, held: set[str]) -> bool:
        """Whether a stored model-scoped metric reads only exported datasets; one that does not is reported."""
        tree = self._stored_metric_tree(dict(metric.get("expression") or {}))
        tables = [t for c in (tree.find_all(exp.Column) if tree is not None else [])
                  if isinstance(t := c.args.get("table"), exp.Identifier)]
        missing = sorted({t.name for t in tables if not _names_one(t, held)})
        if missing:
            self._report(f"Metric {metric.get('name')!r} reads {', '.join(map(repr, missing))}, which the export "
                         f"leaves out; not exported.", severity="dropped", category="metric",
                         suggestion=self._needs_suggestion(missing), metric=str(metric.get("name")))
        return not missing

    def _stored_metric_tree(self, expression: dict[str, Any]) -> exp.Expr | None:
        """A stored metric expression parsed: its portable SQL, else its entry for the datasource's dialect."""
        if expression.get("sql"):
            return parse_ossie_sql(str(expression["sql"]), OSSIE_SQL)[0]
        own = next((str(d.get("expression")) for d in expression.get("nonportable_dialects") or []
                    if isinstance(d, dict) and token(str(d.get("dialect"))) == self.token), None)
        if own is None:
            return None
        try:
            return sqlglot.parse_one(own, read=self.target)
        except SqlglotError:
            return None

    def _boundary(self, doc: dict[str, Any], *, held: set[str]) -> ext.DocumentBoundary:
        """A stored model's part of the merged document: its own top level, datasets and model metrics, the model
        metrics its datasets' SLayer-only content renders included."""
        own = {d["name"] for d in doc["datasets"]}
        rendered = [str(m["name"]) for m in self.model_metrics
                    if isinstance(p := _payload_of(m), ext.MetricPayload) and p.dataset in own]
        return ext.DocumentBoundary(
            name=doc["name"], description=doc.get("description"), ai_context=doc.get("ai_context"),
            datasets=sorted(n for n in own if n in held),
            relationships=[self._renamed.get((doc["name"], str(r["name"])), str(r["name"]))
                           for r in doc.get("relationships") or []],
            renamed_relationships=[ext.RenamedRelationship(exported=exported, stored=stored)
                                   for (model, stored), exported in self._renamed.items()
                                   if model == doc["name"]] or None,
            metrics=list(dict.fromkeys([*(m["name"] for m in doc.get("metrics") or []), *rendered])),
            nonportable_extensions=_without_crossing(list(doc.get("nonportable_extensions") or []),
                                                     name=doc["name"]),
        )

    def _fixed_entity(self, name: str, ds: RenderedDataset) -> dict[str, Any]:
        """A stored dataset as stored, with the metrics another dataset's export places on it."""
        entity = self._verbatim(self.fixed[name])
        return {**entity, "metrics": [*(entity.get("metrics") or []), *ds.metrics]} if ds.metrics else entity

    def _overlaid(self, name: str, ds: RenderedDataset) -> dict[str, Any]:
        """A stored dataset whose ``SLAYER`` content changes its core: its stored Ossie keys, with the source, fields and
        metrics that content changes rendered as for a dataset with no stored form."""
        stored = self.stored[name]
        keeps = {"fields": lambda e: self._field_restated(name, e), "metrics": lambda e: self._metric_restated(name, e)}
        kept = {key: {e["name"] for e in stored.get(key) or [] if keep(e)} for key, keep in keeps.items()}
        # Entities kept from core are not SLayer-only as well.
        rendered = self._dataset_entity(ds.model_copy(update={
            "slayer_fields": [f for f in ds.slayer_fields if f.name not in kept["fields"]],
            "slayer_metrics": [m for m in ds.slayer_metrics if m.name not in kept["metrics"]]}))
        out = {k: v for k, v in stored.items() if k not in ("fields", "metrics", "nonportable_extensions")}
        out["source"] = rendered["source"]
        for key, keep in keeps.items():
            held = {e["name"]: e for e in stored.get(key) or [] if keep(e)}
            fresh = {e["name"]: e for e in rendered.get(key) or []}
            names = [e["name"] for e in stored.get(key) or [] if e["name"] in held or e["name"] in fresh]
            names += [n for n in fresh if n not in names]
            entries = [self._verbatim(held[n]) if n in held else fresh[n] for n in names]
            if entries:
                out[key] = entries
        extensions = [e for e in stored.get("nonportable_extensions") or [] if not ext.is_slayer(e)]
        extensions += [e for e in rendered.get("nonportable_extensions") or [] if ext.is_slayer(e)]
        if extensions:
            out["nonportable_extensions"] = extensions
        return out


async def _stored_datasets(*, storage: Any, datasource: str) -> dict[str, SlayerDataset]:
    stored: dict[str, SlayerDataset] = {}
    for name in sorted(await storage.list_datasets(data_source=datasource)):
        dataset = await storage.get_dataset(name, data_source=datasource)
        if dataset is not None:
            stored[name] = dataset
    return stored


async def _expanded_query_backed(
    *, engine: SlayerQueryEngine, stored: dict[str, SlayerDataset], selected: list[str],
) -> dict[str, SlayerDataset | Exception]:
    """Each selected query-backed dataset's virtual expansion, or the exception expanding it raised."""
    virtual: dict[str, SlayerDataset | Exception] = {}
    for name in selected:
        if stored[name].source_queries:
            try:
                virtual[name] = await engine.expand_query_backed_dataset(stored[name])
            except Exception as exc:  # noqa: BLE001 — reported on the dataset
                virtual[name] = exc
    return virtual


async def _stored_documents(*, storage: Any, datasource: str, loaded: set[str] | None,
                            skipped: list[StoredDocumentLoadError]) -> list[tuple[str, str, Any]]:
    """The name, stored text and resolved document of each stored model (of those named in ``loaded``, when given)
    that still reads; one that no longer reads goes to ``skipped``."""
    documents: list[tuple[str, str, Any]] = []
    unreadable = {e.name for e in skipped}
    for _, name in await storage.list_semantic_models(datasource):
        if name in unreadable or (loaded is not None and name not in loaded):
            continue
        try:
            found = await storage.semantic_model_document(name, data_source=datasource)
            if found is not None:
                documents.append((name, found[0], found[1]))
        except (UnreadableDocumentError, OssieDocumentInvalidError) as exc:  # edited since it loaded
            skipped.append(StoredDocumentLoadError(kind="semantic_model", name=name, data_source=datasource, cause=exc))
    return documents


def _crossing(documents: list[dict[str, Any]]) -> list[ext.RelationshipDeclaration]:
    """The relationships the models hold from one model's dataset into another's."""
    out: list[ext.RelationshipDeclaration] = []
    for doc in documents:
        payload = _payload_of(doc)
        if isinstance(payload, ext.DocumentPayload):
            out += payload.relationships
    return out


def _cleaned(payload: Any) -> Any:
    """``payload`` as an export writes it: without sampled values or the ``osi_*`` stash export regenerates."""
    if isinstance(payload, ext.FieldPayload):
        return payload.model_copy(update={"field": payload.field.model_copy(update={
            "sampled": None, "sampled_values": None, "distinct_count": None, "meta": slayer_meta(payload.field.meta)})})
    if isinstance(payload, ext.MetricPayload):
        return payload.model_copy(update={"metric": payload.metric.model_copy(
            update={"meta": slayer_meta(payload.metric.meta)})})
    if isinstance(payload, ext.DatasetPayload):
        return payload.model_copy(update={"meta": slayer_meta(payload.meta)})
    return payload


def _exported_entry(entity: dict[str, Any], *, ossie: Any) -> dict[str, Any]:
    """A stored entity with its ``SLAYER`` entry as an export writes it (dropped when nothing is left)."""
    payload = _payload_of(entity)
    if payload is None:
        return entity
    cleaned = _cleaned(payload)
    # A stale entry stays as written: re-encoding it would renew its fingerprint.
    if cleaned == payload or not ext.matches(payload, ossie=ossie):
        return entity
    cleaned._written = None  # re-encoded: its content is what it says now
    kept = [e for e in entity.get("nonportable_extensions") or [] if not ext.is_slayer(e)]
    if not (isinstance(cleaned, ext.FieldPayload) and cleaned.field == ext.FieldContent()):
        kept.append(ext.encode(cleaned, ossie=ossie))
    out = {k: v for k, v in entity.items() if k != "nonportable_extensions"}
    return {**out, "nonportable_extensions": kept} if kept else out


def _access_tags(entity: dict[str, Any]) -> list[str]:
    """The access tags a stored dataset's ``SLAYER`` entry holds."""
    payload = _payload_of(entity)
    return list(payload.access_tags) if isinstance(payload, ext.DatasetPayload) else []


def _member_meta(entity: dict[str, Any]) -> dict[str, Any] | None:
    payload = _payload_of(entity)
    if isinstance(payload, ext.FieldPayload):
        return payload.field.meta
    return payload.metric.meta if isinstance(payload, ext.MetricPayload) else None


def _member_digest(entity: dict[str, Any]) -> Any:
    return expression_digest(OSIExpression.model_validate(entity.get("expression") or {}))


def exported_dataset(entity: dict[str, Any], *, reader: str) -> dict[str, Any]:
    """A stored dataset entity, its fields and metrics with their ``SLAYER`` entries as an export writes them."""
    out = _exported_entry(entity, ossie=source_digest(entity.get("source"), reader=reader))
    for key in ("fields", "metrics"):
        if out.get(key):
            out = {**out, key: [_exported_entry(m, ossie=_member_digest(m)) for m in out[key]]}
    return out


def _verbatim_text(documents: list[tuple[str, str, Any]], *, stored: dict[str, SlayerDataset],
                   datasets: list[str] | None, dialect: SqlDialect) -> str | None:
    """The one stored model as written when the export is that model: its text when flat, its resolved document when
    split; none of its datasets' ``SLAYER`` content changes its core, it holds every exported dataset, and no subset
    is asked for."""
    if datasets is not None or len(documents) != 1:
        return None
    name, text, data = documents[0]
    if any(changes_core(d, dialect=dialect) or exported_dataset(d, reader=dialect.sqlglot_name) != d
           for d in data["datasets"]):
        return None
    if not all(d.semantic_model == name for d in stored.values()):
        return None
    return dump_yaml(data) if is_split(parse_document_text(text)) else text


def _left_out(skipped: list[StoredDocumentLoadError]) -> list[ConversionWarning]:
    """A report entry, and an ``unloadable_document`` warning, for each document the export leaves out."""
    out: list[ConversionWarning] = []
    for error in skipped:
        payload = UnloadableDocumentWarning(document_kind="semantic_model", data_source=error.data_source, name=error.name,
                                            cause=error.cause_text)
        warnings.warn(SlayerUnloadableDocumentWarning(payload), stacklevel=outside_stacklevel())
        out.append(ConversionWarning(message=payload.human_message(), category="unloadable_document", severity="dropped"))
    return out


async def export_osi(*, engine: SlayerQueryEngine, datasource: str, datasets: list[str] | None = None,
                     extensions: bool = True, layout: str = "flat", out: Path | None = None) -> OsiExportResult:
    """Export ``datasource``'s datasets (or the ``datasets`` subset) as an Ossie document and its report; with
    ``layout="split"``, as a model folder written into ``out`` (YAML, never overwriting a file)."""
    if layout not in ("flat", "split"):
        raise OsiExportError(f"layout {layout!r} is not one of flat, split")
    if layout == "split" and out is None:
        raise OsiExportError("A split export needs the folder to write into (out).")
    result = await _export_flat(engine=engine, datasource=datasource, datasets=datasets, extensions=extensions)
    if layout == "split":
        assert out is not None
        result.files = split_files(result.document)
        write_split(result.files, out=Path(out))
    return result


async def _export_flat(*, engine: SlayerQueryEngine, datasource: str, datasets: list[str] | None,
                       extensions: bool) -> OsiExportResult:
    storage = engine.storage
    config = await storage.get_datasource(datasource)
    if config is None:
        raise OsiExportError(f"Datasource {datasource!r} not found.")
    stored = await _stored_datasets(storage=storage, datasource=datasource)
    skipped = [e for e in (await storage.load_datasets(data_source=datasource))[1] if e.kind == "semantic_model"]
    # A full export holds every readable model, one whose datasets all load inert included.
    loaded = {d.semantic_model for d in stored.values() if d.semantic_model} if datasets is not None else None
    documents = await _stored_documents(storage=storage, datasource=datasource, skipped=skipped, loaded=loaded)
    readable = {name for name, _, _ in documents}
    stored = {n: d for n, d in stored.items() if not d.semantic_model or d.semantic_model in readable}
    left_out = _left_out(skipped)
    if not stored and skipped:
        raise skipped[0]  # nothing else to export: the document's own load error
    unknown = [m for m in datasets or [] if m not in stored]
    if unknown:
        raise OsiExportError(f"Unknown dataset(s) in datasource {datasource!r}: {', '.join(unknown)}.")
    selected = sorted(set(datasets)) if datasets is not None else sorted(stored)
    notes: list[ConversionWarning] = []
    if not extensions:
        notes, left = await _composites_as_sql(engine=engine, stored=stored, selected=selected)
        selected = [n for n in selected if n not in left]
    virtual = await _expanded_query_backed(engine=engine, stored=stored, selected=selected)
    resolved = await engine.resolved_datasets(list(stored.values()), datasource=config)
    parsed = [data for _, _, data in documents]
    # Without extensions a dataset's access tags and range keys would be dropped: such a dataset needs the report path.
    plain = (extensions or not _dropped_without_extensions(stored=stored, parsed=parsed)) and not notes
    verbatim = _verbatim_text(documents, stored=stored, datasets=datasets,
                              dialect=dialect_for_ds_type(config.type)) if plain else None
    if verbatim is not None:
        text = verbatim if extensions else edit_text(verbatim, lambda data: without_vendor(data, ext.VENDOR))
        return OsiExportResult(document=parse_document_text(text), text=text, warnings=left_out)
    result = _Exporter(config=config, datasets=stored, selected=selected, virtual=virtual, extensions=extensions,
                       resolved=resolved, documents=parsed, crossing=_crossing(parsed),
                       subset=datasets is not None).run()
    result.warnings = [*left_out, *notes, *result.warnings]
    result.text = dump_yaml(result.document)
    return result


def _dropped_without_extensions(*, stored: dict[str, SlayerDataset], parsed: list[Any]) -> bool:
    """Whether an export without extensions drops something it must report: access tags or a range key."""
    return _access_tagged(stored=stored, parsed=parsed) or any(d.range_keys for d in stored.values())


def _access_tagged(*, stored: dict[str, SlayerDataset], parsed: list[Any]) -> bool:
    """Whether a stored or documented dataset carries access tags."""
    return any(d.access_tags for d in stored.values()) or any(
        _access_tags(d) for doc in parsed for d in doc["datasets"])


async def _composites_as_sql(*, engine: SlayerQueryEngine, stored: dict[str, SlayerDataset],
                             selected: list[str]) -> tuple[list[ConversionWarning], set[str]]:
    """Replaces each selected composite in ``stored`` with the SQL-backed dataset of its rows; a note for each, and
    the composites with no field of their own, left out."""
    notes: list[ConversionWarning] = []
    left_out: set[str] = set()
    for name in [n for n in selected if stored[n].composite is not None]:
        expanded = await engine.expand_composite_dataset(name, data_source=stored[name].data_source)
        if expanded is None:
            left_out.add(name)
            notes.append(ConversionWarning(
                message=f"Composite dataset {name!r} has no field of its own, so it has no rows to export without "
                        "extensions; it is left out.",
                severity="dropped", category="dataset", dataset_name=name,
                suggestion="Flatten one of its members, or export with SLAYER extensions to keep it a composite."))
            continue
        stored[name] = expanded
        notes.append(ConversionWarning(
            message=f"Composite dataset {name!r} exports as the SQL of its rows; its members, their bindings and "
                    "what they expose are not exported.",
            severity="dropped", category="dataset", dataset_name=name,
            suggestion="Export with SLAYER extensions to keep it a composite."))
    return notes, left_out


async def export_ontology(*, storage: Any, name: str) -> str:
    """Stored ontology ``name``'s text, as written."""
    text = await storage.get_ontology_text(name) if name in await storage.list_ontologies() else None
    if text is None:
        raise OsiExportError(f"Ontology {name!r} not found.")
    return text


async def export_ontology_mapping(*, storage: Any, data_source: str, name: str) -> str:
    """Stored mapping ``name`` of ``data_source``'s text, as written."""
    held = (data_source, name) in await storage.list_ontology_mappings(data_source)
    text = await storage.get_ontology_mapping_text(name, data_source) if held else None
    if text is None:
        raise OsiExportError(f"Mapping {name!r} not found in datasource {data_source!r}.")
    return text
