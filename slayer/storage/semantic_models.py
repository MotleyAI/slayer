"""Decompose a stored Ossie semantic-model document into native datasets, relationships and model-scoped metrics.

A load never converts: each construct keeps its Ossie shape. An expression with no form SLayer can run on the
datasource gets an in-memory entry for it, never written back.
"""

from __future__ import annotations

import functools
from collections.abc import Sequence
from typing import Any

from pydantic import BaseModel, ConfigDict
from sqlglot import exp

from slayer.core.document_text import parse_document_text
from slayer.core.enums import DataType
from slayer.core.errors import (
    DatasetSourceError, FieldExpressionError, GivenEntryError, OssieDocumentInvalidError, OssieErrorCode,
    StoredDocumentLoadError,
    UnknownFunctionError,
    UnreadableDocumentError,
)
from slayer.core.field_expression import (
    DialectEntry, Expression, ExpressionObject, portable_text, running_form,
)
from slayer.core.granularity import CustomGranularity, granularity_key
from slayer.core.syntax import (
    WindowCall, parse_expr, unknown_calls_reason, unwindowable_function, unwindowable_reason, walk_parsed,
)
from slayer.core import slayer_extension as ext
from slayer.core.models import DatasetField, DatasetMetric, ExtensionNote, SlayerDataset, name_problem
from slayer.core.ossie_validity import (
    MISSING, Memo, columns, foreign_qualifiers, is_agg_call, parse_slayer_reading, reads_source_measure,
)
from slayer.core.semantic_model import (
    FilteredMetric, MetricProblem, ModelScopedAnalysis, ModelScopedMetric, OssieDataset, OssieExpression,
    SemanticModelDocument, metadata_attributes, ossie_validity_errors, validated_document,
)
from slayer.core.source_measures import MeasureRelation, source_measure_reason
from slayer.sql.dialects import dialect_for_ds_type, ossie_token
from slayer.sql.naming import as_sql_dialect
from slayer.sql.ossie_source import measure_relation_of, ossie_source
from slayer.sql.root_scope import qualified_siblings
from slayer.sql.ossie_dialects import OSSIE_SQL, metric_translation, source_digest
from slayer.storage.document_mapping import (
    core_field_expression, core_source, named_as_unset, portable_form, validity_errors,
)
from slayer.storage.document_upgrade import expression_key_conflicts, upgraded_document
from slayer.storage.migrations import migrating_document
from slayer.storage.document_extensions import (
    Restored, apply_field_entry, dataset_values, digest as entry_digest, loadable_keys, metric_entry, read_entry,
    relocate_metrics, restore_metrics, restored_relationship, settle_restored,
)
from slayer.storage.stored_layout import listed_datasets
from slayer.storage.declared_aggregations import (
    AggregateCalls, keyword_argument, undeclared_dataset_metric_call, unknown_call_problem,
)
from slayer.storage.model_metric_rules import (
    aggregate_window_key, chain_warning, document_names, unevaluable_chain, unresolved_metrics, unresolved_references,
)

__all__ = ["Decomposition", "DocumentIndex", "analyse_model_scoped", "build_index", "check_document_sources",
           "checked_document", "decompose", "document_decomposition", "expression_datasets", "load_problem", "metric_graph", "shared_decomposition",
           "unevaluable_targets", "warn_unevaluable_dependents"]

_OSSIE_TYPES = {t.value: t for t in DataType if t is not DataType.ARRAY}
#: Why Ossie defers a model-scoped metric holding a window (``E_DEFERRED_WINDOWED_METRIC``).
DEFERRED_WINDOW = "uses a window function (OVER), which Ossie defers in a model-scoped metric"


def holder_text(dataset: str) -> str:
    """How an ignored entity's message names the dataset holding it."""
    return f" of dataset {dataset!r}"


class Ignored(BaseModel):
    """A stored entity SLayer cannot reference yet, loaded inert."""

    kind: str
    name: str
    reason: str
    #: The dataset holding it (a field, metric or relationship); ``None`` for a dataset.
    dataset: str | None = None

    def note(self) -> ExtensionNote:
        return ExtensionNote(kind=self.kind, entity=self.name, message=self.message())

    def message(self) -> str:
        where = holder_text(self.dataset) if self.dataset is not None else ""
        return (f"{self.kind} {self.name!r}{where} is not loaded: {self.reason}; SLayer cannot reference this name "
                f"yet, so it is kept as written")


class Decomposition(BaseModel):
    """One document's native datasets and model-scoped metrics."""

    name: str
    data_source: str
    datasets: list[SlayerDataset]
    metrics: list[ModelScopedMetric]
    notes: list[ExtensionNote] = []
    #: Case-folded metrics warned only for reading an unevaluable entity through another.
    chained: set[str] = set()
    #: Entities whose names SLayer cannot reference yet, loaded inert.
    ignored: list[Ignored] = []
    #: Datasets that fail to load, each with its error; the rest of the document loads.
    failed: list[tuple[str, Any]] = []
    #: The stored form is older, upgraded in memory (``slayer storage upgrade`` persists it).
    upgraded: bool = False


def checked_document(*, text: str, name: str) -> SemanticModelDocument:
    """``text`` as a valid document named ``name``; raises ``OssieDocumentInvalidError`` with every reason."""
    try:
        data = parse_document_text(text)
    except UnreadableDocumentError as exc:
        raise OssieDocumentInvalidError(name=name, reasons=exc.reasons) from exc
    reasons = ossie_validity_errors(data) if validity_errors(data) else []
    if not reasons and data["name"] != name:
        reasons = [f"its name {data['name']!r} differs from the name it is stored under ({name!r})"]
    if reasons:
        raise OssieDocumentInvalidError(name=name, reasons=reasons)
    return SemanticModelDocument.model_validate(data)


def _unparseable(text: str | None, *, metric: bool = False) -> str | None:
    """Why SLayer's expression reader rejects ``text``, else ``None``; a ``metric``'s unknown call by its own reason."""
    if text is None:
        return None
    try:
        parse_expr(text)
    except UnknownFunctionError as exc:
        if metric:
            return unknown_calls_reason([exc.name])
        return f"is not an expression SLayer can parse: {exc}"
    except ValueError as exc:
        return f"is not an expression SLayer can parse: {exc}"
    return None


def _unparseable_field(expression: Expression | None, *, target: str, owner: str) -> str | None:
    """Why the portable form ``expression`` runs on ``target`` does not parse; ``None`` for a native entry."""
    if expression is None:
        return None
    try:
        form = running_form(owner=owner, expression=expression, dialect=target)
    except FieldExpressionError:  # reported when the field is read
        return None
    return None if form.native else _unparseable(form.text)


_portable = portable_form


def runnable_metric(expression: OssieExpression, *, target: str,
                    aggregations: Sequence[str] = ()) -> tuple[Expression, str | None]:
    """A metric runs its portable ``sql``: one without it gets an in-memory one (``metric_translation``)."""
    entries = [DialectEntry(dialect=d.dialect, expression=d.expression) for d in expression.nonportable_dialects or []]
    if expression.sql is not None and not entries:
        return expression.sql, None
    obj = ExpressionObject(sql=expression.sql, nonportable_dialects=entries or None)
    if _portable(expression) is not None:
        return obj, None
    translation = metric_translation(entries, target=target, aggregations=aggregations)
    if translation.text is None:
        return obj, translation.reason
    return obj.model_copy(update={"sql": translation.text}), None


def _source(dataset: OssieDataset, *, reader: str) -> dict[str, Any]:
    """The ``source`` a document dataset loads with: a string as written, a structured one spelled for ``reader``."""
    try:
        sql_table, sql = core_source(dataset.source, reader=reader)
    except DatasetSourceError as exc:
        raise exc.named(dataset.name) from None
    if isinstance(dataset.source, str):
        return {"source": dataset.source.strip()}
    return {"source": sql if sql is not None else ossie_source(sql_table or "", dialect=as_sql_dialect(reader))}


#: A given dataset's keys Ossie defines on a dataset entity.
_OSSIE_DATASET_KEYS = frozenset(OssieDataset.model_fields)


def given_dataset(raw: dict[str, Any], *, ds_type: str | None) -> SlayerDataset:
    """A dataset given with a ``SLAYER`` entry, read as a document load reads its entity: the entry's settings become
    the dataset's keys; a key of ``raw`` the entry also sets, with another value, or an entry that does not verify, is
    refused (``GivenEntryError``)."""
    name = str(raw.get("name"))
    entity = {k: v for k, v in raw.items() if k in _OSSIE_DATASET_KEYS}
    given = {k: v for k, v in raw.items() if k not in _OSSIE_DATASET_KEYS and k != "data_source"}
    try:
        ossie = OssieDataset.model_validate(entity)
    except ValueError as exc:
        raise GivenEntryError(dataset=name, reason=f"is on an entity Ossie does not read ({exc})") from None
    dialect = dialect_for_ds_type(ds_type)
    built = _dataset(ossie, data_source=str(raw.get("data_source") or ""), target=ossie_token(ds_type),
                     reader=dialect.sqlglot_name, document=raw.get("semantic_model"), members={name.casefold()},
                     declared=tuple(sorted(_entry_aggregations(ossie, reader=dialect.sqlglot_name))),
                     restored=[], ignored=[])
    if built.extension_notes:
        raise GivenEntryError(dataset=name, reason="does not verify against the entity: " + "; ".join(
            n.message for n in built.extension_notes))
    values = built.model_dump(exclude={"extension_notes"})
    for key, value in given.items():
        held, unset = values.get(key), SlayerDataset.model_fields[key].get_default(call_default_factory=True) \
            if key in SlayerDataset.model_fields else None
        if held not in (unset, value):
            raise GivenEntryError(dataset=name, reason=f"sets {key} to {held!r}, and the input gives {key}: {value!r}")
        values[key] = value
    return SlayerDataset.model_validate(values)


def _table_read(built: SlayerDataset, *, dataset: OssieDataset, reader: str) -> str | None:
    """The SLayer table name a table-backed ``built`` reads its document ``source`` as."""
    if built.source_queries or built.source is None:
        return None
    sql_table, _ = core_source(built.source if built.source != _source(dataset, reader=reader)["source"]
                               else dataset.source, reader=reader)
    return sql_table


def check_document_sources(doc: SemanticModelDocument, *, ds_type: str | None) -> None:
    """Refuse a dataset ``source`` of ``doc`` that is neither a name nor a query (``DatasetSourceError``)."""
    reader = dialect_for_ds_type(ds_type).sqlglot_name
    for dataset in doc.datasets:
        _source(dataset, reader=reader)


def _built(build: Any, *, kind: str, name: str, dataset: str | None, ignored: list[Ignored]) -> Any:
    """``build()``; ``None`` (``name`` recorded in ``ignored``) when its name is one SLayer cannot reference."""
    problem = name_problem(kind, name)
    if problem is not None:
        ignored.append(Ignored(kind=kind, name=name, reason=problem, dataset=dataset))
        return None
    return build()


def _field(field: Any, *, target: str, notes: list[ExtensionNote], dataset: str) -> DatasetField:
    expression, problem = core_field_expression(field.expression, name=field.name, target=target)
    built = DatasetField(
        name=field.name, expression=expression,
        datatype=_OSSIE_TYPES[field.datatype] if field.datatype else None, description=field.description,
        **metadata_attributes(field),
    )
    label = f"field {field.name!r} of {dataset!r}"
    entry = read_entry(field.nonportable_extensions, kind="field", entity=field.name,
                       ossie=entry_digest(field.expression), label=label, notes=notes)
    built = apply_field_entry(built, entry, notes=notes, label=label, target=target)
    built = built.model_copy(update={"expression": named_as_unset(built.expression, name=field.name)})
    # A restored expression replaces the document form, so only its own readability counts.
    warning = problem if built.expression == expression else None
    warning = warning or _unparseable_field(built.expression, target=target, owner=f"Field {field.name!r}")
    return built.model_copy(update={**ossie_attributes(built.meta, field), "load_warning": warning,
                                    "dimension": field.dimension})


def ossie_attributes(meta: dict[str, Any] | None, entity: Any) -> dict[str, Any]:
    """The ``meta``, ``ai_context`` and ``nonportable_extensions`` a member loads with from document ``entity``:
    its Ossie ``label`` in ``meta`` (``osi_label``), its foreign extensions and those core rejected (kept in its
    ``SLAYER`` entry's ``meta``)."""
    out = dict(meta or {})
    if getattr(entity, "label", None) is not None:
        out["osi_label"] = entity.label
    foreign = [e.model_dump(exclude_none=True) for e in entity.nonportable_extensions or [] if not ext.is_slayer(e)]
    kept = out.pop("osi_nonportable_extensions", None)
    foreign += [e for e in (kept if isinstance(kept, list) else []) if e not in foreign]
    return {"meta": out or None, "ai_context": entity.ai_context, "nonportable_extensions": foreign or None}


def _foreign_reason(metric: Any, expression: Expression, *, names: set[str]) -> str | None:
    """Why a dataset metric whose only runnable form is a non-portable entry reads outside its dataset, if it does."""
    text = portable_text(expression)
    if metric.expression.sql is not None or text is None:
        return None
    found = foreign_qualifiers(text, names=names)
    return (f"qualifies a name by {', '.join(map(repr, found))} in a non-portable entry, which is neither a field of "
            "its dataset nor `source`; a metric reading another dataset belongs in the model metrics") if found else None


def _metric(metric: Any, *, target: str, names: set[str], aggregations: Sequence[str]) -> DatasetMetric:
    expression, problem = runnable_metric(metric.expression, target=target, aggregations=aggregations)
    warning = problem or _foreign_reason(metric, expression, names=names) or _unparseable(portable_text(expression),
                                                                                          metric=True)
    return DatasetMetric(name=metric.name, expression=expression, description=metric.description,
                         datatype=_OSSIE_TYPES[metric.datatype] if metric.datatype else None, load_warning=warning,
                         **metadata_attributes(metric))


def _dataset(dataset: OssieDataset, *, data_source: str, target: str, reader: str, document: str | None,
             members: set[str], declared: tuple[str, ...], restored: list[Restored],
             ignored: list[Ignored]) -> SlayerDataset:
    notes: list[ExtensionNote] = []
    own: list[Ignored] = []
    built_fields = [_built(lambda f=f: _field(f, target=target, notes=notes, dataset=dataset.name),
                           kind="field", name=f.name, dataset=dataset.name, ignored=own)
                    for f in dataset.fields or []]
    fields = [f for f in built_fields if f is not None]
    dataset_notes: list[ExtensionNote] = []
    dataset_entry = read_entry(dataset.nonportable_extensions, kind="dataset", entity=dataset.name,
                               ossie=source_digest(dataset.source, reader=reader), label=f"dataset {dataset.name!r}",
                               notes=dataset_notes)
    metrics = []
    for raw in dataset.metrics or []:
        if name_problem("metric", raw.name) is not None:
            _built(lambda: None, kind="metric", name=raw.name, dataset=dataset.name, ignored=own)
            continue
        label = f"metric {raw.name!r} of {dataset.name!r}"
        entry = read_entry(raw.nonportable_extensions, kind="metric", entity=raw.name,
                           ossie=entry_digest(raw.expression), label=label, notes=notes)
        core = _metric(raw, target=target, names={f.name.casefold() for f in dataset.fields or []},
                       aggregations=declared)
        metric, restoration = metric_entry(core, entry, home=dataset.name, members=members, notes=notes,
                                           label=label)
        if restoration is not None:
            restored.append(restoration)
        metrics.append(metric.model_copy(update=ossie_attributes(metric.meta, raw)))
    core = {"name": dataset.name, "data_source": data_source, "description": dataset.description, "fields": fields,
            "semantic_model": document, "metrics": metrics, **_source(dataset, reader=reader),
            "primary_key": list(dataset.primary_key or []), "unique_keys": [list(k) for k in dataset.unique_keys or []]}
    notes.extend(dataset_notes)
    values, written = dataset_values(core, dataset_entry, notes=notes, target=target, reader=reader)
    values.update(ossie_attributes(values.get("meta"), dataset))
    values.update(loadable_keys(values, notes=notes))
    values["extension_notes"] = [*notes, *(i.note() for i in own)]
    built = SlayerDataset.model_validate(values).with_stage_versions(written)  # its loaded form, validated once
    built.read_on(as_sql_dialect(reader), table=_table_read(built, dataset=dataset, reader=reader))
    ignored.extend(own)
    return _source_measures_warned(built, reader=reader)


def _source_measures_warned(dataset: SlayerDataset, *, reader: str) -> SlayerDataset:
    """``dataset`` with each metric reading ``AGG(source.<measure>)`` warned when its source is no measure relation
    SLayer evaluates."""
    readers = {id(m) for m in dataset.metrics if reads_source_measure(portable_text(m.expression))}
    if not readers:
        return dataset
    found = measure_relation_of(dataset, dialect=as_sql_dialect(reader) or dialect_for_ds_type(None))
    if isinstance(found, MeasureRelation):
        return dataset
    warning = source_measure_reason(found.reason)
    return dataset.model_copy(update={"metrics": [
        m.model_copy(update={"load_warning": warning}) if id(m) in readers else m for m in dataset.metrics]})


def _declared_relationships(datasets: dict[str, SlayerDataset], doc: SemanticModelDocument, *,
                            ignored: list[Ignored]) -> None:
    """Attach each core relationship of ``doc`` to the dataset its ``SLAYER`` entry (else its ``from``) names."""
    for rel in doc.relationships or []:
        holder = datasets.get(rel.from_dataset)
        if holder is None or rel.to not in datasets:
            continue  # it touches a dataset loaded inert
        if name_problem("relationship", rel.name) is not None:
            _built(lambda: None, kind="relationship", name=rel.name, dataset=rel.from_dataset, ignored=ignored)
            holder.extension_notes.append(ignored[-1].note())
            continue
        owner, declared = restored_relationship(rel, datasets=datasets, notes=holder.extension_notes)
        datasets[owner].relationships.append(declared.model_copy(update=ossie_attributes(declared.meta, rel)))


def _crossing_relationships(datasets: dict[str, SlayerDataset], entry: Any) -> None:
    """Attach the model's ``SLAYER`` relationships into another model's datasets to their declaring datasets."""
    by_fold = {n.casefold(): d for n, d in datasets.items()}
    for declaration in entry.payload.relationships if entry is not None else []:
        holder = by_fold.get(declaration.dataset.casefold())
        if holder is not None:
            holder.relationships.append(declaration.relationship.model_copy())


class _Consulted(set[str]):
    """A model's case-folded dataset names, recording each membership question asked of it."""

    def __init__(self, names: set[str]) -> None:
        super().__init__(names)
        self.asked: dict[str, bool] = {}

    def __contains__(self, name: object) -> bool:
        found = super().__contains__(name)
        if isinstance(name, str):
            self.asked[name] = found
        return found


#: A dataset built from its Ossie entry, by the entry's content and the context it reads: the membership questions it
#: asked, and its dataset (``None``: ignored), restorations and ignored entities.
_BUILT = Memo(8192)


def _working(found: tuple[SlayerDataset | None, tuple[Restored, ...], tuple[Ignored, ...]], *,
             restored: list[Restored], ignored: list[Ignored]) -> SlayerDataset | None:
    """A built dataset as the model's later steps may change it: its lists and restorations its own."""
    built, own_restored, own_ignored = found
    restored.extend(r.model_copy() for r in own_restored)
    ignored.extend(own_ignored)
    if built is None:
        return None
    return built.model_copy(update={"metrics": list(built.metrics), "relationships": list(built.relationships),
                                    "extension_notes": list(built.extension_notes)})


def _built_dataset(d: OssieDataset, *, key: str, data_source: str, target: str, reader: str, document: str,
                   members: set[str], declared: tuple[str, ...], restored: list[Restored],
                   ignored: list[Ignored]) -> SlayerDataset | None:
    """:func:`_dataset` of entry ``d`` (content ``key``), kept while the context it read is unchanged."""
    memo_key = (key, data_source, target, reader, document, declared)
    found = _BUILT.get(memo_key)
    if found is not MISSING and all((name in members) == held for name, held in found[0].items()):
        return _working(found[1], restored=restored, ignored=ignored)
    consulted = _Consulted(members)
    own_restored: list[Restored] = []
    own_ignored: list[Ignored] = []
    built = _built(lambda: _dataset(d, data_source=data_source, target=target, reader=reader, document=document,
                                    members=consulted, declared=declared, restored=own_restored,
                                    ignored=own_ignored),
                   kind="dataset", name=d.name, dataset=None, ignored=own_ignored)
    held = (built, tuple(own_restored), tuple(own_ignored))
    _BUILT.put(memo_key, (dict(consulted.asked), held))
    return _working(held, restored=restored, ignored=ignored)


@functools.lru_cache(maxsize=256)
def _decomposed(text: str, name: str, data_source: str, ds_type: str | None,
                granularities: tuple[str, ...], stored: bool) -> Decomposition:
    """``granularities``: the datasource's custom granularities as JSON (a hashable cache key)."""
    try:
        data = parse_document_text(text)
    except UnreadableDocumentError as exc:
        raise OssieDocumentInvalidError(name=name, reasons=exc.reasons) from exc
    return _decomposed_data(data, name=name, data_source=data_source, ds_type=ds_type, granularities=granularities,
                            stored=stored)


def _checked(data: Any, *, name: str) -> tuple[SemanticModelDocument, list[str]]:
    """``data`` as a valid document named ``name``, with its datasets' content keys; as :func:`checked_document`."""
    found = validated_document(data)
    if found is None:
        raise OssieDocumentInvalidError(name=name, reasons=ossie_validity_errors(data))
    if data["name"] != name:
        raise OssieDocumentInvalidError(name=name, reasons=[
            f"its name {data['name']!r} differs from the name it is stored under ({name!r})"])
    return found


def _built_datasets(doc: SemanticModelDocument, *, keys: list[str], data_source: str, target: str, reader: str,
                    restored: list[Restored], ignored: list[Ignored],
                    ) -> tuple[dict[str, SlayerDataset], list[tuple[str, Any]]]:
    """``doc``'s loadable datasets by name, and each unloadable one's name and error."""
    members = {d.name.casefold() for d in doc.datasets}
    declared = tuple(sorted({a for d in doc.datasets for a in _entry_aggregations(d, reader=reader)}))
    datasets: dict[str, SlayerDataset] = {}
    failed: list[tuple[str, Any]] = []
    for d, key in zip(doc.datasets, keys):
        try:
            found = _built_dataset(d, key=key, data_source=data_source, target=target, reader=reader,
                                   document=doc.name, members=members, declared=declared, restored=restored,
                                   ignored=ignored)
        except Exception as exc:  # noqa: BLE001 — one unloadable dataset never hides its model's others
            failed.append((d.name, exc))
            continue
        if found is not None:
            datasets[d.name] = found
    return datasets, failed


def _entry_aggregations(dataset: OssieDataset, *, reader: str) -> list[str]:
    """The aggregation names ``dataset``'s ``SLAYER`` entry declares, case-folded; ``[]`` when the load ignores it."""
    try:
        entry = read_entry(dataset.nonportable_extensions, kind="dataset", entity=dataset.name,
                           ossie=source_digest(dataset.source, reader=reader), label="", notes=[])
    except Exception:  # noqa: BLE001 — the dataset's own build reports it
        return []
    return [a.name.casefold() for a in entry.payload.aggregations] if entry is not None else []


def _dataset_metrics_owned(datasets: dict[str, SlayerDataset]) -> None:
    """Warn each dataset metric calling an aggregation its value's owner does not declare, or an unknown function."""
    for dataset in datasets.values():
        for i, metric in enumerate(dataset.metrics):
            warning = None if metric.load_warning is not None else undeclared_dataset_metric_call(
                portable_text(metric.expression), home=dataset, datasets=datasets)
            if warning is not None:
                dataset.metrics[i] = metric.model_copy(update={"load_warning": warning})


def _in_model_scope(expression: Expression, *, home: SlayerDataset | None) -> Expression:
    """A ``MetricPayload`` metric's text, written in its ``home`` dataset's scope, with ``home``'s bare names
    qualified."""
    if home is None:
        return expression
    names = {*(f.name for f in home.fields), *(m.name for m in home.metrics)}

    def qualified(text: str) -> str:
        return qualified_siblings(text, dataset=home.name, siblings=names, dialect=None)

    if isinstance(expression, str):
        return qualified(expression)
    return expression.model_copy(update={
        "sql": None if expression.sql is None else qualified(expression.sql),
        "nonportable_dialects": None if expression.nonportable_dialects is None else [
            e.model_copy(update={"expression": qualified(e.expression)}) for e in expression.nonportable_dialects]})


def _decomposed_data(data: Any, *, name: str, data_source: str, ds_type: str | None,
                     granularities: tuple[str, ...], stored: bool) -> Decomposition:
    """``data`` decomposed; ``stored``: read as a stored document, whose older spellings convert silently."""
    with migrating_document(name, stored=stored):
        return _decomposition_of(data, name=name, data_source=data_source, ds_type=ds_type,
                                           granularities=granularities)


def _decomposition_of(data: Any, *, name: str, data_source: str, ds_type: str | None,
                                granularities: tuple[str, ...]) -> Decomposition:
    defined = {granularity_key(g.name): g for g in map(CustomGranularity.model_validate_json, granularities)}
    conflicts = expression_key_conflicts(data)
    if conflicts:
        raise OssieDocumentInvalidError(name=name, reasons=conflicts)
    target = ossie_token(ds_type)
    reader = dialect_for_ds_type(ds_type).sqlglot_name
    upgraded = upgraded_document(data, reader=reader)
    doc, keys = _checked(upgraded, name=name)
    restored: list[Restored] = []
    ignored: list[Ignored] = []
    datasets, failed = _built_datasets(doc, keys=keys, data_source=data_source, target=target, reader=reader,
                                       restored=restored, ignored=ignored)
    settle_restored(datasets, restored=restored)
    relocate_metrics(datasets, restored=restored)
    _declared_relationships(datasets, doc, ignored=ignored)
    notes: list[ExtensionNote] = []
    entry = read_entry(doc.nonportable_extensions, kind="semantic_model", entity=doc.name, ossie=doc.name,
                       label=f"semantic model {doc.name!r}", notes=notes)
    _crossing_relationships(datasets, entry)
    restore_metrics(datasets, restored=restored, dialect=reader, granularities=defined)
    _dataset_metrics_owned(datasets)
    metrics = []
    restored_names: set[str] = set()  # SLayer's own text, read as SLAYER-held metrics are
    declared = [a.name for d in datasets.values() for a in d.aggregations]
    for m in doc.metrics or []:
        expression, problem = runnable_metric(m.expression, target=target, aggregations=declared)
        held = read_entry(m.nonportable_extensions, kind="metric", entity=m.name, ossie=entry_digest(m.expression),
                          label=f"metric {m.name!r} of semantic model {doc.name!r}", notes=notes)
        if held is not None and held.matched:
            expression, problem = _in_model_scope(held.payload.metric.expression,
                                                  home=datasets.get(held.payload.dataset)), None
            restored_names.add(m.name)
        metrics.append(ModelScopedMetric(
            name=m.name, semantic_model=doc.name, data_source=data_source, expression=expression,
            description=m.description, ai_context=m.ai_context,
            datatype=_OSSIE_TYPES[m.datatype] if m.datatype else None,
            load_warning=problem or _unparseable(portable_text(expression), metric=True), **metadata_attributes(m),
        ))
    documented = len(metrics)
    if entry is not None:
        metrics += [ModelScopedMetric(name=m.name, semantic_model=doc.name, data_source=data_source,
                                      expression=m.expression, description=m.description, datatype=m.datatype,
                                      ai_context=m.ai_context, slayer_held=True, label=m.label, hidden=bool(m.hidden),
                                      group_labels=m.group_labels, desired_direction=m.desired_direction)
                    for m in entry.payload.metrics]
    for metric in metrics:
        if metric.load_warning is None:
            metric.load_warning = unknown_call_problem(portable_text(metric.expression), home=None, datasets=datasets)
    _analyse(metrics, ossie={m.name for m in metrics[:documented]} - restored_names, datasets=list(datasets.values()))
    chained = warn_unevaluable_dependents(metrics, datasets=list(datasets.values()))
    return Decomposition(name=doc.name, data_source=data_source, datasets=list(datasets.values()), metrics=metrics,
                         notes=notes, chained=chained, ignored=ignored, failed=failed, upgraded=upgraded is not data)


def _analyse(metrics: list[ModelScopedMetric], *, ossie: set[str], datasets: list[SlayerDataset]) -> None:
    """Analyse each metric and warn it: by Ossie's rules if named in ``ossie`` (its core text), else (SLAYER-held or
    restored text) only by its declared-aggregation calls."""
    names = {m.name.casefold() for m in metrics}
    for metric in metrics:
        metric.analysis = analyse_model_scoped(metric.expression, metric_names=names, datasets=datasets)
        if metric.load_warning is None:
            metric.load_warning = load_problem(metric.analysis) if metric.name in ossie else declared_call_problem(
                metric.expression, datasets=datasets)


def decompose(*, text: str, name: str, data_source: str, ds_type: str | None,
              granularities: Sequence[CustomGranularity], stored: bool = False) -> Decomposition:
    """``text`` decomposed for a datasource of ``ds_type`` defining ``granularities``; raises
    ``OssieDocumentInvalidError`` when invalid. ``stored``: ``text`` is a stored document."""
    return shared_decomposition(text=text, name=name, data_source=data_source, ds_type=ds_type,
                                granularities=granularities, stored=stored).model_copy(deep=True)


def shared_decomposition(*, text: str, name: str, data_source: str, ds_type: str | None,
                         granularities: Sequence[CustomGranularity], stored: bool = False) -> Decomposition:
    """``decompose``'s cached result itself, shared: callers never change it (a changed dataset is a copy)."""
    key = tuple(g.model_dump_json() for g in granularities)
    return _decomposed(text, name, data_source, ds_type, key, stored)


#: Recent shared documents' decompositions, by the document's identity (a shared document is never changed).
_DOCUMENTS = Memo(64)


def document_decomposition(*, document: dict[str, Any], name: str, data_source: str, ds_type: str | None,
                           granularities: Sequence[CustomGranularity], shared: bool = False,
                           stored: bool = False) -> Decomposition:
    """A resolved model ``document`` decomposed, each dataset built once per content; never to be changed.
    ``shared``: ``document`` is never changed either, so its decomposition is kept by its identity; ``stored``: it is
    a stored document."""
    key = tuple(g.model_dump_json() for g in granularities)
    memo_key = (id(document), name, data_source, ds_type, key, stored)
    found: Any = _DOCUMENTS.get(memo_key) if shared else MISSING
    if found is not MISSING and found[0] is document:
        return found[1]
    decomposed = _decomposed_data(document, name=name, data_source=data_source, ds_type=ds_type, granularities=key,
                                  stored=stored)
    if shared:
        _DOCUMENTS.put(memo_key, (document, decomposed))
    return decomposed


def _aggregated(node: exp.Expr, *, calls: AggregateCalls) -> bool:
    """Inside an aggregate call, an ``AGG(d.m)`` call or a ``FILTER``'s condition."""
    child, parent = node, node.parent
    while parent is not None:
        if calls.aggregate(parent) or (isinstance(parent, exp.Filter) and child is parent.expression
                                      and not isinstance(parent.parent, exp.Window)):
            return True
        child, parent = parent, parent.parent
    return False


def _enclosing_conditions(node: exp.Expr) -> list[exp.Expr]:
    """The condition of each ``FILTER`` whose filtered term holds ``node``."""
    out = []
    child, parent = node, node.parent
    while parent is not None:
        if isinstance(parent, exp.Filter) and child is parent.this and parent.expression is not None:
            out.append(parent.expression)
        child, parent = parent, parent.parent
    return out


def _condition_datasets(node: exp.Expr) -> list[str]:
    """The datasets the enclosing ``FILTER`` conditions of ``node`` read, in reading order."""
    return list(dict.fromkeys(c.table for condition in _enclosing_conditions(node)
                              for c in columns(condition, OSSIE_SQL) if c.table))


def _analysed_text(expression: Expression) -> str | None:
    """A model-scoped metric's portable text, else its first dialect's."""
    return expression if isinstance(expression, str) else (
        expression.sql or next((d.expression for d in expression.nonportable_dialects or []), None))


def _parsed(expression: Expression) -> exp.Expr | None:
    """:func:`_analysed_text` parsed; ``None`` when it does not parse."""
    text = _analysed_text(expression)
    tree, _ = parse_slayer_reading(text, OSSIE_SQL) if text else (None, None)
    return tree


def _window_problems(text: str, *, calls: AggregateCalls) -> list[MetricProblem]:
    """Why a window cannot apply each declared aggregation it applies, as a query reading it says."""
    try:
        parsed = parse_expr(text)
    except ValueError:
        return []
    refused = [unwindowable_function(n) for n in walk_parsed(parsed) if isinstance(n, WindowCall)]
    return [MetricProblem(code=OssieErrorCode.E_UNSUPPORTED_QUERY, reason=unwindowable_reason(f))
            for f in refused if f is not None and f.casefold() in calls.declared]


def _ownership_problems(tree: exp.Expr, *, calls: AggregateCalls,
                        datasets: Sequence[SlayerDataset]) -> list[MetricProblem]:
    by_name = {d.name.casefold(): d for d in datasets}
    return [MetricProblem(code=OssieErrorCode.E_NAME_NOT_FOUND, reason=r)
            for r in calls.ownership_problems(tree, datasets=by_name)]


def declared_call_problem(expression: Expression, *, datasets: Sequence[SlayerDataset]) -> str | None:
    """Why SLayer cannot evaluate a model-scoped metric's call to a declared aggregation (``datasets``: its
    document's): one under ``OVER``, or one its value's dataset does not declare."""
    text = _analysed_text(expression)
    tree = _parsed(expression)
    if tree is None or text is None:
        return None
    calls = AggregateCalls.of(datasets, text=text)
    problems = [*_window_problems(text, calls=calls), *_ownership_problems(tree, calls=calls, datasets=datasets)]
    return problems[0].reason if problems else None


def analyse_model_scoped(expression: Expression, *, metric_names: set[str],
                         datasets: Sequence[SlayerDataset] = ()) -> ModelScopedAnalysis:
    """A model-scoped metric's components, bare metric names and problems (``wide_table_semantics.md`` §5.2);
    ``datasets``: its document's, for the aggregations they declare."""
    text = _analysed_text(expression)
    tree = _parsed(expression)
    if tree is None or text is None:
        return ModelScopedAnalysis()
    calls = AggregateCalls.of(datasets, text=text)
    analysis = _references(tree, metric_names=metric_names, calls=calls)
    problems = [*_window_problems(text, calls=calls), *analysis.problems, *_ownership_problems(tree, calls=calls,
                                                                                               datasets=datasets)]
    homes: dict[str, None] = {}
    for aggregate in _components(tree, calls=calls):
        home, problem = _component(aggregate)
        if problem is not None:
            problems.append(problem)
        if home is not None:
            homes[home] = None
    if tree.find(exp.Window) is not None:
        problems.append(MetricProblem(code=OssieErrorCode.E_DEFERRED_WINDOWED_METRIC, reason=DEFERRED_WINDOW))
    return analysis.model_copy(update={"homes": list(homes), "problems": problems})


def _references(tree: exp.Expr, *, metric_names: set[str], calls: AggregateCalls) -> ModelScopedAnalysis:
    """The metric names ``tree`` reads (with the datasets their enclosing ``FILTER``s read) and its field references'
    problems."""
    problems: list[MetricProblem] = []
    names: dict[str, None] = {}
    filtered: dict[str, dict[str, None]] = {}
    for column in columns(tree, OSSIE_SQL):
        name = column.name.casefold()
        if keyword_argument(column):
            continue
        if not _aggregated(column, calls=calls) and not column.table and name in metric_names:
            names[name] = None
            filtered.setdefault(name, {}).update(dict.fromkeys(_condition_datasets(column)))
        elif not aggregate_window_key(column, calls=calls):  # a window's grain member is judged when queried
            problems += [p for p in [_reference_problem(column, calls=calls)] if p is not None]
    return ModelScopedAnalysis(metrics=list(names), problems=problems, filtered=[
        FilteredMetric(name=n, datasets=list(d)) for n, d in filtered.items() if d])


def _reference_problem(column: exp.Column, *, calls: AggregateCalls) -> MetricProblem | None:
    """Why Ossie rejects a field reference that names no metric."""
    unqualified = f"reads the unqualified field {column.name!r}; qualify it by its dataset"
    if _aggregated(column, calls=calls):
        return None if column.table else MetricProblem(code=OssieErrorCode.E_AMBIGUOUS_MEASURE_GRAIN,
                                                       reason=unqualified)
    if column.table:
        return MetricProblem(code=OssieErrorCode.E_UNAGGREGATED_FINER_GRAIN_REFERENCE,
                             reason=f"reads {column.table}.{column.name} outside an aggregate")
    return MetricProblem(code=OssieErrorCode.E_UNAGGREGATED_FINER_GRAIN_REFERENCE, reason=unqualified)


def _components(tree: exp.Expr, *, calls: AggregateCalls) -> list[exp.Expr]:
    """The aggregate calls no other aggregate call contains, ``AGG(d.m)`` included; a call's own ``FILTER`` does not
    contain it, and the function a window applies is no aggregate call."""
    return [n for n in tree.walk() if calls.aggregate(n) and not _enclosed(n, calls=calls)]


def _enclosed(node: exp.Expr, *, calls: AggregateCalls) -> bool:
    parent = node.parent
    while parent is not None:
        if calls.aggregate(parent):
            return True
        parent = parent.parent
    return False


def _component(aggregate: exp.Expr) -> tuple[str | None, MetricProblem | None]:
    """An aggregate call's home dataset, and why Ossie rejects it."""
    # A qualified star (``COUNT(orders.*)``) names its dataset too.
    tables = {c.table for c in columns(aggregate, OSSIE_SQL) if c.table} | {
        c.table for c in aggregate.find_all(exp.Column) if isinstance(c.this, exp.Star) and c.table}
    if is_agg_call(aggregate):
        home = next(iter(tables)) if len(tables) == 1 else None
        return home, None if home is None else _filter_problem(aggregate, home=home)
    if not tables:
        return None, MetricProblem(code=OssieErrorCode.E_AMBIGUOUS_MEASURE_GRAIN, reason=(
            f"aggregates {aggregate.sql()} over no dataset; name its dataset, as in COUNT(<dataset>.*)"))
    if len({t.casefold() for t in tables}) > 1:
        return None, MetricProblem(code=OssieErrorCode.E_AMBIGUOUS_MEASURE_GRAIN, evaluable=True, reason=(
            f"aggregates {aggregate.sql()} over several datasets ({', '.join(sorted(tables))})"))
    home = next(iter(tables))
    return home, _filter_problem(aggregate, home=home)


def _filter_problem(aggregate: exp.Expr, *, home: str) -> MetricProblem | None:
    """Why Ossie rejects a component's ``FILTER`` (its own clause and every enclosing one): it reads a dataset other
    than the component's home."""
    others = sorted({t for t in _condition_datasets(aggregate) if t.casefold() != home.casefold()})
    if not others:
        return None
    return MetricProblem(code=OssieErrorCode.E_AMBIGUOUS_MEASURE_GRAIN, evaluable=True, reason=(
        f"the FILTER of {aggregate.sql()} reads {', '.join(others)}, not its own dataset {home}"))


def load_problem(analysis: ModelScopedAnalysis) -> str | None:
    """Why SLayer cannot evaluate the analysed metric: its first problem SLayer does not evaluate, a window aside."""
    return next((p.reason for p in analysis.problems
                 if not p.evaluable and p.code is not OssieErrorCode.E_DEFERRED_WINDOWED_METRIC), None)


def unevaluable_targets(metrics: list[ModelScopedMetric], *, datasets: list[SlayerDataset]) -> dict[str, tuple[str, str]]:
    """Every warned dataset metric (``d.m``) and model-scoped metric by case-folded name: ``(spelling, warning)``."""
    out = {f"{d.name}.{m.name}".casefold(): (f"{d.name}.{m.name}", m.load_warning)
           for d in datasets for m in d.metrics if m.load_warning is not None}
    out.update({m.name.casefold(): (m.name, m.load_warning) for m in metrics if m.load_warning is not None})
    return out


def _metric_reads(expression: Expression) -> set[str]:
    """The ``d.m`` and bare names a model-scoped metric reads, case-folded."""
    tree = _parsed(expression)
    return {(f"{c.table}.{c.name}" if c.table else c.name).casefold()
            for c in (tree.find_all(exp.Column) if tree is not None else []) if not keyword_argument(c)}


def metric_graph(metrics: list[ModelScopedMetric]) -> dict[str, tuple[str, set[str]]]:
    """Each model-scoped metric by case-folded name: its spelling and what it reads."""
    return {m.name.casefold(): (m.name, _metric_reads(m.expression)) for m in metrics}


def warn_unevaluable_dependents(metrics: list[ModelScopedMetric], *, datasets: list[SlayerDataset]) -> set[str]:
    """Warn each model-scoped metric reaching an entity SLayer cannot evaluate, naming the chain; the warned names,
    case-folded."""
    targets = unevaluable_targets(metrics, datasets=datasets)
    graph = metric_graph(metrics)
    warned: set[str] = set()
    for metric in metrics:
        if metric.load_warning is not None:
            continue
        found = unevaluable_chain(graph[metric.name.casefold()][1] - {metric.name.casefold()}, targets=targets,
                                  graph=graph)
        if found is not None:
            metric.load_warning = chain_warning(*found)
            warned.add(metric.name.casefold())
    return warned


def expression_datasets(expression: Expression) -> tuple[set[str], set[str]]:
    """The datasets a model-scoped metric reads and the bare names it uses (other metrics), case-folded."""
    tree = _parsed(expression)
    if tree is None:
        return set(), set()
    columns = [c for c in tree.find_all(exp.Column) if not keyword_argument(c)]
    return {c.table.casefold() for c in columns if c.table}, {c.name.casefold() for c in columns if not c.table}


class DocumentIndex(BaseModel):
    """A datasource's documents resolved against its namespace: what loads, who owns what, and what failed."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    data_source: str
    #: Loadable document datasets by exact name.
    datasets: dict[str, SlayerDataset] = {}
    #: Owning document of every document dataset (quarantined ones included) by exact name.
    owners: dict[str, str] = {}
    #: Owning model of every dataset by its exact name.
    members: dict[str, str] = {}
    metrics: dict[str, ModelScopedMetric] = {}
    #: Every model-scoped metric each document stores, loadable or not.
    stored_metrics: dict[str, list[ModelScopedMetric]] = {}
    #: Exact names unloadable everywhere, standalone copies included.
    quarantined: dict[str, str] = {}
    #: Exact names of document datasets that fail to load, with their errors.
    broken: dict[str, StoredDocumentLoadError] = {}
    failures: list[StoredDocumentLoadError] = []
    #: Entities loaded inert, and dataset documents no model lists (``kind`` ``dataset_document``).
    ignored: list[Ignored] = []
    #: Exact names of the 2.0 standalone datasets the datasource model presents.
    legacy: set[str] = set()
    #: The documents stored in an older form, upgraded in memory.
    upgraded: list[str] = []

    def failure(self, *, kind: str, name: str, cause: str, holder: str | None = None) -> None:
        self.failures.append(StoredDocumentLoadError(kind=kind, name=name, data_source=self.data_source,
                                                     cause=ValueError(cause), holder=holder))


def build_index(*, data_source: str, documents: Sequence[tuple[str, str | dict[str, Any]]], standalone: list[str],
                ds_type: str | None, granularities: Sequence[CustomGranularity]) -> DocumentIndex:
    """Decompose ``documents`` (``(name, text or resolved document)``) of ``data_source`` and quarantine every name two
    owners claim exactly (names differing only in case are distinct datasets)."""
    index = DocumentIndex(data_source=data_source)
    decomposed: list[Decomposition] = []
    for name, content in documents:
        try:
            decomposed.append(document_decomposition(
                document=content, name=name, data_source=data_source, ds_type=ds_type, granularities=granularities,
                shared=True, stored=True)
                if isinstance(content, dict) else shared_decomposition(
                text=content, name=name, data_source=data_source, ds_type=ds_type, granularities=granularities,
                stored=True))
        except Exception as exc:  # noqa: BLE001 — one unloadable document never hides the others
            index.failures.append(StoredDocumentLoadError(kind="semantic_model", name=name, data_source=data_source,
                                                          cause=exc, datasets=listed_datasets(content)))
    index.upgraded = [d.name for d in decomposed if d.upgraded]
    _quarantine(index, decomposed, standalone=standalone)
    for doc in decomposed:
        for ds in doc.datasets:
            _admit_dataset(index, ds, gone=set(index.quarantined))
    _admit_metrics(index, decomposed)
    for doc in decomposed:
        index.ignored.extend(doc.ignored)
    return index


def _quarantine(index: DocumentIndex, decomposed: list[Decomposition], *, standalone: list[str]) -> None:
    """Record each document dataset's owner, and quarantine every name two owners claim."""
    claims: dict[str, list[tuple[str, str]]] = {}
    for name in standalone:
        claims.setdefault(name, []).append(("standalone dataset", name))
    for doc in decomposed:
        for ds in [*(d.name for d in doc.datasets), *(n for n, _ in doc.failed)]:
            claims.setdefault(ds, []).append((f"semantic model {doc.name!r}", ds))
            index.owners[ds] = doc.name
            index.members[ds] = doc.name
        for ds, exc in doc.failed:
            index.broken[ds] = StoredDocumentLoadError(kind="dataset", name=ds, data_source=index.data_source,
                                                       cause=exc)
            index.broken[ds].__cause__ = exc
            index.failures.append(index.broken[ds])
    for claimed, owners in claims.items():
        if len(owners) > 1:
            index.quarantined[claimed] = " and ".join(f"{o} ({n!r})" for o, n in owners)
            for _, spelled in owners:
                index.failure(kind="dataset", name=spelled,
                              cause=f"{spelled!r} is declared by {index.quarantined[claimed]}; rename one of them")


def _admit_dataset(index: DocumentIndex, ds: SlayerDataset, *, gone: set[str]) -> None:
    if ds.name in gone:
        for rel in ds.relationships:
            index.failure(kind="relationship", name=rel.name or rel.to, holder=ds.name,
                          cause=f"its dataset {ds.name!r} is unloadable: {index.quarantined[ds.name]}")
        return
    kept = []
    for rel in ds.relationships:
        if rel.to in gone:
            index.failure(kind="relationship", name=rel.name or rel.to, holder=ds.name,
                          cause=f"its dataset {rel.to!r} is unloadable: {index.quarantined[rel.to]}")
        else:
            kept.append(rel)
    index.datasets[ds.name] = ds if len(kept) == len(ds.relationships) else ds.model_copy(
        update={"relationships": kept})


def _admit_metrics(index: DocumentIndex, decomposed: list[Decomposition]) -> None:
    """Admit every document's model-scoped metrics; one reading what is not there (an unloadable dataset too), or such
    a metric through others, fails to load."""
    metrics = [m for doc in decomposed for m in doc.metrics]
    names = {m.name.casefold() for m in metrics}
    direct = {}
    quarantined = {q.casefold() for q in index.quarantined}
    for doc in decomposed:
        index.stored_metrics[doc.name] = doc.metrics
        fields, dataset_metrics = document_names(
            [index.datasets[d.name] for d in doc.datasets if d.name in index.datasets])
        own = {d.name.casefold() for d in doc.datasets if d.name in index.datasets}  # a case twin of a quarantined name
        for metric in doc.metrics:
            gone = sorted(t for t in expression_datasets(metric.expression)[0] if t in quarantined and t not in own)
            direct[metric.name.casefold()] = {gone[0]: (gone[0], "is unloadable")} if gone else unresolved_references(
                metric.expression, fields=fields, dataset_metrics=dataset_metrics, metric_names=names,
                document=doc.name, data_source=index.data_source, bare_metrics=metric.slayer_held)
    failed = unresolved_metrics(direct, graph=metric_graph(metrics))
    for metric in metrics:
        why = failed.get(metric.name.casefold())
        if why:
            index.failure(kind="metric", name=metric.name, cause="; ".join(why))
        else:
            index.metrics[metric.name.casefold()] = metric
