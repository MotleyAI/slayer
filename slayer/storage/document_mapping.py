"""A SLayer dataset written into its owning Ossie document: Ossie-expressible content as Ossie core, everything else as
``SLAYER`` non-portable extension entries, so portable content never acquires a SLayer-only meaning."""

from __future__ import annotations

import copy
import itertools
import threading
import warnings
from collections import OrderedDict
from collections.abc import Collection
from typing import AbstractSet, Any

from pydantic import BaseModel

from slayer.core import slayer_extension as ext
from slayer.core.enums import DataType, JoinType, to_ossie_cardinality
from slayer.core.field_expression import DialectEntry, Expression, ExpressionObject, token
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.names import spelled_name
from slayer.core.ossie_content import ai_context_data
from slayer.core.ossie_expression import OSIExpression
from slayer.core.portable_sql import portable_sql
from slayer.core.query import SlayerQuery
from slayer.core.ossie_validity import content_key
from slayer.core.semantic_model import (
    FIELD_METADATA, METRIC_METADATA, OssieExpression, OssieRelationship, ossie_validity_errors, write_metadata,
)
from slayer.core.deprecation import outside_stacklevel
from slayer.core.warnings import NormalizationWarning, SlayerNormalizationWarning
from slayer.sql.naming import as_sql_dialect, column_spelling, is_own_column
from slayer.sql.ossie_dialects import expression_digest, field_translation, source_digest
from slayer.sql.ossie_source import ossie_source, parse_source, source_table, structured_source, table_identifier
from slayer.storage.document_extensions import restored_relationship
from slayer.storage.ossie_render import Admission

__all__ = ["OSSIE_CORE_TYPES", "as_expression", "core_source", "dataset_named", "dataset_payload", "document_payload",
           "field_payload",
           "core_field_expression", "named_as_unset", "ossie_expression", "portable_form", "relationship_entity", "relationship_name",
           "runnable_field", "same_expression", "set_slayer", "slayer_data", "stored_source", "validity_errors", "with_dataset",
           "with_document_payload", "with_metrics_in_slayer", "without_dataset"]

OSSIE_CORE_TYPES = frozenset({"String", "Integer", "Decimal", "Float", "Boolean", "Date", "Time", "DateTime",
                              "DateTimeTz", "Opaque"})
def core_datatype(datatype: DataType | None) -> str | None:
    """A field's Ossie core ``datatype``: its own when Ossie has it, ``Opaque`` for a list (its ``SLAYER`` entry keeps
    the list type)."""
    if datatype is None:
        return None
    return datatype.value if datatype.value in OSSIE_CORE_TYPES else "Opaque"


_FIELD_ONLY = ("format", "granularity", "time_zone", "allowed_aggregations", "meta", "filter", "element_type",
               "db_type", "sampled", "sampled_values", "distinct_count", "not_null")


def ossie_expression(expression: Expression) -> dict[str, Any]:
    if isinstance(expression, str):
        return {"sql": expression}
    out: dict[str, Any] = {}
    if expression.sql is not None:
        out["sql"] = expression.sql
    if expression.nonportable_dialects:
        out["nonportable_dialects"] = [{"dialect": d.dialect, "expression": d.expression} for d in expression.nonportable_dialects]
    return out


_VALIDITY_CACHE_SIZE = 64
_validity_cache: OrderedDict[str, frozenset[str]] = OrderedDict()
_validity_lock = threading.Lock()


def validity_errors(doc: dict[str, Any]) -> frozenset[str]:
    """``doc``'s Ossie validity errors, kept by content: the document one save checked is the next save's input."""
    key = content_key(doc)
    with _validity_lock:
        found = _validity_cache.get(key)
        if found is not None:
            _validity_cache.move_to_end(key)
            return found
    errors = frozenset(ossie_validity_errors(doc))
    with _validity_lock:
        found = _validity_cache.setdefault(key, errors)
        _validity_cache.move_to_end(key)
        while len(_validity_cache) > _VALIDITY_CACHE_SIZE:
            _validity_cache.popitem(last=False)
    return found


def _unchanged(new: BaseModel, old: BaseModel | None) -> bool:
    """Whether ``new`` stores as ``old`` does, runtime-only attributes aside."""
    return old is not None and new.model_dump() == old.model_dump()


def _as_ossie(expression: Any) -> dict[str, Any]:
    if isinstance(expression, str):
        return {"sql": expression}
    return expression.model_dump(exclude_none=True) if isinstance(expression, BaseModel) else dict(expression or {})


def _canonical(form: dict[str, Any]) -> tuple[Any, list[tuple[str, str]]]:
    """An Ossie expression's portable SQL in canonical spelling and its dialect entries, less any entry restating it."""
    text = form.get("sql")
    portable = portable_sql(str(text)) if text is not None else None
    entries = [(token(str(d.get("dialect"))), str(d.get("expression"))) for d in form.get("nonportable_dialects") or []
               if isinstance(d, dict)]
    return portable, sorted(e for e in entries if portable is None or portable_sql(e[1]) != portable)


def _read_on(form: dict[str, Any], dialect: str) -> str | None:
    """The text an Ossie expression reads on ``dialect``: its entry there, else its portable SQL (canonical)."""
    own = next((str(d.get("expression")) for d in form.get("nonportable_dialects") or []
                if isinstance(d, dict) and token(str(d.get("dialect"))) == dialect), None)
    text = own if own is not None else form.get("sql")
    return (portable_sql(str(text)) or str(text)) if text is not None else None


def same_expression(held: Any, core: Any, *, on: str | None = None) -> bool:
    """Whether two Ossie expressions say the same: portable SQL compared canonically, a dialect entry restating it
    redundant; with ``on`` (a dialect token), whether they read the same there."""
    held_form, core_form = _as_ossie(held), dict(core or {})
    if held_form == core_form or _canonical(held_form) == _canonical(core_form):
        return True
    return on is not None and None not in (read := [_read_on(f, on) for f in (held_form, core_form)]) \
        and read[0] == read[1]


def as_expression(ossie: dict[str, Any]) -> Expression:
    """An Ossie expression object as SLayer's expression (the shorthand when it is only portable ``sql``)."""
    if set(ossie) == {"sql"}:
        return ossie["sql"]
    return ExpressionObject.model_validate(ossie)


def relationship_name(*, src: str, relationship: DatasetRelationship) -> str:
    return relationship.name or f"{src}_{relationship.to}"


def _fold(name: Any) -> str:
    return str(name).casefold()


def _edge_identity(relationship: DatasetRelationship) -> tuple[str | None, str | None, tuple[tuple[str, str], ...]]:
    """A dataset's relationship as native traversal tells it apart: its name, else its target and key pairs."""
    if relationship.name is not None:
        return _fold(relationship.name), None, ()
    return None, _fold(relationship.to), tuple(relationship.column_pairs)


def _held_entities(relationships: list[DatasetRelationship],
                   held: list[tuple[DatasetRelationship, dict[str, Any]]]) -> list[dict[str, Any] | None]:
    """Each relationship's document entity: the one restoring it by identity, else (an unnamed relationship whose keys
    changed) a leftover unnamed one to the same target, in order; ``None`` for a new relationship."""
    left = list(held)
    out: list[dict[str, Any] | None] = []
    for relationship in relationships:
        found = next((h for h in left if _edge_identity(h[0]) == _edge_identity(relationship)), None)
        if found is not None:
            left.remove(found)
        out.append(found[1] if found is not None else None)
    for i, relationship in enumerate(relationships):
        found = next((h for h in left if out[i] is None and relationship.name is None and h[0].name is None
                      and _fold(h[0].to) == _fold(relationship.to)), None)
        if found is not None:
            left.remove(found)
            out[i] = found[1]
    return out


def _free_name(base: str, *, taken: set[str]) -> str:
    """``base``, else the first ``base_<n>`` no relationship of the document holds."""
    candidates = (base if n == 1 else f"{base}_{n}" for n in itertools.count(1))
    return next(c for c in candidates if _fold(c) not in taken)


def dataset_named(name: Any, names: Collection[str]) -> str | None:
    """The one of ``names`` that ``name`` means: the one spelled exactly so, else the first matching it ignoring
    case."""
    if name in names:
        return str(name)
    return next((n for n in names if _fold(n) == _fold(name)), None)


def _find(items: list[dict[str, Any]] | None, name: str) -> dict[str, Any] | None:
    """The item spelled ``name`` exactly, else the one matching it ignoring case."""
    return next((i for i in items or [] if i.get("name") == name), None) or next(
        (i for i in items or [] if _fold(i.get("name")) == _fold(name)), None)


def _member(items: list[dict[str, Any]] | None, name: str) -> dict[str, Any] | None:
    """The field or metric entity spelled ``name`` exactly: a case twin is another entity."""
    return next((i for i in items or [] if i.get("name") == name), None)


def _set(entity: dict[str, Any], key: str, value: Any) -> None:
    if value is None or value == []:
        entity.pop(key, None)
    else:
        entity[key] = value


def _held_as(entity: dict[str, Any], key: str, value: Any) -> None:
    """``entity``'s ``key`` set to ``value`` (removed when unset), left as written when it already holds it."""
    if entity.get(key) != value:
        _set(entity, key, value)


def write_ossie(entity: dict[str, Any], *, new: Any, old: Any | None = None) -> None:
    """``entity``'s ``ai_context``, a field's ``dimension`` and foreign extensions written from ``new`` where it and
    ``old`` (its form as read; ``None``: unknown) differ from it; a foreign extension core rejects is left to the
    ``SLAYER`` entry's ``meta``."""
    if old is None or new.ai_context != old.ai_context:
        _held_as(entity, "ai_context", ai_context_data(new.ai_context))
    if isinstance(new, DatasetField) and (old is None or new.dimension != old.dimension):
        is_time = new.dimension.is_time if new.dimension is not None else None
        _held_as(entity, "dimension", None if is_time is None else {"is_time": is_time})
    held = entity.get("nonportable_extensions") or []
    foreign = valid_extensions(new.nonportable_extensions)
    if (old is None or new.nonportable_extensions != old.nonportable_extensions) and [
            e for e in held if not ext.is_slayer(e)] != foreign:
        _set(entity, "nonportable_extensions", [*copy.deepcopy(foreign), *(e for e in held if ext.is_slayer(e))])


def set_slayer(entity: dict[str, Any], entry: dict[str, Any] | None) -> None:
    """Replace ``entity``'s ``SLAYER`` entry with ``entry`` (none when ``None``), keeping foreign entries."""
    kept = [e for e in entity.get("nonportable_extensions") or [] if not ext.is_slayer(e)]
    _set(entity, "nonportable_extensions", [*kept, entry] if entry is not None else kept)


def held_entry(entity: dict[str, Any] | None) -> dict[str, Any] | None:
    """``entity``'s one ``SLAYER`` entry, as stored; ``None`` when it has none, or several."""
    found = [e for e in (entity or {}).get("nonportable_extensions") or [] if ext.is_slayer(e)]
    return found[0] if len(found) == 1 and isinstance(found[0], dict) else None


def slayer_data(entity: dict[str, Any]) -> dict[str, Any] | None:
    entry = held_entry(entity)
    return entry.get("data") if entry is not None and isinstance(entry.get("data"), dict) else None


def _slayer_payload(entity: dict[str, Any]) -> ext.Payload | None:
    """``entity``'s decoded ``SLAYER`` payload; ``None`` when it has none or it does not decode."""
    data = slayer_data(entity)
    try:
        return ext.decode(data) if data is not None else None
    except ValueError:
        return None


def portable_form(expression: OssieExpression) -> str | None:
    """An expression's portable SQL: its top-level ``sql`` only."""
    return expression.sql or None


def runnable_field(expression: OssieExpression, *, target: str) -> tuple[Expression, str | None]:
    """A field ``expression`` as SLayer runs it on ``target`` (an Ossie dialect token), and why it cannot run, if so.
    One with no portable or target entry gets an in-memory ``target`` entry (``field_translation``)."""
    entries = [DialectEntry(dialect=d.dialect, expression=d.expression) for d in expression.nonportable_dialects or []]
    if expression.sql is not None and not entries:
        return expression.sql, None
    obj = ExpressionObject(sql=expression.sql, nonportable_dialects=entries or None)
    if portable_form(expression) is not None or any(token(e.dialect) == target for e in entries):
        return obj, None
    translation = field_translation(entries, target=target)
    if translation.text is None:
        return obj, translation.reason
    translated = DialectEntry(dialect=target, expression=translation.text)
    return obj.model_copy(update={"nonportable_dialects": [*entries, translated]}), None


def _own_column(name: str, *, target: str) -> str:
    """The Ossie spelling of the column field ``name`` reads on ``target`` (an Ossie dialect token)."""
    return column_spelling(name, dialect=as_sql_dialect(target.lower()))


def named_as_unset(expression: Expression | None, *, name: str, target: str) -> Expression | None:
    """``expression``, unset when it is the field's own column: Ossie's spelling of it on ``target``, or the field's
    name as written."""
    return None if is_own_column(expression, name=name, dialect=as_sql_dialect(target.lower())) else expression


def core_field_expression(core: OssieExpression, *, name: str,
                          target: str) -> tuple[Expression | None, str | None]:
    """What a load reads field ``name``'s core expression as on ``target``, and why it cannot run, if so."""
    expression, problem = runnable_field(core, target=target)
    return named_as_unset(expression, name=name, target=target), problem


def _stored_form(field: DatasetField, *, target: str) -> Expression:
    """``field``'s definition as stored: its expression, else the Ossie spelling of its own column."""
    return field.expression if field.expression is not None else _own_column(field.name, target=target)


def _restates(core: dict[str, Any], *, field: DatasetField, target: str) -> bool:
    """Whether core expression ``core`` is ``field``'s own: its text, or what a load reads it as on ``target``."""
    if field.expression is None and field.sql is not None:
        return False
    if ossie_expression(_stored_form(field, target=target)) == core:
        return True
    try:
        loaded = core_field_expression(OssieExpression.model_validate(core), name=field.name, target=target)[0]
    except ValueError:
        return False
    return field.expression == loaded


def _defined(entity: dict[str, Any]) -> bool:
    """Whether SLayer defined field or metric ``entity``: its ``SLAYER`` entry matches its core expression."""
    payload = _slayer_payload(entity)
    if not isinstance(payload, (ext.FieldPayload, ext.MetricPayload)):
        return False
    try:
        ossie = expression_digest(OSIExpression.model_validate(entity.get("expression") or {}))
    except ValueError:
        return False
    return ext.matches(payload, ossie=ossie)


def field_payload(field: DatasetField, *, core_expression: dict[str, Any], target: str,
                  held: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """``field``'s SLayer-only attributes as a ``SLAYER`` entry (``held``'s, the field entity's, when it says the same);
    ``None`` when it has none. Its expression is written exactly when a load does not read it from the core one on
    ``target``; an unset one as its own column's spelling."""
    restated = (field.expression is None and field.sql is not None) or _restates(
        core_expression, field=field, target=target)
    written = _stored_form(field, target=target)
    content = ext.FieldContent(
        expression=None if restated else written,
        datatype=field.datatype if field.datatype is not None and field.datatype.value not in OSSIE_CORE_TYPES else None,
        **{k: getattr(field, k) for k in _FIELD_ONLY},
    )
    if content == ext.FieldContent():
        return None
    return ext.encode(ext.FieldPayload(entity=field.name, field=content),
                      ossie=expression_digest(OSIExpression.model_validate(core_expression)), held=held_entry(held))


def core_source(source: Any, *, reader: str | None = None) -> tuple[str | None, str | None]:
    """``(sql_table, sql)`` an Ossie ``source`` loads as on a ``reader`` (sqlglot name) database: a table read by
    Ossie's identifier rule (a structured one by its parts), spelled for SLayer's table-name rule."""
    dialect = as_sql_dialect(reader)
    if table_identifier(source) is not None:
        return source_table(source, dialect=dialect), None
    parsed = parse_source(source, dialect=dialect)
    return (None, parsed.query) if parsed.is_query else (source_table(source, dialect=dialect), None)


def stored_source(dataset: SlayerDataset, *, reader: str | None, held: Any = None) -> str | dict[str, Any]:
    """The core ``source`` a writer stores for ``dataset``: its table spelled for Ossie's identifier rule (structured
    when ``held``, the source it replaces, is), its SQL, or (query-backed) its name."""
    dialect = as_sql_dialect(reader)
    table = dataset.source_table(dialect)
    if table is not None and table_identifier(held) is not None:
        structured = structured_source(table, dialect=dialect)
        if structured is not None:
            return structured
    return dataset.ossie_source(dialect) or dataset.name


def _names_source(dataset: SlayerDataset, *, source: Any, reader: str) -> bool:
    """Whether core ``source`` reads as ``dataset``'s own table or SQL."""
    dialect = as_sql_dialect(reader)
    table, query = dataset.source_table(dialect), dataset.source_query(dialect)
    if table_identifier(source) is not None and table is not None:
        structured = structured_source(table, dialect=dialect)
        return structured is not None and structured["identifier"] == table_identifier(source)
    sql_table, sql = core_source(source, reader=reader)
    if query is not None or sql is not None:
        return (query or "").strip() == (sql or "").strip() and table is None
    return table is not None and sql_table is not None and ossie_source(
        table, dialect=dialect) == ossie_source(sql_table, dialect=dialect)


def _stored_query(query: Any) -> dict[str, Any]:
    """A source query as written: the keys it was given, and its version (a set query has none)."""
    if not isinstance(query, BaseModel):
        return dict(query)
    written = query.model_dump(mode="json", exclude_unset=True, exclude_none=True)
    return {"version": query.version, **written} if isinstance(query, SlayerQuery) else written


def dataset_payload(dataset: SlayerDataset, *, source: Any, reader: str, fields: list[DatasetField],
                    metrics: list[DatasetMetric], relationships: list[DatasetRelationship],
                    held: dict[str, Any] | None = None, keys: tuple[list[str], list[list[str]]] = ([], []),
                    ) -> dict[str, Any] | None:
    """``dataset``'s SLayer-only attributes and members as a ``SLAYER`` entry (``held``'s, the dataset entity's, when
    it says the same); ``None`` when it has none. ``keys``: its primary and unique keys core does not hold."""
    structure = ext.SourceStructure()
    if dataset.source_kind is not None:
        structure = ext.SourceStructure(source_kind=dataset.source_kind)
    if dataset.source_queries or dataset.filters or dataset.query_variables or not _names_source(
            dataset, source=source, reader=reader):
        dialect = as_sql_dialect(reader)
        structure = ext.SourceStructure(
            sql_table=dataset.source_table(dialect), source_kind=structure.source_kind,
            sql=dataset.source_query(dialect),
            filters=list(dataset.filters) or None,
            source_queries=[_stored_query(q) for q in dataset.source_queries or []] or None,
            query_variables=dict(dataset.query_variables or {}),
            source_statement=dataset.source_statement if dataset.source_queries else None,
        )
    payload = ext.DatasetPayload(
        entity=dataset.name, source=structure, hidden=dataset.hidden, access_tags=list(dataset.access_tags),
        default_time_dimension=dataset.default_time_dimension, meta=dataset.meta,
        aggregations=list(dataset.aggregations), fields=fields, metrics=metrics, relationships=relationships,
        enforced_keys=[list(k) for k in dataset.enforced_keys], enforced_not_null=list(dataset.enforced_not_null),
        primary_key=list(keys[0]),
        unique_keys=[list(k) for k in keys[1]], document_index=dataset.document_index,
        range_keys=list(dataset.range_keys),
    )
    if payload.holds_nothing():
        return None
    return ext.encode(payload, ossie=source_digest(source, reader=reader), held=held_entry(held))


def relationship_entity(*, owner: str, relationship: DatasetRelationship, rel_name: str,
                        held: dict[str, Any] | None) -> dict[str, Any] | None:
    """``relationship`` declared on ``owner`` as a core relationship in its declared direction (``held``: the entity it
    replaces, whose other keys it keeps); ``None`` when Ossie cannot express its cardinality or its condition."""
    core = to_ossie_cardinality(relationship.cardinality)
    if core is None or relationship.condition is not None:
        return None
    entity: dict[str, Any] = {**(held or {}), "name": rel_name, "from": owner, "to": relationship.to,
                              "from_columns": [a for a, _ in relationship.column_pairs],
                              "to_columns": [b for _, b in relationship.column_pairs]}
    explicit = held is not None and held.get("cardinality") == core
    _set(entity, "cardinality", core if core != "ManyToOne" or explicit else None)
    write_ossie(entity, new=relationship)
    plain = (not relationship.trusted and relationship.join_type is JoinType.LEFT and relationship.description is None
             and relationship.meta is None and relationship.name == rel_name)
    set_slayer(entity, None if plain else ext.encode(
        ext.RelationshipPayload(entity=rel_name, declarations=[
            ext.RelationshipDeclaration(dataset=owner, relationship=relationship)]),
        ossie=ext.relationship_digest(from_dataset=owner, to=relationship.to, from_columns=entity["from_columns"],
                                      to_columns=entity["to_columns"], cardinality=entity.get("cardinality")),
        held=held_entry(held)))
    return entity


def _repeats_core(payload: ext.MetricPayload, *, core: dict[str, Any]) -> bool:
    """Whether metric ``payload`` holds nothing core metric expression ``core`` and its core keys do not."""
    metric = payload.minimal()["metric"]
    rest = set(metric) - {"name", "description"}
    if payload.metric.datatype is not None and payload.metric.datatype.value in OSSIE_CORE_TYPES:
        rest.discard("datatype")
    if ossie_expression(payload.metric.expression) == core:
        rest.discard("expression")
    return not rest


def _lift(entity: dict[str, Any], meta: dict[str, Any] | None) -> None:
    """Read ``meta``'s ``osi_label`` (the 1.x importer's stash of Ossie content) into the new field ``entity``."""
    label = (meta or {}).get("osi_label")
    if label is not None:
        entity["label"] = copy.deepcopy(label)


def valid_extensions(value: Any) -> list[dict[str, Any]]:
    """The foreign extensions of ``value`` Ossie core accepts (a vendor name and a JSON object)."""
    return [e for e in value if isinstance(e, dict) and not ext.is_slayer(e) and ext.checked(
        vendor_name=e.get("vendor_name"), data=e.get("data")) is not None] if isinstance(value, list) else []


def rejected_extensions(value: Any) -> list[Any]:
    """The foreign extensions of ``value`` core rejects."""
    valid = valid_extensions(value)
    return [e for e in value if e not in valid and not (isinstance(e, dict) and ext.is_slayer(e))] \
        if isinstance(value, list) else []


def _as_given(member: Any, lifted: Any) -> Any:
    """A SLayer-only ``member`` with the ``osi_*`` metadata it was given: core has no place for it."""
    return member if lifted is None or lifted.meta == member.meta else member.model_copy(update={"meta": lifted.meta})


def _own_copy(doc: dict[str, Any], *, name: str) -> dict[str, Any]:
    """``doc`` as a writer of dataset ``name`` may change it: that dataset's entry copied deep, each other entity
    copied where the writer replaces its keys (it never changes one in place)."""
    target = _find(doc.get("datasets") or [], name)
    out = {**doc, "datasets": [copy.deepcopy(d) if d is target else dict(d) for d in doc.get("datasets") or []]}
    if isinstance(doc.get("relationships"), list):
        out["relationships"] = list(doc["relationships"])
    return out


class _Writer:
    """Writes one dataset into a copy of a document: every core edit unchecked, or with ``per_entity`` each kept only
    when it adds no Ossie validity error."""

    def __init__(self, doc: dict[str, Any], *, old: SlayerDataset | None, new: SlayerDataset, reader: str,
                 core: bool = True, lifted: SlayerDataset | None = None, dialect_known: bool = True,
                 admission: Admission | None = None, known: Collection[str] = (), per_entity: bool = False) -> None:
        self.doc = _own_copy(doc, name=old.name if old is not None else new.name)
        self.per_entity = per_entity
        #: The Ossie validity errors of the document content last checked, by that content.
        self._checked: tuple[str, set[str]] | None = None
        #: The datasource's dataset names, as stored: tells another model's case twin from a dataset of this model.
        self.known = known
        #: Whether Ossie core may change; otherwise everything new or changed goes to SLAYER entries, but for a
        #: field's label and extended metadata, which only core holds.
        self.core = core
        self.old = old
        self.new = new
        self.reader = reader
        self.target = reader.upper()
        #: Whether ``reader`` is the datasource's own dialect, not a default.
        self.dialect_known = dialect_known
        #: What core holds of the dataset, as the export renders it; ``None``: whatever is valid Ossie.
        self.admission = admission
        #: The dataset as given, its ``osi_*`` metadata read into each entity the save creates.
        self.lifted = lifted
        self.entry: dict[str, Any] | None = _find(self.doc["datasets"], old.name) if old is not None else next(
            (d for d in self.doc["datasets"] if d.get("name") == new.name), None)
        if self.entry is None:
            self.entry = {"name": new.name, "source": stored_source(new, reader=reader)}
            write_ossie(self.entry, new=new)
            self.doc["datasets"].append(self.entry)
        payload = ext.decode(data) if (data := slayer_data(self.entry)) is not None else None
        held = payload if isinstance(payload, ext.DatasetPayload) else None
        self.extra_fields = {_fold(f.name) for f in held.fields} if held else set()
        self.extra_metrics = {_fold(m.name) for m in held.metrics} if held else set()
        #: The relationships the dataset's entry holds, kept when the save leaves relationships alone.
        self.held_relationships = list(held.relationships) if held else []
        self.slayer_fields: list[DatasetField] = []
        self.slayer_metrics: list[DatasetMetric] = []
        self.slayer_relationships: list[DatasetRelationship] = []
        self._lifted_meta: dict[int, dict[str, Any] | None] = {}
        #: Whether this save took a field out of core (its keys then leave core too).
        self._field_left_core = False

    def _current_errors(self) -> set[str]:
        """``self.doc``'s Ossie validity errors, computed again only when its content changed since last checked."""
        key = content_key(self.doc)
        if self._checked is None or self._checked[0] != key:
            self._checked = (key, set(validity_errors(self.doc)))
        return self._checked[1]

    def _trial(self) -> dict[str, Any]:
        """A copy of the document for a trial edit, which changes only this dataset and appends relationships."""
        home = _find(self.doc["datasets"], self.new.name)
        trial = {**self.doc, "datasets": [copy.deepcopy(d) if d is home else d for d in self.doc["datasets"]]}
        if "relationships" in trial:
            trial["relationships"] = list(trial["relationships"])
        return trial

    def _try(self, apply: Any) -> bool:
        """Apply ``apply`` to the document (per entity: only when it adds no Ossie validity error); ``False``
        (unchanged) otherwise."""
        if not self.core:
            return False
        if not self.per_entity:
            apply(self.doc)
            return True
        trial = self._trial()
        apply(trial)
        errors = set(ossie_validity_errors(trial))
        if not errors <= self._current_errors():
            return False
        self._checked = (content_key(trial), errors)
        self.doc.clear()
        self.doc.update(trial)
        self.entry = _find(self.doc["datasets"], self.new.name)
        return True

    def run(self) -> dict[str, Any]:
        entry = self.entry
        assert entry is not None
        if self.old is None or self.new.description != self.old.description:
            _set(entry, "description", self.new.description)
        write_ossie(entry, new=self.new, old=self.old)  # held only in core, like a field's label
        dialect = as_sql_dialect(self.reader)
        if self.old is not None and self.new.source and (
                self.new.source_table(dialect), self.new.source_query(dialect)) != (
                self.old.source_table(dialect), self.old.source_query(dialect)):
            entry["source"] = stored_source(self.new, reader=self.reader, held=entry.get("source"))
        self._fields()
        self._keys()
        self._metrics()
        self._relationships()
        entry = self.entry
        assert entry is not None
        set_slayer(entry, dataset_payload(self.new, source=entry["source"], reader=self.reader,
                                           fields=self.slayer_fields, metrics=self.slayer_metrics,
                                           relationships=self.slayer_relationships, held=entry,
                                           keys=self._entry_keys()))
        return self.doc

    @staticmethod
    def _removed(before: list[str], after: list[str]) -> set[str]:
        """Case-folded names the save removes: read before, absent after."""
        return {_fold(n) for n in before} - {_fold(n) for n in after}

    # ---- fields ----

    def _old_field(self, name: str) -> DatasetField | None:
        return self.old.get_field(name) if self.old is not None else None

    def _fields(self) -> None:
        gone = self._removed([f.name for f in self.old.fields] if self.old else [], [f.name for f in self.new.fields])
        entry = self.entry
        assert entry is not None
        _set(entry, "fields", [f for f in entry.get("fields") or [] if _fold(f.get("name")) not in gone])
        for field in self.new.fields:
            old = self._old_field(field.name)
            if old is not None and (old.load_warning or field.load_warning) is not None and _unchanged(field, old):
                continue
            if _fold(field.name) in self.extra_fields or not self._core_field(field):
                lifted = self.lifted.get_field(field.name) if self.lifted is not None else None
                self.slayer_fields.append(_as_given(field, lifted))

    def _write_core_field(self, doc: dict[str, Any], *, field: DatasetField, old: DatasetField | None,
                          expression: dict[str, Any]) -> None:
        name = field.name
        entity = _member(_find(doc["datasets"], self.new.name).setdefault("fields", []), name)  # type: ignore[union-attr]
        if entity is None:
            entity = {"name": name, "expression": expression}
            lifted = self.lifted.get_field(name) if self.lifted is not None else None
            _lift(entity, lifted.meta if lifted is not None else None)
            write_ossie(entity, new=field)
            _find(doc["datasets"], self.new.name)["fields"].append(entity)  # type: ignore[index]
        else:
            if not self._keeps_text(entity["expression"], field=field, expression=expression):
                entity["expression"] = expression
            write_ossie(entity, new=field, old=old)
        write_metadata(entity, new=field, keys=FIELD_METADATA)
        if old is None or field.description != old.description:
            _set(entity, "description", field.description)
        if old is None or field.datatype != old.datatype:
            _set(entity, "datatype", core_datatype(field.datatype))
        set_slayer(entity, field_payload(field, core_expression=entity["expression"], target=self.target,
                                         held=entity))

    def _keeps_text(self, held: dict[str, Any], *, field: DatasetField, expression: dict[str, Any]) -> bool:
        """Whether held core expression ``held`` already says ``field``'s definition: it is the unfiltered field's
        own (a column field's only in Ossie's spelling), or says what ``expression`` (its rendering) does."""
        restates = field.filter is None and field.expression is not None and _restates(held, field=field,
                                                                                         target=self.target)
        return restates or same_expression(expression, held)

    def _refreshes(self, held: dict[str, Any] | None) -> bool:
        """Whether a save re-renders unchanged core entity ``held``: SLayer defined it, and its rendering is known."""
        return held is not None and self.admission is not None and _defined(held)

    def _core_field(self, field: DatasetField) -> bool:
        old = self._old_field(field.name)
        name = field.name
        unchanged = _unchanged(field, old)
        if self.admission is not None and name not in self.admission.fields:
            return self._field_out_of_core(name, unchanged=unchanged)
        expression = self._field_expression(field)
        if expression is None:
            return False
        held = _member(self.entry.get("fields"), name)  # type: ignore[union-attr]
        # Third-party text is never touched; what SLayer defined is re-rendered when it no longer says the same.
        if unchanged and not (self._refreshes(held) and not self._keeps_text(
                held["expression"], field=field, expression=expression)):  # type: ignore[index]
            return held is not None
        if self._try(lambda doc: self._write_core_field(doc, field=field, old=old, expression=expression)):
            return True
        if held is None:
            return False
        # Held in core but not valid there (or core frozen): the core keeps its text, the SLAYER entry the whole
        # definition; the label, extended metadata and agent context live only in core, so they are written there.
        write_metadata(held, new=field, keys=FIELD_METADATA)
        write_ossie(held, new=field)
        content = ext.FieldContent(expression=field.expression, datatype=field.datatype,
                                   **{k: getattr(field, k) for k in _FIELD_ONLY})
        set_slayer(held, ext.encode(ext.FieldPayload(entity=name, field=content),
                                     ossie=expression_digest(OSIExpression.model_validate(held["expression"])),
                                     held=held_entry(held)))
        return True

    def _field_out_of_core(self, name: str, *, unchanged: bool) -> bool:
        """A field the rendering leaves out of core: as stored when unchanged, else removed from core."""
        if unchanged:
            return _member(self.entry.get("fields"), name) is not None  # type: ignore[union-attr]
        _set(self.entry, "fields", [f for f in self.entry.get("fields") or []  # type: ignore[union-attr]
                                    if _fold(f.get("name")) != _fold(name)])
        self._field_left_core = True
        return False

    def _field_expression(self, field: DatasetField) -> Any:
        """``field``'s core expression; ``None`` for a deprecated dialect ``sql`` of an unknown dialect."""
        if self.admission is not None:
            return self.admission.fields[field.name]
        if field.expression is None and field.sql is not None:  # a deprecated dialect ``sql``: its own entry
            return {"nonportable_dialects": [{"dialect": self.target, "expression": field.sql}]} if self.dialect_known else None
        return ossie_expression(_stored_form(field, target=self.target))

    def _core_names(self) -> set[str]:
        return {_fold(f["name"]) for f in self.entry.get("fields") or []}  # type: ignore[union-attr]

    def _key_sets(self, core: set[str]) -> tuple[list[str], list[list[str]]]:
        """The primary key and unique keys core holds (of fields ``core``, case-folded)."""
        keys = self.admission if self.admission is not None else self.new

        def held(key: list[str]) -> bool:
            return all(_fold(n) in core for n in key)

        return (list(keys.primary_key) if held(list(keys.primary_key)) else [],
                [list(k) for k in keys.unique_keys if held(list(k))])

    def _entry_keys(self) -> tuple[list[str], list[list[str]]]:
        """The keys the dataset's ``SLAYER`` entry holds: those core does not."""
        entry = self.entry or {}
        core_primary = [_fold(n) for n in entry.get("primary_key") or []]
        core_unique = [[_fold(n) for n in k] for k in entry.get("unique_keys") or []]
        primary = list(self.new.primary_key)
        return ([] if [_fold(n) for n in primary] == core_primary else primary,
                [list(k) for k in self.new.unique_keys if [_fold(n) for n in k] not in core_unique])

    def _keys(self) -> None:
        if self.old is not None and not self._field_left_core and (
                self.new.primary_key, self.new.unique_keys) == (self.old.primary_key, self.old.unique_keys):
            return
        primary, unique = self._key_sets(self._core_names())

        def apply(doc: dict[str, Any]) -> None:
            entity = _find(doc["datasets"], self.new.name)
            assert entity is not None
            _set(entity, "primary_key", primary or None)
            _set(entity, "unique_keys", unique or None)

        self._try(apply)

    # ---- metrics ----

    def _relocated(self) -> dict[str, tuple[dict[str, Any], dict[str, Any]]]:
        """Another dataset's core metrics whose ``SLAYER`` entry restores them on this dataset (an export's relocated
        metrics), by case-folded restored name: ``(that dataset's entry, the metric)``."""
        out: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
        for dataset in self.doc["datasets"]:
            if _fold(dataset.get("name")) == _fold(self.new.name):
                continue
            for metric in dataset.get("metrics") or []:
                payload = _slayer_payload(metric)
                if isinstance(payload, ext.MetricPayload) and _fold(payload.dataset) == _fold(self.new.name):
                    out[_fold(payload.metric.name)] = (dataset, metric)
        return out

    def _old_metric(self, name: str) -> DatasetMetric | None:
        return next((m for m in self.old.metrics if _fold(m.name) == _fold(name)), None) if self.old else None

    def _metrics(self) -> None:
        gone = self._removed([m.name for m in self.old.metrics] if self.old else [], [m.name for m in self.new.metrics])
        relocated = self._relocated()
        changed = {_fold(m.name) for m in self.new.metrics if not _unchanged(m, self._old_metric(m.name))}
        for name in (gone | changed) & set(relocated):
            dataset, held = relocated.pop(name)
            _set(dataset, "metrics", [m for m in dataset.get("metrics") or [] if m is not held])
        entry = self.entry
        assert entry is not None
        _set(entry, "metrics", [m for m in entry.get("metrics") or [] if _fold(m.get("name")) not in gone])
        for metric in self.new.metrics:
            old = self._old_metric(metric.name)
            warned = metric.load_warning is not None or (old is not None and old.load_warning is not None)
            if _unchanged(metric, old) and (warned or _fold(metric.name) in relocated):
                continue
            if _fold(metric.name) in self.extra_metrics or not self._core_metric(metric, old=old):
                self.slayer_metrics.append(_as_given(metric, self._lifted_metric(metric.name)))

    def _lifted_metric(self, name: str) -> DatasetMetric | None:
        return next((m for m in self.lifted.metrics if m.name == name), None) if self.lifted is not None else None

    def _defines_metric(self, held: dict[str, Any]) -> bool:
        """Whether SLayer defined core metric ``held`` on this dataset."""
        payload = _slayer_payload(held)
        return isinstance(payload, ext.MetricPayload) and _fold(payload.dataset) == _fold(self.new.name) and _defined(
            held)

    def _metric_out_of_core(self, held: dict[str, Any] | None, *, unchanged: bool) -> bool:
        """A metric the rendering leaves out of core: as stored when unchanged, else removed from core."""
        if held is None or unchanged:
            return held is not None
        _set(self.entry, "metrics", [m for m in self.entry.get("metrics") or []  # type: ignore[union-attr]
                                     if m is not held])
        return False

    @staticmethod
    def _entry_only(metric: DatasetMetric) -> bool:
        """Whether ``metric`` holds content only its ``SLAYER`` entry stores."""
        return metric.meta is not None or (
            metric.datatype is not None and metric.datatype.value not in OSSIE_CORE_TYPES)

    def _core_metric(self, metric: DatasetMetric, *, old: DatasetMetric | None) -> bool:
        name = metric.name
        held = _member(self.entry.get("metrics"), name)  # type: ignore[union-attr]
        unchanged = _unchanged(metric, old)
        defined = held is not None and self._defines_metric(held)
        if unchanged and not (defined and self.admission is not None):  # third-party text is never touched
            return held is not None
        if self.admission is not None and name not in self.admission.metrics:
            return self._metric_out_of_core(held, unchanged=unchanged)
        expression = self.admission.metrics[name] if self.admission is not None else ossie_expression(
            metric.expression)
        if unchanged and held is not None and same_expression(expression, held["expression"], on=self.target):
            return True
        # SLayer's definition (it wrote the formula, or content only its entry holds): core is its rendering, and
        # the entry marks it as such.
        own = defined or held is None or old is None or metric.expression != old.expression or self._entry_only(
            metric)
        if self._try(lambda doc: self._write_core_metric(doc, metric=metric, old=old, expression=expression,
                                                         own=own)):
            return True
        if held is not None:
            write_ossie(held, new=metric)
            set_slayer(held, self._metric_entry(metric, core=held["expression"], held=held))
            return True
        return False

    def _write_core_metric(self, doc: dict[str, Any], *, metric: DatasetMetric, old: DatasetMetric | None,
                           expression: dict[str, Any], own: bool) -> None:
        name = metric.name
        home = _find(doc["datasets"], self.new.name)
        assert home is not None
        entity = _member(home.setdefault("metrics", []), name)
        if entity is None:
            entity = self._new_core_metric(name, expression=expression)
            home["metrics"].append(entity)
        elif own and not same_expression(expression, entity["expression"], on=self._unedited(metric, old)):
            entity["expression"] = expression
        write_ossie(entity, new=metric, old=old)
        if old is None or metric.description != old.description:
            _set(entity, "description", metric.description)
        if old is None or metric.datatype != old.datatype:
            core_type = metric.datatype.value if metric.datatype is not None else None
            _set(entity, "datatype", core_type if core_type in OSSIE_CORE_TYPES else None)
        write_metadata(entity, new=metric, keys=METRIC_METADATA)
        set_slayer(entity, self._metric_entry(metric, core=entity["expression"], held=entity) if own else None)

    def _unedited(self, metric: DatasetMetric, old: DatasetMetric | None) -> str | None:
        """The dialect a held core expression need only read the same on when ``metric``'s expression is not edited:
        its other dialect entries stay; ``None`` when it is."""
        return self.target if old is not None and metric.expression == old.expression else None

    @staticmethod
    def _new_core_metric(name: str, *, expression: dict[str, Any]) -> dict[str, Any]:
        """A metric entity new to core."""
        return {"name": name, "expression": expression}

    def _metric_entry(self, metric: DatasetMetric, *, core: dict[str, Any],
                      held: dict[str, Any]) -> dict[str, Any] | None:
        """``metric``'s ``SLAYER`` entry against core expression ``core`` (``held``'s, the metric entity's, when it
        says the same); ``None`` when it would only repeat core."""
        payload = ext.MetricPayload(entity=metric.name, dataset=self.new.name, metric=metric)
        if _repeats_core(payload, core=core):
            return None
        return ext.encode(payload, ossie=expression_digest(OSIExpression.model_validate(core)), held=held_entry(held))

    # ---- relationships ----

    def _restored(self, rel: dict[str, Any]) -> tuple[str, DatasetRelationship]:
        """The ``(dataset, relationship)`` a load restores document relationship ``rel`` as."""
        return restored_relationship(OssieRelationship.model_validate(rel), notes=[],
                                     datasets=[d["name"] for d in self.doc.get("datasets") or []])

    def _cross_model(self, relationships: list[DatasetRelationship]) -> list[DatasetRelationship]:
        """Write the relationships into another model's datasets to the document's ``SLAYER`` entry; the others."""
        name = self.new.name
        members = [str(d.get("name")) for d in self.doc["datasets"]]
        names = [*members, *(k for k in self.known if k not in members)]
        within = [r for r in relationships if dataset_named(r.to, names) in members]
        payload = document_payload(self.doc)
        held = [d for d in payload.relationships if _fold(d.dataset) != _fold(name)]
        # Core has no place for these, so their own Ossie content (``osi_*`` meta) travels with them.
        crossing = [r.model_copy(update={"meta": self._lifted_meta.get(id(r), r.meta)})
                    for r in relationships if all(r is not w for w in within)]
        payload.relationships = [*held, *(ext.RelationshipDeclaration(dataset=name, relationship=r) for r in crossing)]
        with_document_payload(self.doc, payload)
        return within

    def _relationships(self) -> None:
        if self.old is not None and len(self.new.relationships) == len(self.old.relationships) and all(
                _unchanged(new, old) for new, old in zip(self.new.relationships, self.old.relationships)):
            self.slayer_relationships = self.held_relationships
            return
        name = self.new.name
        if self.lifted is not None:
            self._lifted_meta = {id(r): lifted.meta for r, lifted in zip(self.new.relationships,
                                                                        self.lifted.relationships)}
        within = self._cross_model(list(self.new.relationships))
        rels: list[dict[str, Any]] = []
        mine: list[tuple[DatasetRelationship, dict[str, Any]]] = []
        for rel in self.doc.get("relationships") or []:
            owner, restored = self._restored(rel)
            if _fold(owner) == _fold(name):
                mine.append((restored, rel))
            else:
                rels.append(rel)
        self.doc["relationships"] = rels
        taken = {_fold(r.get("name")) for r in [*rels, *(h for _, h in mine)]}
        for relationship, held in zip(within, _held_entities(within, mine)):
            rel_name = held["name"] if held is not None else _free_name(
                relationship_name(src=name, relationship=relationship), taken=taken)
            taken.add(_fold(rel_name))
            if not self._core_relationship(relationship, rel_name=rel_name, held=held):
                self.slayer_relationships.append(relationship)
        if not self.doc["relationships"]:
            self.doc.pop("relationships")

    def _core_relationship(self, relationship: DatasetRelationship, *, rel_name: str,
                           held: dict[str, Any] | None) -> bool:
        position = next((i for i, r in enumerate(self.new.relationships) if r is relationship), None)
        if self.admission is not None and (position is None or position not in self.admission.relationships):
            return False
        entity = relationship_entity(owner=self.new.name, relationship=relationship, rel_name=rel_name, held=held)
        return entity is not None and self._try(lambda doc: doc.setdefault("relationships", []).append(entity))



#: The ``osi_*`` stash keys core holds once lifted.
_LIFTED = ("osi_label",)


def _own_meta(entity: Any) -> dict[str, Any] | None:
    """``entity``'s ``meta`` without the ``osi_*`` content a load reads from the document's own core; its foreign
    extensions core rejects are kept there."""
    kept = {k: v for k, v in (entity.meta or {}).items() if k not in _LIFTED}
    if rejected := rejected_extensions(entity.nonportable_extensions):
        kept["osi_nonportable_extensions"] = rejected
    return kept or None


def _without_ossie_meta(dataset: SlayerDataset) -> SlayerDataset:
    return dataset.model_copy(update={
        "meta": _own_meta(dataset),
        "fields": [f.model_copy(update={"meta": _own_meta(f)}) for f in dataset.fields],
        "metrics": [m.model_copy(update={"meta": _own_meta(m)}) for m in dataset.metrics],
        "relationships": [r.model_copy(update={"meta": _own_meta(r)}) for r in dataset.relationships],
    })


def composite_core(dataset: SlayerDataset) -> tuple[str, list[str]]:
    """A composite's core ``source`` and field names: its name, as a query-backed dataset's, and its own names."""
    definition = dataset.composite
    assert definition is not None
    names = [*(definition.key or []), *(s.name for s in definition.shared or []), *(f.name for f in dataset.fields)]
    return dataset.name, list(dict.fromkeys(names))


def _with_composite(doc: dict[str, Any], *, old: SlayerDataset | None, new: SlayerDataset, reader: str,
                    core: bool) -> dict[str, Any]:
    """``doc`` with composite ``new`` written over ``old``: core holds its source and its names (kept as they are
    unless ``core``), the ``SLAYER`` entry its definition."""
    out = _own_copy(doc, name=old.name if old is not None else new.name)
    datasets = out["datasets"]
    at = next((i for i, d in enumerate(datasets) if d.get("name") in {new.name, old.name if old else new.name}), None)
    sql, names = composite_core(new)
    entry: dict[str, Any] = {"name": new.name, "source": sql,
                             "fields": [{"name": n, "expression": {"sql": spelled_name(n)}} for n in names]}
    if new.description is not None:
        entry["description"] = new.description
    write_ossie(entry, new=new)
    assert new.composite is not None
    key = list(new.composite.key or [])
    if key:
        entry["primary_key"] = key
    structure = ext.SourceStructure(filters=list(new.filters) or None, query_variables=dict(new.query_variables),
                                    composite=new.composite.model_dump(
                                        mode="json", exclude_none=True, by_alias=True, exclude_defaults=True))
    payload = ext.DatasetPayload(
        entity=new.name, source=structure, hidden=new.hidden, access_tags=list(new.access_tags),
        default_time_dimension=new.default_time_dimension, meta=new.meta, aggregations=list(new.aggregations),
        fields=list(new.fields), metrics=list(new.metrics), relationships=list(new.relationships),
        primary_key=list(new.primary_key), unique_keys=[list(k) for k in new.unique_keys],
        document_index=new.document_index)
    if not core and at is not None:
        entry = datasets[at]
        sql = entry.get("source", sql)
    set_slayer(entry, ext.encode(payload, ossie=source_digest(sql, reader=reader)))
    if at is None:
        datasets.append(entry)
    else:
        datasets[at] = entry
    return out


def with_dataset(doc: dict[str, Any], *, old: SlayerDataset | None, new: SlayerDataset, reader: str,
                 core: bool = True, dialect_known: bool = True, admission: Admission | None = None,
                 known: Collection[str] = (), warn: bool = True) -> dict[str, Any]:
    """``doc`` with ``new`` written over ``old`` (its decomposed current form; ``None`` adds it); ``core=False`` keeps
    Ossie core as it is, writing every change as ``SLAYER`` entries but a field's label and extended metadata. The ``osi_*`` stash goes into core, but for the
    entries core rejects, which stay in ``SLAYER`` metadata with a warning (unless not ``warn``)."""
    if new.composite is not None:
        return _with_composite(doc, old=old, new=new, reader=reader, core=core)
    if warn:
        _warn_rejected_stash(old=old, new=new)

    def written(*, per_entity: bool) -> dict[str, Any]:
        return _Writer(doc, old=_without_ossie_meta(old) if old is not None else None, new=_without_ossie_meta(new),
                       reader=reader, core=core, lifted=new, dialect_known=dialect_known, admission=admission,
                       known=known, per_entity=per_entity).run()

    out = written(per_entity=False)
    if core and not validity_errors(out) <= validity_errors(doc):
        out = written(per_entity=True)
    return out


def _stashed(dataset: SlayerDataset) -> dict[str, list[Any]]:
    entities = [("", dataset.nonportable_extensions),
                *((f"field {f.name!r} of ", f.nonportable_extensions) for f in dataset.fields),
                *((f"metric {m.name!r} of ", m.nonportable_extensions) for m in dataset.metrics),
                *((f"relationship {r.name or r.to!r} of ", r.nonportable_extensions) for r in dataset.relationships)]
    return {where: found for where, extensions in entities if (found := rejected_extensions(extensions))}


def _warn_rejected_stash(*, old: SlayerDataset | None, new: SlayerDataset) -> None:
    """Warn of each stashed foreign extension Ossie core rejects that the save newly keeps in ``SLAYER`` metadata."""
    before = _stashed(old) if old is not None else {}
    for where, entries in _stashed(new).items():
        for entry in entries:
            if entry not in before.get(where, []):
                warnings.warn(SlayerNormalizationWarning(NormalizationWarning(
                    rule_id="ossie_stash_kept", rewritten=False, original=f"nonportable extension {entry!r}",
                    normalized="Ossie core rejects it (a vendor name and a JSON object are required), so it stays "
                               "in the SLAYER entry and export reports it", location=f"{where}dataset {new.name!r}",
                )), stacklevel=outside_stacklevel())


def document_payload(doc: dict[str, Any]) -> ext.DocumentPayload:
    """``doc``'s document-level ``SLAYER`` payload (empty when it has none)."""
    payload = _slayer_payload(doc)
    return payload if isinstance(payload, ext.DocumentPayload) else ext.DocumentPayload(entity=str(doc.get("name")))


def with_document_payload(doc: dict[str, Any], payload: ext.DocumentPayload) -> None:
    set_slayer(doc, None if payload.holds_nothing() else ext.encode(payload, ossie=doc.get("name"),
                                                                     held=held_entry(doc)))


def without_dataset(doc: dict[str, Any], *, name: str, reader: str) -> dict[str, Any]:
    """``doc`` without dataset ``name`` and the relationships touching it, its datasets' ``SLAYER`` entries included."""
    out = copy.deepcopy(doc)
    out["datasets"] = [d for d in out["datasets"] if _fold(d.get("name")) != _fold(name)]
    rels = [r for r in out.get("relationships") or [] if _fold(name) not in (_fold(r.get("from")), _fold(r.get("to")))]
    _set(out, "relationships", rels or None)
    for dataset in out["datasets"]:
        payload = _slayer_payload(dataset)
        if not isinstance(payload, ext.DatasetPayload) or not any(_fold(r.to) == _fold(name)
                                                                  for r in payload.relationships):
            continue
        digest = source_digest(dataset["source"], reader=reader)
        matched = ext.matches(payload, ossie=digest)
        payload.relationships = [r for r in payload.relationships if _fold(r.to) != _fold(name)]
        if matched and not payload.legacy_sql:
            set_slayer(dataset, None if payload.holds_nothing() else ext.encode(payload, ossie=digest,
                                                                                 held=held_entry(dataset)))
    payload = document_payload(out)
    crossing = [d for d in payload.relationships if _fold(name) not in (_fold(d.dataset), _fold(d.relationship.to))]
    if crossing != payload.relationships:
        payload.relationships = crossing
        with_document_payload(out, payload)
    return out


def with_metrics_in_slayer(doc: dict[str, Any], *, names: AbstractSet[str]) -> dict[str, Any]:
    """``doc`` with its core model-scoped metrics named in ``names`` (case-folded) moved to its ``SLAYER`` entry."""
    kept, moved = [], []
    for metric in doc.get("metrics") or []:
        (moved if _fold(metric.get("name")) in names else kept).append(metric)
    if not moved:
        return doc
    out = copy.deepcopy(doc)
    _set(out, "metrics", kept or None)
    payload = document_payload(out)
    payload.metrics.extend(ext.ModelMetricContent(
        name=m["name"], expression=as_expression(m["expression"]), description=m.get("description"),
        datatype=m.get("datatype"), label=m.get("display_name"),
        **{k: (m.get("extended_metadata") or {}).get(k) for k in METRIC_METADATA}) for m in moved)
    with_document_payload(out, payload)
    return out
