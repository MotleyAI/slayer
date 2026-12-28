"""``SLAYER`` extension entries of a stored document applied to its decomposed datasets.

An entry's SLayer-only attributes always apply; what it restores over Ossie content (a formula, a value/filter split,
a source) applies only while its fingerprint matches the entity. An unusable entry is ignored with a note."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any

from pydantic import BaseModel

from slayer.core import slayer_extension as ext
from slayer.core.enums import JoinType, from_ossie_cardinality
from slayer.core.errors import TimeZoneError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.granularity import CustomGranularity
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, ExtensionNote, SlayerDataset
from slayer.core.names import match_name
from slayer.core.ossie_expression import OSIExpression
from slayer.core.query import query_list_entry
from slayer.core.semantic_model import OssieExpression, OssieRelationship
from slayer.engine.binding import bind_dataset_expression
from slayer.core.vocabulary import query_source
from slayer.sql.naming import as_sql_dialect
from slayer.sql.ossie_dialects import expression_digest, source_digest
from slayer.sql.ossie_source import ossie_source

__all__ = ["Entry", "Restored", "apply_field_entry", "dataset_values", "loadable_keys", "metric_entry", "read_entry",
           "relocate_metrics", "restore_metrics", "settle_restored",
           "STALE"]

STALE = "its SLAYER entry was written for an earlier version of it (edited by hand; the fingerprint differs)"
_ALWAYS = ("hidden", "format", "meta", "element_type", "db_type", "sampled", "sampled_values", "distinct_count")


class Entry:
    """An entity's decoded ``SLAYER`` payload and whether it still matches the entity."""

    def __init__(self, payload: Any, *, matched: bool) -> None:
        self.payload = payload
        self.matched = matched


def digest(expression: OssieExpression) -> list[Any]:
    return expression_digest(OSIExpression.model_validate(expression.model_dump(exclude_none=True)))


def read_entry(extensions: list[Any] | None, *, kind: str, entity: str, ossie: Any, label: str,
               notes: list[ExtensionNote]) -> Entry | None:
    """The entity's usable ``SLAYER`` entry; ``None`` (with a note when one is present but unusable) otherwise."""
    entries = [e for e in extensions or [] if ext.is_slayer(e)]
    if not entries:
        return None

    def note(message: str) -> None:
        notes.append(ExtensionNote(kind=kind, entity=entity, message=f"{label}: {message}; ignored"))

    if len(entries) > 1:
        note(f"it carries {len(entries)} SLAYER extension entries (several); keep exactly one")
        return None
    try:
        payload = ext.decode(entries[0].data)
    except ValueError as exc:
        version = entries[0].data.get("version") if isinstance(entries[0].data, dict) else None
        reason = "of an unknown version" if version not in ext.KNOWN_VERSIONS else "malformed"
        note(f"its SLAYER extension entry is {reason} ({str(exc).splitlines()[0]})")
        return None
    if payload.kind != kind or payload.entity != entity:
        note(f"its SLAYER extension entry describes {payload.kind} {payload.entity!r}, not this {kind}")
        return None
    return Entry(payload, matched=ext.matches(payload, ossie=ossie))


def _dialect_only(sql: str, *, target: str) -> ExpressionObject:
    """A version-1 or -2 payload's field ``sql``: native text of the datasource's dialect."""
    return ExpressionObject(nonportable_dialects=[DialectEntry(dialect=target, expression=sql)])


def apply_field_entry(field: DatasetField, entry: Entry | None, *, notes: list[ExtensionNote],
                      label: str, target: str) -> DatasetField:
    """``target`` (the datasource's Ossie dialect token) tags an older payload's field ``sql``."""
    if entry is None:
        return field
    content: ext.FieldContent = entry.payload.field
    update: dict[str, Any] = {k: v for k in _ALWAYS if (v := getattr(content, k)) is not None and v is not False}
    if entry.matched:
        update.update({k: v for k in ("filter", "granularity", "time_zone", "allowed_aggregations")
                       if (v := getattr(content, k)) is not None})
        if content.expression is not None:
            update["expression"] = content.expression
        elif content.sql is not None:
            update["expression"] = _dialect_only(content.sql, target=target)
        if content.datatype is not None:
            update["datatype"] = content.datatype
        if content.not_null:
            update["not_null"] = True
    elif any(getattr(content, k) is not None for k in ("expression", "filter", "granularity", "time_zone",
                                                         "allowed_aggregations")):
        notes.append(ExtensionNote(kind="field", entity=field.name, message=f"{label}: {STALE}; its definition is "
                                   "read from the document"))
    out = field.model_copy(update=update)
    try:
        out.check_time_zone()
    except TimeZoneError as exc:
        notes.append(ExtensionNote(kind="field", entity=field.name, message=f"{label}: its SLAYER time_zone is "
                                   f"dropped: {exc}"))
        out = out.model_copy(update={"time_zone": None})
    return out


def loadable_keys(values: Mapping[str, Any], *, notes: list[ExtensionNote]) -> dict[str, Any]:
    """``values``' ``primary_key`` and ``unique_keys`` without a key naming a field the dataset does not load (noted);
    a composite's keys name its resolved names, so it keeps them."""
    if values.get("composite") is not None:
        return {"primary_key": list(values.get("primary_key") or []),
                "unique_keys": [list(k) for k in values.get("unique_keys") or []]}
    names = [f.name for f in values.get("fields") or []]

    def loads(key: list[str]) -> bool:
        if all(match_name(name=m, declared=names, quoted=False) is not None for m in key):
            return True
        notes.append(ExtensionNote(kind="dataset", entity=str(values.get("name")), message=(
            f"dataset {values.get('name')!r}: key {key!r} names a field the dataset does not load; ignored")))
        return False

    primary = list(values.get("primary_key") or [])
    return {"primary_key": primary if not primary or loads(primary) else [],
            "unique_keys": [k for k in values.get("unique_keys") or [] if k and loads(list(k))]}


def _keys(core: Mapping[str, Any], payload: ext.DatasetPayload) -> dict[str, Any]:
    """The dataset's keys: core's and the payload's (keys over SLayer-only fields); a version 1–3 payload's flagged
    members join core's primary key in field order."""
    primary = list(core.get("primary_key") or [])
    if payload.written_version < ext.KEYED_VERSION and payload.primary_key:
        members = {*primary, *payload.primary_key}
        order = [f.name for f in core.get("fields") or []] + [f.name for f in payload.fields]
        primary = [n for n in dict.fromkeys(order) if n in members]
    elif payload.primary_key:
        primary = list(payload.primary_key)
    unique = [list(k) for k in core.get("unique_keys") or []]
    unique += [list(k) for k in payload.unique_keys if list(k) not in unique]
    return {"primary_key": primary, "unique_keys": unique}


def dataset_values(core: dict[str, Any], entry: Entry | None, *, notes: list[ExtensionNote],
                   target: str, reader: str | None = None) -> tuple[dict[str, Any], tuple[int | None, ...]]:
    """A dataset's ``core`` values with ``entry`` applied, and the versions its stored stages were written at.
    ``target`` (the datasource's Ossie dialect token) tags an older payload's SLayer-only field ``sql``; ``reader``
    (its sqlglot dialect) spells the payload's table."""
    if entry is None:
        return dict(core), ()
    payload: ext.DatasetPayload = entry.payload
    values: dict[str, Any] = {**core, "hidden": payload.hidden, "access_tags": list(payload.access_tags),
                              "aggregations": list(payload.aggregations), "meta": payload.meta}
    if entry.matched:
        values["enforced_keys"] = [list(k) for k in payload.enforced_keys]
        values["enforced_not_null"] = list(payload.enforced_not_null)
    at, field_notes = len(notes), list[ExtensionNote]()
    values["fields"] = _with_extra_fields(core, payload=payload, notes=field_notes, target=target)
    values.update(_keys(core, payload))
    if payload.document_index is not None:
        values["document_index"] = payload.document_index
    if payload.range_keys:
        values["range_keys"] = list(payload.range_keys)
    time_dimension = payload.default_time_dimension
    if time_dimension is None or match_name(name=time_dimension, declared=[f.name for f in values["fields"]],
                                            quoted=False) is not None:
        values["default_time_dimension"] = time_dimension
    written = _apply_source(values, name=core["name"], entry=entry, notes=notes, reader=reader)
    if values.get("composite") is not None:
        values.update(fields=list(payload.fields), metrics=list(payload.metrics),
                      relationships=list(payload.relationships), primary_key=list(payload.primary_key),
                      unique_keys=[list(k) for k in payload.unique_keys],
                      default_time_dimension=payload.default_time_dimension)
        return values, written
    # A composite's core fields are its names, so only another dataset's SLayer-only fields can collide.
    notes[at:at] = field_notes
    values["metrics"] = [*core.get("metrics", []), *payload.metrics]
    values["relationships"] = [*core.get("relationships", []), *payload.relationships]
    return values, written


def _apply_source(update: dict[str, Any], *, name: str, entry: Entry, notes: list[ExtensionNote],
                  reader: str | None) -> tuple[int | None, ...]:
    """Add a matching entry's SLayer source to ``update``; the stage versions its source queries were written at."""
    source = entry.payload.source
    if source.source_kind is not None and entry.matched:
        update["source_kind"] = source.source_kind
    if source.model_copy(update={"source_kind": None}) == ext.SourceStructure():
        return ()
    if not entry.matched:
        notes.append(ExtensionNote(kind="dataset", entity=name,
                                   message=f"dataset {name!r}: {STALE}; its source is the document's"))
        return ()
    if source.composite is not None:
        update.update(source=None, filters=list(source.filters or []), composite=dict(source.composite),
                      query_variables=dict(source.query_variables))
        return ()
    if not source.source_queries:
        held = update.get("source")
        if source.sql_table is not None:
            held = ossie_source(source.sql_table, dialect=as_sql_dialect(reader))
        elif source.sql is not None:
            held = query_source(source.sql)
        update.update(source=held, filters=list(source.filters or []), query_variables=dict(source.query_variables))
        return ()
    update.update(source=None, filters=list(source.filters or []),
                  query_variables=dict(source.query_variables),
                  source_queries=[query_list_entry(q) for q in source.source_queries],
                  source_statement=source.source_statement)
    return tuple(q.get("version") if isinstance(q, dict) else None for q in source.source_queries)


def _with_extra_fields(core: dict[str, Any], *, payload: ext.DatasetPayload, notes: list[ExtensionNote],
                       target: str) -> list[DatasetField]:
    """The ``core`` fields and the entry's SLayer-only ones; exact names, so a case twin core cannot hold (a
    grandfathered collision) lives here, and is warned on load."""
    fields: list[DatasetField] = list(core.get("fields", []))
    taken = {f.name for f in fields} | {m.name for m in core.get("metrics", [])}
    for extra in payload.fields:
        if extra.name in taken:
            notes.append(ExtensionNote(kind="field", entity=extra.name, message=(
                f"SLayer-only field {extra.name!r} collides with a declared name; ignored")))
            continue
        taken.add(extra.name)
        if (sql := payload.legacy_sql.get(extra.name)) is not None:
            extra = extra.model_copy(update={"expression": _dialect_only(sql, target=target)})
        fields.append(extra)
    return fields


class Restored(BaseModel):
    """A metric restored from its ``SLAYER`` entry: its document form on ``origin``, restored on ``home`` as ``name``
    (another dataset of the document for an export's relocated metric)."""

    origin: str
    home: str
    name: str
    core: DatasetMetric


_METRIC_METADATA = ("label", "hidden", "group_labels", "desired_direction")


def _core_metadata(restored: DatasetMetric, *, core: DatasetMetric) -> DatasetMetric:
    """``restored`` with core ``display_name`` and ``extended_metadata``; a payload's own (an earlier writer kept the
    label and hidden flag there) only where core sets none."""
    update = {k: v for k in _METRIC_METADATA if (v := getattr(core, k)) not in (None, False)}
    return restored.model_copy(update=update) if update else restored


def metric_entry(metric: DatasetMetric, entry: Entry | None, *, home: str, members: set[str],
                 notes: list[ExtensionNote], label: str) -> tuple[DatasetMetric, Restored | None]:
    """``metric`` restored from its matching entry, and the restoration (its binding is checked once every dataset is
    built); a matching entry naming another dataset of the document (``members``, case-folded) relocates it there."""
    if entry is None:
        return metric, None
    payload: ext.MetricPayload = entry.payload
    if payload.dataset.casefold() != home.casefold():
        if entry.matched and payload.dataset.casefold() in members:
            restored = _core_metadata(payload.metric.model_copy(update={
                "description": metric.description or payload.metric.description}), core=metric)
            return restored, Restored(origin=home, home=payload.dataset, name=restored.name, core=metric)
        reason = "which the document does not hold" if payload.dataset.casefold() not in members else STALE
        notes.append(ExtensionNote(kind="metric", entity=metric.name, message=(
            f"{label}: its SLAYER entry names dataset {payload.dataset!r}, {reason}; ignored")))
        return metric, None
    if not entry.matched:
        if payload.metric.expression != metric.expression:
            notes.append(ExtensionNote(kind="metric", entity=metric.name, message=f"{label}: {STALE}; its formula "
                                       "is read from the document"))
        legacy = {k: getattr(payload.metric, k) for k in ("label", "hidden")}
        return _core_metadata(metric.model_copy(update={**legacy, "meta": payload.metric.meta}), core=metric), None
    restored = _core_metadata(payload.metric.model_copy(update={
        "name": metric.name, "description": metric.description or payload.metric.description}), core=metric)
    return restored, Restored(origin=home, home=home, name=metric.name, core=metric)


def _named(dataset: SlayerDataset, name: str) -> int | None:
    return next((i for i, m in enumerate(dataset.metrics) if m.name.casefold() == name.casefold()), None)


def settle_restored(datasets: dict[str, SlayerDataset], *, restored: list[Restored]) -> None:
    """Drop the restorations of datasets that did not build; a relocation whose home did not build stays on its
    origin in its document form, with a note."""
    built = {name.casefold() for name in datasets}
    for item in list(restored):
        if item.origin in datasets and item.home.casefold() in built:
            continue
        restored.remove(item)
        origin = datasets.get(item.origin)
        i = _named(origin, item.name) if origin is not None else None
        if origin is None or i is None:
            continue
        origin.metrics[i] = item.core
        origin.extension_notes.append(ExtensionNote(kind="metric", entity=item.core.name, message=(
            f"metric {item.core.name!r}: its SLAYER entry restores it on {item.home!r}, which did not load; ignored")))


def relocate_metrics(datasets: dict[str, SlayerDataset], *, restored: list[Restored]) -> None:
    """Move each relocated metric to its home dataset; one whose name is taken there stays in its document form."""
    by_fold = {name.casefold(): name for name in datasets}
    for item in [r for r in restored if r.home.casefold() != r.origin.casefold()]:
        origin, home = datasets[item.origin], datasets[by_fold[item.home.casefold()]]
        i = _named(origin, item.name)
        assert i is not None
        metric = origin.metrics.pop(i)
        if _named(home, item.name) is not None or home.get_field(item.name) is not None:
            origin.metrics.insert(i, item.core)
            restored.remove(item)
            origin.extension_notes.append(ExtensionNote(kind="metric", entity=item.core.name, message=(
                f"metric {item.core.name!r}: its SLAYER entry restores it as {home.name}.{item.name}, a name "
                f"{home.name!r} already holds; ignored")))
            continue
        home.metrics.append(metric)
        item.home = home.name


def restore_metrics(datasets: dict[str, SlayerDataset], *, restored: list[Restored], dialect: str,
                    granularities: Mapping[str, CustomGranularity]) -> None:
    """Revert each restored metric that does not bind (under the datasource's ``granularities``) to its document form,
    with a note."""
    peers = list(datasets.values())
    for item in restored:
        dataset = datasets[item.home]
        i = _named(dataset, item.name)
        assert i is not None
        metric = dataset.metrics[i]
        try:
            bind_dataset_expression(metric.text, dataset=dataset, datasets=peers, dialect=dialect,
                                    granularities=granularities)
        except Exception as exc:  # noqa: BLE001 — any binding failure keeps the document form
            del dataset.metrics[i]
            origin = datasets[item.origin]
            origin.metrics.insert(len(origin.metrics) if origin is not dataset else i, item.core)
            origin.extension_notes.append(ExtensionNote(kind="metric", entity=item.core.name, message=(
                f"metric {item.core.name!r}: its SLAYER formula {metric.text!r} does not bind "
                f"({str(exc).splitlines()[0]}); ignored")))


def restored_relationship(rel: OssieRelationship, *, datasets: Collection[str],
                          notes: list[ExtensionNote]) -> tuple[str, DatasetRelationship]:
    """The one ``(dataset, relationship)`` a load restores document relationship ``rel`` as: its ``SLAYER`` entry's sole
    declaration when usable, else a LEFT relationship on ``from`` of its core ``cardinality``. A version 1–3 entry
    (written before Ossie had the key) declares the cardinality and the declaring dataset itself."""
    core = from_ossie_cardinality(rel.cardinality)
    keys = {"from_dataset": rel.from_dataset, "to": rel.to, "from_columns": list(rel.from_columns),
            "to_columns": list(rel.to_columns)}
    entry = read_entry(rel.nonportable_extensions, kind="relationship", entity=rel.name,
                       ossie=ext.relationship_digest(**keys, cardinality=rel.cardinality),
                       label=f"relationship {rel.name!r}", notes=notes)
    released = entry is not None and entry.payload.written_version < ext.KEYED_VERSION
    if entry is not None:
        entry = Entry(entry.payload, matched=ext.relationship_matches(
            entry.payload, relationship=rel.model_dump(by_alias=True, exclude_none=True)))
    default = DatasetRelationship(name=rel.name, to=rel.to, from_columns=list(rel.from_columns),
                                  to_columns=list(rel.to_columns), cardinality=core, join_type=JoinType.LEFT)
    declared = _declared_or(rel, entry, datasets=datasets, notes=notes)
    if declared is None:
        return rel.from_dataset, default
    if released:
        return declared
    owner, relationship = declared
    if owner != rel.from_dataset or relationship.to != rel.to:
        notes.append(ExtensionNote(kind="relationship", entity=rel.name, message=(
            f"relationship {rel.name!r}: its SLAYER entry declares it on {owner!r} to {relationship.to!r}, not in "
            "its declared direction; read from the document")))
        return rel.from_dataset, default
    return owner, relationship.model_copy(update={"cardinality": core, "from_columns": list(rel.from_columns),
                                                  "to_columns": list(rel.to_columns)})


def _declared_or(rel: OssieRelationship, entry: Entry | None, *, datasets: Collection[str],
                 notes: list[ExtensionNote]) -> tuple[str, DatasetRelationship] | None:
    """``entry``'s sole declaration when usable; ``None`` (noted when an entry is present) otherwise."""
    if entry is None:
        return None
    if not entry.matched:
        notes.append(ExtensionNote(kind="relationship", entity=rel.name,
                                   message=f"relationship {rel.name!r}: {STALE}; read from the document"))
        return None
    declaration = ext.sole_declaration(entry.payload, matched=True)
    if declaration is None:
        notes.append(ExtensionNote(kind="relationship", entity=rel.name, message=(
            f"relationship {rel.name!r}: its SLAYER entry declares {len(entry.payload.declarations)} relationships, "
            "where one relationship restores exactly one; read from the document")))
        return None
    if declaration.dataset not in datasets or declaration.relationship.to not in datasets:
        notes.append(ExtensionNote(kind="relationship", entity=rel.name, message=(
            f"relationship {rel.name!r}: its SLAYER entry declares it on {declaration.dataset!r} to "
            f"{declaration.relationship.to!r}, which are not both in the document; read from the document")))
        return None
    return declaration.dataset, declaration.relationship.model_copy()


def source_ossie(source: str, *, reader: str) -> str:
    return source_digest(source, reader=reader)
