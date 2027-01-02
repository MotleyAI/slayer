"""The versioned ``SLAYER`` non-portable-extension payload: per Ossie entity, the SLayer content Ossie has no place for.

Each payload carries a fingerprint over the Ossie content it was written with
and over its own content; the importer restores what duplicates Ossie content
only while the fingerprint still matches the document.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from typing import Annotated, Any, Literal, Union

from pydantic import (
    BaseModel, BeforeValidator, ConfigDict, Field, PrivateAttr, SerializerFunctionWrapHandler, TypeAdapter,
    WrapSerializer,
)

from slayer.core.enums import DataType, DesiredDirection, ObjectKind
from slayer.core.field_expression import Expression as FieldExpression
from slayer.core.field_expression import unquoted_identifier
from slayer.core.format import NumberFormat
from slayer.core.granularity import GranularitySpec
from slayer.core.models import Aggregation, DatasetDocumentIndex, DatasetField, DatasetRelationship, DatasetMetric
from slayer.core.range_keys import RangeKey
from slayer.core import vocabulary
from slayer.core.vocabulary import Spellings
from slayer.core.ossie_expression import OSINonportableExtension

VENDOR = "SLAYER"
PAYLOAD_VERSION = 6
#: The version every payload without a composite, a condition, a range key or a statement text is written in; Ossie's
#: keys arrived with it.
KEYED_VERSION = 4
#: The version a payload holding a composite, a condition or a range key, and no statement text, is written in.
CONDITIONED_VERSION = 5
#: The version a payload holding a range key one of whose bounds is a list is written in.
POINT_VERSION = 7
#: Every payload version ``decode`` reads.
KNOWN_VERSIONS = (1, 2, 3, KEYED_VERSION, CONDITIONED_VERSION, PAYLOAD_VERSION, POINT_VERSION)
#: Fingerprint version 1 (2.x) hashes the payload as written; version 2 its minimal form.
_FINGERPRINT_VERSION = 2
#: The keys every payload holds, whatever its content.
COMMON_KEYS = ("version", "entity", "kind")


class _Payload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[4, 5, 6, 7] = KEYED_VERSION
    #: The name of the Ossie entity the payload was written for.
    entity: str
    fingerprint: str = ""
    #: An older payload's content as written, which its fingerprint covers.
    _written: dict[str, Any] | None = PrivateAttr(default=None)
    #: The version the payload was written in.
    _written_version: int = PrivateAttr(default=PAYLOAD_VERSION)
    #: An older dataset payload's SLayer-only field ``sql`` by field name, converted with the import's dialect.
    _legacy_sql: dict[str, str] = PrivateAttr(default_factory=dict)

    @property
    def legacy_sql(self) -> dict[str, str]:
        return self._legacy_sql

    @property
    def written_version(self) -> int:
        return self._written_version

    def _excluded(self) -> Any:
        return {"fingerprint"}

    def content(self) -> dict[str, Any]:
        """The payload as written, its fingerprint left out."""
        return self.model_dump(mode="json", exclude=self._excluded(), exclude_none=True)

    def holds_new_content(self) -> bool:
        """Whether the payload holds content version 4 does not read."""
        return False

    def least_version(self) -> int:
        """The least version that reads the payload."""
        return CONDITIONED_VERSION if self.holds_new_content() else KEYED_VERSION

    def minimal(self) -> dict[str, Any]:
        """The payload without any key at its default, at any depth; its common keys always held, its version the
        least that reads it."""
        rest = self.model_dump(mode="json", exclude=self._excluded(), exclude_none=True, exclude_defaults=True)
        common = {k: getattr(self, k) for k in COMMON_KEYS}
        common["version"] = self.least_version()
        return {**common, **{k: v for k, v in rest.items() if k not in common}}

    def holds_nothing(self) -> bool:
        """Whether the minimal payload holds only its common keys."""
        return set(self.minimal()) <= set(COMMON_KEYS)


def v4_member(data: Any) -> Any:
    """A dumped SLayer-only member as version 4 holds it: ``ai_context``, ``nonportable_extensions`` and
    ``dimension.is_time`` under ``meta`` (``osi_ai_context``, ``osi_nonportable_extensions``, ``osi_is_time``); a load
    reads them back into the attributes."""
    if not isinstance(data, dict) or not ({"ai_context", "nonportable_extensions", "dimension"} & set(data)):
        return data
    out = {k: v for k, v in data.items() if k not in ("ai_context", "nonportable_extensions", "dimension")}
    moved: dict[str, Any] = {}
    if data.get("ai_context") is not None:
        moved["osi_ai_context"] = data["ai_context"]
    if data.get("nonportable_extensions"):
        moved["osi_nonportable_extensions"] = data["nonportable_extensions"]
    dimension = data.get("dimension")
    if isinstance(dimension, dict) and dimension.get("is_time") is not None:
        moved["osi_is_time"] = dimension["is_time"]
    if moved:
        out["meta"] = {**(out.get("meta") or {}), **moved}
    return out


#: A held member's ``meta`` key for each attribute version 4 keeps there.
_V4_META = {"osi_ai_context": "ai_context", "osi_nonportable_extensions": "nonportable_extensions"}


def v4_read(data: Any) -> Any:
    """A SLayer-only member as ``v4_member`` wrote it, its ``meta`` entries read back into the attributes."""
    meta = data.get("meta") if isinstance(data, dict) else None
    if not isinstance(meta, dict) or not ({*_V4_META, "osi_is_time"} & set(meta)):
        return data
    out = {**data, "meta": {k: v for k, v in meta.items() if k not in _V4_META and k != "osi_is_time"} or None}
    for key, attribute in _V4_META.items():
        if key in meta and out.get(attribute) is None:
            out[attribute] = meta[key]
    if isinstance(meta.get("osi_is_time"), bool) and out.get("dimension") is None:
        out["dimension"] = {"is_time": meta["osi_is_time"]}
    return out


def _v4(value: Any, handler: SerializerFunctionWrapHandler) -> Any:
    return v4_member(handler(value))


#: A SLayer-only member a payload embeds, in the version-4 spelling.
_Held = WrapSerializer(_v4)
_HeldInput = BeforeValidator(v4_read)


class RelationshipDeclaration(BaseModel):
    """One SLayer relationship an Ossie relationship stands for, on its declaring dataset."""

    model_config = ConfigDict(extra="forbid")

    dataset: str
    relationship: Annotated[DatasetRelationship, _Held, _HeldInput]


class RelationshipPayload(_Payload):
    """The core relationship's ``cardinality`` is its cardinality; a version-4 declaration carries none."""

    kind: Literal["relationship"] = "relationship"
    declarations: list[RelationshipDeclaration]

    def _excluded(self) -> Any:
        return {"fingerprint": True, "declarations": {"__all__": {"relationship": {
            "cardinality", "ai_context", "nonportable_extensions"}}}}


#: A core metric's attributes Ossie holds (``display_name``, ``extended_metadata``, ``ai_context``,
#: ``nonportable_extensions``), never written to its payload.
CORE_METRIC_ATTRIBUTES = frozenset({"label", "hidden", "group_labels", "desired_direction", "ai_context",
                                    "nonportable_extensions"})


class MetricPayload(_Payload):
    kind: Literal["metric"] = "metric"
    dataset: str
    metric: DatasetMetric

    def _excluded(self) -> Any:
        return {"fingerprint": True, "metric": set(CORE_METRIC_ATTRIBUTES)}


class FieldContent(BaseModel):
    """A field's SLayer field attributes; ``expression`` / ``filter`` are its value/filter split, ``datatype`` its
    typing; ``sql`` is a version-1 or -2 payload's value, converted with the import's datasource dialect."""

    model_config = ConfigDict(extra="forbid")

    expression: FieldExpression | None = None
    sql: str | None = None
    filter: str | None = None
    datatype: DataType | None = None
    #: Read only: a payload written before this release held the field's hidden flag, now core's.
    hidden: bool | None = None
    format: NumberFormat | None = None
    granularity: GranularitySpec | None = None
    time_zone: str | None = None
    allowed_aggregations: list[str] | None = None
    meta: dict[str, Any] | None = None
    element_type: DataType | None = None
    db_type: str | None = None
    sampled: str | None = None
    sampled_values: list[str] | None = None
    distinct_count: int | None = None
    not_null: bool = False


class FieldPayload(_Payload):
    kind: Literal["field"] = "field"
    field: FieldContent


class SourceStructure(BaseModel):
    """A dataset's source: a table or SQL with row filters, or saved queries with their variables."""

    model_config = ConfigDict(extra="forbid")

    sql_table: str | None = None
    #: The kind of object ``sql_table`` names, as ingestion recorded it.
    source_kind: ObjectKind | None = None
    sql: str | None = None
    filters: list[str] | None = None
    source_queries: list[dict[str, Any]] | None = None
    query_variables: dict[str, Any] = {}
    #: A composite dataset's definition, as written.
    composite: dict[str, Any] | None = None
    #: The SLayer SQL statement ``source_queries`` was saved from, as written.
    source_statement: str | None = None


class DatasetPayload(_Payload):
    kind: Literal["dataset"] = "dataset"
    source: SourceStructure = SourceStructure()
    hidden: bool = False
    access_tags: list[str] = []
    default_time_dimension: str | None = None
    meta: dict[str, Any] | None = None
    aggregations: list[Aggregation] = []
    #: SLayer-only content: fields reading joined datasets, metrics and relationships Ossie cannot express.
    fields: list[Annotated[DatasetField, _Held, _HeldInput]] = []
    metrics: list[Annotated[DatasetMetric, _Held, _HeldInput]] = []
    relationships: list[Annotated[DatasetRelationship, _Held, _HeldInput]] = []
    enforced_keys: list[list[str]] = []
    enforced_not_null: list[str] = []
    #: The keys naming a field core does not hold.
    primary_key: list[str] = []
    unique_keys: list[list[str]] = []
    document_index: DatasetDocumentIndex | None = None
    range_keys: list[RangeKey] = []

    def holds_new_content(self) -> bool:
        queried = (r for q in self.source.source_queries or () for e in q.get("extensions") or ()
                   if isinstance(e, dict) for r in e.get("relationships") or () if isinstance(r, dict))
        return (self.source.composite is not None or bool(self.range_keys) or self.source.source_statement is not None
                or any(r.condition is not None for r in self.relationships)
                or any(r.get("condition") is not None for r in queried))

    def least_version(self) -> int:
        if any(key.listed for key in self.range_keys):
            return POINT_VERSION
        return PAYLOAD_VERSION if self.source.source_statement is not None else super().least_version()


class ModelMetricContent(BaseModel):
    """A model-scoped metric Ossie core cannot hold (it reads another by name, or a dataset that is gone)."""

    model_config = ConfigDict(extra="forbid")

    name: str
    expression: FieldExpression
    description: str | None = None
    datatype: DataType | None = None
    ai_context: Any = None
    label: str | None = None
    hidden: bool | None = None
    group_labels: list[str] | None = None
    desired_direction: DesiredDirection | None = None


class RenamedRelationship(BaseModel):
    """A relationship a merged export renamed: its name there and in its stored model."""

    model_config = ConfigDict(extra="forbid")

    exported: str
    stored: str


class DocumentBoundary(BaseModel):
    """One stored document merged into an exported document: its own top level and the members it declares."""

    model_config = ConfigDict(extra="forbid")

    name: str
    description: str | None = None
    ai_context: Any = None
    datasets: list[str] = []
    relationships: list[str] = []
    metrics: list[str] = []
    nonportable_extensions: list[dict[str, Any]] = []
    #: Relationships of ``relationships`` the export renamed; unset when none.
    renamed_relationships: list[RenamedRelationship] | None = None


class DocumentPayload(_Payload):
    kind: Literal["semantic_model"] = "semantic_model"
    metrics: list[ModelMetricContent] = []
    #: Relationships from a dataset of this model to a dataset of another model of its datasource.
    relationships: list[RelationshipDeclaration] = []
    #: The stored documents an export merged, so a re-import splits them back.
    documents: list[DocumentBoundary] = []

    def holds_new_content(self) -> bool:
        return any(d.relationship.condition is not None for d in self.relationships)


Payload = Annotated[
    Union[DatasetPayload, DocumentPayload, FieldPayload, MetricPayload, RelationshipPayload],
    Field(discriminator="kind"),
]
_ADAPTER: TypeAdapter[Payload] = TypeAdapter(Payload)


def _content(payload: _Payload) -> dict[str, Any]:
    if payload._written is not None:
        return payload._written
    return payload.content()


def relationship_digest(*, from_dataset: str, to: str, from_columns: list[str], to_columns: list[str],
                        cardinality: str | None = None) -> list[Any]:
    """A core relationship's Ossie content; an absent ``cardinality`` reads as ``ManyToOne``."""
    return [from_dataset, to, list(from_columns), list(to_columns), cardinality or "ManyToOne"]


def _entity_digest(relationship: Mapping[str, Any]) -> list[Any]:
    return relationship_digest(from_dataset=relationship["from"], to=relationship["to"],
                               from_columns=list(relationship["from_columns"]),
                               to_columns=list(relationship["to_columns"]), cardinality=relationship.get("cardinality"))


def relationship_matches(payload: RelationshipPayload, *, relationship: Mapping[str, Any]) -> bool:
    """Whether ``payload`` matches core ``relationship`` (Ossie's dict form); a version 1–3 payload was fingerprinted
    before Ossie had ``cardinality``."""
    digest = _entity_digest(relationship)
    return matches(payload, ossie=digest if payload.written_version >= KEYED_VERSION else digest[:4])


def _hash(*, ossie: Any, content: dict[str, Any], version: int = _FINGERPRINT_VERSION) -> str:
    blob = json.dumps({"v": version, "ossie": ossie, "content": content}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def fingerprint(payload: _Payload, *, ossie: Any) -> str:
    """A versioned hash over the entity's normalized Ossie content and the payload's minimal form."""
    return _hash(ossie=ossie, content=payload.minimal())


def _says_the_same(entry: Mapping[str, Any], payload: _Payload, *, ossie: Any) -> bool:
    """Whether stored ``SLAYER`` entry ``entry`` holds ``payload``'s content and its fingerprint holds against
    ``ossie``."""
    data = entry.get("data")
    if not isinstance(data, dict):
        return False
    try:
        held = decode(data)
    except ValueError:
        return False
    return (type(held) is type(payload) and not held.legacy_sql and held.minimal() == payload.minimal()
            and matches(held, ossie=ossie))


def encode(payload: _Payload, *, ossie: Any, held: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """``payload`` in the current version and its minimal form, fingerprinted against ``ossie``, as a ``SLAYER``
    non-portable extension entry; ``held``, the entity's stored entry, as stored when it says the same."""
    if held is not None and _says_the_same(held, payload, ossie=ossie):
        return dict(held)
    content = payload.minimal()
    head = {"version": content.pop("version"), "entity": content.pop("entity"),
            "fingerprint": fingerprint(payload, ossie=ossie)}
    return {"vendor_name": VENDOR, "data": {**head, **content}}


def _converted_each(items: Any, convert: Any, spellings: Spellings) -> Any:
    return [convert(i, spellings) for i in items] if isinstance(items, list) else items


def _version_2(data: dict[str, Any]) -> dict[str, Any]:
    """A version-1 payload in the version-2 (Ossie) vocabulary and shapes."""
    spellings = Spellings(stored=True)
    out = {**data, "version": 2}
    kind = out.get("kind")
    if kind == "field":
        out = spellings.rename(out, {"column": "field"})
        out["field"] = vocabulary.field(out.get("field"), spellings)
    elif kind == "metric":
        out = spellings.rename(out, {"model": "dataset", "measure": "metric"})
        out["metric"] = vocabulary.metric(out.get("metric"), spellings)
    elif kind == "relationship" and isinstance(out.get("declarations"), list):
        out["declarations"] = _version_2_declarations(out["declarations"], spellings)
    elif kind == "dataset":
        out = _version_2_dataset(out, spellings)
    return out


def _version_2_declarations(declarations: list[Any], spellings: Spellings) -> list[Any]:
    renamed = [spellings.rename(d, {"model": "dataset", "join": "relationship"}) if isinstance(d, dict) else d
               for d in declarations]
    return [{**d, "relationship": vocabulary.relationship(d["relationship"], spellings)}
            if isinstance(d, dict) and isinstance(d.get("relationship"), dict) else d for d in renamed]


def _version_2_dataset(out: dict[str, Any], spellings: Spellings) -> dict[str, Any]:
    meta = out.pop("meta", None)  # the payload's own metadata, kept as written
    out = vocabulary.dataset(out, spellings)
    out = {**out, "meta": meta} if meta is not None else out
    if isinstance(out.get("source"), dict):
        source = {**out["source"], "source_queries": _converted_each(
            out["source"].get("source_queries"), vocabulary.query, spellings)}
        out["source"] = {k: v for k, v in source.items() if v is not None and not (k == "filters" and v == [])}
    return {k: v for k, v in out.items() if v is not None}


def renamed_expression_keys(node: Any) -> Any:
    """``node`` with every expression object's earlier ``dialects`` key spelled ``nonportable_dialects``,
    at any depth; ``node`` itself when it holds none."""
    if isinstance(node, list):
        items = [renamed_expression_keys(v) for v in node]
        return node if all(a is b for a, b in zip(items, node)) else items
    if not isinstance(node, dict):
        return node
    out = {k: renamed_expression_keys(v) for k, v in node.items()}
    expression = out.get("expression")
    if isinstance(expression, dict) and "dialects" in expression and "nonportable_dialects" not in expression:
        out["expression"] = {("nonportable_dialects" if k == "dialects" else k): v for k, v in expression.items()}
    return node if all(out[k] is node[k] for k in node) else out


def decode(data: dict[str, Any]) -> Payload:
    """The payload in ``data`` (an older payload read silently as the current version, its fingerprint over its content
    as written); raises ``ValueError`` when malformed or of an unknown version or kind."""
    version = data.get("version")
    if version not in (1, 2, 3):
        payload = _ADAPTER.validate_python(data)
        payload._written = {k: v for k, v in data.items() if k != "fingerprint"}
        payload._written_version = version if isinstance(version, int) else PAYLOAD_VERSION
        return payload
    upgraded = {**renamed_expression_keys(_version_2(data) if version == 1 else data), "version": PAYLOAD_VERSION}
    legacy: dict[str, str] = {}
    if version != 3 and upgraded.get("kind") == "dataset" and isinstance(upgraded.get("fields"), list):
        upgraded["fields"] = [_without_sql(f, legacy) if isinstance(f, dict) else f for f in upgraded["fields"]]
    if upgraded.get("kind") == "dataset" and isinstance(upgraded.get("fields"), list):
        upgraded = _flags_as_keys(upgraded)
    payload = _ADAPTER.validate_python(upgraded)
    payload._written = {k: v for k, v in data.items() if k != "fingerprint"}
    payload._written_version = version
    payload._legacy_sql = legacy
    return payload


def _flags_as_keys(data: dict[str, Any]) -> dict[str, Any]:
    """A version 1–3 dataset payload with its field members' key flags as its ``primary_key`` and ``unique_keys``."""
    fields, primary, unique = [], [], []
    for item in data["fields"]:
        if isinstance(item, dict):
            item, (pk, one) = vocabulary.field_key_flags(item)
            primary += [item.get("name")] if pk else []
            unique += [[item.get("name")]] if one else []
        fields.append(item)
    return {**data, "fields": fields, **({"primary_key": primary} if primary else {}),
            **({"unique_keys": unique} if unique else {})}


def _without_sql(field: dict[str, Any], legacy: dict[str, str]) -> dict[str, Any]:
    """``field`` with its ``sql`` as the shorthand when it names one column, else set aside in ``legacy``."""
    sql = field.get("sql")
    if not isinstance(sql, str) or field.get("expression") is not None:
        return field
    out = {k: v for k, v in field.items() if k != "sql"}
    if unquoted_identifier(sql) is not None:
        return {**out, "expression": sql.strip()}
    legacy[str(field.get("name"))] = sql
    return out


def matches(payload: _Payload, *, ossie: Any) -> bool:
    """Whether ``payload``'s fingerprint, version 2 or (as 2.x wrote it) version 1, holds against ``ossie``."""
    return payload.fingerprint in (fingerprint(payload, ossie=ossie),
                                   _hash(ossie=ossie, content=_content(payload), version=1))


def renamed_relationship(entity: dict[str, Any], *, name: str) -> dict[str, Any]:
    """Relationship ``entity`` named ``name``; a ``SLAYER`` entry matching it is stamped for the new name."""
    out = {**entity, "name": name}
    if entity.get("nonportable_extensions"):
        out["nonportable_extensions"] = [_renamed_entry(e, name=name, relationship=entity) if is_slayer(e) else e
                                         for e in entity["nonportable_extensions"]]
    return out


def _renamed_entry(entry: dict[str, Any], *, name: str, relationship: Mapping[str, Any]) -> dict[str, Any]:
    """A relationship's ``SLAYER`` entry for the name ``name``; unchanged when it does not match ``relationship``."""
    try:
        payload = decode(entry["data"])
    except (ValueError, KeyError, TypeError):
        return entry
    if not isinstance(payload, RelationshipPayload) or not relationship_matches(payload, relationship=relationship):
        return entry
    renamed = payload.model_copy(update={"entity": name})
    renamed._written = None  # re-encoded: its content is what it says now
    return encode(renamed, ossie=_entity_digest(relationship))


def sole_declaration(payload: RelationshipPayload, *, matched: bool) -> RelationshipDeclaration | None:
    """The one declaration a relationship's entry restores; ``None`` when the core relationship applies alone."""
    return payload.declarations[0] if matched and len(payload.declarations) == 1 else None


def is_slayer(extension: OSINonportableExtension | dict[str, Any]) -> bool:
    vendor = extension.get("vendor_name") if isinstance(extension, dict) else extension.vendor_name
    return isinstance(vendor, str) and vendor.strip().upper() == VENDOR


def _json_value(value: Any, *, active: set[int], valid: set[int]) -> bool:
    """Containers on the path are ``active`` (a revisit is a YAML-alias cycle); ``valid`` ones passed already."""
    if value is None or isinstance(value, (str, bool, int)):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    if not isinstance(value, (list, dict)) or id(value) in active:
        return False
    if id(value) in valid:
        return True
    active.add(id(value))
    if isinstance(value, list):
        ok = all(_json_value(v, active=active, valid=valid) for v in value)
    else:
        ok = all(isinstance(k, str) and _json_value(v, active=active, valid=valid) for k, v in value.items())
    active.discard(id(value))
    if ok:
        valid.add(id(value))
    return ok


def _reject_constant(token: str) -> Any:
    raise ValueError(f"{token} is not JSON")


def decoded_legacy(data: Any) -> Any:
    """A legacy entry's JSON-string ``data`` decoded; ``None`` when it does not decode; other ``data`` unchanged."""
    if not isinstance(data, str):
        return data
    try:
        return json.loads(data, parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        return None


def checked(*, vendor_name: Any, data: Any) -> dict[str, Any] | None:
    """The entry ``{vendor_name, data}`` when the vendor is a non-blank string and ``data`` a JSON object, else None."""
    if not (isinstance(vendor_name, str) and vendor_name.strip() and isinstance(data, dict)):
        return None
    try:
        if not _json_value(data, active=set(), valid=set()):
            return None
    except RecursionError:
        return None
    return {"vendor_name": vendor_name, "data": data}
