"""Ossie ``0.3.0.dev0`` semantic-model documents: the strict shape and the validity check."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, ValidationError, model_validator

from slayer.core.enums import (
    DataType, DefaultAggregation, DefaultTimeGranularity, DesiredDirection, OssieCardinality,
)
from slayer.core.errors import OssieErrorCode
from slayer.core.field_expression import Expression
from slayer.core.ossie_validity import MISSING, Memo, content_key, semantic_errors
from slayer.core.slayer_extension import checked

__all__ = [
    "OSSIE_VERSION", "AIContext", "AIContextObject", "DialectExpression", "Dimension", "NonportableExtension",
    "FilteredMetric", "MetricProblem", "ModelScopedAnalysis", "ModelScopedMetric", "OssieDataset", "OssieDatatype",
    "OssieExpression", "OssieField", "OssieMetric", "OssieRelationship", "SemanticModelDocument", "TableSource",
    "FIELD_METADATA", "FieldExtendedMetadata", "METRIC_METADATA", "MetricExtendedMetadata", "metadata_attributes",
    "write_metadata",
    "ossie_validity_errors", "shape_problem",
]

OSSIE_VERSION = "0.3.0.dev0"
_UPGRADE = "run `slayer import-osi` on the file to upgrade it"

OssieDatatype = Literal["String", "Integer", "Decimal", "Float", "Boolean", "Date", "Time", "DateTime", "DateTimeTz",
                        "Opaque"]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class AIContextObject(BaseModel):
    model_config = ConfigDict(extra="allow", strict=True)

    instructions: str | None = None
    synonyms: list[str] | None = None
    examples: list[str] | None = None


AIContext = str | AIContextObject


class NonportableExtension(_Strict):
    vendor_name: str = Field(min_length=1)
    data: dict[str, Any]


class DialectExpression(_Strict):
    dialect: str = Field(min_length=1)
    expression: str = Field(min_length=1)


class OssieExpression(_Strict):
    sql: str | None = Field(default=None, min_length=1)
    nonportable_dialects: list[DialectExpression] | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def _has_a_form(self) -> OssieExpression:
        if self.sql is None and self.nonportable_dialects is None:
            raise ValueError("an expression needs `sql` or `dialects`")
        return self


class Dimension(_Strict):
    is_time: bool | None = None


class _Extensible(_Strict):
    nonportable_extensions: list[NonportableExtension] | None = None


class _ExtendedMetadata(_Strict):
    hidden: bool | None = None
    group_labels: list[str] | None = None


class FieldExtendedMetadata(_ExtendedMetadata):
    default_aggregation: DefaultAggregation | None = None
    default_time_granularity: DefaultTimeGranularity | None = None


class MetricExtendedMetadata(_ExtendedMetadata):
    desired_direction: DesiredDirection | None = None


class OssieField(_Extensible):
    name: str = Field(min_length=1)
    expression: OssieExpression
    dimension: Dimension | None = None
    label: str | None = None
    display_name: str | None = None
    description: str | None = None
    datatype: OssieDatatype | None = None
    ai_context: AIContext | None = None
    extended_metadata: FieldExtendedMetadata | None = None


class OssieMetric(_Extensible):
    name: str = Field(min_length=1)
    expression: OssieExpression
    display_name: str | None = None
    description: str | None = None
    datatype: OssieDatatype | None = None
    ai_context: AIContext | None = None
    extended_metadata: MetricExtendedMetadata | None = None


#: The SLayer attributes each entity kind keeps in Ossie ``extended_metadata``, by key; ``label`` is ``display_name``.
FIELD_METADATA = ("hidden", "group_labels", "default_aggregation", "default_time_granularity")
METRIC_METADATA = ("hidden", "group_labels", "desired_direction")


def metadata_attributes(entity: OssieField | OssieMetric) -> dict[str, Any]:
    """The SLayer attributes ``entity``'s ``display_name`` and ``extended_metadata`` read as (unset ones left out)."""
    keys = FIELD_METADATA if isinstance(entity, OssieField) else METRIC_METADATA
    out: dict[str, Any] = {"label": entity.display_name} if entity.display_name is not None else {}
    held = entity.extended_metadata
    out.update({k: v for k in keys if held is not None and (v := getattr(held, k)) is not None})
    return out


def write_metadata(entity: dict[str, Any], *, new: Any, keys: tuple[str, ...]) -> None:
    """Write ``new``'s display label and extended metadata into Ossie ``entity`` where they differ from what it holds;
    an unset or default value removes its key, a value it already holds keeps its spelling."""
    if not _same(entity.get("display_name"), new.label):
        _put(entity, "display_name", new.label)
    held = dict(entity.get("extended_metadata") or {})
    for key in keys:
        if not _same(held.get(key), getattr(new, key)):
            _put(held, key, getattr(new, key))
    if held != (entity.get("extended_metadata") or {}):
        _put(entity, "extended_metadata", held)


def _same(held: Any, value: Any) -> bool:
    return held == value or (held in _UNSET and value in _UNSET)


_UNSET = (None, False, [], {})


def _put(target: dict[str, Any], key: str, value: Any) -> None:
    if value in _UNSET:
        target.pop(key, None)
    else:
        target[key] = value


class TableSource(_Strict):
    """A structured table source: name parts, outermost first, each one name as stored."""

    kind: Literal["table"]
    identifier: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)


def _supported_source(value: Any) -> Any:
    if isinstance(value, dict) and value.get("kind") != "table":
        raise ValueError(f"source kind {value.get('kind')!r} is not supported; SLayer supports `table`")
    return value


class OssieDataset(_Extensible):
    name: str = Field(min_length=1)
    source: Annotated[Annotated[str, Field(min_length=1)] | TableSource, BeforeValidator(_supported_source)]
    primary_key: list[str] | None = Field(default=None, min_length=1)
    unique_keys: list[list[str]] | None = Field(default=None, min_length=1)
    description: str | None = None
    ai_context: AIContext | None = None
    fields: list[OssieField] | None = None
    metrics: list[OssieMetric] | None = None

    @model_validator(mode="after")
    def _keys_name_each_field_once(self) -> OssieDataset:
        keys = [self.primary_key] if self.primary_key is not None else []
        for key in [*keys, *(self.unique_keys or [])]:
            if not key or len(set(key)) != len(key):
                raise ValueError(f"key {key} must name at least one field, each once")
        return self


class OssieRelationship(_Extensible):
    name: str = Field(min_length=1)
    from_dataset: str = Field(alias="from", min_length=1)
    to: str = Field(min_length=1)
    from_columns: list[str] = Field(min_length=1)
    to_columns: list[str] = Field(min_length=1)
    cardinality: OssieCardinality | None = None
    ai_context: AIContext | None = None


class SemanticModelDocument(_Extensible):
    """One semantic model, exactly Ossie's flat shape."""

    version: Literal["0.3.0.dev0"]
    name: str = Field(min_length=1)
    description: str | None = None
    ai_context: AIContext | None = None
    datasets: list[OssieDataset] = Field(min_length=1)
    relationships: list[OssieRelationship] | None = None
    metrics: list[OssieMetric] | None = None


class MetricProblem(BaseModel):
    """Why Ossie Layer 3 rejects a query naming a model-scoped metric; ``evaluable`` when SLayer evaluates it anyway."""

    code: OssieErrorCode
    reason: str
    evaluable: bool = False


class FilteredMetric(BaseModel):
    """A model-scoped metric named under ``FILTER``, case-folded, and the datasets the enclosing conditions read."""

    name: str
    datasets: list[str]


class ModelScopedAnalysis(BaseModel):
    """A model-scoped metric's components (each aggregate call's home dataset), the model-scoped metrics it names bare
    (case-folded), those it names under ``FILTER``, and its problems in reading order."""

    homes: list[str] = []
    metrics: list[str] = []
    filtered: list[FilteredMetric] = []
    problems: list[MetricProblem] = []


class ModelScopedMetric(BaseModel):
    """A document's top-level metric: a query-level expression any query names bare."""

    name: str
    semantic_model: str
    data_source: str
    expression: Expression
    description: str | None = None
    ai_context: AIContext | None = None
    datatype: DataType | None = None
    label: str | None = None
    hidden: bool = False
    group_labels: list[str] | None = None
    desired_direction: DesiredDirection | None = None
    #: Why SLayer cannot evaluate it yet; set on load, read when a query names it.
    load_warning: str | None = None
    analysis: ModelScopedAnalysis = ModelScopedAnalysis()
    #: Held in the document's ``SLAYER`` entry, where every bare name is a model-scoped metric reference.
    slayer_held: bool = Field(default=False, exclude=True)


def _has_custom_extensions(node: Any) -> bool:
    if isinstance(node, dict):
        return "custom_extensions" in node or any(_has_custom_extensions(v) for v in node.values())
    if isinstance(node, list):
        return any(_has_custom_extensions(v) for v in node)
    return False


_CUSTOM = Memo(8192)


def _has_custom_extensions_keyed(data: dict[str, Any], keys: list[str]) -> bool:
    """:func:`_has_custom_extensions` of a document whose datasets have content ``keys``, each dataset's kept."""
    if _has_custom_extensions({k: v for k, v in data.items() if k != "datasets"}):
        return True
    for dataset, key in zip(data["datasets"], keys):
        found = _CUSTOM.get(key)
        if found is MISSING:
            found = _CUSTOM.put(key, _has_custom_extensions(dataset))
        if found:
            return True
    return False


def _dataset_keys(data: Any) -> list[str] | None:
    """Each dataset's :func:`content_key`, when ``data`` holds a non-empty list of dataset mappings."""
    datasets = data.get("datasets") if isinstance(data, dict) else None
    if not isinstance(datasets, list) or not datasets or not all(isinstance(d, dict) for d in datasets):
        return None
    return [content_key(d) for d in datasets]


def shape_problem(data: Any, *, keys: list[str] | None = None) -> str | None:
    """Why ``data`` is not a flat ``0.3.0.dev0`` semantic-model document by its outline, else ``None``; ``keys``:
    its datasets' :func:`content_key`, when known."""
    if not isinstance(data, dict):
        return "the document is not a mapping, so it is not a semantic-model document"
    if "semantic_model" in data:
        if str(data.get("version")) == OSSIE_VERSION:
            return (f"a {OSSIE_VERSION} document is flat: its datasets sit at the root, not in a `semantic_model` "
                    "list")
        return f"the document uses the earlier `semantic_model` wrapper; {_UPGRADE}"
    if "datasets" not in data:
        return "the document has no `datasets`, so it is not a semantic-model document"
    if _has_custom_extensions_keyed(data, keys) if keys is not None else _has_custom_extensions(data):
        return f"`custom_extensions` is the earlier spelling of `nonportable_extensions`; {_UPGRADE}"
    version = data.get("version")
    if version is None or str(version) != OSSIE_VERSION:
        return f"version {version!r} is not the supported Ossie version {OSSIE_VERSION!r}"
    return None


def _entity(node: Any, kind: str) -> str:
    name = node.get("name") if isinstance(node, dict) else None
    return f"{kind} {name!r}" if isinstance(name, str) else kind


_KINDS = {"datasets": "dataset", "fields": "field", "metrics": "metric", "relationships": "relationship"}


def _indexed(items: Any, index: int | str) -> Any:
    return items[index] if isinstance(items, list) and isinstance(index, int) and index < len(items) else None


def _item_label(step: str, item: Any, index: int | str) -> str:
    if step == "nonportable_extensions":
        vendor = item.get("vendor_name") if isinstance(item, dict) else None
        return f"extension {vendor!r}" if vendor is not None else f"extension #{index}"
    return _entity(item, _KINDS.get(step, step))


def _where(data: Any, loc: tuple[int | str, ...]) -> tuple[str, str | None]:
    """The entity path a schema error's location names, and its last key."""
    parts: list[str] = []
    node, key = data, None
    i = 0
    while i < len(loc):
        step = loc[i]
        if isinstance(step, str) and i + 1 < len(loc) and isinstance(loc[i + 1], int) and isinstance(node, dict):
            index = loc[i + 1]
            item = _indexed(node.get(step), index=index)
            parts.append(_item_label(step, item=item, index=index))
            node, i = item, i + 2
            continue
        key = str(step)
        node = node.get(step) if isinstance(node, dict) else None
        i += 1
    return ", ".join(parts), key


def _schema_error(data: Any, error: Any) -> str:
    loc = tuple(s for s in error["loc"] if s not in ("str", "AIContextObject", "function-after[_has_a_form()]"))
    where, key = _where(data, loc)
    prefix = f"{where}: " if where else ""
    if error["type"] == "extra_forbidden":
        return f"{prefix}unknown key {key!r}; Ossie {OSSIE_VERSION} does not define it"
    if error["type"] == "missing":
        return f"{prefix}missing required key {key!r}"
    detail = error["msg"].removeprefix("Value error, ")
    if error["type"] == "literal_error":
        detail = f"{detail}, not {error['input']!r}"
    return f"{prefix}{key}: {detail}" if key else f"{prefix}{detail}"


def _collect_extension_errors(node: Any, *, label: str, out: list[str]) -> None:
    if not isinstance(node, dict):
        return
    for entry in node.get("nonportable_extensions") or []:
        if (isinstance(entry, dict) and isinstance(entry.get("data"), dict)
                and checked(vendor_name=entry.get("vendor_name") or "?", data=entry["data"]) is None):
            out.append(f"{label}extension {entry.get('vendor_name')!r}: `data` holds a value that is not JSON")
    for kind in ("datasets", "fields", "metrics", "relationships"):
        for child in node.get(kind) or []:
            _collect_extension_errors(child, label=f"{label}{_entity(child, _KINDS[kind])}, ", out=out)


def _extension_errors(data: dict[str, Any]) -> list[str]:
    out: list[str] = []
    _collect_extension_errors(data, label="", out=out)
    return out


#: A schema-valid dataset entry by content: its validated form and its extension errors.
_VALID_DATASETS = Memo(8192)
#: Stands in for the datasets when the rest of a document is validated.
_PLACEHOLDER = {"name": "_", "source": "_"}


def _valid_dataset(entry: Any, key: str) -> tuple[OssieDataset, tuple[str, ...]] | None:
    """``entry`` validated, with its extension errors; ``None`` when not schema-valid. Kept by content."""
    found = _VALID_DATASETS.get(key)
    if found is not MISSING:
        return found
    try:
        dataset = OssieDataset.model_validate(entry)
    except ValidationError:
        return _VALID_DATASETS.put(key, None)
    out: list[str] = []
    _collect_extension_errors(entry, label=f"{_entity(entry, 'dataset')}, ", out=out)
    return _VALID_DATASETS.put(key, (dataset, tuple(out)))


def _composed(data: dict[str, Any], keys: list[str] | None) -> tuple[SemanticModelDocument, list[str], list[str]] | None:
    """A shape-valid document validated piece by piece: the document, its datasets' content ``keys`` and its
    extension errors in document order; ``None`` when a piece is not schema-valid."""
    if keys is None:
        return None
    valid = [_valid_dataset(d, k) for d, k in zip(data["datasets"], keys)]
    if any(v is None for v in valid):
        return None
    try:
        shell = SemanticModelDocument.model_validate({**data, "datasets": [_PLACEHOLDER]})
    except ValidationError:
        return None
    errors: list[str] = []
    _collect_extension_errors({k: v for k, v in data.items() if k != "datasets"}, label="", out=errors)
    first = [e for e in errors if e.startswith("extension ")]
    rest = errors[len(first):]
    document = shell.model_copy(update={"datasets": [v[0] for v in valid if v is not None]})
    return document, keys, [*first, *(e for v in valid if v is not None for e in v[1]), *rest]


def validated_document(data: Any) -> tuple[SemanticModelDocument, list[str]] | None:
    """``data`` as a document built from pieces kept by content, with each dataset's :func:`content_key`; ``None``
    when it is not valid."""
    keys = _dataset_keys(data)
    if shape_problem(data, keys=keys) is not None:
        return None
    composed = _composed(data, keys)
    if composed is None or composed[2] or semantic_errors(data, keys=composed[1]):
        return None
    return composed[0], composed[1]


def ossie_validity_errors(data: Any) -> list[str]:
    """Every reason ``data`` is not a valid Ossie ``0.3.0.dev0`` semantic-model document; empty when it is."""
    keys = _dataset_keys(data)
    problem = shape_problem(data, keys=keys)
    if problem is not None:
        return [problem]
    composed = _composed(data, keys)
    if composed is not None:
        return composed[2] + semantic_errors(data, keys=composed[1])
    try:
        SemanticModelDocument.model_validate(data)
    except ValidationError as exc:
        seen: dict[str, None] = {}
        for error in exc.errors():
            seen.setdefault(_schema_error(data, error), None)
        return list(seen) + _extension_errors(data)
    return _extension_errors(data) + semantic_errors(data)
