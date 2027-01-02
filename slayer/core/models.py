"""Core domain models for SLayer."""

import copy
import logging
import os
import re
import warnings
from typing import TYPE_CHECKING, AbstractSet, Annotated, Any, Callable, ClassVar, Literal, Mapping, Optional, Sequence, get_args

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ModelWrapValidatorHandler,
    PlainSerializer,
    PrivateAttr,
    StrictBool,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)
from pydantic.json_schema import SkipJsonSchema
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.tokenizer_core import TokenType
from sqlglot.tokens import Tokenizer
from typing_extensions import deprecated

from slayer.core.assignment import AtomicAssignment
from slayer.core.enums import (
    ALL_TRANSFORMS,
    BUILTIN_AGGREGATIONS,
    BUILTIN_AGGREGATION_EXPRESSIONS,
    DEFAULT_AGGREGATIONS_BY_TYPE,
    DataType,
    DefaultAggregation,
    DefaultTimeGranularity,
    DesiredDirection,
    GRANULARITY_NAMES,
    JoinType,
    EMPTY_LIST_AGGREGATIONS,
    ObjectKind,
    PRIMARY_KEY_AGGREGATIONS,
    RANKED_AGGREGATIONS,
    RESERVED_DATE_SYNTAX_NAMES,
    RESERVED_NAMES,
    RelationshipCardinality,
    TEMPORAL_DATATYPES,
    TIME_ROLE_DATATYPES,
    builtin_empty_value,
    type_display,
)
from slayer.core.ossie_content import AIContext, AIContextObject, Dimension, ai_context_data
from slayer.core.errors import AIContextError, AmbiguousAggregationError, SlayerError, AmbiguousReferenceError, DatasetKeyError, DatasetSourceModeError, DatasourceFieldError, DocumentIndexError, FieldExpressionError, FieldSqlStatementError, GranularityDefinitionError, RangeKeyError, RelationshipConditionError, RelationshipKeyError, SpellingConflictError, TimeZoneError, UnknownKeyError, UnresolvedEnvironmentVariableError, VariableError
from slayer.core.env_references import ENV_REFERENCE, holds_reference, is_whole_reference
from slayer.core.time_zones import check_zone
from slayer.core.names import (
    NAME_PATTERN, check_name, folded_collisions, is_regular_name, match_name, qualified_reference, quoted_name,
)
from slayer.core.source_names import looks_like_query, ossie_spelling, slayer_spelling
from slayer.core.statement_memo import memoised
from slayer.core import vocabulary
from slayer.core.stored_rewrites import stored_input_rewritten
from slayer.core.vocabulary import SOURCE_ORIGIN_KEYS, Spellings, attribute_used, converted_document, converted_input, method_twin, name_twins, old_keywords, renamed_input, same_ignoring_deprecations
from slayer.core.warnings import (
    BuiltinAggregationCaseWarning,
    DeprecatedInputWarning,
    NameCollisionWarning,
    RestatedKeyWarning,
    SlayerUnknownStoredKeyWarning,
    UnknownStoredKeyWarning,
)
from slayer.core.format import NumberFormat
from slayer.core.granularity import CustomGranularity, GranularitySpec, definition_error, granularity_key
from slayer.core.keys import RESERVED_SCALAR_NAMES
from slayer.core.field_expression import (
    Expression,
    ExpressionObject,
    column_reading,
    dialect_tokens,
    expression_object,
    portable_text,
    unquoted_identifier,
)
from slayer.core.range_keys import RangeKey, is_as_of_end, orderable, range_key_text, reference_of
from slayer.sql.dialects import SqlDialect, dialect_for_ds_type
from slayer.sql.sql_predicate import parse_sql_predicate
from slayer.storage.migrations import CURRENT_VERSIONS, in_stored_document, migrate as _migrate_schema, migrating_document

if TYPE_CHECKING:
    from slayer.core.query import SetQuery, SlayerQuery
    from slayer.core.stage_keys import KeyBasis

    _SourceQueries = Sequence[SlayerQuery | SetQuery] | None
else:
    _SourceQueries = list | None  # items are SlayerQuery or SetQuery (``_coerce_source_queries``); the import is circular


logger = logging.getLogger(__name__)

# Split an embedded port out of the host field for ``URL.create``.
# ``[<ipv6>]`` or ``[<ipv6>]:<port>`` — bracketed IPv6, optional port.
_BRACKETED_HOST_RE = re.compile(r"^\[(.+)\](?::(\d+))?$")
# ``<host>:<numeric-port>`` — single-colon numeric-tail host only.
_HOST_EMBEDDED_PORT_RE = re.compile(r"^([^:\[]+):(\d+)$")


class _SubstringRule:
    """A forbidden substring inside a name, paired with its rejection rationale."""

    __slots__ = ("substring", "reason")

    def __init__(self, *, substring: str, reason: str) -> None:
        self.substring = substring
        self.reason = reason

    def check(self, name: str, context: str) -> None:
        if self.substring in name:
            raise ValueError(
                f"{context} '{name}' must not contain "
                f"{self.substring!r}; {self.reason}"
            )


_NO_DOT = _SubstringRule(
    substring=".",
    reason="dots are the canonical-id namespace delimiter "
           "(``<ds>.<dataset>.<leaf>``) and the dotted-path reference "
           "syntax in queries.",
)
_NO_COLON = _SubstringRule(
    substring=":",
    reason="colons are reserved as the legacy aggregation separator "
           "and the ``memory:<int>`` canonical-id prefix.",
)
_NO_FWD_SLASH = _SubstringRule(
    substring="/",
    reason="path separators break the storage layout.",
)
_NO_BACK_SLASH = _SubstringRule(
    substring="\\",
    reason="path separators break the storage layout.",
)
_NO_NUL = _SubstringRule(
    substring="\x00",
    reason="NUL bytes are filesystem-unsafe.",
)


def _require_non_empty_trimmed(v: str, context: str) -> None:
    """Reject empty/whitespace-only inputs and leading/trailing whitespace."""
    if not v or not v.strip():
        raise ValueError(
            f"{context} must be a non-empty string; got {v!r}."
        )
    if v.strip() != v:
        raise ValueError(
            f"{context} must not have leading/trailing whitespace; "
            f"got {v!r}."
        )


_DUNDER_RUN_RE = re.compile(r"_{2,}")


def sanitize_dataset_name(name: str) -> str:
    """Collapse runs of 2+ underscores to one (regex handles overlaps; the fallback match key for re-ingest)."""
    return _DUNDER_RUN_RE.sub("_", name)


def is_base_field_sql(sql: str | None) -> bool:
    """A definition text that names one physical column (unset, bare or double-quoted identifier)."""
    return sql is None or unquoted_identifier(sql) is not None


def physical_column_sql(*, sql: str | None, name: str) -> str:
    """The unquoted physical identifier of a base field, else ``name``."""
    return (unquoted_identifier(sql) if sql is not None else None) or name


def column_identifier(name: str, *, dialect: "SqlDialect | None") -> exp.Identifier:
    """The column ``name`` denotes, as an identifier: unquoted when it is a plain identifier of ``dialect`` (else of
    the default rule) holding no upper-case letter, so the database folds it; else quoted, read exactly."""
    plain = dialect.reads_unquoted(name) if dialect is not None else is_regular_name(name)
    return exp.Identifier(this=name, quoted=not plain or any(c.isupper() for c in name))


def denoted_column(name: str, *, dialect: "SqlDialect | None") -> str:
    """The exact name of the column ``name`` denotes on ``dialect``."""
    ident = column_identifier(name, dialect=dialect)
    return name if ident.quoted or dialect is None else dialect.unquoted_identifier(name)


def check_element_type(*, name: str, data_type: DataType | None, element_type: DataType | None) -> None:
    """``element_type`` is rejected off a list and is never itself a list (the dataset requires it on one)."""
    if data_type is not DataType.ARRAY and element_type is not None:
        shown = data_type.value if data_type is not None else "unknown"
        raise ValueError(
            f"DatasetField {name!r} declares element_type {element_type.value} but its type is {shown}; "
            f"only an Array field has an element_type."
        )
    if element_type is DataType.ARRAY:
        raise ValueError(
            f"DatasetField {name!r}: element_type Array is not supported; a nested list's elements are Opaque."
        )


class DatasetPart(AtomicAssignment):
    """A dataset-side model: a key it does not read is refused when fresh, dropped and recorded when stored."""

    model_config = ConfigDict(validate_assignment=True)

    #: Nested dataset-side lists, by key.
    _PARTS: ClassVar[dict[str, type["DatasetPart"]]] = {}
    #: Nested dataset-side objects, by key.
    _OBJECTS: ClassVar[dict[str, type["DatasetPart"]]] = {}

    @classmethod
    def _read_keys(cls) -> set[str]:
        return {*cls.model_fields, *(f.alias for f in cls.model_fields.values() if f.alias)}

    @classmethod
    def stray_paths(cls, data: dict[str, Any], prefix: str = "") -> list[tuple[str, str]]:
        """``(key, path)`` of every key ``data`` and its nested parts carry that the model does not read."""
        read = cls._read_keys()
        out = [(key, f"{prefix}{key}") for key in data if key not in read]
        for key, part in cls._PARTS.items():
            items = data.get(key)
            for i, item in enumerate(items if isinstance(items, list) else []):
                if isinstance(item, dict):
                    out += part.stray_paths(item, f"{prefix}{key}[{i}].")
        for key, part in cls._OBJECTS.items():
            if isinstance(data.get(key), dict):
                out += part.stray_paths(data[key], f"{prefix}{key}.")
        return out

    @classmethod
    def without_strays(cls, data: dict[str, Any]) -> dict[str, Any]:
        read = cls._read_keys()
        kept = {k: v for k, v in data.items() if k in read}
        for key, part in cls._PARTS.items():
            if isinstance(kept.get(key), list):
                kept[key] = [part.without_strays(i) if isinstance(i, dict) else i for i in kept[key]]
        for key, part in cls._OBJECTS.items():
            if isinstance(kept.get(key), dict):
                kept[key] = part.without_strays(kept[key])
        return kept

    @classmethod
    def known_keys(cls, data: Any, spellings: Spellings, *, dataset: str | None = None) -> Any:
        """``data`` with its unknown keys refused (fresh) or dropped and recorded (stored)."""
        if not isinstance(data, dict):
            return data
        strays = cls.stray_paths(data)
        if not strays:
            return data
        if not spellings.stored:
            key, path = strays[0]
            raise UnknownKeyError(key=key, path=path, dataset=dataset)
        spellings.dropped.extend(path for _, path in strays)
        return cls.without_strays(data)


#: Ossie's ``ai_context``: a string, or an object (``instructions``, ``synonyms``, ``examples``), dumped as written.
AiContext = Annotated[AIContext | None, PlainSerializer(ai_context_data)]
#: Ossie's ``nonportable_extensions``: ``{vendor_name, data}`` entries of other vendors.
Extensions = list[dict[str, Any]] | None
_AI_CONTEXT_DOC = "Ossie's context for AI agents: a string or an object."
_EXTENSIONS_DOC = "Other vendors' entries, kept as written."


class _Owner:
    """The dataset holding a field; never part of the field's value (equal, copied and pickled as empty)."""

    __slots__ = ("dataset",)

    def __init__(self, dataset: "SlayerDataset | None") -> None:
        self.dataset = dataset

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _Owner)

    def __hash__(self) -> int:
        return 0

    def __copy__(self) -> "_Owner":
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> "_Owner":
        return _Owner(None)

    def __reduce__(self) -> tuple[Any, ...]:
        return _Owner, (None,)


def _part_input(
    cls: type[DatasetPart], data: Any, handler: Callable[[Any], Any], convert: Callable[[Any, Spellings], Any],
) -> Any:
    """A dataset-side model built from ``data`` converted to the Ossie vocabulary, unknown keys handled."""
    return converted_input(data, handler, lambda d, sp: cls.known_keys(convert(d, sp), sp), stored=in_stored_document())


#: Words opening a statement rather than an expression (a following ``.`` makes the word a qualifier instead).
_STATEMENT_WORDS = frozenset({
    "SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "UPSERT", "REPLACE", "DROP", "CREATE", "ALTER", "GRANT",
    "REVOKE", "TRUNCATE", "COPY", "SET", "USE", "CALL", "EXEC", "EXECUTE", "PRAGMA", "VALUES", "SHOW", "DESCRIBE",
    "EXPLAIN", "BEGIN", "COMMIT", "ROLLBACK", "ANALYZE", "ATTACH", "DETACH", "VACUUM", "LOAD", "CACHE", "UNCACHE",
    "REFRESH", "KILL", "DECLARE", "TABLE",
})


_NAME_TOKENS = frozenset({TokenType.VAR, TokenType.IDENTIFIER})


def reads_own_source_only(text: str) -> bool:
    """Whether SQL ``text`` reads no ``qualifier.name`` reference (only its own source's columns); unreadable is no."""
    try:
        tokens = Tokenizer().tokenize(text)
    except (SqlglotError, ValueError):
        return False
    return not any(a.token_type in _NAME_TOKENS and b.token_type is TokenType.DOT
                   for a, b in zip(tokens, tokens[1:]))


def _check_one_expression(*, field: str, sql: str) -> None:
    """Refuse a statement, or several, as ``sql``; text the generic tokenizer cannot read is left to the dialect."""
    try:
        tokens = Tokenizer().tokenize(sql)
    except (SqlglotError, ValueError):
        return
    while tokens and tokens[-1].token_type is TokenType.SEMICOLON:
        tokens = tokens[:-1]
    several = any(t.token_type is TokenType.SEMICOLON for t in tokens)
    opens_statement = len(tokens) > 1 and tokens[0].token_type is not TokenType.IDENTIFIER and (
        tokens[0].text.upper() in _STATEMENT_WORDS) and not (len(tokens) > 1 and tokens[1].token_type is TokenType.DOT)
    if several or opens_statement:
        raise FieldSqlStatementError(field=field, sql=sql)


_AI_CONTEXT: TypeAdapter[AIContext] = TypeAdapter(AIContext)


def ai_context_schema(schema: dict[str, Any]) -> None:
    """``ai_context``'s JSON schema: a string or an object (``{instructions, synonyms, examples}``)."""
    schema.pop("anyOf", None)
    schema["type"] = ["string", "object", "null"]


def checked_ai_context(value: Any, *, owner: str) -> AIContext | None:
    """``value`` as an Ossie ``ai_context``; ``AIContextError`` naming ``owner`` when it is neither form."""
    if value is None or isinstance(value, (str, AIContextObject)):
        return value
    try:
        return _AI_CONTEXT.validate_python(value)
    except ValidationError as exc:
        detail = "; ".join(f"{'.'.join(str(p) for p in e['loc'][1:]) or 'value'}: {e['msg']}"
                           for e in exc.errors()[:2])
        raise AIContextError(owner=owner, detail=f"got {value!r} ({detail})") from None


def stash_lifted(data: Any) -> Any:
    """A field's ``data`` with the 1.x importer's ``meta.osi_is_time`` read into ``dimension`` unless given, and
    dropped from ``meta``. (``meta.osi_ai_context`` converts with the other deprecated ``meta`` keys.)"""
    meta = data.get("meta") if isinstance(data, dict) else None
    if not isinstance(meta, dict) or "osi_is_time" not in meta:
        return data
    out = {**data, "meta": {k: v for k, v in meta.items() if k != "osi_is_time"} or None}
    if out.get("dimension") is None and isinstance(meta["osi_is_time"], bool):
        out["dimension"] = {"is_time": meta["osi_is_time"]}
    return out


def _ai_context_input(value: Any, info: ValidationInfo, *, kind: str) -> AIContext | None:
    name = info.data.get("name") or info.data.get("to")
    return checked_ai_context(value, owner=f"{kind} {name!r}" if name else kind)


def listed(member: Any) -> bool:
    """Whether a field or metric appears in listings: it is not ``hidden``. Hidden is never access control; a hidden
    member stays queryable and referable."""
    return not member.hidden


#: What an annotation of a query-backed dataset's output column may set: what SLayer never generates for one.
AUTHORED_ATTRIBUTES = ("meta", "ai_context", "group_labels", "default_aggregation", "default_time_granularity",
                       "allowed_aggregations", "not_null", "nonportable_extensions")
#: What SLayer generates for a query-backed dataset's output column.
GENERATED_ATTRIBUTES = ("datatype", "element_type", "dimension", "granularity", "time_zone", "label", "description",
                        "format", "hidden")


def authored(field: "DatasetField") -> dict[str, Any]:
    """The authored attributes ``field`` sets to other than their default."""
    return {a: getattr(field, a) for a in AUTHORED_ATTRIBUTES
            if getattr(field, a) != DatasetField.model_fields[a].default}


def _derived(field: "DatasetField") -> bool:
    """Whether a query-backed dataset's ``field`` is a derived field: it carries an expression or a ``filter``."""
    return field.expression is not None or field.sql is not None or field.filter is not None


def set_generated(field: "DatasetField") -> list[str]:
    """The generated attributes ``field`` sets, default values included."""
    return [a for a in GENERATED_ATTRIBUTES if a in field.model_fields_set]


def _typed_column(field: "DatasetField") -> bool:
    """Whether output column ``field`` is typed: an annotation is typed once its save merges it into the column."""
    return not authored(field) or "datatype" in field.model_fields_set


_VOCABULARIES: dict[str, tuple[str, ...]] = {
    "default_aggregation": get_args(DefaultAggregation), "default_time_granularity": get_args(DefaultTimeGranularity),
    "desired_direction": get_args(DesiredDirection),
}


def in_vocabulary(value: Any, *, info: ValidationInfo, owner: str) -> Any:
    """``value`` of the Ossie vocabulary attribute ``info.field_name``; refused naming the entity and the value."""
    allowed = _VOCABULARIES[str(info.field_name)]
    if value is None or value in allowed:
        return value
    name = info.data.get("name")
    raise ValueError(f"{owner} {name!r}: {info.field_name} {value!r} is not one of {', '.join(allowed)}")


class DatasetField(DatasetPart):
    """A row-level field, usable per-query as a GROUP BY dimension or an aggregation metric."""
    name: str
    expression: Expression | None = Field(
        default=None,
        description=(
            "The field's definition: portable SQL as a string (shorthand for {sql: ...}), or {sql, nonportable_dialects: "
            "[{dialect, expression}]}. A bare name reads the source column, dataset.field reads a field. Unset reads "
            "the source column of the field's name."
        ),
    )
    sql: str | None = Field(
        default=None,
        description="Deprecated: use expression. Kept only until the datasource's dialect is known.",
    )
    datatype: DataType | None = Field(
        default=DataType.STRING,
        description=(
            "String, Integer, Decimal, Float, Boolean, Date, Time, DateTime, DateTimeTz, Opaque (stored and shown, "
            "never operated on), or Array (a list). Unset (null) only on a semantic-model document's undeclared type."
        ),
    )
    element_type: DataType | None = Field(
        default=None,
        description=(
            "A list's element type, any type but Array; forbidden off Array. Required on a table-backed "
            "dataset's list; an sql-mode dataset's undeclared one is Opaque."
        ),
    )
    db_type: str | None = Field(
        default=None,
        description=(
            "Raw database type string (e.g. 'point', 'DECIMAL(18, 2)'), "
            "retained when the declared DataType loses information. Populated "
            "by ingestion for Opaque, exact NUMERIC/DECIMAL, JSON, "
            "zoned-timestamp and list fields; None when the mapped type carries everything needed."
        ),
    )
    description: str | None = None
    ai_context: AiContext = Field(default=None, description=_AI_CONTEXT_DOC, json_schema_extra=ai_context_schema)
    dimension: Dimension | None = None  # Ossie's {is_time}: the field's time role; unset follows its datatype
    label: str | None = Field(default=None, description="The display label (Ossie `display_name`).")
    nonportable_extensions: Extensions = Field(default=None, description=_EXTENSIONS_DOC)
    hidden: bool = Field(default=False, description="Left out of listings; still queryable. Not access control.")
    group_labels: list[str] | None = Field(default=None, description="UI groups, such as folders.")
    default_aggregation: DefaultAggregation | None = Field(
        default=None, description="The aggregation to suggest; never restricts or applies one.")
    default_time_granularity: DefaultTimeGranularity | None = Field(
        default=None, description="The time bucket to suggest; never buckets a query.")
    format: NumberFormat | None = None
    granularity: GranularitySpec | None = Field(
        default=None,
        description=(
            "Time bucket the field's values are already truncated to: a built-in "
            "granularity or a custom granularity defined on the dataset's datasource. "
            "Query-backed datasets stamp it from the final stage; on a table-backed "
            "field set it by hand only when you are sure the values are bucketed "
            "at that granularity. A finer or non-nesting time dimension over the "
            "field is then a typed error."
        ),
    )
    time_zone: str | None = Field(
        default=None,
        description=(
            "The zone a DateTime column's values are stored in: an IANA name, or 'civil' for zone-free time never "
            "converted. Overrides the datasource's time_zone; only on a DateTime field reading a plain column."
        ),
    )
    allowed_aggregations: list[str] | None = None
    filter: str | None = None  # Desugars to CASE WHEN (filter) THEN (value) END in every position
    not_null: StrictBool = Field(
        default=False,
        description=(
            "The field's values are never NULL. A unique key determines its dataset only when each member holds no "
            "NULL; wrong on data holding NULL."
        ),
    )
    meta: dict[str, Any] | None = None
    load_warning: SkipJsonSchema[str | None] = Field(default=None, exclude=True)  # runtime: why a document entity cannot run yet
    sampled: str | None = None  # cached sample-value snapshot
    sampled_values: list[str] | None = None  # structured top-N
    distinct_count: int | None = None  # true cardinality at profile time
    # Runtime-only (never persisted): stale respellings of a generated query-backed field.
    _respellings: tuple[str, ...] = PrivateAttr(default=())
    # Runtime-only: a column of SLayer's own relation, declared by its exact spelling.
    _exact: bool = PrivateAttr(default=False)
    # Runtime-only: the field as ``(alias, field)`` its query writes it; no alias for a field read with no join.
    _written: tuple[str | None, str] | None = PrivateAttr(default=None)
    # Runtime-only: the definition came from the deprecated ``sql`` spelling.
    _from_sql: bool = PrivateAttr(default=False)
    # Runtime-only: the native SQL this field runs on its datasource (``with_native``); ``None`` is unresolved.
    _native: str | None = PrivateAttr(default=None)
    _resolved: bool = PrivateAttr(default=False)
    # Runtime-only: the native SQL holds a window function (a column of the dataset's materialised relation).
    _windowed: bool = PrivateAttr(default=False)
    # Runtime-only: every window order item of the native SQL states its NULL placement (Mode B: Ossie's), which
    # emission keeps written whatever the database's default.
    _states_nulls: bool = PrivateAttr(default=False)
    # Runtime-only: why this field's definition could not bind or resolve; reading the field raises it.
    _binding_error: SlayerError | None = PrivateAttr(default=None)
    # Runtime-only: the deprecated key flags ``(primary_key, unique)`` a field built alone carries for its dataset.
    _key_flags: tuple[bool, bool] = PrivateAttr(default=(False, False))
    # Runtime-only: the dataset holding this field (its deprecated key flags read that dataset's keys).
    _owner: "_Owner" = PrivateAttr(default_factory=lambda: _Owner(None))
    # Runtime-only: the role of a field SLayer adds for its own use; ``None`` for a declared field.
    _role: "FieldRole | None" = PrivateAttr(default=None)

    @model_validator(mode="wrap")
    @classmethod
    def _old_spellings(cls, data: Any, handler: ModelWrapValidatorHandler["DatasetField"]) -> "DatasetField":
        from_sql = False
        flags = (False, False)

        def convert(d: Any, spellings: Spellings) -> Any:
            # A deprecated ``sql`` naming one source column is the ``expression`` shorthand; other ``sql`` waits for
            # its datasource's dialect. A key flag waits for the dataset taking the field.
            nonlocal from_sql, flags
            d = stash_lifted(vocabulary.field(d, spellings))
            if isinstance(d, dict):
                d, flags = vocabulary.field_key_flags(d)
            if isinstance(d, dict) and isinstance(d.get("sql"), str):
                from_sql = True
                if unquoted_identifier(d["sql"]) is not None:
                    d = {**d, "expression": d["sql"].strip(), "sql": None}
            return d

        out = _part_input(cls, data, handler, convert)
        if from_sql:
            out._from_sql = True
        if any(flags):
            out._key_flags = flags
        return out

    @property
    def key_flags(self) -> tuple[bool, bool]:
        """The deprecated ``(primary_key, unique)`` flags this field was built with, for the dataset taking it."""
        return self._key_flags

    def without_key_flags(self) -> "DatasetField":
        """A copy carrying no deprecated key flag."""
        out = self.model_copy()
        out._key_flags = (False, False)
        return out

    def _keyed_by(self) -> "SlayerDataset | None":
        owner = self._owner.dataset
        return owner if owner is not None and any(f is self for f in owner.fields) else None

    @property
    @deprecated("a field's primary_key is deprecated; use the dataset's primary_key", category=None)
    def primary_key(self) -> bool:
        attribute_used(self, old="primary_key", new="primary_key", new_owner="SlayerDataset")
        return self._in_primary_key()

    def _in_primary_key(self) -> bool:
        owner = self._keyed_by()
        return self._key_flags[0] if owner is None else self.name in owner.primary_key

    @primary_key.setter
    @deprecated("a field's primary_key is deprecated; use the dataset's primary_key", category=None)
    def primary_key(self, value: bool) -> None:
        attribute_used(self, old="primary_key", new="primary_key", new_owner="SlayerDataset")
        owner = self._keyed_by()
        if owner is None:
            self._key_flags = (bool(value), self._key_flags[1])
            return
        members = [f.name for f in owner.fields
                   if (f.name == self.name and value) or (f.name != self.name and f.name in owner.primary_key)]
        owner.primary_key = members

    @property
    @deprecated("a field's unique is deprecated; use the dataset's unique_keys", category=None)
    def unique(self) -> bool:
        attribute_used(self, old="unique", new="unique_keys", new_owner="SlayerDataset")
        owner = self._keyed_by()
        if owner is None:
            return self._key_flags[1]
        return [self.name] in owner.unique_keys

    @unique.setter
    @deprecated("a field's unique is deprecated; use the dataset's unique_keys", category=None)
    def unique(self, value: bool) -> None:
        attribute_used(self, old="unique", new="unique_keys", new_owner="SlayerDataset")
        owner = self._keyed_by()
        if owner is None:
            self._key_flags = (self._key_flags[0], bool(value))
            return
        others = [k for k in owner.unique_keys if k != [self.name]]
        owner.unique_keys = [*others, [self.name]] if value else others

    @model_validator(mode="after")
    def _one_spelling(self) -> "DatasetField":
        """``expression`` or its deprecated ``sql``, never both (as input refuses)."""
        if self.sql is not None and self.expression is not None:
            raise SpellingConflictError(old="sql", new="expression")
        return self

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        return check_name(v, label="Field name")

    @field_validator("ai_context", mode="before")
    @classmethod
    def _check_ai_context(cls, v: Any, info: ValidationInfo) -> Any:
        return _ai_context_input(v, info, kind="DatasetField")

    @property
    def time_role(self) -> bool:
        """Whether the field is a time dimension: its explicit ``is_time``, else Ossie's default for its datatype."""
        explicit = self.dimension.is_time if self.dimension is not None else None
        return explicit if explicit is not None else self.datatype in TIME_ROLE_DATATYPES

    @property
    def axis_candidate(self) -> bool:
        """Whether the field can be a dataset's time axis: it has the time role and a calendar type."""
        return self.time_role and self.datatype in TEMPORAL_DATATYPES

    @field_validator("default_aggregation", "default_time_granularity", mode="before")
    @classmethod
    def _check_vocabulary(cls, v: Any, info: ValidationInfo) -> Any:
        return in_vocabulary(v, info=info, owner="Field")

    @field_validator("filter")
    @classmethod
    def _validate_filter_predicate(cls, v: Optional[str]) -> Optional[str]:
        if v is not None:
            # SQL-mode: validate at construction so DSL constructs raise early.
            parse_sql_predicate(v)
        return v

    @model_validator(mode="after")
    def _validate_sql_expression(self) -> "DatasetField":
        if isinstance(self.expression, ExpressionObject) and not self.expression.sql and not self.expression.nonportable_dialects:
            raise FieldExpressionError(owner=f"Field {self.name!r}", reason="its expression has neither sql nor a "
                                       "nonportable_dialects entry.")
        for native in self.native_texts:
            _check_one_expression(field=self.name, sql=native)
        return self

    @property
    def native_texts(self) -> list[str]:
        """Every native SQL text the field carries: its dialect entries and a deprecated ``sql``."""
        entries = (self.expression.nonportable_dialects or []) if isinstance(self.expression, ExpressionObject) else []
        return [*(e.expression for e in entries), *([self.sql] if self.sql is not None else [])]

    @property
    def from_sql(self) -> bool:
        """Whether the definition came from the deprecated ``sql`` spelling."""
        return self._from_sql

    @property
    def resolved(self) -> bool:
        """Whether this field carries the native SQL it runs on its datasource."""
        return self._resolved

    def with_native(self, native: str | None, *, windowed: bool = False, states_nulls: bool = False) -> "DatasetField":
        """A copy running ``native`` (``None``: the source column of its name); ``windowed`` when it holds a window,
        ``states_nulls`` when its windows' NULL placement is Mode B's."""
        out = self.model_copy()
        out._native, out._resolved, out._windowed, out._states_nulls = native, True, windowed, states_nulls
        return out

    def with_role(self, role: "FieldRole") -> "DatasetField":
        """A copy that is SLayer's own field of ``role``."""
        out = self.model_copy()
        out._role = role
        return out

    @property
    def role(self) -> "FieldRole | None":
        """The role of a field SLayer added for its own use; ``None`` for a declared field."""
        return self._role

    def unresolved(self) -> "DatasetField":
        """A copy whose running SQL is resolved again from its forms."""
        out = self.model_copy()
        out._native, out._resolved, out._windowed, out._states_nulls = None, False, False, False
        return out

    @property
    def states_nulls(self) -> bool:
        """Whether every window order item of the definition states its NULL placement, kept as written."""
        return self._states_nulls

    @property
    def binding_error(self) -> SlayerError | None:
        """Why the definition could not bind or resolve, else ``None``."""
        return self._binding_error

    def with_binding_error(self, error: SlayerError | None) -> "DatasetField":
        """A copy recording ``error`` as its ``binding_error``."""
        out = self.model_copy()
        out._binding_error = error
        return out

    @property
    def windowed(self) -> bool:
        """Whether the resolved definition holds a window function, so it is read as a materialised column."""
        return self._windowed

    @property
    def definition_sql(self) -> str | None:
        """The SQL this field's value reads: its resolved native SQL, else best effort from its forms; ``None`` reads
        the source column of its name."""
        if self._resolved:
            return self._native
        if self.sql is not None:
            return self.sql
        if self.expression is None:
            return None
        portable = portable_text(self.expression)
        if portable is not None:
            return portable
        texts = self.native_texts
        return texts[0] if texts else None

    @property
    def definition_known(self) -> bool:
        """Whether ``definition_sql`` is the text that runs, not a best-effort guess among dialect entries."""
        if self._resolved or self.sql is not None or self.expression is None:
            return True
        return portable_text(self.expression) is not None or len(set(self.native_texts)) == 1

    @model_validator(mode="after")
    def _validate_granularity_temporal(self) -> "DatasetField":
        # A bucket only makes sense on a temporal field (like filter/aggregations, fail at construction); an unknown
        # type defers the check to query time.
        if self.granularity is not None and self.datatype is not None and self.datatype not in TEMPORAL_DATATYPES:
            raise ValueError(
                f"DatasetField {self.name!r} declares granularity "
                f"'{self.granularity}' but its type is {self.datatype.value}; "
                f"a granularity is only valid on a temporal (Date / DateTime / DateTimeTz) field."
            )
        return self

    @model_validator(mode="after")
    def _validate_element_type(self) -> "DatasetField":
        check_element_type(name=self.name, data_type=self.datatype, element_type=self.element_type)
        return self

    @model_validator(mode="after")
    def _validate_time_zone(self) -> "DatasetField":
        self.check_time_zone()
        return self

    def check_time_zone(self) -> None:
        """A source zone only on a ``DateTime`` field reading a plain column; else a ``TimeZoneError``."""
        if self.time_zone is None:
            return
        check_zone(self.time_zone, owner=f"field {self.name!r}", civil=True)
        if self.datatype is DataType.DATETIME_TZ:
            reason = "it is DateTimeTz, an instant, which has no source zone"
        elif self.datatype is not DataType.DATETIME:
            reason = f"only a DateTime field takes one, and its type is {self.datatype.value if self.datatype else 'undeclared'}"
        elif not self.is_base:
            reason = "it is derived; only a field reading a plain column takes one (its reads are converted)"
        else:
            return
        raise TimeZoneError(f"Field {self.name!r} cannot declare time_zone {self.time_zone!r}: {reason}.",
                            zone=self.time_zone)

    @property
    def _sql_is_nontrivial(self) -> bool:
        """The value SQL is not the bare self-name; a QUOTED self-name counts, since
        only the expansion door re-qualifies it with its quoting intact."""
        text = self.definition_sql
        return text is not None and text.strip() != self.name

    @property
    def is_base(self) -> bool:
        """Whether the definition reads one source column alone (a physical reader when unfiltered)."""
        return self.definition_known and is_base_field_sql(self.definition_sql)

    @property
    def is_physical_reader(self) -> bool:
        """A base field without a ``filter``: relationship keys and live typing read it as its source column."""
        return self.is_base and self.filter is None

    @property
    def reads_physical_column(self) -> bool:
        """A base field, filtered or not: schema drift checks its source column."""
        return self.is_base

    @property
    def reads_own_source(self) -> bool:
        """Whether every form of the definition reads only its own dataset's source columns."""
        texts = [self.definition_sql] if self.definition_known else self.native_texts
        return all(t is None or reads_own_source_only(t) for t in texts)

    @property
    def key_name(self) -> str:
        """A relationship key's emitted name: a base field's physical column, else its own name."""
        return self.physical_name if self.is_base else self.name

    @property
    def physical_name(self) -> str:
        """The physical column this base field reads; raises on an expression field."""
        if not self.is_base:
            raise RelationshipKeyError(
                summary=f"field {self.name!r} is not a base field (expression={self.definition_sql!r}) "
                        f"and has no physical spelling",
            )
        return physical_column_sql(sql=self.definition_sql, name=self.name)

    @property
    def physical_quoted(self) -> bool:
        """Whether this base field quotes its physical name (an exact-case name)."""
        reading = column_reading(self.definition_sql) if self.definition_sql is not None else None
        return self.is_base and (self._exact or (reading is not None and reading[1]))

    def column(self, dialect: "SqlDialect | None") -> exp.Identifier:
        """The source column this base field reads on ``dialect``; raises on an expression field."""
        name = self.physical_name
        if self.physical_quoted:
            return exp.Identifier(this=name, quoted=True)
        return column_identifier(name, dialect=dialect)

    def column_name(self, dialect: "SqlDialect | None") -> str:
        """The exact name of the source column this base field reads on ``dialect``."""
        ident = self.column(dialect)
        return ident.name if ident.quoted or dialect is None else dialect.unquoted_identifier(ident.name)

    def running_sql(self, dialect: "SqlDialect | None") -> str:
        """The SQL this field's value reads on ``dialect``: its definition, else its own column."""
        text = self.definition_sql
        if text is not None:
            return text
        return self.column(dialect).sql(dialect=dialect.sqlglot_name if dialect is not None else None)

    def exactly_spelled(self) -> "DatasetField":
        """A copy reading its column by its exact spelling, as SLayer declares its own relations' columns."""
        out = self.model_copy()
        out._exact = True
        return out

    @property
    def written(self) -> tuple[str | None, str] | None:
        """The field as its query writes it, ``(alias, field)``; no alias for a field read with no join."""
        return self._written

    @property
    def written_name(self) -> str:
        """The field's name as its query writes it."""
        return self._written[1] if self._written is not None else self.name

    def written_as(self, alias: str | None, field: str) -> "DatasetField":
        """A copy written ``alias.field`` (``field`` with no alias) by its query."""
        out = self.model_copy()
        out._written = (alias, field)
        return out

    @property
    def needs_expansion(self) -> bool:
        """The reference resolves to more than a bare physical column — a derived
        definition or an attached ``filter`` — so its uses expand to that definition."""
        return self._sql_is_nontrivial or self.filter is not None

    @property
    def respellings(self) -> tuple[str, ...]:
        return self._respellings

    def with_respellings(self, respellings: tuple[str, ...]) -> "DatasetField":
        out = self.model_copy()
        out._respellings = tuple(respellings)
        return out

    @property
    @deprecated("type is deprecated; use datatype", category=None)
    def type(self) -> DataType | None:
        attribute_used(self, old="type", new="datatype")
        return self.datatype

    @type.setter
    @deprecated("type is deprecated; use datatype", category=None)
    def type(self, value: DataType | None) -> None:
        attribute_used(self, old="type", new="datatype")
        self.datatype = value


FieldRoleKind = Literal["source", "measure", "row_identity", "list_position", "window"]


class FieldRole(BaseModel, frozen=True):
    """A field SLayer adds for its own use: a reader of a metric's ``source.column`` (``source``), its measure
    (``measure``), a per-query row number, a list element's position, or a filter's window column."""

    kind: FieldRoleKind
    #: The source column a reader reads, as written.
    column: str | None = None
    quoted: bool = False


def declared_columns(dataset: "SlayerDataset") -> set[str]:
    """Every name ``dataset``'s fields take: their names, and each base field's physical column."""
    return set(memoised(("declared_columns", id(dataset)), holds=(dataset,), build=lambda: frozenset(
        n for f in dataset.fields
        for n in (f.name, *([physical_column_sql(sql=f.definition_sql, name=f.name)] if f.is_base else [])))))


def is_source_qualifier(name: str, *, dataset: "SlayerDataset") -> bool:
    """Whether ``name`` is the ``source`` qualifier on ``dataset``: no field of ``dataset`` is named ``source``."""
    return name.casefold() == "source" and not any(c.name.casefold() == "source" for c in dataset.fields)


def reader_base(*, kind: Literal["source", "measure"], column: str, quoted: bool) -> str:
    """The base a reader's name is minted from; a quoted leaf keeps its quotes."""
    return f'{kind}_"{column}"' if quoted else f"{kind}_{column}"


def role_reader(dataset: "SlayerDataset", role: FieldRole) -> DatasetField | None:
    """The field of ``dataset`` SLayer added in ``role``."""
    return next((f for f in dataset.fields if f.role == role), None)


def source_reader(dataset: "SlayerDataset", *, qualifier: str, column: str, quoted: bool) -> DatasetField | None:
    """The runtime reader ``qualifier.column`` names on ``dataset`` when ``qualifier`` is the source qualifier."""
    if not is_source_qualifier(qualifier, dataset=dataset):
        return None
    return role_reader(dataset, FieldRole(kind="source", column=column, quoted=quoted))


def measure_reader(dataset: "SlayerDataset", reader: DatasetField) -> DatasetField | None:
    """The measure reader paired with source reader ``reader``."""
    role = reader.role
    if role is None or role.kind != "source":
        return None
    return role_reader(dataset, role.model_copy(update={"kind": "measure"}))


def list_operations_hint(field: DatasetField) -> str:
    """One line naming what a list field takes."""
    n = field.name
    return (f"list: contains({n}, x), contains_any / contains_all({n}, [...]), length({n}) (distinct elements); "
            f"it groups and compares as the set of its distinct elements; its elements are {n}.value")


def field_type_text(field: DatasetField) -> str:
    """``Array<String> (list: …)`` for a list field, else its type."""
    if field.datatype is None:
        return "unknown (resolved from the live column at query time)"
    if field.datatype is not DataType.ARRAY:
        return str(field.datatype)
    return f"{type_display(field.datatype, field.element_type)} ({list_operations_hint(field)})"


@old_keywords({"column": "field", "columns": "fields"})
def is_identifier(*, field: DatasetField, dataset: "SlayerDataset | None" = None,
                  fields: list[DatasetField] | None = None) -> bool:
    """``field`` is its dataset's sole primary key (composite-key members are not identifiers); given ``fields``
    instead of ``dataset``, the sole one of ``fields`` in its dataset's primary key."""
    if dataset is not None:
        return dataset.primary_key == [field.name]
    return field._in_primary_key() and sum(1 for c in fields or [] if c._in_primary_key()) == 1


def _key_members(members: Sequence[str], *, names: list[str], dataset: str, key: str, empty: bool = False,
                 ) -> list[str]:
    """``members`` as the field names they resolve to (exact spelling, else case-insensitively); a ``DatasetKeyError``
    for a member naming no field, a field named twice, or (``empty``) no member."""
    if empty and not members:
        raise DatasetKeyError(dataset=dataset, key=key, members=list(members), reason="it names no field")
    out: list[str] = []
    for member in members:
        try:
            found = match_name(name=member, declared=names, quoted=False)
        except AmbiguousReferenceError:
            found = None
        if found is None:
            raise DatasetKeyError(dataset=dataset, key=key, members=list(members),
                                  reason=f"{member!r} is not a field of the dataset")
        if found in out:
            raise DatasetKeyError(dataset=dataset, key=key, members=list(members),
                                  reason=f"it names the field {found!r} twice")
        out.append(found)
    return out


def dropped_keys(dataset: "SlayerDataset", *, removed: AbstractSet[str]) -> list[tuple[str, list[str]]]:
    """``(kind, key)`` of each key of ``dataset`` a field of ``removed`` is a member of (``primary key`` or
    ``unique key``)."""
    keys = [("primary key", list(dataset.primary_key))] if dataset.primary_key else []
    return [(kind, key) for kind, key in [*keys, *(("unique key", list(k)) for k in dataset.unique_keys)]
            if set(key) & removed]


def keys_without(dataset: "SlayerDataset", *, removed: AbstractSet[str]) -> dict[str, Any]:
    """``dataset``'s ``primary_key`` and ``unique_keys`` without each key a field of ``removed`` is a member of."""
    return {"primary_key": [] if set(dataset.primary_key) & removed else list(dataset.primary_key),
            "unique_keys": [list(k) for k in dataset.unique_keys if not set(k) & removed]}


def _taken_key_flags(data: Any, spellings: Spellings, *, explicit: frozenset[str]) -> Any:
    """A dataset's input with the deprecated key flags of its prebuilt fields read as its keys (``vocabulary``)."""
    if not isinstance(data, dict) or not isinstance(data.get("fields"), list):
        return data
    fields = data["fields"]
    flagged = [(i, f) for i, f in enumerate(fields) if isinstance(f, DatasetField) and any(f.key_flags)]
    if not flagged:
        return data
    names = [(f.name if isinstance(f, DatasetField) else f.get("name") if isinstance(f, dict) else None,
              f.key_flags if isinstance(f, DatasetField) else (False, False)) for f in fields]
    data = vocabulary.taken_key_flags(data, names, spellings, explicit=explicit)
    taken = list(fields)
    for i, f in flagged:
        taken[i] = f.without_key_flags()
    return {**data, "fields": taken}


def is_key_set_unique(
    *, key_fields: list[str], unique_key_sets: list[list[str]]
) -> bool:
    """Is the ``key_fields`` tuple unique given the known unique key-sets?

    Unique iff some key-set is a non-empty SUBSET: unique ``(a)`` makes
    ``(a, b)`` unique, but unique ``(a, b)`` says nothing about ``(a)``.
    """
    key_set = set(key_fields)
    return any(uks and set(uks) <= key_set for uks in unique_key_sets)


def _check_allowed_aggregation(
    *, field: DatasetField, agg_name: str, identifier: bool,
    custom_agg_names: AbstractSet[str], valid_names: AbstractSet[str],
) -> None:
    """One ``allowed_aggregations`` entry must be known and eligible for the field's type / identifier role."""
    if agg_name not in valid_names:
        raise ValueError(
            f"DatasetField '{field.name}': allowed_aggregations contains "
            f"'{agg_name}', which is not a built-in aggregation "
            f"or defined in this dataset's aggregations. "
            f"Valid: {sorted(valid_names)}"
        )
    if identifier:
        if agg_name not in PRIMARY_KEY_AGGREGATIONS:
            raise ValueError(
                f"DatasetField '{field.name}': '{agg_name}' is not allowed "
                f"on a primary-key field. PK fields can only be "
                f"aggregated with {sorted(PRIMARY_KEY_AGGREGATIONS)}."
            )
        return
    if agg_name in custom_agg_names and agg_name not in BUILTIN_AGGREGATIONS:
        # Custom aggregations bypass type-default eligibility; the expression decides.
        return
    if field.datatype is None:
        return  # an unknown type defers the check to query time
    allowed_for_type = DEFAULT_AGGREGATIONS_BY_TYPE.get(field.datatype, frozenset())
    if agg_name not in allowed_for_type:
        raise ValueError(
            f"DatasetField '{field.name}': aggregation '{agg_name}' is not "
            f"applicable to {field.datatype} fields. allowed_aggregations "
            f"must be a subset of the type-default set "
            f"{sorted(allowed_for_type)} (plus any custom "
            f"aggregations defined on this dataset)."
        )


class MetricBase(BaseModel):
    """A metric's substitution state: its text as written and the variables its binding reads."""

    #: The field holding the metric's text.
    _TEXT: ClassVar[str]
    # Pre-substitution text; names derive from it so result keys never carry variable values.
    _template: str | None = PrivateAttr(default=None)
    # The effective variables a whole-``IN`` placeholder left unwritten by binding reads (``parse_bound_expr``).
    _bound_variables: dict[str, Any] = PrivateAttr(default_factory=dict)
    # Why binding left the text unbound; raised when the metric is read.
    _binding_error: VariableError | None = PrivateAttr(default=None)

    @property
    def text(self) -> str:
        """The metric's expression or reference."""
        return getattr(self, self._TEXT)

    @property
    def template(self) -> str:
        """The text as written, before ``{var}`` substitution."""
        return self._template or self.text

    @property
    def bound_variables(self) -> dict[str, Any]:
        return self._bound_variables

    def substituted(self, text: str, *, variables: dict[str, Any]) -> Any:
        """A copy carrying the substituted ``text`` and its ``variables``, remembering its template."""
        out = self.model_copy(update={self._TEXT: text})
        out._template = self.template
        out._bound_variables = dict(variables)
        out._binding_error = None
        return out

    @property
    def binding_error(self) -> VariableError | None:
        return self._binding_error

    def unbound(self, error: VariableError) -> Any:
        """A copy left as its template, carrying the ``error`` its binding raised."""
        out = self.model_copy(update={self._TEXT: self.template})
        out._template = None
        out._bound_variables = {}
        out._binding_error = error
        return out


class DatasetMetric(MetricBase, DatasetPart):
    """A named aggregation expression saved on a dataset (or a query extension) and referenced by bare name."""
    _TEXT: ClassVar[str] = "expression"
    expression: Expression = Field(
        description=(
            "Same syntax as the query object's metrics, as a string or {sql, nonportable_dialects}; only sql is "
            "evaluated. source.x reads the dataset's source column."
        ),
    )
    name: str = Field(description="The metric's name; queries, filters and order reference it.")
    label: str | None = Field(default=None, description="The display label (Ossie `display_name`).")
    # Dumped only when set, so a metric dumps as written.
    hidden: bool = Field(default=False, exclude_if=lambda v: v is False,
                         description="Left out of listings; still queryable. Not access control.")
    group_labels: list[str] | None = Field(default=None, description="UI groups, such as folders.")
    desired_direction: DesiredDirection | None = Field(default=None, description="Whether a higher value is better.")
    description: str | None = None
    ai_context: AiContext = Field(default=None, description=_AI_CONTEXT_DOC, json_schema_extra=ai_context_schema)
    datatype: DataType | None = None
    nonportable_extensions: Extensions = Field(default=None, description=_EXTENSIONS_DOC)
    meta: dict[str, Any] | None = None
    load_warning: SkipJsonSchema[str | None] = Field(default=None, exclude=True)  # runtime: why a document entity cannot run yet

    @model_validator(mode="wrap")
    @classmethod
    def _old_spellings(cls, data: Any, handler: ModelWrapValidatorHandler["DatasetMetric"]) -> "DatasetMetric":
        return _part_input(cls, data, handler, _named_metric)

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        return check_name(v, label="DatasetMetric name")

    @field_validator("ai_context", mode="before")
    @classmethod
    def _check_ai_context(cls, v: Any, info: ValidationInfo) -> Any:
        return _ai_context_input(v, info, kind="DatasetMetric")

    @field_validator("desired_direction", mode="before")
    @classmethod
    def _check_vocabulary(cls, v: Any, info: ValidationInfo) -> Any:
        return in_vocabulary(v, info=info, owner="Metric")

    @model_validator(mode="after")
    def _require_portable_text(self) -> "DatasetMetric":
        if self.load_warning is not None:
            return self
        text = portable_text(self.expression)
        if text is None:
            carried = ", ".join(dialect_tokens(self.expression)) or "none"
            raise FieldExpressionError(owner=f"Metric {self.name!r}", reason=f"has no portable sql (dialects carried: "
                                       f"{carried}); only sql is evaluated.")
        return self

    @property
    def text(self) -> str:
        """The metric's evaluated (portable) expression; an unevaluable one's first dialect entry."""
        text = portable_text(self.expression)
        if text is None:
            assert self.load_warning is not None  # validated
            entries = self.expression.nonportable_dialects if isinstance(self.expression, ExpressionObject) else None
            return next((e.expression for e in entries or []), "")
        return text

    # Expressions may contain ``__`` (flattened virtual-dataset relationship paths); typos are
    # caught by strict resolution at binding time.

    @property
    @deprecated("type is deprecated; use datatype", category=None)
    def type(self) -> DataType | None:
        attribute_used(self, old="type", new="datatype")
        return self.datatype

    @type.setter
    @deprecated("type is deprecated; use datatype", category=None)
    def type(self, value: DataType | None) -> None:
        attribute_used(self, old="type", new="datatype")
        self.datatype = value

    @property
    @deprecated("formula is deprecated; use expression", category=None)
    def formula(self) -> Expression:
        attribute_used(self, old="formula", new="expression")
        return self.expression

    @formula.setter
    @deprecated("formula is deprecated; use expression", category=None)
    def formula(self, value: Expression) -> None:
        attribute_used(self, old="formula", new="expression")
        self.expression = value


def _named_metric(data: Any, spellings: Spellings) -> Any:
    """A dataset metric in the Ossie vocabulary; an unnamed one is refused."""
    data = vocabulary.metric(data, spellings)
    if isinstance(data, dict) and data.get("name") is None:
        raise ValueError(f"Every DatasetMetric must have a name; got the unnamed expression {data.get('expression')!r}.")
    return data


VALUE_PLACEHOLDER = "value"


def reserved_value_param_message(agg_name: str) -> str:
    return (
        f"Aggregation '{agg_name}': a parameter may not be named '{VALUE_PLACEHOLDER}'. "
        f"'{{{VALUE_PLACEHOLDER}}}' in an aggregation expression always stands for the "
        f"aggregated field, so such a parameter could never be used; rename it."
    )


WINDOW_PARAM = "window"


def reserved_window_param_message(agg_name: str) -> str:
    return (
        f"Aggregation '{agg_name}': a parameter or placeholder may not be named "
        f"'{WINDOW_PARAM}'. '{WINDOW_PARAM}' is the trailing-window argument "
        f"(e.g. {WINDOW_PARAM}='90d'), so such a parameter could never receive a value; rename it."
    )


class AggregationParam(DatasetPart):
    """A named parameter for an aggregation expression."""
    name: str
    sql: str  # default value — field name or SQL expression

    @model_validator(mode="wrap")
    @classmethod
    def _known_keys(cls, data: Any, handler: ModelWrapValidatorHandler["AggregationParam"]) -> "AggregationParam":
        return _part_input(cls, data, handler, lambda d, _: d)

    @model_validator(mode="after")
    def _require_sql(self) -> "AggregationParam":
        if not self.sql.strip():
            raise ValueError(f"Aggregation parameter '{self.name}' has an empty sql default.")
        return self


class Aggregation(DatasetPart):
    """A named aggregation overriding a built-in (``expression`` optional) or fully custom (``expression`` required)."""
    _PARTS: ClassVar[dict[str, type[DatasetPart]]] = {"params": AggregationParam}
    name: str
    expression: str | None = None  # SQL template; None = use built-in expression
    params: list[AggregationParam] = Field(default_factory=list)
    description: str | None = None
    datatype: DataType | None = Field(
        default=None,
        description="The aggregation's result type; omitted, it is inferred from `expression`, else its input's type.",
    )
    meta: dict[str, Any] | None = None

    @model_validator(mode="wrap")
    @classmethod
    def _old_spellings(cls, data: Any, handler: ModelWrapValidatorHandler["Aggregation"]) -> "Aggregation":
        return _part_input(cls, data, handler, vocabulary.aggregation)

    @field_validator("datatype", mode="before")
    @classmethod
    def _validate_datatype(cls, v: Any, info: ValidationInfo) -> Any:
        if v is None or isinstance(v, DataType) or (isinstance(v, str) and v in {t.value for t in DataType}):
            return v
        allowed = ", ".join(t.value for t in DataType)
        raise ValueError(f"Aggregation '{info.data.get('name')}' has datatype {v!r}, not one of: {allowed}")

    @property
    def param_names(self) -> list[str]:
        """The declared parameter names, in order."""
        return [p.name for p in self.params]

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        # Same identifier rule as DatasetField.name; a dotted name would misclassify in the pg-facade catalog.
        if not NAME_PATTERN.match(v):
            raise ValueError(
                f"Invalid name '{v}': must contain only letters, digits, "
                f"and underscores, and start with a letter or underscore"
            )
        return v

    @model_validator(mode="after")
    def _require_expression_for_custom(self) -> "Aggregation":
        if self.name not in BUILTIN_AGGREGATIONS and self.expression is None:
            raise ValueError(
                f"Aggregation '{self.name}' is not a built-in aggregation; "
                f"an 'expression' is required. Built-in aggregations: "
                f"{', '.join(sorted(BUILTIN_AGGREGATIONS))}"
            )
        if self.expression is not None and not self.expression.strip():
            raise ValueError(f"Aggregation '{self.name}' has an empty expression.")
        if any(p.name == VALUE_PLACEHOLDER for p in self.params):
            raise ValueError(reserved_value_param_message(self.name))
        return self

    @model_validator(mode="after")
    def _reject_transform_names(self) -> "Aggregation":
        # Transform-only names are forbidden to avoid ambiguity with transform detection.
        transform_only = ALL_TRANSFORMS - BUILTIN_AGGREGATIONS
        if self.name in transform_only:
            raise ValueError(
                f"Aggregation name '{self.name}' conflicts with a built-in "
                f"transform function. Reserved names: "
                f"{', '.join(sorted(transform_only))}"
            )
        # A granularity name reads as a time bucket unit.
        if self.name.lower() in GRANULARITY_NAMES:
            raise ValueError(
                f"Aggregation name '{self.name}' conflicts with a time "
                f"granularity. Reserved granularity names: "
                f"{', '.join(sorted(GRANULARITY_NAMES))}"
            )
        if self.name.lower() in RESERVED_DATE_SYNTAX_NAMES:
            raise ValueError(
                f"Aggregation name '{self.name}' is a reserved date function or "
                f"date-part alias: {', '.join(sorted(RESERVED_DATE_SYNTAX_NAMES))}"
            )
        return self

    @property
    @deprecated("formula is deprecated; use expression", category=None)
    def formula(self) -> str | None:
        attribute_used(self, old="formula", new="expression")
        return self.expression

    @formula.setter
    @deprecated("formula is deprecated; use expression", category=None)
    def formula(self, value: str | None) -> None:
        attribute_used(self, old="formula", new="expression")
        self.expression = value


def aggregation_definition(*, owner: "SlayerDataset | None", agg: str) -> Aggregation | None:
    """``owner``'s declaration of ``agg``: an exact-case match, else the unique case-insensitive one (a built-in name
    matches only its exact lowercase definition); ``None`` when it declares none. Several case-insensitive matches
    and no exact one raise ``AmbiguousAggregationError``."""
    if owner is None:
        return None
    declared = owner.aggregations or []
    if agg.lower() in BUILTIN_AGGREGATIONS:
        return next((a for a in declared if a.name == agg.lower()), None)
    try:
        name = match_name(name=agg, declared=[a.name for a in declared], quoted=False)
    except AmbiguousReferenceError as e:
        raise AmbiguousAggregationError(dataset=owner.name, call=agg, candidates=e.candidates) from None
    return None if name is None else next(a for a in declared if a.name == name)


def builtin_case_warnings(dataset: "SlayerDataset") -> list[BuiltinAggregationCaseWarning]:
    """One warning per aggregation of ``dataset`` whose name equals a built-in's only without case."""
    return [BuiltinAggregationCaseWarning(dataset=dataset.name, aggregation=a.name, builtin=a.name.lower())
            for a in dataset.aggregations if a.name.lower() in BUILTIN_AGGREGATIONS and a.name != a.name.lower()]


def shadows_library_function(aggregation: Aggregation) -> bool:
    """Whether ``aggregation`` takes a Mode-B function or function-spelling name."""
    return aggregation.name.lower() in RESERVED_SCALAR_NAMES


def builtin_semantics(definition: Aggregation | None) -> bool:
    """Whether a call keeps its built-in aggregation's semantics: its owner declares no expression for it."""
    return definition is None or definition.expression is None


class EmptyList(BaseModel):
    """The empty list of ``element_type`` elements (``None``: unknown) — ``collect``'s value over no rows."""

    model_config = ConfigDict(frozen=True)

    element_type: DataType | None = None


EmptyValue = int | float | EmptyList | None


class JoinedColumns(BaseModel):
    """One alias's columns in its joined relation: each field's (``fields``: field to column) and its row identity's."""

    model_config = ConfigDict(frozen=True)

    fields: dict[str, str]
    identity: str


class RepeatedRows(BaseModel):
    """Rows of ``alias`` a joined relation may repeat: the join adding ``joined`` (its ``condition`` as written, ending
    in its ``ON`` expression ``on``) may match one of its rows more than once; ``read`` is how a column reading them is
    written over the joined relation."""

    model_config = ConfigDict(frozen=True)

    alias: str
    joined: str
    condition: str
    read: str = ""
    on: str = ""


class RowRepetition(BaseModel):
    """Which aliases' rows a joined relation's joins may repeat (semantics Axiom 16): each rule ``(alias, by)`` says the
    aliases ``by`` match at most one row of ``alias``; ``joins`` is each alias's join as written, ``conditions`` its
    ``ON`` expression."""

    model_config = ConfigDict(frozen=True)

    aliases: tuple[str, ...]
    rules: tuple[tuple[str, frozenset[str]], ...] = ()
    joins: dict[str, str] = {}
    conditions: dict[str, str] = {}
    #: The rules resting only on keys enforced by the database or unique by construction.
    trusted_rules: tuple[tuple[str, frozenset[str]], ...] = ()
    #: Each outer join's ``(kept, padded)`` aliases: a row of a kept alias may survive with the padded ones NULL.
    padding: tuple[tuple[frozenset[str], frozenset[str]], ...] = ()
    #: Each alias's cell keys, each with whether it is trusted.
    keys: dict[str, tuple[tuple[tuple[str, ...], bool], ...]] = {}

    def identifies(self, read: frozenset[str], *, trusted: bool = False) -> bool:
        """Whether ``read`` holds at most one row of the relation per combination of their rows, NULL one value: they
        pin every alias by rules no join defeats by keeping the pinned alias's row with a pinning one padded."""
        reached = set(read)
        grew = True
        while grew:
            grew = False
            for alias, by in self.trusted_rules if trusted else self.rules:
                if alias not in reached and by <= reached and not any(
                        alias in kept and by & padded for kept, padded in self.padding):
                    reached.add(alias)
                    grew = True
        return reached >= set(self.aliases)

    def kept_past(self, read: frozenset[str]) -> RepeatedRows | None:
        """The outer join that keeps rows of an alias outside ``read`` while padding one of ``read``."""
        for kept, padded in self.padding:
            outside = next((a for a in self.aliases if a in kept and a not in read), None)
            inside = next((a for a in self.aliases if a in padded and a in read), None)
            if outside is not None and inside is not None:
                return RepeatedRows(alias=inside, joined=outside, condition=self.joins.get(outside, ""),
                                    on=self.conditions.get(outside, ""))
        return None

    def closure(self, read: frozenset[str]) -> frozenset[str]:
        """The aliases ``read`` pin, themselves included: each matched at most once per combination of their rows."""
        reached = set(read)
        grew = True
        while grew:
            grew = False
            for alias, by in self.rules:
                if alias not in reached and by <= reached:
                    reached.add(alias)
                    grew = True
        return frozenset(reached)

    def repeated(self, read: frozenset[str]) -> RepeatedRows | None:
        """How rows of the aliases ``read`` may be repeated: ``None`` when every other alias matches at most one."""
        if not read:
            return None
        reached = self.closure(read)
        other = next((a for a in self.aliases if a not in reached), None)
        if other is None:
            return None
        alias = next((a for a in self.aliases if a in read and len(self.closure(frozenset({a}))) < len(self.aliases)),
                     next(a for a in self.aliases if a in read))
        joined = other if other in self.joins else alias
        return RepeatedRows(alias=alias, joined=joined, condition=self.joins.get(joined, ""),
                            on=self.conditions.get(joined, ""))


def empty_value(*, agg: str, definition: Aggregation | None, element_type: DataType | None = None) -> EmptyValue:
    """``agg``'s value over no rows (``element_type``: a list aggregation's input type); a declared ``expression``
    overrides the built-in's."""
    if not builtin_semantics(definition):
        return None
    if agg in EMPTY_LIST_AGGREGATIONS:
        return EmptyList(element_type=element_type)
    return builtin_empty_value(agg)


def rendered_expression(*, agg: str, definition: Aggregation | None) -> str | None:
    """The template ``agg`` renders through (a definition's override wins); ``None``: a built-in builder."""
    if agg in RANKED_AGGREGATIONS and builtin_semantics(definition):
        return None
    return (definition.expression if definition else None) or BUILTIN_AGGREGATION_EXPRESSIONS.get(agg)


def _query_module() -> Any:
    """``slayer.core.query``, imported on first use."""
    import slayer.core.query as query  # ALLOW(import-not-top): circular — slayer.core.query imports SlayerDataset/DatasetMetric from this module
    return query


def _coerce_source_queries(v: Any) -> Any:
    """Parse source_queries dicts → SlayerQuery or SetQuery (raises ValueError for Pydantic)."""
    if v is None:
        return v
    if not isinstance(v, list):
        raise ValueError(f"source_queries must be a list, got {type(v).__name__}")
    query = _query_module()
    result = []
    for i, item in enumerate(v):
        if not isinstance(item, (query.SlayerQuery, query.SetQuery, dict)):
            raise ValueError(
                f"source_queries[{i}] must be a SlayerQuery, a SetQuery or a dict, "
                f"got {type(item).__name__}"
            )
        result.append(query.query_list_entry(item))
    return result


def _coerce_relation(v: Any) -> Any:
    """A composite's ``relation`` as the joined relation a query's population takes."""
    if v is None:
        return v
    return _query_module().JoinedRelation.model_validate(v)


class ExtensionNote(AtomicAssignment):
    """Why a ``SLAYER`` extension entry on a document entity was not applied, or applied only in part."""

    model_config = ConfigDict(validate_assignment=True)

    kind: str
    entity: str
    message: str


class SourceDatasetOrigin(AtomicAssignment):
    """In-memory lineage breadcrumb for virtual stage datasets: a linked list of
    upstream names so outer-stage dotted-ref lookup can strip prefixes.

    ``agg_field_names`` marks fields safe for the cross-stage intercept to
    re-aggregate, so a dimension that merely looks like an aggregation canonical
    isn't silently re-summed.
    """

    model_config = ConfigDict(validate_assignment=True)
    name: str
    data_source: str | None = None
    parent: Optional["SourceDatasetOrigin"] = None
    agg_field_names: frozenset[str] = Field(default_factory=frozenset)

    @model_validator(mode="wrap")
    @classmethod
    def _old_spellings(cls, data: Any, handler: ModelWrapValidatorHandler["SourceDatasetOrigin"]) -> "SourceDatasetOrigin":
        return renamed_input(data, handler, SOURCE_ORIGIN_KEYS, stored=in_stored_document())

    @property
    @deprecated("agg_column_names is deprecated; use agg_field_names", category=None)
    def agg_column_names(self) -> frozenset[str]:
        attribute_used(self, old="agg_column_names", new="agg_field_names")
        return self.agg_field_names

    @agg_column_names.setter
    @deprecated("agg_column_names is deprecated; use agg_field_names", category=None)
    def agg_column_names(self, value: frozenset[str]) -> None:
        attribute_used(self, old="agg_column_names", new="agg_field_names")
        self.agg_field_names = value


def _condition_data(value: Expression | None) -> Any:
    """A condition as written: the shorthand string, else the object's set keys."""
    if isinstance(value, ExpressionObject):
        return value.model_dump(mode="json", exclude_none=True)
    return value


def relationship_label(*, to: str, name: str | None) -> str:
    """A relationship as messages name it: its name, else its target."""
    return f"relationship {name!r}" if name else f"relationship to {to!r}"


def check_relationship_key_lists(*, to: str, from_columns: Sequence[str], to_columns: Sequence[str],
                                 name: str | None = None, conditioned: bool = False) -> None:
    """Raise ``RelationshipKeyError`` unless the key lists are non-empty (or ``conditioned``), of equal length, and
    valid field names."""
    if not from_columns and not to_columns and not conditioned:
        raise RelationshipKeyError(
            summary=f"{relationship_label(to=to, name=name)} has empty from_columns and to_columns and no condition",
            suggestion="declare its key pairs or a condition; to combine a dataset no relationship path reaches, drop "
                       "the relationship and aggregate its fields in the query (e.g. count(events.id) / "
                       "count(customers.*))",
        )
    if len(from_columns) != len(to_columns):
        raise RelationshipKeyError(
            summary=f"relationship to {to!r} has {len(from_columns)} from_columns and {len(to_columns)} to_columns",
            suggestion="list one to_columns entry per from_columns entry, in pair order",
        )
    for key in (*from_columns, *to_columns):
        if not key:
            raise RelationshipKeyError(summary=f"relationship to {to!r} has an empty key field name")
        check_name(key, label="Relationship key name")


def condition_identity(condition: Expression | None) -> str | None:
    """A relationship condition's identity: equal for the string shorthand and its ``{sql: …}`` object."""
    found = expression_object(condition)
    return None if found is None else found.model_dump_json(exclude_defaults=True)


class RelationshipOrigin(BaseModel):
    """The declared edge an inherited stage edge derives from, and the direction it is read in."""

    model_config = ConfigDict(frozen=True)

    # Declaring dataset: identity and user spelling.
    dataset: str
    dataset_spelling: str
    # The edge's reference from its declaring dataset: its name, else its target's spelling.
    relationship: str
    to: str
    name: str | None = None
    pairs: frozenset[tuple[str, str]]
    forward: bool
    #: The declared edge's ``condition_identity``.
    condition: str | None = None


class DatasetRelationship(DatasetPart):
    """A relationship to another dataset."""
    to: str                               # Name of the joined dataset
    from_columns: list[str] = Field(description="This dataset's key fields, in pair order with to_columns.")
    to_columns: list[str] = Field(description="The joined dataset's key fields, in pair order with from_columns.")
    condition: Annotated[Expression | None, PlainSerializer(_condition_data)] = Field(
        default=None,
        description=(
            "A boolean expression the related rows also satisfy, written as a field's expression is: a bare name reads "
            "this dataset, <name>.field the target, as_of() the instant an earlier interval hop binds."),
    )
    join_type: JoinType = JoinType.LEFT             # LEFT (default) or INNER
    # Relationship arity, read source->target; None = undetermined.
    cardinality: RelationshipCardinality | None = None
    trusted: bool = Field(
        default=False,
        description="Assume the declared cardinality holds, skipping de-duplication; wrong on data violating it.",
    )
    # Optional edge name, usable as a path segment in either direction — the
    # disambiguator for parallel edges. Dataset-name identifier rules.
    name: str | None = None
    # Optional human/agent metadata; additive, so no schema-version bump needed.
    description: str | None = None
    ai_context: AiContext = Field(default=None, description=_AI_CONTEXT_DOC, json_schema_extra=ai_context_schema)
    nonportable_extensions: Extensions = Field(default=None, description=_EXTENSIONS_DOC)
    meta: dict[str, Any] | None = None
    # Runtime-only: a query object's local aliases of this edge.
    _aliases: tuple[str, ...] = PrivateAttr(default=())
    # Runtime-only: declared by a query extension, not stored.
    _query_local: bool = PrivateAttr(default=False)
    # Runtime-only: a stage edge inherited on pass-through keys, with the edge it derives from.
    _inherited_from: RelationshipOrigin | None = PrivateAttr(default=None)
    # Runtime-only: the source name an inherited edge gave up to another edge of its stage.
    _lost_name: str | None = PrivateAttr(default=None)
    # Runtime-only: the condition as the datasource's own SQL once resolved, or why it cannot run there.
    _native_condition: str | None = PrivateAttr(default=None)
    _native_instant: tuple[str, ...] | None = PrivateAttr(default=None)
    _condition_error: Exception | None = PrivateAttr(default=None)

    @model_validator(mode="wrap")
    @classmethod
    def _old_spellings(cls, data: Any, handler: ModelWrapValidatorHandler["DatasetRelationship"]) -> "DatasetRelationship":
        return _part_input(cls, data, handler, vocabulary.relationship)

    @property
    def aliases(self) -> tuple[str, ...]:
        return self._aliases

    @property
    def query_local(self) -> bool:
        return self._query_local

    def with_aliases(self, aliases: tuple[str, ...]) -> "DatasetRelationship":
        out = self.model_copy()
        out._aliases = aliases
        return out

    def as_query_local(self) -> "DatasetRelationship":
        out = self.model_copy()
        out._query_local = True
        return out

    @property
    def inherited_from(self) -> RelationshipOrigin | None:
        return self._inherited_from

    @property
    def lost_name(self) -> str | None:
        return self._lost_name

    def as_inherited(self, origin: RelationshipOrigin, *, lost_name: str | None = None) -> "DatasetRelationship":
        out = self.model_copy()
        out._inherited_from = origin
        out._lost_name = lost_name
        return out

    @property
    def native_condition(self) -> str | None:
        """The condition as the datasource's own SQL, once resolved for it."""
        return self._native_condition

    @property
    def native_instant(self) -> tuple[str, ...] | None:
        """An interval hop's instant, each value as the datasource's own SQL, once resolved for it."""
        return self._native_instant

    @property
    def condition_error(self) -> Exception | None:
        """Why the condition cannot run on the datasource it was resolved for."""
        return self._condition_error

    def with_native_condition(self, text: str | None, *, instant: tuple[str, ...] | None = None,
                              error: Exception | None = None) -> "DatasetRelationship":
        out = self.model_copy()
        out._native_condition, out._native_instant, out._condition_error = text, instant, error
        return out

    @field_validator("ai_context", mode="before")
    @classmethod
    def _check_ai_context(cls, v: Any, info: ValidationInfo) -> Any:
        return _ai_context_input(v, info, kind="Relationship")

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str | None) -> str | None:
        if v is not None:
            check_name(v, label="Relationship name")
        return v

    @model_validator(mode="after")
    def _check_key_lists(self) -> "DatasetRelationship":
        condition = self.condition
        if isinstance(condition, ExpressionObject) and not condition.sql and not condition.nonportable_dialects:
            raise RelationshipConditionError(
                summary=f"{relationship_label(to=self.to, name=self.name)}: its condition has neither sql nor a "
                        f"dialect entry",
                suggestion="write the condition as a string, or give the object its portable sql")
        if isinstance(condition, str) and not condition.strip():
            raise RelationshipConditionError(
                summary=f"{relationship_label(to=self.to, name=self.name)}: its condition is empty")
        check_relationship_key_lists(to=self.to, from_columns=self.from_columns, to_columns=self.to_columns,
                                     name=self.name, conditioned=condition is not None)
        return self

    def __eq__(self, other: object) -> bool:
        """Equal whether a condition is written as its string shorthand or as ``{sql: …}``."""
        if not isinstance(other, DatasetRelationship):
            return NotImplemented
        mine, theirs = self.condition, other.condition
        if mine != theirs and condition_identity(mine) == condition_identity(theirs):
            return super().__eq__(other.model_copy(update={"condition": mine}))
        return super().__eq__(other)

    @property
    def column_pairs(self) -> list[tuple[str, str]]:
        """``(from field, to field)`` per key pair, in the author's order."""
        return list(zip(self.from_columns, self.to_columns))

    @property
    @deprecated("join_pairs is deprecated; use column_pairs (from_columns and to_columns)", category=None)
    def join_pairs(self) -> list[tuple[str, str]]:
        attribute_used(self, old="join_pairs", new="column_pairs")
        return self.column_pairs

    @join_pairs.setter
    @deprecated("join_pairs is deprecated; use column_pairs (from_columns and to_columns)", category=None)
    def join_pairs(self, value: Sequence[Sequence[str]]) -> None:
        attribute_used(self, old="join_pairs", new="column_pairs")
        self.assign(from_columns=[p[0] for p in value], to_columns=[p[1] for p in value])

    @property
    @deprecated("target_model is deprecated; use to", category=None)
    def target_model(self) -> str:
        attribute_used(self, old="target_model", new="to")
        return self.to

    @target_model.setter
    @deprecated("target_model is deprecated; use to", category=None)
    def target_model(self, value: str) -> None:
        attribute_used(self, old="target_model", new="to")
        self.to = value


def relationship_key_error(
    *, dataset: str, target: str, key: str, side: str, fields: list[DatasetField],
) -> RelationshipKeyError | None:
    """Why ``key`` is not an unfiltered declared field of ``side`` reading only its source (``fields`` given)."""
    head = f"relationship {dataset} → {target} key {key!r}"
    col = next((c for c in fields if c.name == key), None)
    if col is None:
        renamed = next((c.name for c in fields
                        if c.is_base and c.name != key and c.physical_name == key), None)
        hint = (f"name the field by its name {renamed!r}, not the source column it reads" if renamed
                else f"declare DatasetField(name={key!r}) on '{side}' (expression= its source column if renamed)")
        return RelationshipKeyError(summary=f"{head} is not a declared field of '{side}'",
                            suggestion=hint)
    if not col.is_base and not col.reads_own_source:
        return RelationshipKeyError(
            summary=f"{head} is an expression field of '{side}' reading beyond its source "
                    f"(expression={col.definition_sql!r})",
            suggestion=f"key the relationship on a field of '{side}' over its own source columns",
        )
    if col.filter is not None:
        return RelationshipKeyError(
            summary=f"{head} carries a filter on '{side}'",
            suggestion="key the relationship on an unfiltered field",
        )
    return None


def _check_relationship_keys(*, dataset_name: str, fields: list[DatasetField], relationships: list[DatasetRelationship]) -> None:
    """Every relationship's source-side key names a declared, unfiltered field over the dataset's own source."""
    for relationship in relationships:
        for src, _ in relationship.column_pairs:
            err = relationship_key_error(dataset=dataset_name, target=relationship.to, key=src,
                                 side=dataset_name, fields=fields)
            if err is not None:
                raise err


def _source_read(name: str, *, quoted: bool) -> tuple[str, str]:
    return "column", name if quoted else name.casefold()


def _field_read(field: DatasetField) -> tuple[str, str]:
    """What ``field`` reads: its source column when it reads one unfiltered, else itself."""
    if field.is_physical_reader:
        return _source_read(field.physical_name, quoted=field.physical_quoted)
    return "field", field.name


def check_range_keys(dataset: "SlayerDataset") -> None:
    """Refuse a range key of ``dataset`` naming what it may not (``RangeKeyError``)."""
    if not dataset.awaits_fields:
        for entry in dataset.range_keys:
            _check_range_key(dataset=dataset, entry=entry)


def _check_range_key(dataset: "SlayerDataset", entry: RangeKey) -> None:
    """``entry`` names declared fields, bounds of one length whose fields are distinct, orderable and of one type per
    position, and is no inclusive as-of key."""
    label = f"dataset {dataset.name!r}: {range_key_text(entry)}"
    for name in (*entry.key, *entry.start_fields, *entry.end_fields):
        if dataset.get_field(name) is None:
            raise RangeKeyError(summary=f"{label} names {name!r}, no field of the dataset",
                                suggestion="name declared fields")
    starts = [_declared_field(dataset=dataset, name=n) for n in entry.start_fields]
    ends = [_declared_field(dataset=dataset, name=n) for n in entry.end_fields]
    if len(starts) != len(ends):
        raise RangeKeyError(summary=f"{label}: start has {len(starts)} field(s) and end has {len(ends)}",
                            suggestion="give the start and the end as many fields each")
    names = [f.name for f in (*starts, *ends)]
    twice = next((n for n in names if names.count(n) > 1), None)
    if twice is not None:
        raise RangeKeyError(summary=f"{label} names {twice!r} twice among its start and end fields",
                            suggestion="name each bound field once")
    for start, end in zip(starts, ends):
        if start.datatype is not None and end.datatype is not None and start.datatype is not end.datatype:
            raise RangeKeyError(summary=f"{label}: start {start.name!r} ({start.datatype}) and end {end.name!r} "
                                        f"({end.datatype}) are of different types",
                                suggestion="give the bounds one type at each position")
    unordered = next((f for f in (*starts, *ends) if not orderable(f.datatype)), None)
    if unordered is not None:
        raise RangeKeyError(summary=f"{label}: {unordered.name!r} is {unordered.datatype}, a type with no order",
                            suggestion="bound a range by ordered values")
    if entry.end_inclusive and dataset.as_of_key(entry):
        raise RangeKeyError(
            summary=f"{label}: its end is the next start of its key, so an inclusive end would hold the next row's "
                    f"start",
            suggestion="drop end_inclusive")


def _declared_field(dataset: "SlayerDataset", name: str) -> DatasetField:
    field = dataset.get_field(name)
    assert field is not None
    return field


def _check_field_metric_namespace(
    *, dataset_name: str, fields: list[DatasetField], metrics: list[DatasetMetric]
) -> None:
    """Fields and metrics share one namespace: unique within each, disjoint across."""
    col_names_seq = [c.name for c in fields]
    col_dupes = sorted({n for n in col_names_seq if col_names_seq.count(n) > 1})
    if col_dupes:
        raise ValueError(
            f"Dataset '{dataset_name}': duplicate field names: {col_dupes}. "
            f"Each field name must be unique within a dataset."
        )
    metric_names_seq = [m.name for m in metrics]
    metric_dupes = sorted(
        {n for n in metric_names_seq if metric_names_seq.count(n) > 1}
    )
    if metric_dupes:
        raise ValueError(
            f"Dataset '{dataset_name}': duplicate metric names: {metric_dupes}. "
            f"Each named DatasetMetric must have a unique name within a dataset."
        )
    overlap = sorted(set(col_names_seq) & set(metric_names_seq))
    if overlap:
        raise ValueError(
            f"Dataset '{dataset_name}': name collision between fields and "
            f"metrics: {overlap}. Each name must be unique within a dataset "
            f"(fields and metrics share a namespace)."
        )


class SharedRelationship(DatasetPart):
    """A relationship every member of a ``shared`` composite may fill from its own columns: to dataset ``to``, else a
    value; ``time``: the composite's time axis."""

    name: str
    to: str | None = None
    time: bool = False
    description: str | None = None

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        return check_name(v, label="Shared relationship name")


class RelationshipBinding(DatasetPart):
    """A shared relationship bound by one of the member's own stored relationships to its target."""

    relationship: str


class Flatten(DatasetPart):
    """A member's exposed names also named on the composite, each prefixed with ``prefix``."""

    prefix: str = ""


#: A member's binding: an expression over its fields, one per target key part, or one of its relationships.
Binding = str | list[str] | RelationshipBinding


class CompositeMember(DatasetPart):
    """A dataset read through a composite, under ``alias``, with what it binds (``on``) and what it exposes."""

    model_config = ConfigDict(validate_assignment=True, populate_by_name=True)

    dataset: str | None = Field(default=None, description="The member dataset; a relation's alias names its own.")
    alias: str | None = Field(default=None, description="The member's name in the composite; defaults to dataset.")
    on: dict[str, Binding] = Field(default_factory=dict, description=(
        "Each key part, shared relationship or `from`-side field, to the member's expression for it."))
    complete: bool = Field(default=False, description="A key member holding every key the composite has.")
    from_: str | None = Field(default=None, alias="from", description="A base member's parent; defaults to the base.")
    type: str | None = Field(default=None, description="A base member's join: left (default) or inner.")
    cardinality: RelationshipCardinality | None = None
    trusted: bool | None = None
    fields: list[str] | None = Field(default=None, description="Exposed fields: names, '*', '!name'; default ['*'].")
    metrics: list[str] | None = Field(default=None, description="Exposed metrics: names, '*', '!name'; default ['*'].")
    flatten: bool | Flatten = Field(default=False, description="Also name each exposed item on the composite.")

    @property
    def name(self) -> str:
        """The member's alias, else its dataset's name."""
        return self.alias or self.dataset or ""

    @property
    def prefix(self) -> str | None:
        """The prefix its flattened names take; ``None`` when it flattens nothing."""
        if isinstance(self.flatten, Flatten):
            return self.flatten.prefix
        return "" if self.flatten else None


class CompositeBase(DatasetPart):
    """A ``base`` composite's base member: its rows are the composite's."""

    dataset: str
    alias: str | None = None
    fields: list[str] | None = None
    metrics: list[str] | None = None
    flatten: bool | Flatten = False


_ROW_DEFINITIONS = ("key", "shared", "base", "relation")


class CompositeDefinition(DatasetPart):
    """A composite dataset's members and its one row definition: ``key``, ``shared``, ``base`` or ``relation``."""

    _PARTS: ClassVar[dict[str, type[DatasetPart]]] = {"members": CompositeMember, "shared": SharedRelationship}

    members: list[CompositeMember] = Field(description="The datasets the composite reads.")
    key: list[str] | None = Field(default=None, description="Key parts: the composite's rows are their tuples.")
    shared: list[SharedRelationship] | None = Field(default=None, description="Its members' rows, stacked.")
    base: str | CompositeBase | None = Field(default=None, description="The base member, whose rows it has.")
    relation: Annotated[Any, BeforeValidator(_coerce_relation)] = Field(
        default=None, description="A joined relation, whose rows it has.")

    @model_validator(mode="before")
    @classmethod
    def _has_members(cls, data: Any) -> Any:
        if isinstance(data, dict) and "members" not in data:
            raise ValueError("A composite takes 'members': the datasets it reads.")
        return data

    @model_validator(mode="after")
    def _one_row_definition(self) -> "CompositeDefinition":
        given = [k for k in _ROW_DEFINITIONS if getattr(self, k) is not None]
        if len(given) != 1:
            named = ", ".join(f"'{k}'" for k in (given or _ROW_DEFINITIONS))
            raise ValueError(f"A composite takes exactly one of 'key', 'shared', 'base' and 'relation'; got "
                             f"{'none of ' if not given else ''}{named}.")
        return self

    @property
    def row_definition(self) -> str:
        return next(k for k in _ROW_DEFINITIONS if getattr(self, k) is not None)

    @property
    def base_member(self) -> CompositeBase | None:
        """The base member of a ``base`` composite."""
        return CompositeBase(dataset=self.base) if isinstance(self.base, str) else self.base

    @property
    def time(self) -> SharedRelationship | None:
        """The shared relationship marked ``time``, when exactly one is."""
        marked = [s for s in self.shared or [] if s.time]
        return marked[0] if len(marked) == 1 else None


class DatasetDocumentIndex(BaseModel):
    """The fields of a dataset whose rows are documents holding each document's content, title, link and id."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    content: str
    title: str
    url: str
    id: str | None = None


class SlayerDataset(DatasetPart):
    _PARTS: ClassVar[dict[str, type[DatasetPart]]] = {
        "fields": DatasetField, "metrics": DatasetMetric, "relationships": DatasetRelationship,
        "aggregations": Aggregation,
    }
    _OBJECTS: ClassVar[dict[str, type[DatasetPart]]] = {"composite": CompositeDefinition}
    version: int = CURRENT_VERSIONS["SlayerModel"]
    name: str
    source: str | None = Field(
        default=None,
        description=(
            "The table or query the dataset reads: a table name, as Ossie's identifier rule reads it (quote a part to "
            "read it exactly), or a SQL query. Exclusive with source_queries and composite."
        ),
    )
    # Kind of DB object a table ``source`` names; only auto-ingestion sets it. ``None`` = unknown.
    source_kind: Optional[ObjectKind] = None
    source_queries: Annotated[_SourceQueries, BeforeValidator(_coerce_source_queries)] = None
    source_statement: str | None = Field(
        default=None,
        description="The SLayer SQL statement source_queries was saved from, as written; saved alone, its stages.")
    composite: CompositeDefinition | None = Field(
        default=None, description="The member datasets it is composed of, and its rows. Exclusive with source.")
    primary_key: list[str] = Field(
        default_factory=list,
        description="The fields whose values identify each row, in order; empty: no primary key.")
    unique_keys: list[list[str]] = Field(
        default_factory=list,
        description="Further sets of fields unique on each row, each of one field or several.")
    range_keys: list[RangeKey] = Field(
        default_factory=list,
        description=("Ranges disjoint per key: each entry's key fields, start and end fields (a NULL end reads as the "
                     "greatest value), end_inclusive and contiguous."))
    ai_context: AiContext = Field(default=None, description=_AI_CONTEXT_DOC, json_schema_extra=ai_context_schema)
    nonportable_extensions: Extensions = Field(default=None, description=_EXTENSIONS_DOC)
    query_variables: dict[str, Any] = Field(default_factory=dict)
    data_source: str = ""
    fields: list[DatasetField] = Field(default_factory=list)
    metrics: list[DatasetMetric] = Field(default_factory=list)
    aggregations: list[Aggregation] = Field(default_factory=list)

    _deprecated_inputs: tuple[DeprecatedInputWarning, ...] = PrivateAttr(default=())
    _unknown_stored_keys: UnknownStoredKeyWarning | None = PrivateAttr(default=None)
    #: Runtime only, never stored: a composite's private reading of a member.
    _private_reading: bool = PrivateAttr(default=False)

    @property
    def private_reading(self) -> bool:
        """Whether this is a composite's private reading of a member, reached only through that composite."""
        return self._private_reading

    def as_private_reading(self) -> "SlayerDataset":
        """A copy of this dataset marked as a composite's private reading."""
        out = self.model_copy()
        out._private_reading = True
        return out

    def __eq__(self, other: object) -> bool:
        """Equal whatever pre-2.0 spellings either was read from."""
        if not isinstance(other, BaseModel) or type(other) is not type(self):
            return NotImplemented
        return same_ignoring_deprecations(self, other)

    @model_validator(mode="wrap")
    @classmethod
    def _name_nested_migrations(cls, data: Any, handler: ModelWrapValidatorHandler["SlayerDataset"]) -> "SlayerDataset":
        is_dict = isinstance(data, dict)
        name = data.get("name") if is_dict else None
        table: str | None = None
        given = copy.deepcopy(data) if is_dict and vocabulary.carries_slayer_entry(data) else None
        explicit = frozenset(k for k in ("primary_key", "unique_keys") if is_dict and data.get(k))
        with migrating_document(name, stored=is_dict and "version" in data):
            stored = in_stored_document()
            with converted_document(stored=stored) as (spellings, owned):
                if is_dict:
                    data, table = cls._converted_input(data, spellings, stored=stored, explicit=explicit)
                dataset = handler(data)
                if is_dict:
                    dataset._deprecated_inputs = spellings.report()
                dataset._keep_input_state(table=table, given=None if stored else given, spellings=spellings,
                                          owned=owned)
        return dataset

    @classmethod
    def _converted_input(cls, data: dict[str, Any], spellings: Spellings, *, stored: bool,
                         explicit: frozenset[str]) -> tuple[dict[str, Any], str | None]:
        """``data`` in the current keys, with the SLayer table name it gave, if any. Fresh input converts before
        migrating (a v1 shape migrates in the new keys), stored after."""
        name = data.get("name")
        table: str | None = None
        if not stored:
            table = vocabulary.held_table(data)
            data = vocabulary.dataset(data, spellings)
        data = _migrate_schema(entity="SlayerModel", data=data)
        table = table or vocabulary.held_table(data)
        data = cls.known_keys(vocabulary.dataset(data, spellings), spellings,
                              dataset=name if isinstance(name, str) else None)
        return _taken_key_flags(data, spellings, explicit=explicit), table

    def _keep_input_state(self, *, table: str | None, given: dict[str, Any] | None, spellings: Spellings,
                          owned: bool) -> None:
        if table is not None and self.source is not None and table.strip() == self.source:
            self._table = table.strip()
        if given is not None:
            self._given = given
        if owned and spellings.dropped:
            unknown = UnknownStoredKeyWarning(dataset=self.name, paths=list(dict.fromkeys(spellings.dropped)))
            self._unknown_stored_keys = unknown
            warnings.warn(SlayerUnknownStoredKeyWarning(unknown), stacklevel=3)

    @property
    def unknown_stored_keys(self) -> UnknownStoredKeyWarning | None:
        """The keys this stored dataset carried that SLayer does not read, dropped on load."""
        return self._unknown_stored_keys

    @property
    def deprecated_inputs(self) -> tuple[DeprecatedInputWarning, ...]:
        """Deprecations of the pre-2.0 spellings converted while building this dataset, nested parts included."""
        return self._deprecated_inputs

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        return check_name(v, label="Dataset name")

    @field_validator("ai_context", mode="before")
    @classmethod
    def _check_ai_context(cls, v: Any, info: ValidationInfo) -> Any:
        return _ai_context_input(v, info, kind="Dataset")

    @field_validator("data_source")
    @classmethod
    def _validate_data_source_format(cls, v: str) -> str:
        # Format-only checks; emptiness is enforced below so query-backed datasets
        # can be constructed before their cache populator fills data_source.
        if not v:
            return v
        if v.strip() != v:
            raise ValueError(
                f"Dataset 'data_source' must not have leading/trailing "
                f"whitespace; got {v!r}."
            )
        label = "Dataset 'data_source'"
        _NO_NUL.check(name=v, context=label)
        _NO_FWD_SLASH.check(name=v, context=label)
        _NO_BACK_SLASH.check(name=v, context=label)
        _NO_DOT.check(name=v, context=label)
        _NO_COLON.check(name=v, context=label)
        return v

    @model_validator(mode="after")
    def _require_data_source_unless_query_backed(self) -> "SlayerDataset":
        # Table-backed datasets need data_source up front (storage key); query-backed
        # ones may start empty — the engine fills it in before persisting.
        if not self.data_source.strip() and not self.source_queries:
            raise ValueError(
                f"Dataset '{self.name}': 'data_source' must be a non-empty "
                f"string. Set it to the name of the DatasourceConfig the "
                f"dataset belongs to."
            )
        return self
    relationships: list[DatasetRelationship] = Field(default_factory=list)
    enforced_keys: list[list[str]] = Field(
        default_factory=list, description="Declared key sets the database enforces as unique (set by ingestion).")
    enforced_not_null: list[str] = Field(
        default_factory=list,
        description="Unique-key members whose columns the database enforces as NOT NULL (set by ingestion).")
    filters: list[str] = Field(default_factory=list)  # Dataset-level filters (always applied)
    default_time_dimension: str | None = None
    description: str | None = None
    hidden: bool = False
    # Callers sharing a tag may read the dataset; empty = public.
    access_tags: list[str] = Field(default_factory=list)
    meta: dict[str, Any] | None = None
    #: Stored in the dataset's ``SLAYER`` entry only; no surface reads or shows it.
    document_index: SkipJsonSchema[DatasetDocumentIndex | None] = Field(default=None, exclude=True)
    # In-memory breadcrumb for virtual stage datasets; ``exclude=True`` keeps it unpersisted.
    source_dataset_origin: SourceDatasetOrigin | None = Field(default=None, exclude=True)
    #: Runtime only: the semantic-model document declaring this dataset (``None`` for a standalone dataset).
    semantic_model: str | None = Field(default=None, exclude=True)
    #: Runtime only: why a ``SLAYER`` extension entry of its document was not applied on load.
    extension_notes: list[ExtensionNote] = Field(default_factory=list, exclude=True)
    # Runtime-only (never persisted): a query stage's user spelling in relationship paths.
    # Runtime-only: a document dataset as it was read, the base a save merges its changes from.
    _read_as: "SlayerDataset | None" = PrivateAttr(default=None)  # NOSONAR(S5890) — pydantic PrivateAttr descriptor
    #: The version each stored stage was written at, when read from a document's ``SLAYER`` entry.
    _stage_versions: tuple[int | None, ...] = PrivateAttr(default=())  # NOSONAR(S5890) — pydantic PrivateAttr
    _spelling: str | None = PrivateAttr(default=None)  # NOSONAR(S5890) — pydantic PrivateAttr descriptor; the attribute holds str | None
    # Runtime-only: this dataset is the P factor of a ``time_spine × P`` population.
    _population_spine: bool = PrivateAttr(default=False)
    # Runtime-only: datasets no relationship path reaches that this query frame's population names.
    _unrelated: frozenset[str] = PrivateAttr(default=frozenset())
    # Runtime-only: a list child's ``(parent dataset, list field)``.
    _list_of: tuple[str, str] | None = PrivateAttr(default=None)
    # Runtime-only: the list children built from this dataset (``relationship_walker.list_child``).
    _list_children: dict[tuple[str, str | None, str, DataType | None, str], "SlayerDataset"] = PrivateAttr(
        default_factory=dict)
    # Runtime-only: the field and metric names a query extension added.
    _query_local: frozenset[str] = PrivateAttr(default=frozenset())
    # Runtime-only: a stage's dataset whose rows restrict its population.
    _restricts_rows: bool = PrivateAttr(default=False)
    # Runtime-only: a joined population's aliases (each its edge to that alias's rows) and their columns.
    _joined_columns: dict[str, JoinedColumns] = PrivateAttr(default_factory=dict)
    # Runtime-only: a joined population's joint rows, each alias set's dataset by its aliases.
    _joint_rows: dict[frozenset[str], str] = PrivateAttr(default_factory=dict)
    # Runtime-only: which aliases' rows a joined population's joins may repeat.
    _repetition: RowRepetition | None = PrivateAttr(default=None)
    # Runtime-only: each column of a stage that reads rows a join may have repeated.
    _repeated_rows: dict[str, RepeatedRows] = PrivateAttr(default_factory=dict)
    # Runtime-only: a raw-row stage's carried aliases (each its edge), their rows, and each one's identity column and
    # ``(column, field)`` pairs.
    _carried_aliases: tuple[str, ...] = PrivateAttr(default=())
    _carried_rows: tuple["SlayerDataset", ...] = PrivateAttr(default=())
    _carried_fields: dict[str, tuple[str, tuple[tuple[str, str], ...]]] = PrivateAttr(default_factory=dict)
    # Runtime-only: the metrics a raw-row stage carries, and a restricted one's column marking its rows.
    _carried_metrics: frozenset[str] = PrivateAttr(default=frozenset())
    _presence: str | None = PrivateAttr(default=None)
    # Runtime-only: the columns a stage carries that its relation does not show.
    _carried_columns: frozenset[str] = PrivateAttr(default=frozenset())
    # Runtime-only: a raw-row stage's carried metrics a field of the same name shadows.
    _shadowed_metrics: frozenset[str] = PrivateAttr(default=frozenset())
    # Runtime-only: one alias's rows of a joined population: their identity field.
    _alias_key: str | None = PrivateAttr(default=None)
    # Runtime-only: key sets unique by construction (a stage's grain, a per-query row number).
    _constructed_keys: tuple[tuple[str, ...], ...] = PrivateAttr(default=())
    # Runtime-only: a raw-row stage's derived keys, each a cell key, with whether it is trusted.
    _derived_keys: tuple[tuple[tuple[str, ...], bool], ...] = PrivateAttr(default=())
    # Runtime-only: what a raw-row stage's keys rest on, to name what stops a key a later stage reads through it.
    _key_basis: "KeyBasis | None" = PrivateAttr(default=None)
    _singleton: bool = PrivateAttr(default=False)
    # Runtime-only: why the dataset's ``source`` query or ``filters`` could not bind; reading its rows raises it.
    _binding_error: VariableError | None = PrivateAttr(default=None)
    # Runtime-only: ``source`` came from the deprecated ``sql_table``, a SLayer table name, until a save spells it for
    # the datasource's dialect.
    _table: str | None = PrivateAttr(default=None)
    # Runtime-only: the input as given when it carries a ``SLAYER`` entry, read at save as a document load reads it.
    _given: dict[str, Any] | None = PrivateAttr(default=None)
    # Runtime-only: the dialect of the datasource a load read this dataset from; its default reading.
    _reader: SqlDialect | None = PrivateAttr(default=None)

    @property
    def binding_error(self) -> VariableError | None:
        """Why the ``sql`` or ``filters`` could not bind (kept as templates), else ``None``."""
        return self._binding_error

    def with_binding_error(self, error: VariableError | None) -> "SlayerDataset":
        """A copy recording ``error`` as its ``binding_error``."""
        out = self.model_copy()
        out._binding_error = error
        return out

    @property
    def stage_versions(self) -> tuple[int | None, ...]:
        return self._stage_versions

    def with_stage_versions(self, versions: tuple[int | None, ...]) -> "SlayerDataset":
        """This dataset recording the version each of its stored stages was written at."""
        out = self.model_copy()
        out._stage_versions = versions
        return out

    @property
    def constructed_keys(self) -> list[list[str]]:
        return [list(k) for k in self._constructed_keys]

    @property
    def singleton(self) -> bool:
        """At most one row by construction: a stage that aggregates with no dimensions."""
        return self._singleton

    def as_singleton(self) -> "SlayerDataset":
        """A copy marked ``singleton``."""
        out = self.model_copy()
        out._singleton = True
        return out

    def with_constructed_keys(self, keys: Sequence[Sequence[str]]) -> "SlayerDataset":
        """A copy whose ``keys`` are unique by construction (trusted, never refuted by data)."""
        out = self.model_copy()
        out._constructed_keys = tuple(tuple(k) for k in keys if k)
        return out

    @property
    def derived_keys(self) -> list[list[str]]:
        """A raw-row stage's derived keys: cell keys NULL counts as one value in."""
        return [list(k) for k, _ in self._derived_keys]

    def with_derived_keys(self, keys: Sequence[tuple[Sequence[str], bool]], *,
                          basis: "KeyBasis | None" = None) -> "SlayerDataset":
        """A copy whose derived ``keys`` are ``(fields, trusted)``, resting on ``basis``."""
        out = self.model_copy()
        out._derived_keys = tuple((tuple(k), trusted) for k, trusted in keys if k)
        out._key_basis = basis
        return out

    @property
    def key_basis(self) -> "KeyBasis | None":
        """What a raw-row stage's keys rest on; ``None`` for any other dataset."""
        return self._key_basis

    @property
    def trusted_keys(self) -> list[list[str]]:
        """The key sets a hop may be lowered on: enforced, unique by construction, or derived and trusted."""
        return [*(list(k) for k in self.enforced_keys), *self.constructed_keys,
                *(list(k) for k, trusted in self._derived_keys if trusted)]

    @field_validator("filters")
    @classmethod
    def _validate_filter_predicates(cls, v: list[str]) -> list[str]:
        """Validate each dataset filter as a SQL-mode predicate at construction time."""
        for f in v:
            parse_sql_predicate(f)
        return v

    @model_validator(mode="after")
    def _qualify_sql_sibling_aliases(self) -> "SlayerDataset":
        """A bare ``sql`` alias of a sibling that reads more than its own column reads that sibling by path."""
        expanding = {c.name for c in self.fields if c.needs_expansion}
        for i, c in enumerate(self.fields):
            target = unquoted_identifier(c.expression) if c.from_sql and isinstance(c.expression, str) else None
            if target is not None and target != c.name and target in expanding:
                self.fields[i] = c.model_copy(update={"expression": qualified_reference(self.name, target)})
        return self

    @model_validator(mode="after")
    def _validate_field_metric_disjoint(self) -> "SlayerDataset":
        """Fields and metrics share one namespace (see ``_check_field_metric_namespace``)."""
        _check_field_metric_namespace(
            dataset_name=self.name, fields=self.fields, metrics=self.metrics
        )
        return self

    @model_validator(mode="after")
    def _validate_relationship_keys(self) -> "SlayerDataset":
        # An unexpanded query-backed dataset has no fields yet, a composite's keys are its own names: checked at save.
        if not self.awaits_fields and self.composite is None:
            _check_relationship_keys(dataset_name=self.name, fields=self.fields, relationships=self.relationships)
        return self

    def as_of_key(self, entry: RangeKey) -> bool:
        """Whether each of ``entry``'s end fields is by definition the next start of the same key, comparing what
        each name reads."""
        ends = [self.get_field(n) for n in entry.end_fields]
        starts = [self.get_field(n) for n in entry.start_fields]
        keys = [self.get_field(k) for k in entry.key]
        if len(ends) != len(starts) or any(f is None for f in (*ends, *starts, *keys)):
            return False
        order = [_field_read(s) for s in starts if s is not None]
        partition = [_field_read(k) for k in keys if k is not None]
        return all(is_as_of_end(expression=end.expression, start=start, order=order, key=partition,
                                reads=self._definition_read)
                   for end, start in zip(ends, order) if end is not None)

    def _definition_read(self, node: Any) -> Optional[tuple[str, str]]:
        """What a reference in one of this dataset's field definitions reads: a bare name its source column, a name
        qualified by the dataset that field."""
        parts, quoted = reference_of(node) or ((), False)
        if len(parts) == 1:
            return _source_read(parts[0], quoted=quoted)
        if len(parts) == 2 and parts[0] == self.name:
            field = self.get_field(parts[1])
            return _field_read(field) if field is not None else None
        return None

    @model_validator(mode="after")
    def _validate_list_element_types(self) -> "SlayerDataset":
        """A list field needs an ``element_type``; an sql-mode dataset's undeclared one is ``UNKNOWN``."""
        for i, c in enumerate(self.fields):
            if c.datatype is not DataType.ARRAY or c.element_type is not None:
                continue
            if self.source_query() is None:
                raise ValueError(f"DatasetField {c.name!r} is a list (type Array) and needs an element_type.")
            self.fields[i] = c.model_copy(update={"element_type": DataType.OPAQUE})
        return self

    def _awaits_type(self, field: DatasetField) -> bool:
        """Whether ``field`` may annotate an output column whose type this query-backed dataset's save generates: its
        expression the name, or it quoted as written or folded as a dialect folds it (the save reads its dialect)."""
        expression = field.expression
        if isinstance(expression, ExpressionObject):
            expression = None if expression.nonportable_dialects else expression.sql or None
        name = field.name
        spelled = expression in (name, *(quoted_name(n) for n in (name, name.upper(), name.lower())))
        return (bool(self.source_queries) and "datatype" not in field.model_fields_set and field.filter is None
                and field.sql is None and (field.expression is None or spelled))

    @model_validator(mode="after")
    def _validate_allowed_aggregations(self) -> "SlayerDataset":
        self.check_allowed_aggregations()
        return self

    def check_allowed_aggregations(self, *, deferring: bool = True) -> None:
        """Enforce that ``DatasetField.allowed_aggregations`` is a subset of the type/PK eligibility set;
        ``deferring``: skip a field whose type its save generates."""
        custom_agg_names = {a.name for a in self.aggregations}
        valid_names = BUILTIN_AGGREGATIONS | custom_agg_names
        checked = [c for c in self.fields if not (deferring and self._awaits_type(c))]
        for c in checked:
            if c.allowed_aggregations is None:
                continue
            if c.datatype is not None and c.datatype.is_opaque:
                db_type_note = f" (db_type={c.db_type!r})" if c.db_type else ""
                raise ValueError(
                    f"DatasetField '{c.name}'{db_type_note}: allowed_aggregations "
                    f"cannot be declared on a field of type {c.datatype} — "
                    f"aggregations are not supported for that type. Remove "
                    f"allowed_aggregations, or give the field an operable type."
                )
            if c.datatype is DataType.ARRAY and set(c.allowed_aggregations) - DEFAULT_AGGREGATIONS_BY_TYPE[DataType.ARRAY]:
                raise ValueError(
                    f"DatasetField '{c.name}' is a list: its only aggregations are 'count' and 'count_distinct', got "
                    f"allowed_aggregations "
                    f"{c.allowed_aggregations}. Aggregate its elements through '{c.name}.value' instead."
                )
            identifier = is_identifier(field=c, dataset=self)
            for agg_name in c.allowed_aggregations:
                _check_allowed_aggregation(
                    field=c, agg_name=agg_name, identifier=identifier,
                    custom_agg_names=custom_agg_names, valid_names=valid_names,
                )

    @model_validator(mode="after")
    def _validate_source_mode_exclusivity(self) -> "SlayerDataset":
        """Exactly one of source, source_queries and composite is populated."""
        if self.source_queries is not None and len(self.source_queries) == 0:
            raise ValueError(
                f"Dataset '{self.name}': source_queries cannot be an empty list. "
                f"Provide one or more stages, or omit the field entirely."
            )
        if self.source is not None and not self.source.strip():
            raise ValueError(f"Dataset '{self.name}': source must name a table or hold a query; got {self.source!r}.")
        if self.source_statement is not None and not self.source_queries:
            raise ValueError(f"Dataset '{self.name}': source_statement is the statement source_queries was saved from; "
                             "save the statement as source_queries, or give both.")
        modes = (("source", self.source), ("source_queries", self.source_queries), ("composite", self.composite))
        populated = [k for k, v in modes if v]
        if len(populated) != 1:
            raise DatasetSourceModeError(dataset=self.name, given=populated)
        return self

    @model_validator(mode="after")
    def _check_keys(self) -> "SlayerDataset":
        """Each key names declared fields (Ossie's name resolution), each once; members take their field's spelling."""
        if self.awaits_fields or self.composite is not None:
            return self
        names = [f.name for f in self.fields]
        primary = _key_members(self.primary_key, names=names, dataset=self.name, key="primary_key")
        unique = [_key_members(k, names=names, dataset=self.name, key=f"unique_keys[{i}]", empty=True)
                  for i, k in enumerate(self.unique_keys)]
        if primary != self.primary_key:
            object.__setattr__(self, "primary_key", primary)
        if unique != self.unique_keys:
            object.__setattr__(self, "unique_keys", unique)
        return self

    @model_validator(mode="after")
    def _own_fields(self) -> "SlayerDataset":
        """Each field reads its deprecated key flags from this dataset."""
        self._reown()
        return self

    def _reown(self) -> None:
        for f in self.__dict__.get("fields") or []:
            if isinstance(f, DatasetField):
                f._owner = _Owner(self)

    def _commit(self, candidate: AtomicAssignment) -> None:
        super()._commit(candidate)
        self._reown()

    def __deepcopy__(self, memo: dict[int, Any] | None = None) -> "SlayerDataset":
        out = super().__deepcopy__(memo)
        out._reown()
        return out

    def __setstate__(self, state: dict[Any, Any]) -> None:
        super().__setstate__(state)
        self._reown()

    def model_copy(self, *, update: Mapping[str, Any] | None = None, deep: bool = False) -> "SlayerDataset":
        out = super().model_copy(update=update, deep=deep)
        if update and "source" in update:
            out._table = None
        out._reown()
        return out

    # NOSONAR S3516 — Pydantic v2 @model_validator(mode="after") is required to
    # return ``self``; the rule's "always returns same value" warning doesn't
    # apply to validator methods.
    @model_validator(mode="after")
    def _validate_source_query_stages(self) -> "SlayerDataset":
        """Non-final stages must be named; all stage names must be unique."""
        if not self.source_queries:
            return self
        stages = self.source_queries
        if len(stages) > 1:
            for i, stage in enumerate(stages[:-1]):
                if not getattr(stage, "name", None):
                    raise ValueError(
                        f"Dataset '{self.name}': non-final stage at index {i} "
                        f"in source_queries must have a 'name'."
                    )
        seen: set = set()
        dupes: list[str] = []
        for stage in stages:
            n = getattr(stage, "name", None)
            if not n:
                continue
            if n in seen and n not in dupes:
                dupes.append(n)
            seen.add(n)
        if dupes:
            raise ValueError(
                f"Dataset '{self.name}': duplicate stage name(s) in "
                f"source_queries: {sorted(dupes)}."
            )
        return self

    @property
    def key_sets(self) -> list[list[str]]:
        """The dataset's keys: its primary key and each unique key."""
        return [*([list(self.primary_key)] if self.primary_key else []), *(list(k) for k in self.unique_keys)]

    @property
    def row_identity_key(self) -> list[str]:
        """The fields identifying a row: the primary key, else the first key unique by construction; empty if none."""
        if self.primary_key:
            return list(self.primary_key)
        return list(self._constructed_keys[0]) if self._constructed_keys else []

    @property
    def cell_keys(self) -> list[list[str]]:
        """The keys no cell holds two rows of: the primary key, each constructed key, each derived key, and each unique
        key whose members all have non-null evidence or which holds the whole primary key."""
        primary = set(self.primary_key)
        unique = [list(k) for k in self.unique_keys
                  if (primary and primary <= set(k)) or all(self.has_non_null_evidence(n) for n in k)]
        found = [*([list(self.primary_key)] if self.primary_key else []), *self.constructed_keys, *self.derived_keys,
                 *unique]
        return [list(k) for k in dict.fromkeys(tuple(k) for k in found)]

    def has_non_null_evidence(self, name: str) -> bool:
        """Field ``name`` declares ``not_null`` or is listed in ``enforced_not_null``."""
        field = self.get_field(name, exact=True)
        return name in self.enforced_not_null or (field is not None and field.not_null)

    @property
    def unheld_not_null(self) -> list[str]:
        """The ``enforced_not_null`` entries no unique key holds."""
        held = {n for k in self.unique_keys for n in k}
        return [n for n in self.enforced_not_null if n not in held]

    def _reads(self, dialect: SqlDialect | None) -> str | None:
        dialect = dialect or self._reader
        return dialect.sqlglot_name if dialect is not None else None

    def read_on(self, dialect: SqlDialect | None, *, table: str | None = None) -> "SlayerDataset":
        """This dataset reading its ``source`` on ``dialect`` (its datasource's) when no other is named, its table
        spelled ``table`` by SLayer's table-name rule."""
        self._reader = dialect
        if table is not None:
            self._table = table
        return self

    def source_table(self, dialect: SqlDialect | None = None) -> str | None:
        """The table a table-backed dataset reads, as SLayer's table-name rule spells it on ``dialect`` (default: its
        datasource's, once loaded); ``None`` for a query or stages."""
        if self._table is not None:
            return self._table
        dialect = dialect or self._reader
        if self.source is None or looks_like_query(self.source, read=self._reads(dialect)):
            return None
        if dialect is None:
            return slayer_spelling(self.source, read=self._reads(dialect))
        return slayer_spelling(self.source, read=self._reads(dialect), fold=dialect.unquoted_identifier,
                               plain=dialect.reads_unquoted)

    def source_query(self, dialect: SqlDialect | None = None) -> str | None:
        """The query a SQL-backed dataset reads; ``None`` for a table or stages."""
        if self._table is not None or self.source is None:
            return None
        return self.source.strip() if looks_like_query(self.source, read=self._reads(dialect)) else None

    def ossie_source(self, dialect: SqlDialect | None = None) -> str | None:
        """``source`` as Ossie's identifier rule reads it on ``dialect``: a table from ``sql_table`` spelled for it."""
        return ossie_spelling(self._table, read=self._reads(dialect)) if self._table is not None else self.source

    def assign_table(self, table: str) -> None:
        """Read SLayer table name ``table`` (a deprecated ``sql_table``'s reading) as the source, spelled for the
        datasource's dialect at save; clears ``source_queries`` and ``composite``."""
        self.assign(source=table.strip(), source_queries=None, source_statement=None, composite=None)
        self._table = vocabulary.held_table({"sql_table": table})

    @property
    def given_entity(self) -> dict[str, Any] | None:
        """This fresh dataset's input as given, when it carries a ``SLAYER`` entry (read at save)."""
        return self._given

    def with_source(self, source: str | None) -> "SlayerDataset":
        """A copy reading ``source`` (Ossie's spelling), unvalidated."""
        out = self.model_copy(update={"source": source})
        out._table = None
        return out

    @property
    def table_unspelled(self) -> bool:
        """Whether ``source`` is a SLayer table name (from ``sql_table``) a save spells for its dialect."""
        return self._table is not None

    def _before_assign(self, name: str) -> None:
        if name == "source":
            self._table = None

    def assign(self, **changes: Any) -> None:
        """``AtomicAssignment.assign``, taking the deprecated ``sql_table`` and ``sql``."""
        table = changes.pop("sql_table", None)
        if table is not None:
            attribute_used(self, old="sql_table", new="source")
            changes["source"] = table.strip()
        sql = changes.pop("sql", None)
        if sql is not None:
            attribute_used(self, old="sql", new="source")
            changes["source"] = vocabulary.query_source(sql)
        super().assign(**changes)
        if "source" in changes:
            self._table = vocabulary.held_table({"sql_table": table}) if table is not None else None

    @property
    @deprecated("sql_table is deprecated; use source", category=None)
    def sql_table(self) -> str | None:
        attribute_used(self, old="sql_table", new="source")
        return self.source_table()

    @sql_table.setter
    @deprecated("sql_table is deprecated; use source", category=None)
    def sql_table(self, value: str | None) -> None:
        attribute_used(self, old="sql_table", new="source")
        self.source = value.strip() if value is not None else None
        self._table = vocabulary.held_table({"sql_table": value}) if value is not None else None

    @property
    @deprecated("a dataset's sql is deprecated; use source", category=None)
    def sql(self) -> str | None:
        attribute_used(self, old="sql", new="source")
        return self.source_query()

    @sql.setter
    @deprecated("a dataset's sql is deprecated; use source", category=None)
    def sql(self, value: str | None) -> None:
        attribute_used(self, old="sql", new="source")
        self.source = vocabulary.query_source(value) if value is not None else None

    @property
    def explicit_spelling(self) -> str | None:
        """A query stage's user spelling in relationship paths, when it differs from ``name``."""
        return self._spelling

    @property
    def spelling(self) -> str:
        return self._spelling or self.name

    def with_spelling(self, spelling: str | None) -> "SlayerDataset":
        out = self.model_copy()
        out._spelling = spelling
        return out

    @property
    def restricts_rows(self) -> bool:
        """A stage's dataset whose rows restrict its population: reached datasets count only associated rows."""
        return self._restricts_rows

    def with_restricted_rows(self, restricts: bool) -> "SlayerDataset":
        out = self.model_copy()
        out._restricts_rows = restricts
        return out

    @property
    def joined_aliases(self) -> tuple[str, ...]:
        """A joined population's aliases (semantics Axiom 16); empty for any other dataset."""
        return tuple(self._joined_columns)

    @property
    def joined_columns(self) -> dict[str, JoinedColumns]:
        """A joined population's columns by alias; empty for any other dataset."""
        return self._joined_columns

    def with_joined_columns(self, columns: dict[str, JoinedColumns]) -> "SlayerDataset":
        out = self.model_copy()
        out._joined_columns = dict(columns)
        return out

    @property
    def repetition(self) -> RowRepetition | None:
        """A joined population's repetition rules; ``None`` for any other dataset."""
        return self._repetition

    def with_repetition(self, repetition: RowRepetition) -> "SlayerDataset":
        out = self.model_copy()
        out._repetition = repetition
        return out

    @property
    def repeated_rows(self) -> dict[str, RepeatedRows]:
        """A stage's columns reading rows a join may have repeated, by column."""
        return self._repeated_rows

    def with_repeated_rows(self, repeated: dict[str, RepeatedRows]) -> "SlayerDataset":
        out = self.model_copy()
        out._repeated_rows = dict(repeated)
        return out

    @property
    def joint_members(self) -> tuple[str, ...]:
        """The aliases whose joint rows this dataset is, holding their fields as its own; empty for any other."""
        return self.joined_aliases if self._alias_key is not None else ()

    @property
    def joint_rows(self) -> dict[frozenset[str], str]:
        """A joined population's joint rows: the dataset of each set of two or more aliases, by those aliases."""
        return self._joint_rows

    def with_joint_rows(self, joints: dict[frozenset[str], str]) -> "SlayerDataset":
        out = self.model_copy()
        out._joint_rows = dict(joints)
        return out

    @property
    def carried_aliases(self) -> tuple[str, ...]:
        """A raw-row stage's aliases of a joined population it reads, each an edge to that alias's rows."""
        return self._carried_aliases

    @property
    def carried_rows(self) -> tuple["SlayerDataset", ...]:
        """The rows of each carried alias, read beside this dataset."""
        return self._carried_rows

    @property
    def all_carried_rows(self) -> tuple["SlayerDataset", ...]:
        """``carried_rows``, and the rows those carry in turn."""
        out: dict[str, SlayerDataset] = {}
        frontier = list(self._carried_rows)
        while frontier:
            rows = frontier.pop(0)
            if rows.name not in out:
                out[rows.name] = rows
                frontier.extend(rows.carried_rows)
        return tuple(out.values())

    @property
    def shadowed_metrics(self) -> frozenset[str]:
        """Carried metric names a field of this stage shadows: refused when read."""
        return self._shadowed_metrics

    @property
    def alias_key(self) -> str | None:
        """The identity field of one alias's rows of a joined population; ``None`` for any other dataset."""
        return self._alias_key

    def with_alias_key(self, key: str) -> "SlayerDataset":
        out = self.model_copy()
        out._alias_key = key
        return out

    @property
    def carried_fields(self) -> dict[str, tuple[str, tuple[tuple[str, str], ...]]]:
        """Each carried alias's identity field and ``(stage field, field)`` pairs."""
        return self._carried_fields

    def with_carried(self, *, aliases: tuple[str, ...], rows: tuple["SlayerDataset", ...],
                     fields: dict[str, tuple[str, tuple[tuple[str, str], ...]]],
                     shadowed: frozenset[str], metrics: frozenset[str] = frozenset(),
                     presence: str | None = None, columns: frozenset[str] = frozenset()) -> "SlayerDataset":
        out = self.model_copy()
        out._carried_aliases, out._carried_rows, out._shadowed_metrics = aliases, rows, shadowed
        out._carried_fields, out._carried_metrics, out._presence = fields, metrics, presence
        out._carried_columns = columns
        return out

    @property
    def carried_columns(self) -> frozenset[str]:
        """The columns this stage carries that its relation does not show."""
        return self._carried_columns

    @property
    def presence(self) -> str | None:
        """A restricted raw-row stage's column marking its rows; ``None`` for any other dataset."""
        return self._presence

    def counts_present_rows(self, metric: str) -> bool:
        """Whether ``metric``, carried from this restricted stage's population, counts only its rows' associates."""
        return self._presence is not None and metric in self._carried_metrics

    @property
    def population_spine(self) -> bool:
        """This dataset is the P factor of a spine population (its spine hop is the product)."""
        return self._population_spine

    def as_population_factor(self, factor: bool = True) -> "SlayerDataset":
        out = self.model_copy()
        out._population_spine = factor
        return out

    @property
    def unrelated_datasets(self) -> frozenset[str]:
        """Names of the datasets this query frame's population meets only as a product."""
        return self._unrelated

    def with_unrelated(self, names: frozenset[str]) -> "SlayerDataset":
        out = self.model_copy()
        out._unrelated = names
        return out

    @property
    def query_local_names(self) -> frozenset[str]:
        """The field and metric names a query extension added to this dataset."""
        return self._query_local

    def with_query_local(self, names: frozenset[str]) -> "SlayerDataset":
        out = self.model_copy()
        out._query_local = names
        return out

    @property
    def extended(self) -> bool:
        """Whether a query extension added anything to this dataset."""
        return bool(self._query_local) or any(j.query_local or j.aliases for j in self.relationships)

    def definition_view(self) -> "SlayerDataset":
        """This dataset as stored definitions see it: without anything a query extension added."""
        if not self.extended:
            return self
        local = self._query_local
        out = self.model_copy(update={
            "fields": [c for c in self.fields if c.name not in local],
            "metrics": [m for m in self.metrics if m.name not in local],
            "relationships": [j.with_aliases(()) if j.aliases else j for j in self.relationships if not j.query_local],
        })
        out._query_local = frozenset()
        return out

    @property
    def list_of(self) -> tuple[str, str] | None:
        """``(parent dataset, list field)`` when this is a list field's element child (semantics Axiom 3.2)."""
        return self._list_of

    def list_fields(self) -> list[DatasetField]:
        """The list fields whose elements are reachable as a child (opaque elements excluded)."""
        return [c for c in self.fields if c.datatype is DataType.ARRAY and not (c.element_type or DataType.OPAQUE).is_opaque]

    @property
    def awaits_fields(self) -> bool:
        """Query-backed, holding no typed output column yet."""
        return bool(self.source_queries) and not any(_typed_column(f) for f in self.output_columns)

    @property
    def output_columns(self) -> list[DatasetField]:
        """A query-backed dataset's output columns: its fields with no expression and no ``filter``."""
        return [f for f in self.fields if not _derived(f)] if self.source_queries else []

    @property
    def generated_columns(self) -> list[DatasetField]:
        """A query-backed dataset's output columns carrying no authored attribute."""
        return [f for f in self.output_columns if not authored(f)]

    @property
    def annotated_columns(self) -> list[DatasetField]:
        """A query-backed dataset's output columns carrying an authored attribute."""
        return [f for f in self.output_columns if authored(f)]

    @property
    def declared_fields(self) -> list[DatasetField]:
        """A query-backed dataset's derived fields: its fields carrying an expression or a ``filter``."""
        return [f for f in self.fields if _derived(f)] if self.source_queries else []

    @property
    def own_fields(self) -> list[DatasetField]:
        """What a save of a query-backed dataset is given back: its derived fields, and each annotation as what its
        author set."""
        return [f if _derived(f) else DatasetField.model_validate({"name": f.name, **authored(f)})
                for f in self.fields if _derived(f) or authored(f)] if self.source_queries else []

    @property
    def effective_default_time_dimension(self) -> str | None:
        """The declared ``default_time_dimension``, else the dataset's only axis candidate."""
        if self.default_time_dimension:
            return self.default_time_dimension
        return memoised(("only_axis_candidate", id(self)), holds=(self,), build=self._only_axis_candidate)

    def _only_axis_candidate(self) -> str | None:
        candidates = [c.name for c in self.fields if c.axis_candidate]
        return candidates[0] if len(candidates) == 1 else None

    @property
    def listed_fields(self) -> list[DatasetField]:
        """The fields every listing shows (``listed``)."""
        return [f for f in self.fields if listed(f)]

    @property
    def listed_metrics(self) -> list[DatasetMetric]:
        """The metrics every listing shows (``listed``)."""
        return [m for m in self.metrics if listed(m)]

    def get_field(self, name: str, *, quoted: bool = False, exact: bool = False) -> DatasetField | None:
        """The field ``name`` reaches (``slayer.core.names.match_name``)."""
        found = match_name(name=name, declared=[c.name for c in self.fields], quoted=quoted, exact=exact)
        return None if found is None else next(c for c in self.fields if c.name == found)

    def get_metric(self, name: str, *, quoted: bool = False, exact: bool = False) -> DatasetMetric | None:
        """The saved metric ``name`` reaches (``slayer.core.names.match_name``)."""
        found = match_name(name=name, declared=[m.name for m in self.metrics if m.name], quoted=quoted, exact=exact)
        return None if found is None else next(m for m in self.metrics if m.name == found)

    def get_aggregation(self, name: str, *, quoted: bool = False) -> Aggregation | None:
        """The aggregation ``name`` reaches (``slayer.core.names.match_name``)."""
        found = match_name(name=name, declared=[a.name for a in self.aggregations], quoted=quoted)
        return None if found is None else next(a for a in self.aggregations if a.name == found)

    @method_twin("get_field")
    @deprecated("get_column is deprecated; use get_field", category=None)
    def get_column(self, name: str, *, quoted: bool = False) -> DatasetField | None: ...

    @method_twin("get_metric")
    @deprecated("get_measure is deprecated; use get_metric", category=None)
    def get_measure(self, name: str, *, quoted: bool = False) -> DatasetMetric | None: ...

    @method_twin("list_fields")
    @deprecated("list_columns is deprecated; use list_fields", category=None)
    def list_columns(self) -> list[DatasetField]: ...

    @property
    @deprecated("columns is deprecated; use fields", category=None)
    def columns(self) -> list[DatasetField]:
        attribute_used(self, old="columns", new="fields")
        return self.fields

    @columns.setter
    @deprecated("columns is deprecated; use fields", category=None)
    def columns(self, value: list[DatasetField]) -> None:
        attribute_used(self, old="columns", new="fields")
        self.fields = value

    @property
    @deprecated("measures is deprecated; use metrics", category=None)
    def measures(self) -> list[DatasetMetric]:
        attribute_used(self, old="measures", new="metrics")
        return self.metrics

    @measures.setter
    @deprecated("measures is deprecated; use metrics", category=None)
    def measures(self, value: list[DatasetMetric]) -> None:
        attribute_used(self, old="measures", new="metrics")
        self.metrics = value

    @property
    @deprecated("joins is deprecated; use relationships", category=None)
    def joins(self) -> list[DatasetRelationship]:
        attribute_used(self, old="joins", new="relationships")
        return self.relationships

    @joins.setter
    @deprecated("joins is deprecated; use relationships", category=None)
    def joins(self, value: list[DatasetRelationship]) -> None:
        attribute_used(self, old="joins", new="relationships")
        self.relationships = value

    @property
    @deprecated("source_model_origin is deprecated; use source_dataset_origin", category=None)
    def source_model_origin(self) -> SourceDatasetOrigin | None:
        attribute_used(self, old="source_model_origin", new="source_dataset_origin")
        return self.source_dataset_origin

    @source_model_origin.setter
    @deprecated("source_model_origin is deprecated; use source_dataset_origin", category=None)
    def source_model_origin(self, value: SourceDatasetOrigin | None) -> None:
        attribute_used(self, old="source_model_origin", new="source_dataset_origin")
        self.source_dataset_origin = value

    @property
    @deprecated("awaits_columns is deprecated; use awaits_fields", category=None)
    def awaits_columns(self) -> bool:
        attribute_used(self, old="awaits_columns", new="awaits_fields")
        return self.awaits_fields


class DatasourceConfig(AtomicAssignment):
    model_config = ConfigDict(validate_assignment=True)

    version: int = CURRENT_VERSIONS["DatasourceConfig"]
    name: str
    type: str | None = None
    host: str | None = None
    port: int | None = None
    database: str | None = None
    username: str | None = None
    password: str | None = Field(default=None, repr=False)
    connection_string: str | None = None
    schema_name: str | None = None
    # Unlike ``schema_name`` (upstream physical schema), this is the schema the
    # Postgres facade advertises this datasource's datasets under; ``None`` => "public".
    postgres_schema: str | None = None
    description: str | None = None
    # Snowflake-specific. ``connection_name`` is the primary auth path (creds from
    # connections.toml); inline fields + ``warehouse``/``role`` are the secondary path.
    connection_name: str | None = None
    warehouse: str | None = None
    role: str | None = None
    # BigQuery-specific. A service-account key file as JSON; when set, the engine
    # authenticates against it, else falls back to Application Default Credentials.
    credentials_json: str | None = Field(default=None, repr=False)
    # BigQuery-specific. A per-end-user OAuth authorized-user grant as JSON;
    # mutually exclusive with ``credentials_json`` (which carries a service account).
    oauth_credentials_json: str | None = Field(default=None, repr=False)
    # Postgres-specific: reached through a transaction-mode pooler (e.g. PgBouncer), so session state is never set.
    transaction_pooler: bool = False
    # Read by the types whose dialect declares them (``connection_fields``); unset by default.
    catalog: str | None = None
    http_path: str | None = None
    client_id: str | None = None
    client_secret: str | None = Field(default=None, repr=False)
    service_name: str | None = None
    sid: str | None = None
    tls: bool | None = None
    ca_certificate: str | None = Field(default=None, repr=False, description="PEM text of the CA to verify TLS against.")
    region: str | None = None
    s3_staging_dir: str | None = None
    workgroup: str | None = None
    transport: str | None = None
    auth_mechanism: str | None = None
    connect_timeout: float | None = Field(default=None, description="Seconds a connection may take to establish.")
    granularities: list[CustomGranularity] = Field(
        default_factory=list,
        description=(
            "Custom time granularities: {name, base, multiple, origin}, buckets starting "
            "at origin + k × multiple × base; usable wherever a built-in granularity is."
        ),
    )
    time_zone: str | None = Field(
        default=None,
        description="The IANA zone its datasets' DateTime columns are stored in, unless a field declares its own.",
    )

    #: The fields holding secrets: a display masks each unless its whole value is one ``${NAME}`` reference.
    SECRET_FIELDS: ClassVar[tuple[str, ...]] = (
        "password", "connection_string", "credentials_json", "oauth_credentials_json", "client_secret",
        "ca_certificate",
    )
    #: The text fields ``resolve_env_vars`` leaves as stored.
    _UNRESOLVED_FIELDS: ClassVar[frozenset[str]] = frozenset({"name", "type", "description"})

    # The variables resolution substituted; a datasource carrying any is refused on save.
    _resolved_references: frozenset[str] = PrivateAttr(default=frozenset())
    # A pinned copy's first reading of the environment, keyed by the settings it was read for.
    _pins_reading: bool = PrivateAttr(default=False)
    _pinned_reading: "tuple[dict[str, Any], DatasourceConfig] | None" = PrivateAttr(default=None)

    @field_validator("time_zone")
    @classmethod
    def _validate_time_zone(cls, v: str | None) -> str | None:
        return check_zone(v, owner="a datasource")

    @model_validator(mode="before")
    @classmethod
    def _apply_schema_migrations_and_aliases(cls, data: Any) -> Any:
        data = _migrate_schema(entity="DatasourceConfig", data=data)
        if isinstance(data, dict) and "user" in data and "username" not in data:
            data["username"] = data.pop("user")
            stored_input_rewritten()
        return data

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        # Leading segment of every canonical-id and a YAML storage path component;
        # substring rules shared with ``SlayerDataset.data_source``. ``__`` is allowed.
        label = "Datasource 'name'"
        _require_non_empty_trimmed(v=v, context=label)
        _NO_NUL.check(name=v, context=label)
        _NO_FWD_SLASH.check(name=v, context=label)
        _NO_BACK_SLASH.check(name=v, context=label)
        _NO_DOT.check(name=v, context=label)
        _NO_COLON.check(name=v, context=label)
        return v

    @field_validator("name", "type")
    @classmethod
    def _refuse_reference(cls, v: str | None, info: ValidationInfo) -> str | None:
        if holds_reference(v):
            raise ValueError(f"Datasource {info.field_name!r} cannot hold a ${{…}} environment reference")
        return v

    @field_validator("postgres_schema")
    @classmethod
    def _validate_postgres_schema(cls, v: str | None) -> str | None:
        # Must be a lowercase unquoted Postgres identifier (avoids quoting ambiguity).
        if v is None:
            return v
        _require_non_empty_trimmed(v=v, context="Datasource 'postgres_schema'")
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", v):
            raise ValueError(
                f"Datasource 'postgres_schema' must be a lowercase Postgres "
                f"identifier matching [a-z_][a-z0-9_]*, got {v!r}"
            )
        return v

    def check_granularities(self) -> None:
        """Raise ``GranularityDefinitionError`` for the first entry breaking a save-time rule."""
        reserved = reserved_granularity_names()
        seen: set[str] = set()
        formers: set[str] = set()
        for g in self.granularities:
            rule = definition_error(g, reserved=reserved)
            if rule is None and granularity_key(g.name) in seen:
                rule = "the name duplicates another entry (names compare case-insensitively)"
            if rule is None and g.renamed_from is not None and granularity_key(g.renamed_from) in formers:
                rule = f"renamed_from {g.renamed_from!r} duplicates another entry's (compared case-insensitively)"
            if rule is not None:
                raise GranularityDefinitionError(name=g.name, rule=rule)
            seen.add(granularity_key(g.name))
            if g.renamed_from is not None:
                formers.add(granularity_key(g.renamed_from))

    @property
    def granularity_definitions(self) -> dict[str, CustomGranularity]:
        """The custom granularities keyed by ``granularity_key``."""
        return {granularity_key(g.name): g for g in self.granularities}

    def check_connection(self) -> list[str]:
        """Refuse connection fields this datasource cannot connect with (``DatasourceFieldError``); returns the
        warnings, which only a save reports."""
        if self.type is None and not self.connection_string:
            raise DatasourceFieldError(
                datasource_name=self.name, ds_type=None, fields=["type"],
                reason="a datasource without a connection_string needs a type",
            )
        return dialect_for_ds_type(self.type).check_connection_fields(self)

    def get_connection_string(self) -> str:
        """The connection URL, once the fields pass ``check_connection``; one naming no driver gets the type's
        default driver."""
        self.check_connection()
        dialect = dialect_for_ds_type(self.type)
        url = self.connection_string or dialect.build_connection_url(self)
        return dialect.driver_facts(self.type).pin_default_driver(url)

    def split_host_port(self) -> tuple[str, int | None]:
        """Raw host + port for ``URL.create``, lifting a port embedded in ``host``; a port set in both places is contradictory."""
        host, port = self.host or "localhost", self.port
        embedded_port: str | None = None
        bracketed = _BRACKETED_HOST_RE.match(host)
        if bracketed:
            host, embedded_port = bracketed.group(1), bracketed.group(2)
        else:
            embedded = _HOST_EMBEDDED_PORT_RE.match(host)
            if embedded:
                host, embedded_port = embedded.group(1), embedded.group(2)
        if embedded_port is None:
            return host, port
        if port is not None:
            raise ValueError(
                f"Datasource '{self.name}': port is set both in the host "
                f"field ({self.host!r}) and in the 'port' field ({port}); "
                f"specify it in only one place."
            )
        return host, int(embedded_port)

    @property
    def is_resolved_copy(self) -> bool:
        """Whether this is a copy whose ``${NAME}`` references resolution substituted."""
        return bool(self._resolved_references)

    def resolve_env_vars(self) -> "DatasourceConfig":
        """A copy with each ``${NAME}`` in its connection settings read from the environment; ``self`` when it holds
        none. Raises ``UnresolvedEnvironmentVariableError`` naming every unset variable."""
        referenced = {
            field: value for field in type(self).model_fields
            if field not in self._UNRESOLVED_FIELDS and holds_reference(value := getattr(self, field))
        }
        if not referenced:
            return self
        settings = self.model_dump() if self._pins_reading else None
        if self._pinned_reading is not None and self._pinned_reading[0] == settings:
            return self._pinned_reading[1]
        variables = list(dict.fromkeys(m.group(1) for v in referenced.values() for m in ENV_REFERENCE.finditer(v)))
        unset = [v for v in variables if v not in os.environ]
        if unset:
            raise UnresolvedEnvironmentVariableError(datasource_name=self.name, variables=unset)
        values = {field: ENV_REFERENCE.sub(lambda m: os.environ[m.group(1)], v) for field, v in referenced.items()}
        left = list(dict.fromkeys(m.group(1) for v in values.values() for m in ENV_REFERENCE.finditer(v)))
        if left:  # a variable's value is itself a reference: never resolved further
            raise UnresolvedEnvironmentVariableError(datasource_name=self.name, variables=left)
        resolved = self.model_copy(update=values)
        resolved._resolved_references = self._resolved_references | set(variables)
        resolved._pins_reading, resolved._pinned_reading = False, None
        if settings is not None:
            self._pinned_reading = (settings, resolved)
        return resolved

    def pinned(self) -> "DatasourceConfig":
        """A copy that reads the environment once: each ``resolve_env_vars`` returns its first reading."""
        copy = self.model_copy()
        copy._pins_reading, copy._pinned_reading = True, None
        return copy

    def shown(self, *, mask: str) -> dict[str, Any]:
        """The stored settings for display: each secret is ``mask`` unless its whole value is one reference."""
        data = self.model_dump(mode="json", exclude_none=True)
        for field in self.SECRET_FIELDS:
            if field in data and not is_whole_reference(data[field]):
                data[field] = mask
        return data


def reserved_granularity_names() -> dict[str, str]:
    """Names a custom granularity may not take, lowercased, with the kind they belong to."""
    out: dict[str, str] = dict.fromkeys(RESERVED_SCALAR_NAMES, "Mode-B function")
    out.update(dict.fromkeys(RESERVED_DATE_SYNTAX_NAMES, "Mode-B date function"))
    out.update(dict.fromkeys(ALL_TRANSFORMS, "transform"))
    out.update(dict.fromkeys(BUILTIN_AGGREGATIONS, "aggregation"))
    out.update(dict.fromkeys(GRANULARITY_NAMES, "granularity"))
    out.update(dict.fromkeys(RESERVED_NAMES, "reserved function"))
    return out


def case_collisions(dataset: SlayerDataset) -> list[tuple[str, list[str]]]:
    """Each group of ``dataset``'s names that differ only in case, per namespace: fields and metrics (one namespace),
    aggregations, relationship names, and a saved query's stage names and each stage's result names."""
    namespaces: list[tuple[str, list[str]]] = [
        ("fields", [c.name for c in dataset.fields] + [m.name for m in dataset.metrics if m.name]),
        ("aggregations", [a.name for a in dataset.aggregations]),
        ("relationships", [j.name for j in dataset.relationships if j.name]),
    ]
    stages: Sequence[SlayerQuery | SetQuery | dict[str, Any]] = dataset.source_queries or []
    namespaces.append(("stages", [n for q in stages if (n := _item_name(q))]))
    for q in stages:
        where = f"result names of stage {_item_name(q)!r}" if _item_name(q) else "result names"
        metrics = q.get("metrics") if isinstance(q, dict) else getattr(q, "metrics", None)
        namespaces.append((where, [n for m in metrics or [] if (n := _entry_alias(m))]))
    return [(where, group) for where, names in namespaces for group in folded_collisions(names)]


def _item_name(item: Any) -> str | None:
    """A stage's name, validated or a raw dict."""
    return item.get("name") if isinstance(item, dict) else getattr(item, "name", None)


def _entry_alias(item: Any) -> str | None:
    """A query metric entry's result name, validated or a raw dict."""
    if isinstance(item, dict):
        return item.get("alias", item.get("name"))
    return getattr(item, "alias", None)


def restated_key_warnings(dataset: SlayerDataset) -> list[RestatedKeyWarning]:
    """One ``RestatedKeyWarning`` per unique key of ``dataset`` naming the same fields as an earlier key."""
    out: list[RestatedKeyWarning] = []
    seen = [list(dataset.primary_key)] if dataset.primary_key else []
    for key in dataset.unique_keys:
        restated = next((k for k in seen if set(k) == set(key)), None)
        if restated is not None:
            out.append(RestatedKeyWarning(dataset=dataset.name, key=list(key), restates=restated))
        seen.append(list(key))
    return out


def name_collision_warnings(dataset: SlayerDataset) -> list[NameCollisionWarning]:
    """The ``NameCollisionWarning`` per case collision ``dataset`` holds."""
    return [NameCollisionWarning(dataset=dataset.name, namespace=where, names=names) for where, names in case_collisions(dataset)]


if TYPE_CHECKING:
    @deprecated("SlayerModel is deprecated; use SlayerDataset", category=None)
    class SlayerModel(SlayerDataset): ...

    @deprecated("Column is deprecated; use DatasetField", category=None)
    class Column(DatasetField): ...

    @deprecated("ModelMeasure is deprecated; use DatasetMetric", category=None)
    class ModelMeasure(DatasetMetric): ...

    @deprecated("ModelJoin is deprecated; use DatasetRelationship", category=None)
    class ModelJoin(DatasetRelationship): ...

    @deprecated("SourceModelOrigin is deprecated; use SourceDatasetOrigin", category=None)
    class SourceModelOrigin(SourceDatasetOrigin): ...

    @deprecated("is_base_column_sql is deprecated; use is_base_field_sql", category=None)
    def is_base_column_sql(sql: str | None) -> bool: ...

    @deprecated("join_key_error is deprecated; use relationship_key_error", category=None)
    def join_key_error(
        *, dataset: str, target: str, key: str, side: str, fields: list[DatasetField],
    ) -> RelationshipKeyError | None: ...


__getattr__ = name_twins(
    namespace=globals(),
    renames={
        "SlayerModel": "SlayerDataset", "Column": "DatasetField", "ModelMeasure": "DatasetMetric",
        "ModelJoin": "DatasetRelationship", "SourceModelOrigin": "SourceDatasetOrigin",
        "join_key_error": "relationship_key_error", "is_base_column_sql": "is_base_field_sql",
    },
    arguments={"join_key_error": {"model": "dataset", "columns": "fields"}},
)


def checked_document_index(dataset: SlayerDataset) -> SlayerDataset:
    """``dataset`` with its document index's ``id`` defaulted to a single-field primary key; refused with a
    ``DocumentIndexError`` when the index names a field the dataset lacks or has no id to use."""
    index = dataset.document_index
    if index is None:
        return dataset
    if index.id is None:
        if len(dataset.primary_key) != 1:
            raise DocumentIndexError(dataset.name, "names no id and the primary key is not a single field; set the "
                                                   "index's id")
        index = index.model_copy(update={"id": dataset.primary_key[0]})
    names = {f.name for f in dataset.fields}
    for role in ("content", "title", "url", "id"):
        field = getattr(index, role)
        if field not in names:
            raise DocumentIndexError(dataset.name, f"its {role} field '{field}' is not a field of the dataset")
    return dataset if index == dataset.document_index else dataset.model_copy(update={"document_index": index})


def _document_index_refused(*, path: str, dataset: str) -> UnknownKeyError:
    return UnknownKeyError(key="document_index", path=path, dataset=dataset,
                           keys="no surface takes a dataset's document index")


def refuse_document_index_data(data: Mapping[str, Any], *, dataset: str) -> None:
    """Refuse a surface's dataset input ``data`` declaring a document index, as a key or in its ``SLAYER`` entry: no
    surface takes one yet."""
    if "document_index" in data:
        raise _document_index_refused(path="document_index", dataset=dataset)
    if "document_index" in vocabulary.slayer_entry_keys(data):
        raise _document_index_refused(path="nonportable_extensions.SLAYER.document_index", dataset=dataset)


def refuse_document_index_input(dataset: SlayerDataset) -> SlayerDataset:
    """``dataset`` as a surface takes it: refused when it declares a document index, as a key or in the ``SLAYER``
    entry it was given."""
    if "document_index" in dataset.model_fields_set:
        raise _document_index_refused(path="document_index", dataset=dataset.name)
    refuse_document_index_data(dataset.given_entity or {}, dataset=dataset.name)
    return dataset
