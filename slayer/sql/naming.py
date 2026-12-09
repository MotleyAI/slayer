"""Collision-safe alias allocator and single owner of every alias / result-key decision."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Dict, Literal, Optional, Tuple

import sqlglot
from pydantic import BaseModel, ConfigDict, PrivateAttr
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.time_spine import TIME_SPINE_DATASET
from slayer.core.enums import DataType
from slayer.core.errors import IdentifierCollisionError
from slayer.core.keys import (
    display_token,
    AggregateKey,
    FieldKey,
    FieldSqlKey,
    ListSetKey,
    Phase,
    StarKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    field_leaf,
    field_path,
    source_anchor_path,
)
from slayer.core.models import DatasetField, JoinedColumns, SlayerDataset
from slayer.core.refs import (
    EXPRESSION_SOURCE_KINDS,
    agg_kwarg_canonical_str,
    auto_name_from_expression,
    canonical_agg_name,
    key_display,
    partition_key_fragment,
)
from slayer.core.syntax import AggCall, DottedRef, Ref, StarSource, legacy_result_name_seed, quote_blind_metric_text
from slayer.sql._identifier_fit import fit_identifier
from slayer.sql.dialects import SQLGLOT_NAMES, SqlDialect, get_dialect
from slayer.sql.dialects.base import LIST_POSITION
from slayer.sql.schema_spelling import SpelledPart
from slayer.sql.naming_bijection import (  # noqa: F401
    _ALIAS_SEP,
    decode_alias,
    encode_alias,
)

if TYPE_CHECKING:  # pragma: no cover — typing only, keeps the import leaf clean
    from slayer.ir.planned import ValueSlot

# Minted names are unquoted, so these dialects collide names differing only in case;
# fold key is ``str.lower()`` (``casefold`` over-equates ``ß``→``ss``).
CASE_FOLDING_SQLGLOT_DIALECTS: frozenset[str] = frozenset({
    "postgres", "redshift", "snowflake", "oracle", "mysql", "tsql",
    "sqlite", "duckdb", "trino", "presto", "databricks", "spark", "bigquery",
})

KNOWN_CASE_SENSITIVE_SQLGLOT_DIALECTS: frozenset[str] = frozenset({"clickhouse"})


def dialect_folds_case(dialect: str) -> bool:
    return dialect.strip().lower() in CASE_FOLDING_SQLGLOT_DIALECTS


class AliasAllocator(BaseModel):
    """Per-generation collision-safe name allocator; ``folds_case`` makes ``shifted_Foo`` block ``shifted_foo``."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    folds_case: bool = False

    # External names to avoid, stored folded when folds_case.
    _reserved: set[str] = PrivateAttr(default_factory=set)  # NOSONAR(S5890)
    _used: set[str] = PrivateAttr(default_factory=set)  # NOSONAR(S5890)
    # Monotonic (never reset per scope) so sibling scopes can't mint the same ``_val_0``.
    _val_seq: int = PrivateAttr(default=0)  # NOSONAR(S5890)
    _scope_seq: int = PrivateAttr(default=0)  # NOSONAR(S5890)
    # Join-alias registry memoized by (root, path); keyed by root so scopes are independent.
    _join_alias_memo: dict[Tuple[str, Tuple[str, ...]], str] = PrivateAttr(default_factory=dict)  # NOSONAR(S5890)
    _join_alias_used: dict[str, set[str]] = PrivateAttr(default_factory=dict)  # NOSONAR(S5890)

    def _fold(self, name: str) -> str:
        return name.lower() if self.folds_case else name

    def reserve(self, *names: str) -> None:
        self._reserved.update(self._fold(n) for n in names)

    def _taken(self, name: str) -> bool:
        key = self._fold(name)
        return key in self._reserved or key in self._used

    def allocate(self, preferred: str) -> str:
        candidate = preferred
        suffix = 2
        while self._taken(candidate):
            candidate = f"{preferred}_{suffix}"
            suffix += 1
        self._used.add(self._fold(candidate))
        return candidate

    def allocate_val(self) -> str:
        while True:
            candidate = f"_val_{self._val_seq}"
            self._val_seq += 1
            if not self._taken(candidate):
                self._used.add(self._fold(candidate))
                return candidate

    def allocate_cte(self, preferred: str) -> str:
        return self.allocate(preferred)

    def alias_for(
        self, *, root: str, path: Tuple[str, ...], limit: Optional[int] = None,
    ) -> str:
        """JOIN alias for cumulative ``path`` under ``root``, memoized so a chain leaf
        (``("a","b")``→``a__b``) stays distinct from a dataset literally named ``a__b``."""
        if not path:
            return root
        key = (root, path)
        cached = self._join_alias_memo.get(key)
        if cached is not None:
            return cached
        if len(path) == 1:
            base = display_token(path[0])
        else:
            parent = self.alias_for(root=root, path=path[:-1], limit=limit)
            base = f"{parent}__{display_token(path[-1])}"
        used = self._join_alias_used.setdefault(root, {self._fold(root)})
        candidate = fit_identifier(name=base, limit=limit)
        suffix = 2
        while self._fold(candidate) in used:
            candidate = fit_identifier(name=f"{base}_{suffix}", limit=limit)
            suffix += 1
        used.add(self._fold(candidate))
        self._join_alias_memo[key] = candidate
        return candidate

    def next_scope_id(self, root_relation: str) -> str:
        """A generation-local ``ScopeFrame`` id ``<root>#<seq>`` — never emitted into SQL."""
        scope_id = f"{root_relation}#{self._scope_seq}"
        self._scope_seq += 1
        return scope_id


# Final-stage keys are DOTTED; inner-stage bind names are ``__``-joined; these owners keep them apart.


def result_key(*, source_relation: str, path: Tuple[str, ...] = (), leaf: str) -> str:
    """Dotted final-stage key ``source_relation`` . ``path`` . ``leaf`` (``leaf`` has no dot); the
    shared time axis keys from the spine itself."""
    if "." in leaf:
        raise ValueError(
            f"result_key leaf must not contain '.': {leaf!r}. Pass hops via "
            f"`path`, or use result_key_from_alias for a canonical dotted alias."
        )
    path = tuple(display_token(t) for t in path)
    if path and path[0] == TIME_SPINE_DATASET:
        return ".".join((*path, leaf))
    return ".".join((source_relation, *path, leaf))


def result_key_from_alias(*, source_relation: str, alias: str) -> str:
    """A projected public ``alias``'s result key: the alias itself (a query entry's public name is its key, which
    never carries the population); ``source_relation`` is unused and kept for callers' symmetry."""
    del source_relation
    return alias


def internal_result_key(*, source_relation: str, name: str) -> str:
    """The result key of a slot projected under an internal (non-public) name."""
    return f"{source_relation}.{name}"


def time_trunc_result_key(
    *,
    source_relation: str,
    path: Tuple[str, ...],
    leaf: str,
    granularity: object,
    declared_name: str,
) -> str:
    """Dotted result key for a joined time-trunc slot, appending ``.<granularity>``
    when a same-field collision suffixed its declared name. Shared by
    the response-metadata and SQL-alias paths so the two never diverge."""
    base = result_key(source_relation=source_relation, path=path, leaf=leaf)
    suffix = f".{granularity}"
    return f"{base}{suffix}" if declared_name.endswith(suffix) else base


def _joined_row_path(slot: "ValueSlot") -> Optional[Tuple[Tuple[str, ...], str]]:
    """``(path, leaf)`` of a ROW slot reading a joined field, else ``None``."""
    if slot.phase != Phase.ROW:
        return None
    key = slot.key.source if isinstance(slot.key, ListSetKey) else slot.key
    if isinstance(key, FieldKey):
        path, leaf = key.path, key.leaf
    elif isinstance(key, FieldSqlKey):
        path, leaf = key.path, key.field_name
    elif isinstance(key, TimeTruncKey) and isinstance(key.source, (FieldKey, FieldSqlKey)):
        path, leaf = field_path(key.source), field_leaf(key.source)
    else:
        return None
    return (path, leaf) if path else None


def slot_result_key(*, slot: "ValueSlot", alias: str, source_relation: str) -> str:
    """Result key of one projected ``alias`` of ``slot``: a public alias keys by itself; an internal name of a
    joined ROW slot by its canonical path, of any other slot under the relation."""
    if alias in slot.public_aliases:
        return alias
    joined = _joined_row_path(slot)
    if joined is None:
        return internal_result_key(source_relation=source_relation, name=alias)
    path, leaf = joined
    if isinstance(slot.key, TimeTruncKey):
        return time_trunc_result_key(
            source_relation=source_relation, path=path, leaf=leaf,
            granularity=slot.key.granularity, declared_name=slot.declared_name,
        )
    return result_key(source_relation=source_relation, path=path, leaf=leaf)


def pick_slot_alias(*, slot: "ValueSlot", alias_index: Dict[str, int]) -> str:
    """The alias of ``slot``'s next projection occurrence, advancing ``alias_index``."""
    idx = alias_index.setdefault(slot.id, 0)
    alias_index[slot.id] = idx + 1
    return slot.alias_at(idx)


def next_slot_result_key(
    *, slot: "ValueSlot", alias_index: Dict[str, int], source_relation: str,
) -> str:
    """:func:`slot_result_key` of ``slot``'s next projection occurrence."""
    return slot_result_key(
        slot=slot, alias=pick_slot_alias(slot=slot, alias_index=alias_index),
        source_relation=source_relation,
    )


def flat_name(dotted: str, *, strip_relation: Optional[str] = None, aliases: Iterable[str] = ()) -> str:
    """Flatten a dotted name to its ``__``-joined bind name; ``strip_relation`` removes an exact ``f"{strip_relation}."`` prefix first,
    as does a joined population's alias of ``aliases`` (SQL names its column by the field alone)."""
    remainder = dotted
    head = dotted.split(".", 1)[0]
    if "." in dotted and head in set(aliases):
        strip_relation = head
    if strip_relation is not None:
        prefix = f"{strip_relation}."
        if remainder.startswith(prefix):
            remainder = remainder[len(prefix):]
    return remainder.replace(".", "__")


# Structural aliases taken as constants: each scopes a derived table its own pass creates.

OUTER_WRAP_ALIAS = "_outer"
STAGE_INNER_ALIAS = "_stage_inner"
#: A keyless association home's per-query row number (``__slayer_`` is reserved at save time: no dataset field collides).
ROW_IDENTITY_FIELD = "__slayer_row_id"
#: The shortest identifier ceiling of the dialects, so a materialised column's name fits every one.
_WINDOWED_COLUMN_BYTES = 63


def identity_token(fields: Iterable[str]) -> str:
    """The field name an alias's row identity reads as: ``_id``, underscored until no field of ``fields`` has it."""
    taken = set(fields)
    token = "_id"
    while token in taken:
        token = f"_{token}"
    return token


def _joined_column(alias: str, field: str, *, taken: set[str]) -> str:
    """``alias__field``, suffixed until no name of ``taken`` is it; ``taken`` gains it."""
    base = f"{alias}__{field}"
    out, n = base, 0
    while out in taken:
        n += 1
        out = f"{base}_{n}"
    taken.add(out)
    return out


def joined_columns(alias: str, fields: Sequence[str], *, taken: set[str]) -> JoinedColumns:
    """``alias``'s columns in its joined relation, distinct from ``taken`` (which gains them): each field's, and its
    row identity's (NULL where ``alias`` is null-padded)."""
    return JoinedColumns(fields={f: _joined_column(alias, f, taken=taken) for f in fields},
                         identity=_joined_column(alias, identity_token(fields), taken=taken))


def windowed_column(field: str) -> str:
    """The column a windowed field is materialised as in its dataset's relation (reserved ``__slayer_`` prefix)."""
    return fit_identifier(f"__slayer_w_{field}", limit=_WINDOWED_COLUMN_BYTES)


def with_row_identity(dataset: SlayerDataset) -> SlayerDataset:
    """``dataset`` keyed by its per-query row number, which the relation door mints."""
    row_id = DatasetField.model_construct(name=ROW_IDENTITY_FIELD, datatype=DataType.INTEGER, primary_key=True)
    numbered = dataset.model_copy(update={"fields": [*dataset.fields, row_id]})
    return numbered.with_constructed_keys([*dataset.constructed_keys, [ROW_IDENTITY_FIELD]])


def is_row_identity(key: ValueKey) -> bool:
    return isinstance(key, FieldKey) and not key.path and key.leaf == ROW_IDENTITY_FIELD


def with_list_position(child: SlayerDataset) -> SlayerDataset:
    """List child ``child`` with each element's position in its list, which its positioned relation emits."""
    position = DatasetField.model_construct(name=LIST_POSITION, datatype=DataType.INTEGER, primary_key=True)
    return child.model_copy(update={"fields": [*child.fields, position]})


def identified_datasets(
    *, root: SlayerDataset, entity_keys: Sequence[ValueKey], datasets_by_name: Mapping[str, SlayerDataset],
) -> Tuple[SlayerDataset, list[SlayerDataset]]:
    """Association root ``root`` and the parent it reads, each carrying the row identity or list position
    ``entity_keys`` read; the parent is listed only when numbered."""
    reads = {(tuple(k.path), k.leaf) for k in entity_keys if isinstance(k, FieldKey)}
    if root.list_of is None:
        return (with_row_identity(root) if ((), ROW_IDENTITY_FIELD) in reads else root), []
    parent_name, list_field = root.list_of
    if ((), LIST_POSITION) in reads:
        root = with_list_position(root)
    if ((list_field,), ROW_IDENTITY_FIELD) not in reads:
        return root, []
    return root, [with_row_identity(datasets_by_name[parent_name])]


# Written out, not ``\W``: Python's ``\W`` is Unicode-aware and would let non-ASCII letters into a bare ASCII identifier.
_NON_IDENT_CHAR_RE = re.compile(r"[^a-zA-Z0-9_]")  # NOSONAR(S6353) — see above: \W is Unicode-aware and would not be equivalent.


def cte_name_from_alias(
    *,
    prefix: str,
    alias: str,
    allocator: "AliasAllocator",
    dialect: str = "postgres",
    limit: Optional[int] = None,
) -> str:
    """Mint a collision-safe CTE name for ``alias``, length-fitted to ``limit`` BEFORE
    allocation so a deep name can't truncate and collide. Only a PREFERRED name (flatten
    + sanitise are lossy); dedup is the caller's decision on structural identity, not this."""
    sanitized = _NON_IDENT_CHAR_RE.sub("_", flat_name(alias))
    preferred = fit_identifier(name=prefix + sanitized, limit=limit)
    name = allocator.allocate_cte(preferred)
    if limit is not None and len(name.encode("utf-8")) > limit:
        raise IdentifierCollisionError(
            first=preferred, second=name, emitted=name,
            dialect=dialect, limit=limit, namespace="CTE name",
        )
    return name


# The four alias-derivation profiles, named so impossible combinations can't be built.
AggAliasProfile = Literal[
    # ``_cm_`` CTE + projection alias: prefixes source relation AND path; no leaf → star.
    "cross_dataset_cte",
    # The aggregate's output column inside its producer CTE: bare canonical name.
    "cte_schema",
    # A hidden slot's declared name: bare; no leaf → explicit ``_agg_<name>``, not a star.
    "declared_name",
    # An expression's public alias: path relative to the stage; DECLINES (None) on a no-leaf source.
    "stage_expression",
]

_PROFILES_WITHOUT_RELATION = ("cte_schema", "declared_name", "stage_expression")


def _strip_anchor(key: ValueKey, anchor: Tuple[str, ...]) -> ValueKey:
    """``key`` with ``anchor`` removed from its row-level field paths; attached constituents untouched."""
    if isinstance(key, (AggregateKey, TransformKey)):
        return key
    if isinstance(key, (FieldKey, FieldSqlKey)):
        return key.model_copy(update={"path": key.path[len(anchor):]})
    return key.map_children(lambda child: _strip_anchor(child, anchor))


def expression_source_leaf(source: ValueKey) -> str:
    """Result-key leaf of an expression aggregate source: its expression text relative to its home path."""
    anchor = source_anchor_path(source)
    rendered = _strip_anchor(source, anchor) if anchor else source
    return auto_name_from_expression(key_display(rendered))


_PLAIN_SOURCE_RE = re.compile(r"\*|[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*(?:\.\*)?")
_PLAIN_NAME_RE = re.compile(r"[a-zA-Z_]\w*")


def expression_text_alias(parsed: object) -> str:
    """The public alias of a parsed metric expression: ``<source>_<agg>`` for a bare aggregation of a plainly named
    field or star, else the sanitised legacy naming seed."""
    if (isinstance(parsed, AggCall) and not parsed.args and not parsed.kwargs and parsed.filter is None
            and isinstance(parsed.source, (Ref, DottedRef, StarSource)) and _PLAIN_NAME_RE.fullmatch(parsed.agg)):
        base = quote_blind_metric_text(parsed.source)
        if _PLAIN_SOURCE_RE.fullmatch(base):
            if base.endswith(".*"):
                return f"{base[:-2]}.{canonical_agg_name(metric_name='*', aggregation_name=parsed.agg)}"
            return canonical_agg_name(metric_name=base, aggregation_name=parsed.agg)
    return auto_name_from_expression(legacy_result_name_seed(parsed))


def _partition_name(key: ValueKey) -> str:
    """A partition key's suffix fragment: an aggregate by its own declared name."""
    inner = key.source if isinstance(key, (TimeTruncKey, ListSetKey)) else key
    if isinstance(inner, AggregateKey):
        name = canonical_aggregate_alias(inner, profile="declared_name")
        assert name is not None  # declared_name never declines
        return name.strip("_")
    return partition_key_fragment(key)


def partition_by_suffix(partition_keys: Optional[Iterable[ValueKey]]) -> str:
    """Identifier suffix for ``partition_keys``: ``None`` -> empty; grand total -> ``_partition_by``; else
    ``_partition_by`` + each key's sorted fragment."""
    if partition_keys is None:
        return ""
    return "_partition_by" + "".join(f"_{d}" for d in sorted(_partition_name(k) for k in partition_keys))


def _alias_param(value) -> str:
    """A parameter's alias token; a boolean spells itself, never as ``1``."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return agg_kwarg_canonical_str(value)


def canonical_aggregate_alias(  # NOSONAR(S3776) — sequential dispatch over the four frozen alias profiles; each branch IS that profile's contract, and extracting per-profile helpers would restore the four-copy drift this function removes.
    key: "AggregateKey",
    *,
    profile: AggAliasProfile,
    source_relation: Optional[str] = None,
) -> Optional[str]:
    """The single canonical-aggregate-alias derivation; ``profile`` picks the caller's contract."""
    if profile == "cross_dataset_cte":
        if source_relation is None:
            raise ValueError(
                "canonical_aggregate_alias(profile='cross_dataset_cte') requires "
                "source_relation — the alias is anchored at the query root.",
            )
    elif profile in _PROFILES_WITHOUT_RELATION:
        if source_relation is not None:
            raise ValueError(
                f"canonical_aggregate_alias(profile={profile!r}) does not take "
                f"source_relation: that profile emits no relation prefix.",
            )
    else:
        raise ValueError(
            f"Unknown canonical-aggregate-alias profile {profile!r}; "
            f"expected one of {('cross_dataset_cte', *_PROFILES_WITHOUT_RELATION)}.",
        )

    is_star = isinstance(key.source, StarKey)
    leaf = getattr(key.source, "leaf", None) or getattr(
        key.source, "field_name", None,
    )
    if leaf is None and isinstance(key.source, EXPRESSION_SOURCE_KINDS):
        leaf = expression_source_leaf(key.source)

    if profile in ("cross_dataset_cte", "cte_schema"):
        metric_name: str = leaf or "*"
    elif is_star:
        metric_name = "*"
    elif leaf is None:
        # declared_name: explicit placeholder, NOT the star form; stage_formula declines.
        return f"_agg_{key.agg}" if profile == "declared_name" else None
    else:
        metric_name = leaf

    canonical = canonical_agg_name(
        metric_name=metric_name,
        aggregation_name=key.agg,
        agg_args=[_alias_param(a) for a in key.args] or None,
        agg_kwargs={k: _alias_param(v) for k, v in key.kwargs} or None,
    )
    # A hint only: distinct keys stay distinct by key identity, never by this suffix.
    if key.filter is not None:
        canonical = f"{canonical}_filter_{auto_name_from_expression(key_display(key.filter))}"

    # Host-grain and target-grain aggregates intern separately; ``_host`` keeps their columns distinct.
    if key.locus == "host":
        canonical = f"{canonical}_host"

    canonical = f"{canonical}{partition_by_suffix(key.written_grain)}"

    if profile in ("cte_schema", "declared_name"):
        return canonical

    # A source's anchor carries its relationship path, so ``count(customers.*)`` keeps the hop.
    path: Tuple[str, ...] = tuple(display_token(t) for t in source_anchor_path(key.source))

    if profile == "stage_expression":
        return (".".join(path) + "." if path else "") + canonical

    assert source_relation is not None  # guaranteed by the validation above
    return result_key(
        source_relation=source_relation, path=path, leaf=canonical,
    )




# Case-folding dialects reach the wrong physical object unless mixed-case is quoted.


def maybe_quote_ident(ident: Optional[Expression]) -> None:
    """Set ``quoted=True`` in place on an unquoted ``Identifier`` with an uppercase letter."""
    if (
        isinstance(ident, exp.Identifier)
        and not ident.quoted
        and any(c.isupper() for c in ident.this)
    ):
        ident.set("quoted", True)


def key_identifier(name: str, *, quoted: bool) -> exp.Identifier:
    """A physical column ``name`` as SLayer reads it: quoted when its stored SQL quotes it or it holds an upper-case
    letter."""
    ident = exp.to_identifier(name, quoted=True if quoted else None)
    maybe_quote_ident(ident)
    return ident


def base_identifier(field: Optional[DatasetField], *, name: str) -> exp.Identifier:
    """The column a base ``field`` reads, spelled as its definition (or SLayer's own relation) declares it; ``name``
    for any other."""
    if field is None or not field.is_base:
        return key_identifier(name, quoted=False)
    return key_identifier(field.physical_name, quoted=field.physical_quoted)


def relation_column(name: str, *, relation: str) -> exp.Column:
    """Output column ``name`` of SLayer's own relation ``relation``: the column quoted, the qualifier as declared."""
    return exp.Column(this=exp.to_identifier(name, quoted=True), table=exp.to_identifier(relation))


def quote_mixed_case_identifiers(node: Expression) -> Expression:
    """Quote mixed-case DB identifiers (``.transform`` callback): a ``Column``'s name leaf and a ``Table``'s physical parts only. Idempotent."""
    if isinstance(node, exp.Column):
        maybe_quote_ident(node.this)
    elif isinstance(node, exp.Table):
        maybe_quote_ident(node.this)
        maybe_quote_ident(node.args.get("db"))
        maybe_quote_ident(node.args.get("catalog"))
    return node


def as_sql_dialect(dialect: str | SqlDialect | None) -> SqlDialect | None:
    """``dialect`` by sqlglot name; ``None`` for an unknown or absent one."""
    if dialect is None or isinstance(dialect, SqlDialect):
        return dialect
    return get_dialect(dialect) if dialect in SQLGLOT_NAMES else None


def denoted_name(ident: exp.Identifier, *, dialect: str | SqlDialect | None) -> str:
    """The exact name SLayer reads ``ident`` as: quoted or holding an upper-case letter as written, else folded."""
    if ident.quoted or any(c.isupper() for c in ident.name):
        return ident.name
    found = as_sql_dialect(dialect)
    return found.unquoted_identifier(ident.name) if found is not None else ident.name


_PLAIN_PART_RE = re.compile(r"[^\W\d]\w*")


def _quoted_part(part: str, *, dialect: SqlDialect) -> bool:
    """Whether a live name part needs quotes to read back as itself (reserved words: the generator quotes them)."""
    if not _PLAIN_PART_RE.fullmatch(part):
        return True
    # SQLAlchemy's ``quoted_name``: a name SLayer would otherwise read with the database's folding.
    return getattr(part, "quote", None) is True and denoted_name(exp.to_identifier(part), dialect=dialect) != part


def denoted_live_name(name: str, *, dialect: str | SqlDialect | None) -> str:
    """The exact name a live name in SQLAlchemy's spelling denotes: a ``quoted_name`` or a name needing quotes as
    written (SQLAlchemy folds only a plain one), else folded."""
    exact = getattr(name, "quote", None) is True or not _PLAIN_PART_RE.fullmatch(str(name))
    return denoted_name(exp.Identifier(this=str(name), quoted=exact), dialect=dialect)


# --- Schema spellings: one reader and one writer, double quotes on every database ---


def spelled_live_name(part: SpelledPart, *, dialect: SqlDialect) -> str:
    """A spelled part in SQLAlchemy's spelling: a quoted one is a ``quoted_name`` where folding would change it."""
    if not part.quoted or denoted_name(exp.Identifier(this=part.text, quoted=False), dialect=dialect) == part.text:
        return part.text
    return quoted_name(part.text, True)


def schema_spelling(parts: Sequence[str], *, dialect: SqlDialect) -> str:
    """The spelling ``read_schema_spelling`` reads back as the live names ``parts`` (``[catalog.]schema``)."""
    return ".".join(
        '"' + str(p).replace('"', '""') + '"' if _quoted_part(p, dialect=dialect) else str(p) for p in parts
    )


def render_table_name(*, parts: Sequence[str], dialect: SqlDialect) -> str:
    """The stored ``sql_table`` naming the live table ``parts`` (``[[catalog.]schema.]table``)."""
    *qualifiers, name = [exp.Identifier(this=str(p), quoted=_quoted_part(p, dialect=dialect)) for p in parts]
    table = exp.Table(this=name, db=qualifiers[-1] if qualifiers else None,
                      catalog=qualifiers[-2] if len(qualifiers) > 1 else None)
    return table.sql(dialect=dialect.sqlglot_name)


def assert_unique_cte_names(sql: str, *, dialect: str = "postgres") -> None:
    """Assert every CTE name is unique within each ``WITH`` scope. On case-folding dialects
    names are compared folded regardless of quoting (SLayer never quotes its own CTE names)."""
    fold = dialect_folds_case(dialect)
    parsed = sqlglot.parse_one(sql, dialect=dialect)
    for with_node in parsed.find_all(exp.With):
        names = [cte.alias_or_name for cte in with_node.expressions]
        seen: dict[str, str] = {}
        for name in names:
            key = name.lower() if fold else name
            if key in seen:
                first = seen[key]
                fold_note = (
                    f" ({first!r} and {name!r} case-fold to {key!r} on "
                    f"{dialect})"
                    if first != name
                    else ""
                )
                raise ValueError(
                    f"Duplicate CTE name {name!r} within one WITH scope"
                    f"{fold_note}: {names}"
                )
            seen[key] = name
