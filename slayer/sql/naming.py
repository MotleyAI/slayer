"""Collision-safe alias allocator and single owner of every alias / result-key decision."""

from __future__ import annotations

import functools
import hashlib
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Dict, List, Literal, Optional, Tuple, Union, cast

import sqlglot
from pydantic import BaseModel, ConfigDict, PrivateAttr
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.direction import normalize_direction, spells_direction
from slayer.core.time_spine import TIME_SPINE_DATASET
from slayer.core.enums import (
    BUILTIN_AGGREGATION_PARAM_ORDER,
    BUILTIN_AGGREGATIONS,
    TRANSFORM_POSITIONAL_KWARGS,
    DataType,
    normalize_aggregation_name,
)
from slayer.core.errors import IdentifierCollisionError
from slayer.core.granularity import CustomGranularity
from slayer.core.keys import (
    AS_OF,
    AsOfKey,
    FillMemberKey,
    RelativeGrainKey,
    PathToken,
    KeyPath,
    VALUE_KEY_TYPES,
    display_token,
    AggregateKey,
    ArithmeticKey,
    ArrayLiteralKey,
    AttachedKey,
    CastKey,
    FieldKey,
    FieldSqlKey,
    InKey,
    ListSetKey,
    LiteralKey,
    Phase,
    ScalarCallKey,
    SqlFragmentKey,
    StarKey,
    TimePointCmpKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    WindowKey,
    field_leaf,
    field_path,
    normalize_scalar,
    source_anchor_path,
    unmasked,
)
from slayer.core.minting import mint
from slayer.core.statement_memo import memoised
from slayer.sql.minted_columns import record_minted
from slayer.core.models import (
    DatasetField, FieldRole, JoinedColumns, SlayerDataset, aggregation_definition, declared_columns, denoted_column,
)
from slayer.core.field_expression import Expression as FieldExpression
from slayer.core.field_expression import ExpressionObject
from slayer.core.names import is_regular_name, match_name, qualified_reference, quoted_name
from slayer.core.syntax import (
    SUBQUERY_NODES,
    AggCall,
    AggOf,
    Arith,
    ArrayLit,
    BoolOp,
    BoundVariable,
    Cast,
    Cmp,
    DateTrunc,
    DottedRef,
    Filtered,
    InSubquery,
    NamedArg,
    Placeholder,
    Quantified,
    Ref,
    ScalarCall,
    StarSource,
    TemporalLiteral,
    TransformCall,
    TupleLit,
    UnaryOp,
    WINDOW_FUNCTION_ARITIES,
    WindowCall,
    _BaseNode,
    name_segments,
    walk_references,
)
from slayer.core.relationship_walker import walk_terminal
from slayer.core.syntax import Literal as SyntaxLiteral
from slayer.core.syntax import FillKey, RankSortKeys, RelativeGrain, is_sort_item, order_by_items, wildcard_ref
from slayer.sql._identifier_fit import fit_identifier
from slayer.sql.dialects import SQLGLOT_NAMES, SqlDialect, get_dialect
from slayer.sql.dialects.base import LIST_POSITION
from slayer.sql.dialects.schema_names import denoted_identifier, denoted_live, needs_quotes
from slayer.sql.reserved_keywords import SLAYER_RESERVED_KEYWORDS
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
    _join_alias_memo: dict[Tuple[str, KeyPath], str] = PrivateAttr(default_factory=dict)  # NOSONAR(S5890)
    _join_alias_used: dict[str, set[str]] = PrivateAttr(default_factory=dict)  # NOSONAR(S5890)
    # Each length-fitted CTE name's unfitted original: one original re-minted is a dedup, two a fitting collision.
    _cte_originals: dict[str, str] = PrivateAttr(default_factory=dict)  # NOSONAR(S5890)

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

    def fitted_cte(self, original: str, *, limit: Optional[int]) -> Tuple[str, str]:
        """``(preferred, allocated)`` CTE names for ``original`` fitted to ``limit``: a second CTE of one original
        is numbered inside the limit; a different original fitting to a taken name keeps its overflowing number."""
        preferred = fit_identifier(name=original, limit=limit)
        name = self.allocate_cte(preferred)
        n = 2
        while (limit is not None and len(name.encode("utf-8")) > limit
               and self._cte_originals.get(self._fold(preferred), original) == original):
            name = self.allocate_cte(fit_identifier(name=f"{original}_{n}", limit=limit))
            n += 1
        self._cte_originals.setdefault(self._fold(preferred), original)
        return preferred, name

    def alias_for(
        self, *, root: str, path: KeyPath, limit: Optional[int] = None,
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


def result_key(*, source_relation: str, path: KeyPath = (), leaf: str) -> str:
    """Final-stage key ``source_relation`` . ``path`` . ``leaf``, each name spelled as a reference segment; the
    shared time axis keys from the spine itself."""
    path = tuple(display_token(t) for t in path)
    if path and path[0] == TIME_SPINE_DATASET:
        return qualified_reference(*path, leaf)
    return qualified_reference(source_relation, *path, leaf)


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
    path: KeyPath,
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


def _joined_row_path(slot: "ValueSlot") -> Optional[Tuple[KeyPath, str]]:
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
    """Flatten a key to its ``__``-joined bind name, each name unquoted and kept as written; ``strip_relation`` removes
    a leading segment naming it first, as does a joined population's alias of ``aliases`` (SQL names its column by the
    field alone)."""
    segments = name_segments(dotted)
    if len(segments) > 1 and segments[0] in set(aliases):
        strip_relation = segments[0]
    if strip_relation is not None and len(segments) > 1 and segments[0] == strip_relation:
        segments = segments[1:]
    return "__".join(segments)


# Structural aliases taken as constants: each scopes a derived table its own pass creates.

OUTER_WRAP_ALIAS = "_outer"
STAGE_INNER_ALIAS = "_stage_inner"
#: The row number's name on a dataset none of whose columns takes it.
ROW_IDENTITY_FIELD = mint("row_id", taken=())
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


def windowed_column(field: str, *, dataset: SlayerDataset) -> str:
    """The column a windowed field is materialised as in ``dataset``'s relation: distinct from its fields' columns
    and from each other's."""
    names, taken = memoised(("windowed_columns", id(dataset)), holds=(dataset,), build=lambda: _windowed_columns(dataset))
    name = names.get(field)
    if name is None:
        name = memoised(("windowed_column", id(dataset), field), holds=(dataset,),
                        build=lambda: _windowed_name(field, taken=set(taken)))
    return record_minted(name)


def _windowed_columns(dataset: SlayerDataset) -> tuple[dict[str, str], frozenset[str]]:
    """Each windowed field's column, in field order, and every column then taken."""
    taken = declared_columns(dataset)
    names: dict[str, str] = {}
    for f in dataset.fields:
        if f.windowed:
            names[f.name] = name = _windowed_name(f.name, taken=taken)
            taken.add(name)
    return names, frozenset(taken)


def _windowed_name(field: str, *, taken: set[str]) -> str:
    return mint(f"w_{field}", taken=taken, fit=functools.partial(fit_identifier, limit=_WINDOWED_COLUMN_BYTES))


def layer_window_columns(n: int, *, population: SlayerDataset) -> list[str]:
    """The columns of ``n`` query windows in the layer beneath their plan, distinct from ``population``'s columns."""
    return _minted_series("w_", n, taken=declared_columns(population))


def nested_window_columns(n: int, *, taken: Iterable[str]) -> list[str]:
    """The columns of ``n`` nested query windows in that layer, distinct from ``taken``."""
    return _minted_series("wn_", n, taken=set(taken))


def producer_column_names(identities: int, windows: int, *, home: SlayerDataset) -> list[str]:
    """A window producer's identity then window columns, distinct from ``home``'s columns."""
    taken = declared_columns(home)
    ids = _minted_series("id_", identities, taken=taken)
    return [*ids, *_minted_series("w_", windows, taken=taken | set(ids))]


def _minted_series(prefix: str, n: int, *, taken: set[str]) -> list[str]:
    out: list[str] = []
    for i in range(n):
        out.append(record_minted(mint(f"{prefix}{i}", taken=taken)))
        taken = taken | {out[-1]}
    return out


def row_identity_field(dataset: SlayerDataset) -> str:
    """The name of ``dataset``'s per-query row number: its own, else distinct from every column its fields take."""
    own = next((f for f in dataset.fields if f.role is not None and f.role.kind == "row_identity"), None)
    return own.name if own is not None else mint("row_id", taken=declared_columns(dataset))


def with_row_identity(dataset: SlayerDataset) -> SlayerDataset:
    """``dataset`` keyed by its per-query row number, which the relation door mints."""
    name = row_identity_field(dataset)
    if dataset.get_field(name, exact=True) is not None:
        return dataset
    row_id = DatasetField.model_construct(name=name, datatype=DataType.INTEGER).with_role(
        FieldRole(kind="row_identity"))
    numbered = dataset.model_copy(update={"fields": [*dataset.fields, row_id],
                                          "primary_key": [*dataset.primary_key, name]})
    return numbered.with_constructed_keys([*dataset.constructed_keys, [name]])


def with_list_position(child: SlayerDataset) -> SlayerDataset:
    """List child ``child`` with each element's position in its list, which its positioned relation emits."""
    position = DatasetField.model_construct(name=LIST_POSITION, datatype=DataType.INTEGER).with_role(
        FieldRole(kind="list_position"))
    return child.model_copy(update={"fields": [*child.fields, position],
                                    "primary_key": [*child.primary_key, LIST_POSITION]})


def identified_datasets(
    *, root: SlayerDataset, entity_keys: Sequence[ValueKey], datasets_by_name: Mapping[str, SlayerDataset],
) -> Tuple[SlayerDataset, list[SlayerDataset]]:
    """Association root ``root`` and the parent it reads, each carrying the row identity or list position
    ``entity_keys`` read; the parent is listed only when numbered."""
    reads = {(tuple(k.path), k.leaf) for k in entity_keys if isinstance(k, FieldKey)}
    if root.list_of is None:
        return (with_row_identity(root) if ((), row_identity_field(root)) in reads else root), []
    parent_name, list_field = root.list_of
    if ((), LIST_POSITION) in reads:
        root = with_list_position(root)
    parent = datasets_by_name[parent_name]
    if ((list_field,), row_identity_field(parent)) not in reads:
        return root, []
    return root, [with_row_identity(parent)]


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
    preferred, name = allocator.fitted_cte(prefix + sanitized, limit=limit)
    if limit is not None and len(name.encode("utf-8")) > limit:
        raise IdentifierCollisionError(
            first=preferred, second=name, emitted=name,
            dialect=dialect, limit=limit, namespace="CTE name",
        )
    return name


# --------------------------------------------------------------------------- #
# The one namer (queries/measure-naming): a neutral name tree, two front ends, one fold.
# --------------------------------------------------------------------------- #

#: Emitted names longer than this fold once (``fold_name``).
FOLD_LIMIT = 48
_NON_WORD_RE = re.compile(r"\W+")
_UNDERSCORES_RE = re.compile(r"_{2,}")


def _sanitised(text: str) -> str:
    return _UNDERSCORES_RE.sub("_", _NON_WORD_RE.sub("_", text))


class NameField(BaseModel):
    """A field, saved metric or variable: its route and name."""
    model_config = ConfigDict(frozen=True)

    parts: Tuple[str, ...]


class NameStar(BaseModel):
    """A ``*`` source: its route only."""
    model_config = ConfigDict(frozen=True)

    path: Tuple[str, ...] = ()


class NameLiteral(BaseModel):
    """A literal, as its text."""
    model_config = ConfigDict(frozen=True)

    text: str


class NameAggregate(BaseModel):
    model_config = ConfigDict(frozen=True)

    source: "NameNode"
    agg: str
    positionals: Tuple["NameNode", ...] = ()
    named: Tuple[Tuple[str, "NameNode"], ...] = ()
    filter: Optional["NameNode"] = None
    #: ``None``: no ``partition_by=``; ``()``: the grand total.
    partition: Optional[Tuple["NameNode", ...]] = None
    #: ``ARRAY_AGG``'s ``DISTINCT`` and its ``ORDER BY`` items (value, descending, NULLs first).
    distinct: bool = False
    order: Tuple[Tuple["NameNode", bool, bool], ...] = ()


class NameTransform(BaseModel):
    model_config = ConfigDict(frozen=True)

    op: str
    input: "NameNode"
    positionals: Tuple["NameNode", ...] = ()
    named: Tuple[Tuple[str, "NameNode"], ...] = ()
    partition: Tuple["NameNode", ...] = ()
    direction: Optional[str] = None
    #: A rank's later sort keys, each with its direction.
    later: Tuple[Tuple["NameNode", str], ...] = ()


class NameBucket(BaseModel):
    """A time bucket inside a name."""
    model_config = ConfigDict(frozen=True)

    source: "NameNode"
    granularity: str


class NameExpression(BaseModel):
    """Any other expression: its text runs (operators, keywords) and operands, in written order."""
    model_config = ConfigDict(frozen=True)

    parts: Tuple[str | NameNode, ...]


NameNode = Union[NameField, NameStar, NameLiteral, NameAggregate, NameTransform, NameBucket, NameExpression]
for _tree_kind in (NameAggregate, NameTransform, NameBucket, NameExpression):
    _tree_kind.model_rebuild()


def _guarded(name: str, *, node: NameNode) -> str:
    """``name``, ``expr`` when empty; a leading digit guarded unless a declared name leads it."""
    if not name:
        return "expr"
    return f"e_{name}" if name[0].isdigit() and not _leads_with_name(node) else name


def _leads_with_name(node: NameNode) -> bool:
    """Whether ``node``'s composed name starts with a declared name."""
    if isinstance(node, (NameField, NameStar)):
        return True
    if isinstance(node, NameAggregate):
        return _leads_with_name(node.source)
    if isinstance(node, NameBucket):
        return _leads_with_name(node.source)
    if isinstance(node, NameExpression):
        first = next((p for p in node.parts if not isinstance(p, str) or _sanitised(p).strip("_")), None)
        return first is not None and not isinstance(first, str) and _leads_with_name(first)
    return False


def _operand(node: NameNode) -> str:
    """A part inside a composed name: a literal or formula as its text, any other node named as its own column."""
    return _compose(node) if isinstance(node, (NameLiteral, NameExpression)) else name_of(node)


def _joined(parts: Iterable[str]) -> str:
    return "_".join(p for p in parts if p).rstrip("_")


def _params(positionals: Sequence[NameNode], named: Sequence[Tuple[str, NameNode]]) -> List[str]:
    return [*map(_operand, positionals), *(f"{k}_{_operand(v)}" for k, v in sorted(named, key=lambda kv: kv[0]))]


def _partition(keys: Sequence[NameNode]) -> List[str]:
    return ["partition_by", *sorted(name_of(k) for k in keys)]


def _compose(node: NameNode) -> str:  # NOSONAR(S3776) — explicit dispatch over the name-tree kinds, fail-closed tail.
    if isinstance(node, NameField):
        return "_".join(node.parts)
    if isinstance(node, NameStar):
        return "_".join(node.path)
    if isinstance(node, NameLiteral):
        return _sanitised(node.text.lower()).strip("_")
    if isinstance(node, NameAggregate):
        head = f"{_compose(node.source) if isinstance(node.source, NameStar) else name_of(node.source)}_{node.agg}"
        parts = [head, *(["distinct"] if node.distinct else []), *_params(node.positionals, node.named)]
        if node.order:
            parts.append("order_by")
            for value, desc, first in node.order:
                parts += [_operand(p) if not isinstance(p, str) else p
                          for p in _order_item_parts(value, descending=desc, nulls_first=first)]
        if node.filter is not None:
            parts += ["filter", name_of(node.filter)]
        if node.partition is not None:
            parts += _partition(node.partition)
        return _joined(parts)
    if isinstance(node, NameTransform):
        parts = [node.op, name_of(node.input), *_params(node.positionals, node.named)]
        if node.partition:
            parts += _partition(node.partition)
        return _joined([*parts, node.direction or "", *(p for v, d in node.later for p in (name_of(v), d))])
    if isinstance(node, NameBucket):
        return _joined([name_of(node.source), node.granularity])
    if isinstance(node, NameExpression):
        pieces = (_sanitised(p) if isinstance(p, str) else _operand(p)
                  for p in node.parts)
        return _joined(piece.strip("_") for piece in pieces)
    raise TypeError(f"The namer has no rule for {type(node).__name__}")


def name_of(node: NameNode) -> str:
    """The composed (unfolded) name of a name-tree node."""
    return _guarded(_compose(node), node=node)


def fold_name(name: str) -> str:
    """``name`` as emitted: over ``FOLD_LIMIT`` characters, ``<head28>_<sha256 of name, 8 hex>_<tail8>``."""
    if len(name) <= FOLD_LIMIT:
        return name
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:8]
    return f"{name[:28].rstrip('_')}_{digest}_{name[-8:].lstrip('_')}"


# --- key → tree --------------------------------------------------------------


#: A decimal whose magnitude is past this many digits is named in scientific form, never expanded.
_PLAIN_DIGITS = 64


def _plain_decimal(value: Decimal) -> str:
    if not value.is_finite() or abs(value.adjusted()) > _PLAIN_DIGITS:
        return str(value)
    text = f"{value:f}"
    return (text.rstrip("0").rstrip(".") if "." in text else text) or "0"


def _scalar_text(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return "null"
    if isinstance(value, Decimal):
        return _plain_decimal(value)
    if isinstance(value, float):
        return _plain_decimal(Decimal(str(value)))
    if isinstance(value, CustomGranularity):
        return value.name
    if isinstance(value, Enum):
        return str(value.value)
    return str(value)


def _value_tree(value: object) -> NameNode:
    if isinstance(value, VALUE_KEY_TYPES):
        return key_tree(cast(ValueKey, value))
    return NameLiteral(text=_scalar_text(value))


def _fragment_tree(key: SqlFragmentKey) -> NameExpression:
    parts: List[str | NameNode] = []
    for i, chunk in enumerate(re.split(r"\{r(\d+)\}", key.template)):
        parts.append(key_tree(key.refs[int(chunk)]) if i % 2 else chunk)
    return NameExpression(parts=tuple(parts))


def _masked_parts(key: AggregateKey) -> Tuple[ValueKey, Optional[ValueKey], Tuple[Tuple[str, object], ...]]:
    """``key``'s source, FILTER condition and parameters, its FILTER mask (``input_masked``) undone."""
    source = key.source
    if not (isinstance(source, ScalarCallKey) and unmasked(source) is not source):
        return source, key.filter, key.kwargs
    condition = cast(ValueKey, source.args[0])
    kwargs = tuple((k, unmasked(v) if isinstance(v, ScalarCallKey) else v) for k, v in key.kwargs)
    return unmasked(source), condition, kwargs


def _aggregate_tree(key: AggregateKey) -> NameAggregate:
    source, condition, kwargs = _masked_parts(key)
    if isinstance(source, StarKey):
        source_tree: NameNode = NameStar(path=tuple(map(display_token, source.path)))
    elif source is not key.source and source == LiteralKey(value=normalize_scalar(1)):
        source_tree = NameStar()
    else:
        source_tree = key_tree(source)
    grain = key.written_grain
    return NameAggregate(
        source=source_tree, agg=key.agg, positionals=tuple(map(_value_tree, key.args)),
        named=tuple((k, _value_tree(v)) for k, v in kwargs),
        filter=None if condition is None else key_tree(condition),
        partition=None if grain is None else tuple(key_tree(k) for k in grain),
        distinct=key.distinct,
        order=tuple((key_tree(o), d, n) for o, d, n in zip(key.order, key.descending, key.nulls_first)),
    )


def _transform_tree(key: TransformKey) -> NameTransform:
    kwargs = dict(key.kwargs)
    order = TRANSFORM_POSITIONAL_KWARGS.get(key.op, ())
    positionals = [*map(_value_tree, key.args), *(_value_tree(kwargs.pop(k)) for k in order if k in kwargs)]
    first = key.descending[:1]
    return NameTransform(
        op=key.op, input=key_tree(key.input), positionals=tuple(positionals),
        named=tuple((k, _value_tree(v)) for k, v in kwargs.items()),
        partition=tuple(key_tree(k) for k in key.partition_keys),
        direction=_spelled_direction(key.op, descending=first[0]) if first else None,
        later=tuple((key_tree(o), _direction_word(d)) for o, d in zip(key.order, key.descending[1:], strict=True)),
    )


def _direction_word(descending: bool) -> str:
    return "desc" if descending else "asc"


def _spelled_direction(op: str, *, descending: bool) -> Optional[str]:
    """A rank's first-key direction in its name: left out for an ``ntile`` / ``percent_rank`` ``asc``."""
    return _direction_word(descending) if spells_direction(op=op, descending=descending) else None


def _order_item_parts(value: NameNode, *, descending: bool, nulls_first: bool) -> List[str | NameNode]:
    """A window order item: ``desc`` when descending, its NULL placement when not the direction's default."""
    parts: List[str | NameNode] = [value, *(["desc"] if descending else [])]
    if nulls_first != descending:
        parts.append("nulls_first" if nulls_first else "nulls_last")
    return parts


def _frame_parts(unit: str, start: Tuple[str, Optional[Decimal]], end: Optional[Tuple[str, Optional[Decimal]]]) -> List[str]:
    bounds = [start, *([end] if end is not None else [])]
    return [unit, *(p for kind, offset in bounds for p in ([_scalar_text(offset)] if offset is not None else []) + [kind])]


def _window_function_tree(key: WindowKey) -> List[str | NameNode]:
    """A window's function: a ranking or offset call as its text, an aggregation as its own column."""
    if key.function in WINDOW_FUNCTION_ARITIES:
        return [key.function, *map(key_tree, key.args)]
    agg = "percentile" if key.function == "percentile_cont" else key.function
    source, *rest = key.args
    order = list(BUILTIN_AGGREGATION_PARAM_ORDER.get(agg, ()))
    return [NameAggregate(
        source=NameStar(path=tuple(map(display_token, source.path))) if isinstance(source, StarKey) else key_tree(source),
        agg=agg, positionals=tuple(map(_value_tree, rest[len(order):])),
        named=tuple(zip(order, map(_value_tree, rest))),
        filter=None if key.filter is None else key_tree(key.filter),
    )]


def _window_tree(key: WindowKey) -> NameExpression:
    parts: List[str | NameNode] = _window_function_tree(key)
    parts.append("over")
    if key.partition:
        parts += ["partition_by", *map(key_tree, key.partition)]
    if key.order:
        parts.append("order_by")
        for item, desc, first in zip(key.order, key.descending, key.nulls_first, strict=True):
            parts += _order_item_parts(key_tree(item), descending=desc, nulls_first=first)
    if key.frame is not None:
        parts += _frame_parts(key.frame.unit, key.frame.start, key.frame.end)
    return NameExpression(parts=tuple(parts))


def key_tree(key: ValueKey) -> NameNode:  # NOSONAR(S3776) — explicit dispatch over every key kind, fail-closed tail.
    """``key``'s name tree."""
    if isinstance(key, FieldKey):
        return NameField(parts=(*map(display_token, key.path), key.leaf))
    if isinstance(key, FieldSqlKey):
        return NameField(parts=(*map(display_token, key.path), key.field_name))
    if isinstance(key, StarKey):
        return NameStar(path=tuple(map(display_token, key.path)))
    if isinstance(key, LiteralKey):
        return NameLiteral(text=_scalar_text(key.value))
    if isinstance(key, AttachedKey):
        return NameField(parts=("regroup", key.attach))
    if isinstance(key, AggregateKey):
        return _aggregate_tree(key)
    if isinstance(key, TransformKey):
        return _transform_tree(key)
    if isinstance(key, TimeTruncKey):
        return NameBucket(source=key_tree(key.source), granularity=_scalar_text(key.granularity))
    if isinstance(key, ArithmeticKey):
        if len(key.operands) == 1:
            return NameExpression(parts=(key.op, key_tree(key.operands[0])))
        joined: List[str | NameNode] = []
        for i, operand in enumerate(key.operands):
            joined += [key.op, key_tree(operand)] if i else [key_tree(operand)]
        return NameExpression(parts=tuple(joined))
    if isinstance(key, ScalarCallKey):
        return NameExpression(parts=(key.name, *map(_value_tree, key.args)))
    if isinstance(key, TimePointCmpKey):
        point: NameNode = NameLiteral(text=key.point)
        operand = key_tree(key.operand)
        return NameExpression(parts=(point, key.op, operand) if key.literal_on_left else (operand, key.op, point))
    if isinstance(key, InKey):
        return NameExpression(parts=(key_tree(key.field), "not in" if key.negated else "in", *map(key_tree, key.values)))
    if isinstance(key, SqlFragmentKey):
        return _fragment_tree(key)
    if isinstance(key, CastKey):
        return NameExpression(parts=("try_cast" if key.try_ else "cast", key_tree(key.source), "as", key.type_text.lower()))
    if isinstance(key, ArrayLiteralKey):
        return NameExpression(parts=tuple(map(key_tree, key.values)))
    if isinstance(key, ListSetKey):
        return key_tree(key.source)
    if isinstance(key, WindowKey):
        return _window_tree(key)
    if isinstance(key, RelativeGrainKey):
        return NameExpression(parts=(key.op, *map(key_tree, key.keys)))
    if isinstance(key, FillMemberKey):
        return NameExpression(parts=("fill", key_tree(key.member), key_tree(key.values)))
    if isinstance(key, AsOfKey):
        return NameExpression(parts=(AS_OF,) if key.index == 1 else (AS_OF, str(key.index)))
    raise TypeError(f"The namer has no rule for key kind {type(key).__name__}")


def name_of_key(key: ValueKey) -> str:
    """The composed (unfolded) name of ``key``."""
    return name_of(key_tree(key))


# --- parsed → tree -----------------------------------------------------------

#: An aggregation's declared parameter names, when its definition is known (``None``: unknown).
#: Called with the aggregation and its source's written route.
AggParams = Callable[[str, KeyPath], Optional[Sequence[str]]]


def _no_custom_params(_agg: str, _route: KeyPath) -> Optional[Sequence[str]]:
    return None


def _source_route(source: object) -> KeyPath:
    """The written route of ``source``'s first reference (``()``: bare or none)."""
    if isinstance(source, DottedRef):
        return tuple(source.parts[:-1])
    if isinstance(source, Ref):
        return ()
    for ref, _agg in walk_references(source):
        if isinstance(ref, DottedRef):
            return tuple(ref.parts[:-1])
    return ()


def _literal_text(node: SyntaxLiteral) -> str:
    return _scalar_text(node.value)


def _value_list(value: object, *, agg_params: AggParams) -> Tuple[NameNode, ...]:
    return tuple(parsed_tree(v, agg_params=agg_params) for v in value) if isinstance(value, tuple) else (
        parsed_tree(value, agg_params=agg_params),)


def _param_tree(value: object, *, agg_params: AggParams) -> NameNode:
    items = _value_list(value, agg_params=agg_params)
    return items[0] if len(items) == 1 and not isinstance(value, tuple) else NameExpression(parts=items)


def _agg_parameters(
    agg: str, *, route: KeyPath, agg_params: AggParams,
) -> Tuple[Optional[List[str]], List[str]]:
    """``agg``'s keyword names (``None``: any) and its positional parameter names."""
    if agg in BUILTIN_AGGREGATIONS:
        order = list(BUILTIN_AGGREGATION_PARAM_ORDER.get(agg, ()))
        return ["partition_by", "window", *order], order
    custom = agg_params(agg, route)
    if custom is None:
        return None, []
    return ["partition_by", "window", *custom], list(custom)


def _classified_args(
    call: AggCall, *, keywords: Optional[List[str]], order: List[str],
) -> Tuple[List[object], List[Tuple[str, object]]]:
    """``call``'s written positional and named arguments, a positional the registry names moved to its name."""
    positional: List[object] = []
    named: List[Tuple[str, object]] = list(call.kwargs)
    for item in call.args:
        if not isinstance(item, NamedArg):
            positional.append(item)
            continue
        param = item.name if keywords is None else match_name(name=item.name, declared=keywords, quoted=False)
        if param is None:
            positional.append(Cmp(op="==", left=Ref(name=item.name), right=item.value))
        else:
            named.append((param, item.value))
    named.extend(zip(order, positional))
    return positional[len(order):], named


def _parsed_aggregate(call: AggCall, *, agg_params: AggParams) -> NameAggregate:
    agg = normalize_aggregation_name(call.agg)
    keywords, order = _agg_parameters(agg, route=_source_route(call.source), agg_params=agg_params)
    positional, named = _classified_args(call, keywords=keywords, order=order)
    partition: Optional[Tuple[NameNode, ...]] = None
    params: List[Tuple[str, NameNode]] = []
    for k, v in named:
        if k == "partition_by":
            partition = _value_list(v, agg_params=agg_params)
        else:
            params.append((k, _param_tree(v, agg_params=agg_params)))
    source = call.source
    return NameAggregate(
        source=NameStar() if isinstance(source, StarSource) else parsed_tree(source, agg_params=agg_params),
        agg=agg, positionals=tuple(parsed_tree(p, agg_params=agg_params) for p in positional), named=tuple(params),
        filter=None if call.filter is None else parsed_tree(call.filter, agg_params=agg_params),
        partition=partition,
        distinct=call.distinct,
        order=tuple((parsed_tree(i.value, agg_params=agg_params), i.descending, i.nulls == "first")
                    for i in call.order),
    )


def _parsed_transform(call: TransformCall, *, agg_params: AggParams) -> NameTransform:
    op = call.op.lower()
    sort = _written_sort_keys(call)
    positionals: List[NameNode] = []
    named: List[Tuple[str, NameNode]] = []
    partition: Tuple[NameNode, ...] = ()
    direction: Optional[str] = None
    items = [*((call.input,) if sort is not None else ()), *call.args, *(NamedArg(name=k, value=v) for k, v in call.kwargs)]
    for item in items:
        keyword = item.name.lower() if isinstance(item, NamedArg) else None
        if not isinstance(item, NamedArg):
            positionals.append(parsed_tree(item, agg_params=agg_params))
        elif keyword == "partition_by":
            partition = _value_list(item.value, agg_params=agg_params)
        elif keyword == "direction" and isinstance(item.value, SyntaxLiteral):
            normalized = normalize_direction(item.value.value)
            direction = _literal_text(item.value) if normalized is None else _spelled_direction(
                op, descending=normalized == "desc")
        elif keyword != "order_by" or sort is None:
            named.append((item.name, _param_tree(item.value, agg_params=agg_params)))
    if sort is None:
        return NameTransform(op=op, input=parsed_tree(call.input, agg_params=agg_params), positionals=tuple(positionals),
                             named=tuple(named), partition=partition, direction=direction)
    direction = _spelled_direction(op, descending=sort.descending[0])
    later = tuple((parsed_tree(v, agg_params=agg_params), _direction_word(d))
                  for v, d in zip(sort.values[1:], sort.descending[1:], strict=True))
    return NameTransform(op=op, input=parsed_tree(sort.values[0], agg_params=agg_params), positionals=tuple(positionals),
                         named=tuple(named), partition=partition, direction=direction, later=later)


def _written_sort_keys(call: TransformCall) -> Optional[RankSortKeys]:
    """A rank-family call's written ``order_by=`` sort keys; ``None`` for any other call, or a malformed one."""
    items = order_by_items(call)
    if not items or not all(is_sort_item(i) for i in items):
        return None
    return RankSortKeys(values=tuple(i.source for i in items), descending=tuple(i.agg.lower() == "desc" for i in items))


def _joined_expression(op: str, operands: Iterable[NameNode]) -> NameExpression:
    parts: List[str | NameNode] = []
    for i, operand in enumerate(operands):
        parts += [op, operand] if i else [operand]
    return NameExpression(parts=tuple(parts))


def _parsed_window(call: WindowCall, *, agg_params: AggParams) -> NameExpression:
    parts: List[str | NameNode] = [parsed_tree(call.function, agg_params=agg_params), "over"]
    if call.partition:
        parts += ["partition_by", *(parsed_tree(p, agg_params=agg_params) for p in call.partition)]
    if call.order:
        parts.append("order_by")
        for item in call.order:
            parts += _order_item_parts(parsed_tree(item.value, agg_params=agg_params), descending=item.descending,
                                       nulls_first=item.nulls == "first")
    if call.frame is not None:
        parts += _frame_parts(call.frame.unit, call.frame.start, call.frame.end)
    return NameExpression(parts=tuple(parts))


def parsed_tree(  # NOSONAR(S3776) — explicit dispatch over every parsed kind, fail-closed tail.
    parsed: object, *, agg_params: AggParams = _no_custom_params,
) -> NameNode:
    """``parsed``'s name tree, each reference as written."""
    def sub(node: object) -> NameNode:
        return parsed_tree(node, agg_params=agg_params)

    if isinstance(parsed, Ref):
        return NameField(parts=(parsed.name,))
    if isinstance(parsed, DottedRef):
        if wildcard_ref(parsed):
            return NameStar(path=parsed.parts[:-1])
        return NameField(parts=parsed.parts)
    if isinstance(parsed, StarSource):
        return NameStar()
    if isinstance(parsed, SyntaxLiteral):
        return NameLiteral(text=_literal_text(parsed))
    if isinstance(parsed, TemporalLiteral):
        return NameExpression(parts=(parsed.kind.lower(), NameLiteral(text=parsed.text)))
    if isinstance(parsed, (Placeholder, BoundVariable)):
        return NameField(parts=(parsed.name,))
    if isinstance(parsed, (TupleLit, ArrayLit)):
        return NameExpression(parts=tuple(map(sub, parsed.elements)))
    if isinstance(parsed, AggCall):
        return _parsed_aggregate(parsed, agg_params=agg_params)
    if isinstance(parsed, TransformCall):
        return _parsed_transform(parsed, agg_params=agg_params)
    if isinstance(parsed, ScalarCall):
        return NameExpression(parts=(parsed.name, *map(sub, parsed.args)))
    if isinstance(parsed, DateTrunc):
        return NameBucket(source=sub(parsed.value), granularity=parsed.unit.lower())
    if isinstance(parsed, NamedArg):
        return NameExpression(parts=(NameField(parts=(parsed.name,)), "=", *_value_list(parsed.value, agg_params=agg_params)))
    if isinstance(parsed, Cast):
        return NameExpression(parts=("try_cast" if parsed.try_ else "cast", sub(parsed.source), "as",
                                  parsed.type_text.lower()))
    if isinstance(parsed, (Arith, Cmp)):
        right = parsed.right
        rhs = _value_list(right, agg_params=agg_params) if isinstance(right, tuple) else (sub(right),)
        return NameExpression(parts=(sub(parsed.left), parsed.op, *rhs))
    if isinstance(parsed, UnaryOp):
        return NameExpression(parts=(parsed.op, sub(parsed.operand)))
    if isinstance(parsed, BoolOp):
        return _joined_expression(parsed.op, map(sub, parsed.operands))
    if isinstance(parsed, WindowCall):
        return _parsed_window(parsed, agg_params=agg_params)
    if isinstance(parsed, AggOf):
        return NameExpression(parts=("agg", sub(parsed.argument)))
    if isinstance(parsed, RelativeGrain):
        return NameExpression(parts=(parsed.op, *map(sub, parsed.keys)))
    if isinstance(parsed, FillKey):
        return NameExpression(parts=("fill", sub(parsed.key), *(() if parsed.values is None else (sub(parsed.values),))))
    if isinstance(parsed, Filtered):
        return NameExpression(parts=(sub(parsed.operand), "filter", sub(parsed.condition)))
    if isinstance(parsed, InSubquery):
        return NameExpression(parts=(*map(sub, parsed.operands), "not in" if parsed.negated else "in", parsed.text))
    if isinstance(parsed, Quantified):
        return NameExpression(parts=(sub(parsed.left), parsed.op, parsed.quantifier, parsed.text))
    if isinstance(parsed, SUBQUERY_NODES):
        return NameExpression(parts=(parsed.text,))
    raise TypeError(f"The namer has no rule for parsed kind {type(parsed).__name__}")


def name_of_parsed(parsed: object, *, agg_params: AggParams = _no_custom_params) -> str:
    """The composed (unfolded) name of a parsed expression, each reference as written."""
    return name_of(parsed_tree(parsed, agg_params=agg_params))


def _route_owner(route: Sequence[PathToken], datasets_by_name: Dict[str, SlayerDataset]) -> Optional[SlayerDataset]:
    """The dataset ``route`` (an anchor, then relationships) reaches; ``None`` when it does not resolve."""
    root = datasets_by_name.get(route[0]) if route and isinstance(route[0], str) else None
    if root is None:
        return None
    try:
        walked = walk_terminal(root=root, path=route[1:], datasets_by_name=datasets_by_name, judge_revisits=False)
    except ValueError:  # SlayerError included: an ambiguous hop owns nothing
        return None
    return walked[0] if walked is not None else None


def dataset_agg_params(datasets: Iterable[SlayerDataset], *, prefix: Sequence[str] = ()) -> AggParams:
    """A custom aggregation's declared parameter names: its owner's, the dataset ``prefix`` plus its source's route
    reaches, as binding resolves it; else the first of ``datasets`` declaring it."""
    owners = list(datasets)
    by_name = {d.name: d for d in reversed(owners)}

    def params(agg: str, route: KeyPath) -> Optional[Sequence[str]]:
        owner = _route_owner((*prefix, *route), by_name)
        for candidate in [owner] if owner is not None else owners:
            definition = aggregation_definition(owner=candidate, agg=agg)
            if definition is not None:
                return definition.param_names
        return None

    return params


def _aliased_partition(value: object, aliases: Mapping[str, object]) -> object:
    if isinstance(value, tuple):
        return tuple(_aliased_partition(v, aliases) for v in value)
    if isinstance(value, Ref) and value.name in aliases:
        return aliases[value.name]
    return with_partition_aliases(value, aliases)


def with_partition_aliases(parsed: object, aliases: Mapping[str, object]) -> object:
    """``parsed`` with each ``partition_by=`` query alias replaced by the expression it names."""
    if not aliases:
        return parsed
    if isinstance(parsed, tuple):
        return tuple(with_partition_aliases(v, aliases) for v in parsed)
    if not isinstance(parsed, _BaseNode):
        return parsed
    if isinstance(parsed, NamedArg) and parsed.name == "partition_by":
        return parsed.model_copy(update={"value": _aliased_partition(parsed.value, aliases)})
    update: Dict[str, object] = {}
    if isinstance(parsed, (AggCall, TransformCall)):
        update["kwargs"] = tuple((k, _aliased_partition(v, aliases) if k == "partition_by"
                                  else with_partition_aliases(v, aliases)) for k, v in parsed.kwargs)
    for f in type(parsed).model_fields:
        if f not in update:
            update[f] = with_partition_aliases(getattr(parsed, f), aliases)
    return parsed.model_copy(update=update)


def name_of_text(text: str) -> str:
    """The composed name of a formula read only as text (a template whose variables the parser cannot keep)."""
    return _guarded(_sanitised(text.lower()).strip("_"), node=NameLiteral(text=text))


def derived_key(*, prefix: Sequence[str], name: str) -> str:
    """An unnamed entry's result key: its references' common anchored prefix, then its folded name, each spelled as a
    reference segment."""
    return qualified_reference(*prefix, fold_name(name))


# The four alias-derivation profiles, named so impossible combinations can't be built.
AggAliasProfile = Literal[
    # ``_cm_`` CTE + projection alias: prefixes source relation AND path; no leaf → star.
    "cross_dataset_cte",
    # The aggregate's output column inside its producer CTE: bare canonical name.
    "cte_schema",
    # A hidden slot's declared name: bare.
    "declared_name",
    # A saved aggregate's formula name: path relative to the stage.
    "stage_expression",
]

_PROFILES_WITHOUT_RELATION = ("cte_schema", "declared_name", "stage_expression")


def _strip_anchor(key: ValueKey, anchor: KeyPath) -> ValueKey:
    """``key`` with ``anchor`` removed from its row-level field paths; attached constituents untouched."""
    if isinstance(key, (AggregateKey, TransformKey)):
        return key
    if isinstance(key, (FieldKey, FieldSqlKey, StarKey)):
        return key.model_copy(update={"path": key.path[len(anchor):]})
    return cast(ValueKey, key.map_children(lambda child: _strip_anchor(child, anchor)))


def expression_source_leaf(source: ValueKey) -> str:
    """Result-key leaf of an expression aggregate source: its name read from its home path."""
    anchor = source_anchor_path(source)
    return name_of_key(_strip_anchor(source, anchor) if anchor else source)


def canonical_aggregate_alias(
    key: "AggregateKey",
    *,
    profile: AggAliasProfile,
    source_relation: Optional[str] = None,
) -> str:
    """An aggregate's internal alias: its name read from its source's home path (folded), as ``profile`` places it."""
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
    anchor = source_anchor_path(key.source)
    name = name_of_key(key.model_copy(update={"source": _strip_anchor(key.source, anchor)}) if anchor else key)
    # Host-grain and target-grain aggregates intern separately; ``_host`` keeps their columns distinct.
    canonical = fold_name(f"{name}_host" if key.locus == "host" else name)
    if profile in ("cte_schema", "declared_name"):
        return canonical
    # A source's anchor carries its relationship path, so ``count(customers.*)`` keeps the hop.
    path: Tuple[str, ...] = tuple(display_token(t) for t in anchor)
    if profile == "stage_expression":
        return qualified_reference(*path, canonical)
    assert source_relation is not None  # guaranteed by the validation above
    return result_key(source_relation=source_relation, path=path, leaf=canonical)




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


def base_identifier(field: Optional[DatasetField], *, name: str, dialect: SqlDialect | None) -> exp.Identifier:
    """The column a base ``field`` reads on ``dialect``; ``name`` for any other."""
    if field is None or not field.is_base:
        return key_identifier(name, quoted=False)
    return field.column(dialect)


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
    return denoted_identifier(ident, dialect=as_sql_dialect(dialect))


def denoted_live_name(name: str, *, dialect: str | SqlDialect | None) -> str:
    """The exact name a live name in SQLAlchemy's spelling denotes: a ``quoted_name`` or a name needing quotes as
    written (SQLAlchemy folds only a plain one), else folded."""
    return denoted_live(name, dialect=as_sql_dialect(dialect))


def column_spelling(name: str, *, dialect: SqlDialect | None) -> str:
    """The Ossie spelling of the column ``name`` denotes on ``dialect``: bare when it is a plain, unreserved name,
    else double-quoted."""
    if is_regular_name(name) and name.lower() not in SLAYER_RESERVED_KEYWORDS:
        return name
    return quoted_name(denoted_column(name, dialect=dialect))


def is_own_column(expression: FieldExpression | None, *, name: str, dialect: SqlDialect | None) -> bool:
    """Whether ``expression`` is field ``name``'s own column on ``dialect``: the name as written or its Ossie
    spelling, as a string or as portable ``sql`` with no dialect entry."""
    if isinstance(expression, ExpressionObject):
        expression = None if expression.nonportable_dialects else expression.sql
    return expression is not None and expression in (name, column_spelling(name, dialect=dialect))


def render_table_name(*, parts: Sequence[str], dialect: SqlDialect) -> str:
    """The stored ``sql_table`` naming the live table ``parts`` (``[[catalog.]schema.]table``)."""
    *qualifiers, name = [exp.Identifier(this=str(p), quoted=needs_quotes(p, dialect=dialect)) for p in parts]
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
