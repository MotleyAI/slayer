"""Typed plan shapes (``PlannedQuery`` et al.) the SQL generator compiles to SQL."""

from __future__ import annotations

from datetime import datetime

import functools
from enum import Enum, IntEnum
from typing import (
    AbstractSet, Dict, Hashable, Iterable, Iterator, List, Literal, Optional, Sequence, Tuple, TypeAlias, TypedDict, Union, cast,
)

from pydantic import BaseModel, InstanceOf, ConfigDict, Field, field_validator, model_validator

from slayer.core.enums import DataType, TypeKind
from slayer.core.errors import MaterialisationStageError, NonCellKey
from slayer.core.format import NumberFormat
from slayer.core.granularity import Granularity
from slayer.core.keys import (
    display_token,
    KeyPath,
    CLOCK_FUNCTIONS,
    is_slot_composite,
    AggregateKey,
    CastKey,
    LiteralKey,
    Phase,
    ScalarCallKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    WindowKey,
    _FrozenKey,
    walk_value_keys,
)
from slayer.core.models import DatasetField, EmptyValue, JoinedColumns, SlayerDataset
from slayer.core.relationship_walker import OrientedRelationship
from slayer.core.scope import StageSchema, StaleSpelling
from slayer.core.time_zones import CIVIL
from slayer.core.warnings import AbsentValueWarning, DateOnlyMidnightWarning, RepeatedRowsWarning
from slayer.ir.bound import BoundExpr, BoundFilter, GranularityConflict, WholeListRead
from slayer.ir.prebound import ModePolicy
from slayer.ir.source_bundle import ResolvedSourceBundle

SlotId = str
BoundFilterId = str


__all__ = [
    "AnswerSlot",
    "BoundFilterId",
    "CellWindowTime",
    "EmptyBaseGrainPlan",
    "JoinedList",
    "JoinedOperand",
    "JoinedStep",
    "JoinedTree",
    "MaskEntry",
    "MaskTyping",
    "OrderEntry",
    "EntityDedup",
    "PickedParam",
    "PlainProducerKernel",
    "PlannedAliasRelation",
    "PlannedGridCompletion",
    "PlannedJoinedRelation",
    "PlannedQuery",
    "PopulationWindow",
    "PopulationWindows",
    "ProjectionColumn",
    "PlannedRowBranch",
    "PlannedDomain",
    "PlannedRowSupply",
    "RowPlan",
    "ProducerKernel",
    "RankedGrainMember",
    "RankedProducerKernel",
    "RegroupAttachPlan",
    "RegroupSubstitution",
    "SemiJoinFilter",
    "SemiJoinHop",
    "SlotId",
    "Stage",
    "StageKind",
    "TrailingWindowProducerKernel",
    "TransformLayer",
    "ValueSlot",
    "emitted_plans",
    "is_spliced",
    "plan_has_semi_join_filters",
    "slots_in_phase",
    "validate_grain_determination",
]


class StageKind(IntEnum):
    """The relation in the emitted pipeline a value materialises in (P6/P11).

    Ordered: a value's inputs always materialise at an earlier stage. ``DERIVED``
    carries a 1-based ``level`` — only transforms stratify (D10): a value sits one
    level above the deepest transform it reads, composites rendering inline.
    """

    BASE = 0
    PRODUCER = 1
    COMBINED = 2
    DERIVED = 3


@functools.total_ordering
class Stage(BaseModel):
    """One materialisation stage: ``kind`` plus a 1-based ``level`` for DERIVED."""

    model_config = ConfigDict(frozen=True)

    kind: StageKind
    level: int = 0

    @model_validator(mode="after")
    def _level_matches_kind(self) -> "Stage":
        if self.kind is StageKind.DERIVED:
            if self.level < 1:
                raise ValueError("DERIVED stage requires a 1-based level >= 1")
        elif self.level != 0:
            raise ValueError(f"{self.kind.name} stage must not carry a level")
        return self

    def _order_key(self) -> Tuple[int, int]:
        return (int(self.kind), self.level)

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, Stage):
            return NotImplemented
        return self._order_key() < other._order_key()


class ValueSlot(BaseModel):
    """One materialised slot: identity is ``key`` (equal keys share a slot), rendering metadata here."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    id: SlotId
    key: ValueKey
    declared_name: str
    public_name: Optional[str] = None
    public_aliases: List[str] = Field(default_factory=list)
    #: The public aliases the user named explicitly (they carry no stale respellings).
    explicit_aliases: List[str] = Field(default_factory=list)
    hidden: bool = False
    phase: Phase
    #: Planner-assigned materialisation stage (P6); None only on a plan the
    #: staging pass has not run over — the generator refuses to render one.
    stage: Optional[Stage] = None
    #: Whether this value must be projected as a column of its own relation for
    #: a later stage / consumer (D4); a mask-only value renders as a predicate.
    needs_field: bool = False
    type: DataType
    element_type: Optional[DataType] = None
    type_is_explicit: bool = False
    preserve_native_type: bool = False
    is_dimension: bool = False
    expression: Optional[BoundExpr] = None
    format: Optional[NumberFormat] = None

    @property
    def cast_type(self) -> Optional[DataType]:
        """Return only casts that preserve the inferred database value; a Decimal is carried as it is (never cast), and
        an inferred timestamp is already one (a cast could only narrow its precision or drop its zone). A declared
        coercion is its own key's cast."""
        if self.type is DataType.ARRAY:
            return None
        if isinstance(self.key, CastKey) and self.key.declared:
            return None
        if self.type is DataType.DECIMAL:
            return DataType.DECIMAL
        if not self.type_is_explicit and (
            self.preserve_native_type
            or (self.type == DataType.INTEGER and self.phase != Phase.ROW)
            or self.type.kind is TypeKind.TIMESTAMP
        ):
            return None
        return self.type

    def alias_at(self, occurrence: int) -> str:
        """The alias of this slot's ``occurrence``-th (0-based) projection column."""
        return self.public_aliases[occurrence] if occurrence < len(self.public_aliases) else self.declared_name

    @model_validator(mode="after")
    def _hidden_invariant(self) -> "ValueSlot":
        if self.hidden and (self.public_name is not None or self.public_aliases):
            raise ValueError(
                f"ValueSlot(id={self.id!r}) is hidden but carries "
                f"public_name={self.public_name!r} / "
                f"public_aliases={self.public_aliases!r}; hidden slots "
                f"must have public_name=None and public_aliases=[]."
            )
        return self


class ProjectionColumn(BaseModel):
    """One public result column: the slot it projects, the alias it projects under, its own label and description."""

    slot_id: SlotId
    alias: str
    label: Optional[str] = None
    description: Optional[str] = None


class RankedGrainMember(BaseModel):
    """A grain member in both coordinate systems; one list so PARTITION BY and the join-back can't drift."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    host_slot_id: SlotId
    ranked_key: ValueKey


class TransformLayer(BaseModel):
    """Window/temporal transforms grouped so the generator emits them in the right order."""

    op: str
    slot_ids: List[SlotId]


class MaskTyping(str, Enum):
    """How a position expression evaluates: field (row-level) or metric (query grain)."""

    FIELD = "field"
    METRIC = "metric"


class SpineFactor(BaseModel):
    """The spine factor of a ``time_spine × P`` population: the bucket series its host reads —
    ``size`` steps of ``granularity`` from the bucket of ``lower``, kept where they overlap
    ``[lower, upper)``."""

    model_config = ConfigDict(frozen=True)

    granularity: Granularity
    lower: datetime
    upper: datetime
    size: int = Field(ge=1)
    #: The host's path to the spine field.
    path: KeyPath = ()


class MaskEntry(BaseModel):
    """One typed filter conjunct compiled to a hidden slot; the value masks, is never returned.

    ``stratum`` 0 = aggregate-free field conjunct defining the row population every
    producer sees; 1 = masks at its own grain (attached-ref field / metric)."""

    slot_id: SlotId
    typing: MaskTyping
    stratum: int
    # Mirrors ``BoundFilter.row_restriction``.
    row_restriction: bool = False


class AnswerSlot(BaseModel):
    """The slot a synthesized producer's reader reads for one declared root at one phase."""

    model_config = ConfigDict(frozen=True)

    root: ValueKey
    phase: Phase
    slot_id: SlotId


class OrderEntry(BaseModel):
    """One ORDER BY entry; the producing scope is classified at emission-side lowering."""

    slot_id: SlotId
    direction: Literal["asc", "desc"]
    phase: Phase
    #: ``"default"`` = NULLs last on every dialect; the dialect strategy owns the spelling.
    nulls: Literal["default", "first", "last"] = "default"


class EmptyBaseGrainPlan(BaseModel):
    """Host base has no columns of its own — ``_base`` is a one-row spine for the CROSS
    JOIN. ``host_filter_ids`` (if any) gate it via ``FROM <host> WHERE ... LIMIT 1``, the
    LIMIT stopping the N filtered rows from repeating the scalar N times.
    ``host_gated`` marks a population restricted by a correlated semi-join, so
    the spine builds the host FROM and applies the EXISTS even without a plain field mask."""

    host_filter_ids: List[BoundFilterId] = Field(default_factory=list)
    host_gated: bool = False


class ComputedKey(BaseModel):
    """A relationship key computed by an expression over its relation's source columns."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["computed"] = "computed"
    text: str


class WindowedKey(BaseModel):
    """A relationship key read as the column its relation materialises a windowed field in."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["windowed"] = "windowed"
    field: str


#: A non-physical relationship key (``None`` in its place: a physical column).
DerivedKey: TypeAlias = Union[ComputedKey, WindowedKey]


def derived_key(field: DatasetField) -> Optional[DerivedKey]:
    """How relationship key ``field`` is read: ``None`` for its physical column."""
    if field.windowed:
        return WindowedKey(field=field.name)
    return None if field.is_base else ComputedKey(text=field.definition_sql or field.name)


class KeyArgs(TypedDict):
    """``SemiJoinHop``'s key fields, as ``SemiJoinHop.key_args`` builds them."""

    join_pairs: Tuple[Tuple[str, str], ...]
    quoted: Tuple[Tuple[bool, bool], ...]
    computed: Tuple[Tuple[Optional[DerivedKey], Optional[DerivedKey]], ...]


class SemiJoinHop(BaseModel):
    """One node of a semi-join correlation tree, joined from its parent node (the
    producer root for a first hop) on oriented PHYSICAL ``join_pairs`` (parent_col, hop_col).
    ``node_path`` is the node's identity — repeated datasets bind distinct aliases."""

    model_config = ConfigDict(frozen=True)

    to: str
    join_pairs: Tuple[Tuple[str, str], ...]
    #: Per pair, whether each key's stored SQL quotes its physical name (``DatasetField.physical_quoted``).
    quoted: Tuple[Tuple[bool, bool], ...] = ()
    #: Per pair, each side's derived key (``None``: a physical key).
    computed: Tuple[Tuple[Optional[DerivedKey], Optional[DerivedKey]], ...] = ()
    node_path: KeyPath
    #: The declared edge is LEFT (default) rather than INNER — the null-rejection
    #: analysis's input (a declared-INNER hop is never null-extended).
    declared_left: bool = True
    #: The hop renders LEFT-joined from a one-row spine (its NULL extension can
    #: satisfy the predicate); otherwise today's inner correlation.
    null_extended: bool = False
    #: A list child hop: the parent node's list field, unnested from the parent's row.
    lateral: Optional[str] = None
    #: A provably but untrusted to-one hop: its target is read through its distinct projection.
    untrusted: bool = False
    #: A conditioned hop's edge, oriented from the parent node to the hop; its condition joins it beside the pairs.
    edge: Optional[OrientedRelationship] = None

    @property
    def node_id(self) -> str:
        return "/".join(map(display_token, self.node_path))

    @staticmethod
    def key_args(keys: Sequence[Tuple[DatasetField, DatasetField]]) -> KeyArgs:
        """``join_pairs``, ``quoted`` and ``computed`` of oriented key field pairs."""
        return {
            "join_pairs": tuple((s.key_name, t.key_name) for s, t in keys),
            "quoted": tuple((s.physical_quoted, t.physical_quoted) for s, t in keys),
            "computed": tuple((derived_key(s), derived_key(t)) for s, t in keys),
        }


class SemiJoinFilter(BaseModel):
    """One correlated EXISTS pushed into a producer: ``hops`` (parents first) form
    the subquery's join tree; ``conjuncts`` (producer-root coordinates, paths =
    tree-node paths) AND together inside it; ``filter_texts`` are diagnostics."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    hops: List[SemiJoinHop]
    conjuncts: List[ValueKey]
    filter_texts: List[Optional[str]] = Field(default_factory=list)

    @property
    def outer_list_only(self) -> bool:
        """A filter on the outer row's own list elements: it needs no correlated subquery of its own."""
        return len(self.hops) == 1 and self.hops[0].lateral is not None


class RegroupSubstitution(BaseModel):
    """One consumed aggregate: ``placeholder`` resolves to ``producer_slot_id``'s column,
    reading ``empty_value`` where the producer has no row for the cell."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    placeholder: ValueKey
    producer_slot_id: SlotId
    original_key: ValueKey
    empty_value: EmptyValue


class PlainProducerKernel(BaseModel):
    """A grouped-aggregate producer (the default)."""

    kind: Literal["plain"] = "plain"


class EntityDedup(BaseModel):
    """Association's level 1 under a ranked / windowed reducer: one row per (cell, entity) picking each input once."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    #: The root's identity keys in the producer's coordinates.
    entity_keys: List[ValueKey] = Field(default_factory=list)


def _row_ranking_key(key: Optional[ValueKey]) -> Optional[ValueKey]:
    """A kernel's ranking key is a row value of the rows it ranks: no unsubstituted aggregate or transform."""
    if key is not None and any(isinstance(k, (AggregateKey, TransformKey)) for k in walk_value_keys(key)):
        raise ValueError(f"a ranking key is a row value, never an aggregate or transform: {key!r}")
    return key


class RankedProducerKernel(BaseModel):
    """A ``first``/``last`` producer: one row per grain group, picked by ranking."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    kind: Literal["ranked"] = "ranked"
    agg: Literal["first", "last"]
    ranking_time_key: ValueKey
    #: Set when associating: the ranking runs over the deduplicated entity rows.
    association: Optional[EntityDedup] = None

    _ranking_key_is_row_value = field_validator("ranking_time_key")(_row_ranking_key)


class PickedParam(BaseModel):
    """An aggregation parameter lifted onto the two-level kernel: picked once per
    level-1 cell as ``MAX(<key>) AS _p<i>`` (rendered through the scope) and read by
    level 2 as ``_base._p<i>``."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    key: ValueKey


class CellWindowTime(BaseModel):
    """A trailing window over an operand's cells: each cell's window time ``time`` (its bucket start), a value of
    ``bucket``."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    time: ValueKey
    bucket: TimeTruncKey


class TrailingWindowProducerKernel(BaseModel):
    """A trailing-window producer: per bucket, aggregate source rows (an operand's cells) in the trailing interval."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    kind: Literal["trailing-window"] = "trailing-window"
    window_raw: str
    window_parts: List[Tuple[int, str]]
    window_granularity: Granularity
    bucket_slot_id: SlotId
    #: ROW filters inherited into ``_src`` — frame bounds excluded.
    src_where_filter_ids: List[BoundFilterId] = Field(default_factory=list)
    #: Set for a windowed ``first``/``last``: the field ``_src`` ranks by within
    #: the interval (``_w_rank``); the outer picks rank 1 per bucket.
    ranking_time_key: Optional[ValueKey] = None
    #: Reference-bearing parameters (field / attached-aggregate / field-naming
    #: default) read per interval row as ``_src._w_p<i>``; literals never lift.
    picked_params: List[PickedParam] = Field(default_factory=list)
    #: The population's cells at this producer's grain (a host-rooted plan): the
    #: window is evaluated at each, home rows in its interval or not.
    endpoints: Optional["PlannedQuery"] = None
    #: The producer's grain keys in ``endpoints``' column order.
    endpoint_keys: List[ValueKey] = Field(default_factory=list)
    #: Set when associating: each frame's rows dedup per (bucket, cell, entity) before the reducer.
    association: Optional[EntityDedup] = None
    #: Set over an operand's cells: an interval row's time is its cell's bucket start.
    cell_time: Optional[CellWindowTime] = None

    _ranking_key_is_row_value = field_validator("ranking_time_key")(_row_ranking_key)


class AssociationProducerKernel(BaseModel):
    """A distinct-entity association producer: level 1 groups by
    (grain × the root's ``entity_keys``) picking each input once per entity;
    level 2 aggregates over the picked rows per grain. ``entity_keys`` are the
    root's unique-key fields in the producer's coordinates.

    ``null_safe`` keeps NULL entity cells as distinct cells instead of
    excluding them — a re-aggregation's entity is an inner-grain cell whose NULL
    component is its own cell (null-safe second-order aggregation).

    ``picked_params`` are the aggregation parameters the grain
    determines, each picked once per level-1 cell alongside the aggregate's own
    value; level 2 reads them as ``_base._p<i>``."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    kind: Literal["association"] = "association"
    entity_keys: List[ValueKey] = Field(default_factory=list)
    null_safe: bool = False
    picked_params: List[PickedParam] = Field(default_factory=list)
    #: A ``first`` / ``last`` over an aggregate: level 2 picks the value of the cell with the least / greatest key.
    ranking_key: Optional[ValueKey] = None


ProducerKernel = Union[
    PlainProducerKernel, RankedProducerKernel, TrailingWindowProducerKernel,
    AssociationProducerKernel,
]


class RegroupAttachPlan(BaseModel):
    """A planner-synthesized producer (isolated ``_cm_*`` CTE) attached on its partition
    grain via the null-safe grain join, without changing consumer cardinality.
    ``attach_phase`` is ``"row"`` (base FROM, before aggregation), ``"combined"`` (after),
    or ``"shifted"`` (the frame-free relation a ``time_shift`` slot ``shift_of`` looks up,
    reading ``answer_slot_id``; no substitutions)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    producer_plan: "PlannedQuery"
    alias_hint: str
    attach_phase: Literal["row", "combined", "shifted"] = "row"
    shift_of: Optional[SlotId] = None
    answer_slot_id: Optional[SlotId] = None
    kernel: ProducerKernel = Field(
        default_factory=PlainProducerKernel, discriminator="kind",
    )
    join_pairs: List[Tuple[ValueKey, SlotId]] = Field(default_factory=list)
    substitutions: List[RegroupSubstitution] = Field(default_factory=list)
    #: A re-aggregation's operand: its consumer reads its rows as its own (every key a substitution), never joins it.
    drives: bool = False
    partition_display: List[str] = Field(default_factory=list)
    broadcast_metric: Optional[str] = None
    broadcast_dimensions: List[Tuple[str, str]] = Field(default_factory=list)
    # The broadcast aggregate in canonical form (query-spelled references), and the ``partition_by=`` returning its values.
    broadcast_call: Optional[str] = None
    broadcast_partition_by: List[str] = Field(default_factory=list)
    # Associate-mode counterparts: the aggregate resolved by
    # distinct-entity association, and the unattributable dimensions its cells
    # are not additive across (empty for an explicit ``partition_by=`` grain).
    associated_metric: Optional[str] = None
    associated_dimensions: List[str] = Field(default_factory=list)
    # The unique keys the association's grain covers that are not cell keys.
    associated_non_cell_keys: List[NonCellKey] = Field(default_factory=list)
    # A producer over an unrelated dataset (its product-hop spelling), the population it
    # meets, and the public metrics reading it.
    unrelated_dataset: Optional[str] = None
    unrelated_population: Optional[str] = None
    unrelated_metrics: List[str] = Field(default_factory=list)
    # Reachable-but-unsafe conjuncts inlined on a home-rooted association
    # producer's joins: carried here since ``semi_join_filters`` is
    # empty for association producers, so the informational entry a semi-join
    # push would raise is kept.
    association_restricted_filter_texts: List[str] = Field(default_factory=list)
    # Public metric names for a population semi-join inherited into a host-rooted
    # producer: the informational entry names each of the producer's own
    # public metrics (a producer may carry several), not its internal stage alias.
    population_semi_join_metrics: List[str] = Field(default_factory=list)
    # Public metric name for a semi-join pushed into a target-rooted producer whose
    # ``alias_hint`` is the CANONICAL stage alias: the informational entry
    # names the public metric, not that internal alias.
    semi_join_metric: Optional[str] = None
    # Degenerate second-order aggregation: the re-aggregation whose
    # operand grain equals the outer grain (the identity), with both grains for
    # the warning.
    degenerate_metric: Optional[str] = None
    degenerate_operand_grain: List[str] = Field(default_factory=list)
    degenerate_outer_grain: List[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _shift_fields_only_on_shifted(self) -> "RegroupAttachPlan":
        shifted = self.attach_phase == "shifted"
        if shifted != (self.shift_of is not None) or shifted != (self.answer_slot_id is not None):
            raise ValueError("shift_of / answer_slot_id are set exactly on a shifted attach")
        return self

    @model_validator(mode="after")
    def _producer_plan_has_its_dataset(self) -> "RegroupAttachPlan":
        if self.producer_plan.render_source_dataset is None:
            raise ValueError("a producer plan carries its own dataset")
        return self

    @property
    def producer_root(self) -> str:
        """The dataset the producer is rooted at."""
        return cast(SlayerDataset, self.producer_plan.render_source_dataset).name


class JoinedList(BaseModel):
    """An ``unnest`` list operand's source: joined column ``values`` holds the list, ``parent`` its alias's identity."""

    model_config = ConfigDict(frozen=True)

    values: str
    parent: str
    element: Optional[DataType] = None


class JoinedOperand(BaseModel):
    """One alias of a joined relation: its operand ``dataset``, the fields it projects and their ``columns``,
    ``identity`` the fields whose tuple identifies a row (empty: a row number over every field); ``unnest``: a list's
    elements instead."""

    model_config = ConfigDict(frozen=True)

    alias: str
    dataset: str
    fields: Tuple[str, ...]
    columns: JoinedColumns
    identity: Tuple[str, ...] = ()
    unnest: Optional[JoinedList] = None


class JoinedStep(BaseModel):
    """One join: its ``type``, its right side (an operand or a parenthesised tree), and its condition over the
    joined relation's fields (``None`` for a cross join)."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    type: Literal["inner", "left", "right", "full", "cross"]
    right: JoinedOperand | JoinedTree
    condition: Optional[ValueKey] = None


class JoinedTree(BaseModel):
    """A join tree: ``first`` joined left to right by ``steps``."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    first: JoinedOperand
    steps: Tuple[JoinedStep, ...] = ()

    def operands(self) -> List[JoinedOperand]:
        out = [self.first]
        for step in self.steps:
            out.extend(step.right.operands() if isinstance(step.right, JoinedTree) else [step.right])
        return out


class PlannedJoinedRelation(BaseModel):
    """A joined population's relation (semantics Axiom 16): every alias's fields and identity, each alias
    identified once per statement."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["joined"] = "joined"
    tree: JoinedTree
    #: ``(column, identity columns)``: each joint-rows identity, one number per combination of those identities.
    joints: Tuple[Tuple[str, Tuple[str, ...]], ...] = ()


class PlannedAliasRelation(BaseModel):
    """The distinct rows of one alias of joined relation ``source``, or of several (their joint rows): its fields,
    keyed by its identity."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["alias"] = "alias"
    source: str
    alias: str
    #: ``(joined-relation column, field)`` pairs.
    columns: Tuple[Tuple[str, str], ...]
    identity: str
    #: The rows' identity field.
    key: str
    #: The identities of which one at least is present in a row (empty: ``identity``).
    present: Tuple[str, ...] = ()


class SetRelationInput(BaseModel):
    """One input of a set relation: its stage relation and its columns, by position."""

    relation: str
    columns: List[str]


class PlannedSetRelation(BaseModel):
    """A set operation over stage relations, combined left to right: relation ``name`` with ``columns`` typed
    ``types``, each input's columns cast to them by position."""

    name: str
    operation: str
    all: bool = False
    inputs: List[SetRelationInput]
    columns: List[str]
    types: List[DataType]


class AttachedType(BaseModel):
    """An attached value's resolved types, as the plan that minted it types its original."""

    model_config = ConfigDict(frozen=True)

    value: Optional[DataType] = None
    element: Optional[DataType] = None
    native: bool = False


class PopulationWindow(BaseModel):
    """One query window over the population's rows, computed as ``column``."""

    model_config = ConfigDict(frozen=True)

    key: WindowKey
    column: str
    datatype: Optional[DataType] = None


class PopulationWindows(BaseModel):
    """Query windows over a keyless population (queries/window-functions): computed in a layer beneath the plan, over
    the population rows ``conjuncts`` and ``semi_joins`` keep, each read by the plan as a column of its population."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    windows: Tuple[PopulationWindow, ...]
    conjuncts: Tuple[BoundFilter, ...] = ()
    semi_joins: Tuple["SemiJoinFilter", ...] = ()

    def extended(self, dataset: SlayerDataset, *, zone: Optional[str]) -> SlayerDataset:
        """``dataset`` with each window a column of its rows."""
        taken = {f.name for f in dataset.fields}
        columns = [window_field(w.column, datatype=w.datatype, zone=zone)
                   for w in self.windows if w.column not in taken]
        return dataset.model_copy(update={"fields": [*dataset.fields, *columns]}) if columns else dataset


def window_field(name: str, *, datatype: Optional[DataType], zone: Optional[str]) -> DatasetField:
    """A query window's column beneath its plan: a value already read, so reading it converts nothing again (under
    ``zone`` a timestamp is that zone's wall clock, as a stage output's)."""
    if zone is not None and datatype is DataType.DATETIME_TZ:
        datatype = DataType.DATETIME
    return DatasetField.model_construct(
        name=name, hidden=True, datatype=datatype, time_zone=CIVIL if datatype is DataType.DATETIME else None,
    ).with_native(None).exactly_spelled()


class PlannedGridCompletion(BaseModel):
    """Complete the grid of selected dimensions (cross-join distinct in-scope values, left-join results)."""

    model_config = ConfigDict(frozen=True)

    completed_slot_ids: Tuple[SlotId, ...]
    fill_value: Optional[Union[bool, int, float, str]] = None


class PlannedQuery(BaseModel):
    """The fully typed plan for one query stage, consumed by the SQL generator."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    @property
    def stage_field_relation(self) -> str:
        """The relation this stage's field names drop from its result keys."""
        return self.field_relation if self.field_relation is not None else self.source_relation

    source_relation: str
    #: The relation a stage's field names drop from its result keys: its dimension anchor in an inferred stage
    #: (``""``: none, for the unit or a product), else ``source_relation``.
    field_relation: Optional[str] = None
    #: Every value slot, in plan order: intern order, stably grouped ROW, AGGREGATE, POST by the planner.
    slots: List[ValueSlot] = Field(default_factory=list)
    #: A synthesized producer's declared roots, each by (root, phase): the slot its reader reads.
    answer_slots: List[AnswerSlot] = Field(default_factory=list)
    regroup_attach_plans: List["RegroupAttachPlan"] = Field(default_factory=list)
    transform_layers: List[TransformLayer] = Field(default_factory=list)
    # Typed filter conjuncts over hidden slots.
    masks: List[MaskEntry] = Field(default_factory=list)
    projection: List[SlotId] = Field(default_factory=list)
    #: ``projection``'s columns with their per-column metadata; derived bare when a plan is built without them.
    columns: List[ProjectionColumn] = Field(default_factory=list)
    order: List[OrderEntry] = Field(default_factory=list)
    limit: Optional[int] = None
    offset: Optional[int] = None
    stage_schema: Optional[StageSchema] = None
    # Sibling stage relations this stage's statement reads, in plan order.
    stage_reads: List[str] = Field(default_factory=list)
    # The per-stage dataset universe this stage was planned (and renders) against.
    stage_bundle: Optional[ResolvedSourceBundle] = None
    # An inferred stage emitted from a base other than its host: the universe at that base (semantics Law 6).
    emitted_bundle: Optional[ResolvedSourceBundle] = None
    #: The statement's attached values' types, by attach id; every stage carries the same table.
    attached_types: Dict[str, AttachedType] = Field(default_factory=dict)
    # Set on a spliced dataset's stages read under conflicting variables; fatal if emitted.
    splice_conflict: Optional[str] = None
    # Stale flat-name spellings bound while planning this stage.
    stale_spellings: List[StaleSpelling] = Field(default_factory=list)
    # ``whole_periods_only`` granularity pairs on one field that do not nest.
    granularity_conflicts: List[GranularityConflict] = Field(default_factory=list)
    whole_list_reads: List[WholeListRead] = Field(default_factory=list)
    date_only_notices: List[DateOnlyMidnightWarning] = Field(default_factory=list)
    #: Each duplicate-sensitive aggregation over rows a join may have repeated (queries/joined-relations).
    repeated_rows: List[RepeatedRowsWarning] = Field(default_factory=list)
    absent_values: List[AbsentValueWarning] = Field(default_factory=list)
    # Active-TD slot (None if none); time-needing transforms use it for the OVER ORDER BY.
    active_time_dimension_slot_id: Optional[SlotId] = None
    render_source_dataset: Optional[InstanceOf[SlayerDataset]] = None
    # Dimension / time-dimension position slots in order; ``None`` iff raw-row mode.
    grain: Optional[List[SlotId]] = Field(default_factory=list)
    # Each grain member no column shows, with the hidden stage column a later stage reads it through.
    stage_keys: List[Tuple[SlotId, str]] = Field(default_factory=list)
    # Hidden slots a producer joins back on that the grain determines (semantics Axiom 5), read at its cells.
    carried: List[SlotId] = Field(default_factory=list)
    # Time-dim fields where an explicit bound is a FRAME bound, not a population filter.
    frame_bound_fields: List[ValueKey] = Field(default_factory=list)
    empty_base_plan: Optional[EmptyBaseGrainPlan] = None
    # Filters pushed into this (producer) plan as correlated EXISTS semi-joins.
    semi_join_filters: List[SemiJoinFilter] = Field(default_factory=list)
    # Query windows over its keyless population, computed beneath it.
    population_windows: Optional[PopulationWindows] = None
    # The host of a spine population renders its spine as this bucket series.
    spine: Optional[SpineFactor] = None
    # This stage's own resolved ``to_many_handling``.
    mode_policy: ModePolicy = ModePolicy()
    # An inferred stage's rows when several sources supply them: the union of the branches' cells.
    row_supply: Optional["PlannedRowSupply"] = None
    # An inferred stage's row plan, when its metrics plan its rows.
    row_plan: Optional["RowPlan"] = None
    # A transform producer's rows when an attached constituent supplies cells (semantics Axiom 11.6).
    domain: Optional["PlannedDomain"] = None
    # A stage that is a joined relation, or one alias's rows of it, rendered from it instead of slots.
    relation: PlannedJoinedRelation | PlannedAliasRelation | None = None
    #: The set relation this stage reads as its population, rendered just before it.
    set_relation: Optional[PlannedSetRelation] = None
    #: Grid completion over selected grain dimensions (cross-join distinct in-scope values, left-join results).
    complete_grid: Optional[PlannedGridCompletion] = None

    @model_validator(mode="after")
    def _projection_is_public_and_well_formed(self) -> "PlannedQuery":
        """``projection`` is the one public column list: no hidden slot, no slot over its declared-name count."""
        by_id = {slot.id: slot for slot in self.slots}
        counts: Dict[SlotId, int] = {}
        for sid in self.projection:
            counts[sid] = counts.get(sid, 0) + 1
        for sid, count in counts.items():
            slot = by_id.get(sid)
            if slot is None:
                continue
            if slot.hidden:
                raise ValueError(
                    f"hidden slot {sid!r} appears in the public projection; "
                    f"hidden slots carry no public name and must be absent",
                )
            declared = len(slot.public_aliases) or (1 if slot.public_name else 0)
            if declared and count > declared:
                raise ValueError(
                    f"slot {sid!r} appears {count} times in the public "
                    f"projection but declares only {declared} public name(s) "
                    f"{list(slot.public_aliases) or [slot.public_name]!r} — "
                    f"the extra occurrence would emit a duplicate column",
                )
        return self

    @model_validator(mode="after")
    def _columns_match_projection(self) -> "PlannedQuery":
        """``columns`` are ``projection``'s, each under the alias the generator names its occurrence by."""
        by_id = {s.id: s for s in self.slots}
        seen: Dict[SlotId, int] = {}
        expected: List[Tuple[SlotId, str]] = []
        for sid in self.projection:
            n = seen.get(sid, 0)
            seen[sid] = n + 1
            slot = by_id.get(sid)
            expected.append((sid, slot.alias_at(n) if slot is not None else sid))
        if not self.columns:
            self.columns = [ProjectionColumn(slot_id=sid, alias=alias) for sid, alias in expected]
        elif [(c.slot_id, c.alias) for c in self.columns] != expected:
            raise ValueError(
                f"projection columns {[(c.slot_id, c.alias) for c in self.columns]!r} disagree with the "
                f"projection's slot aliases {expected!r}",
            )
        return self

    @model_validator(mode="after")
    def _order_slots_unique(self) -> "PlannedQuery":
        """``order`` names each slot at most once (a repeated ORDER BY term is invalid on some dialects)."""
        ids = [e.slot_id for e in self.order]
        repeated = sorted({sid for sid in ids if ids.count(sid) > 1})
        if repeated:
            raise ValueError(f"order repeats slot(s) {repeated}")
        return self

    @model_validator(mode="after")
    def _shifted_attaches_target_shift_slots(self) -> "PlannedQuery":
        """Each ``time_shift`` slot of this plan has exactly one shifted attach."""
        by_id = {s.id: s for s in self.slots}
        seen: set = set()
        for attach in self.regroup_attach_plans:
            if attach.attach_phase == "shifted":
                seen.add(_check_shifted_attach(attach=attach, by_id=by_id, seen=seen))
        orphans = sorted(
            s.id for s in by_id.values()
            if isinstance(s.key, TransformKey) and s.key.op == "time_shift"
            and s.id not in seen
        )
        if orphans:
            raise ValueError(f"time_shift slot(s) {orphans} have no shifted attach")
        return self

    @model_validator(mode="after")
    def _materialisation_stage_invariant(self) -> "PlannedQuery":
        """Every value carries one stage, and no value references a value staged
        later than itself (it would render before its inputs). Recurses into
        every producer plan (D7)."""
        _validate_stage_order(self)
        return self

    @model_validator(mode="after")
    def _grain_determination_invariant(self) -> "PlannedQuery":
        """No ``_base`` column of a grouped plan widens its grain (recursive)."""
        validate_grain_determination(self)
        return self

    @property
    def statement_bundle(self) -> Optional[ResolvedSourceBundle]:
        """The universe this stage's statement renders against."""
        return self.emitted_bundle if self.emitted_bundle is not None else self.stage_bundle


def validate_grain_determination(pq: "PlannedQuery") -> None:
    """In a grouped plan every BASE ROW column is grain-determined; recurses into producers."""
    if pq.grain is not None:
        _check_grain_determined(pq)
    for attach in pq.regroup_attach_plans:
        validate_grain_determination(attach.producer_plan)


def _check_grain_determined(pq: "PlannedQuery") -> None:
    slots = pq.slots
    grain_ids = {*(pq.grain or ()), *pq.carried}
    determined: Dict[ValueKey, bool] = {s.key: True for s in slots if s.id in grain_ids}
    row_attach_hosts: Dict[ValueKey, List[ValueKey]] = {
        sub.placeholder: [host for host, _ in attach.join_pairs]
        for attach in pq.regroup_attach_plans if attach.attach_phase == "row"
        for sub in attach.substitutions
    }

    def is_determined(key: ValueKey) -> bool:
        if key not in determined:
            determined[key] = False  # cycle guard
            if isinstance(key, LiteralKey):
                determined[key] = True
            elif key in row_attach_hosts:
                determined[key] = all(is_determined(h) for h in row_attach_hosts[key])
            elif is_slot_composite(key):
                determined[key] = all(is_determined(c) for c in key.children())
        return determined[key]

    for slot in slots:
        if (
            slot.needs_field and slot.phase is Phase.ROW
            and slot.stage is not None and slot.stage.kind is StageKind.BASE
            and not is_determined(slot.key)
        ):
            raise MaterialisationStageError(
                f"plan on {pq.source_relation!r} projects row value {slot.id!r} from "
                f"_base that its grain does not determine; it would widen the grain.",
            )


def slots_in_phase(slots: Iterable[ValueSlot], *, phase: Phase) -> List[ValueSlot]:
    """The slots of ``slots`` whose ``ValueSlot.phase`` is ``phase``, in stored order."""
    return [s for s in slots if s.phase is phase]


def _check_shifted_attach(
    *, attach: RegroupAttachPlan, by_id: Dict[SlotId, ValueSlot], seen: set,
) -> SlotId:
    """Validate one shifted attach; return the time_shift slot it targets."""
    slot = by_id.get(attach.shift_of) if attach.shift_of is not None else None
    if slot is None or not (
        isinstance(slot.key, TransformKey) and slot.key.op == "time_shift"
    ):
        raise ValueError(
            f"shifted attach targets {attach.shift_of!r}, not a time_shift slot",
        )
    if slot.id in seen:
        raise ValueError(f"duplicate shifted attach for slot {slot.id!r}")
    if attach.substitutions:
        raise ValueError("a shifted attach substitutes nothing")
    if attach.answer_slot_id not in {s.id for s in attach.producer_plan.slots}:
        raise ValueError(
            f"shifted attach answer slot {attach.answer_slot_id!r} is not a producer slot",
        )
    return slot.id


def _transforms_read(key: ValueKey):
    """Yield the ``TransformKey``s ``key`` reads: composites are transparent, a
    transform or aggregate is terminal (D3/D10 traversal)."""

    def visit(node: ValueKey):
        if isinstance(node, TransformKey):
            yield node
            return
        if isinstance(node, AggregateKey):
            return
        for child in node.children():
            yield from visit(child)

    for child in key.children():
        yield from visit(child)


def _check_no_later_reference(slot: "ValueSlot", *, by_key: Dict) -> None:
    for ref in walk_value_keys(slot.key):
        if ref is slot.key:
            continue
        dep = by_key.get(ref)
        if dep is None or dep is slot:
            continue
        assert slot.stage is not None and dep.stage is not None
        if slot.stage < dep.stage:
            raise MaterialisationStageError(
                f"value {slot.id!r} (stage {slot.stage.kind.name}) "
                f"references {dep.id!r} staged later "
                f"({dep.stage.kind.name}); it would render before its "
                f"inputs are materialised.",
            )


def _check_transform_strictness(slot: "ValueSlot", *, by_key: Dict) -> None:
    """D7 explicit strictness: a value is staged strictly later than every
    transform it reads (a composite operand renders inline, so a consumer
    may share a composite's level — never a transform's). A transform
    read must resolve to a slot: nothing else can ever emit it."""
    for t_key in _transforms_read(slot.key):
        dep = by_key.get(t_key)
        if dep is None:
            raise MaterialisationStageError(
                f"value {slot.id!r} reads a transform "
                f"({t_key.op!r}) that no slot in this plan materialises.",
            )
        if dep is slot:
            continue
        assert slot.stage is not None and dep.stage is not None
        if dep.stage >= slot.stage:
            raise MaterialisationStageError(
                f"value {slot.id!r} (stage {slot.stage.kind.name} level "
                f"{slot.stage.level}) must be staged strictly later than "
                f"the transform {dep.id!r} it reads (level "
                f"{dep.stage.level}).",
            )


def _validate_stage_order(pq: "PlannedQuery") -> None:
    """Enforce the materialisation-stage invariant on one plan and, recursively,
    every producer plan it attaches."""
    slots = pq.slots
    unstaged = [s.id for s in slots if s.stage is None]
    if unstaged:
        raise MaterialisationStageError(
            f"plan on {pq.source_relation!r} leaves value(s) {sorted(unstaged)} "
            f"unstaged; every value must carry one materialisation stage.",
        )
    by_key = {s.key: s for s in slots}
    for slot in slots:
        # A computed-dimension slot resolves by its grouped alias (BASE); its
        # internals (a placeholder joined into _base) are dependency-terminal and
        # impose no ordering (Codex F7).
        if slot.is_dimension:
            continue
        _check_no_later_reference(slot, by_key=by_key)
        _check_transform_strictness(slot, by_key=by_key)
    for attach in pq.regroup_attach_plans:
        _validate_stage_order(attach.producer_plan)


class PlannedRowBranch(BaseModel):
    """A row source's cells (a dimension-only plan), kept where they agree with each ``restrict`` branch on the
    columns they share; ``extra`` names its agreement columns beyond the grain it supplies, projected away after."""

    cells: PlannedQuery
    restrict: List["PlannedRowBranch"] = Field(default_factory=list)
    extra: List[str] = Field(default_factory=list)


class PlannedFill(BaseModel):
    """A filled grain member's fill set (semantics Axiom 15): ``cells`` projects its values, one column, crossed with
    the other members' tuples in the member's column ``column``."""

    column: str
    cells: PlannedQuery


class PlannedRowSupply(BaseModel):
    """The rows of an inferred stage: the null-safe union of its branches' cells (semantics 12.4), each ``fills``
    member crossed with every value of its fill set."""

    branches: List[PlannedRowBranch]
    fills: List[PlannedFill] = Field(default_factory=list)


class RowPlan(BaseModel):
    """How an inferred stage's rows are planned from its metrics: the base its statement is emitted from, whether its
    rows are a supply of their own, the datasets supplying them, and its product and single-anchor flags."""

    model_config = ConfigDict(frozen=True)

    base: str
    supplied: bool
    row_sources: Tuple[str, ...]
    product: bool = False
    anchor: Optional[str] = None


class PlannedDomain(BaseModel):
    """A transform producer's rows: the null-safe union of its supplying constituents' cells (Axiom 11.6)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    #: The host's own grouped rows supply cells.
    host: bool = False
    #: Each supplying combined attach, by one of its placeholders.
    placeholders: List[ValueKey] = Field(default_factory=list)


# ``producer_plan`` forward-references ``PlannedQuery``.
JoinedStep.model_rebuild()
RegroupAttachPlan.model_rebuild()
TrailingWindowProducerKernel.model_rebuild()
PopulationWindows.model_rebuild()
PlannedQuery.model_rebuild()
PlannedRowBranch.model_rebuild()
PlannedFill.model_rebuild()


def regroup_producer_identity(attach: RegroupAttachPlan) -> Hashable:
    """Interning identity of a regroup producer: its kernel and planned body, never which plan reads it."""
    return (
        _structural_fingerprint(attach.kernel),
        _structural_fingerprint(attach.producer_plan),
    )


def _structural_fingerprint(obj) -> Hashable:
    if isinstance(obj, BaseModel):
        return (
            type(obj).__name__,
            tuple(
                (name, _structural_fingerprint(getattr(obj, name)))
                for name in type(obj).model_fields
            ),
        )
    if isinstance(obj, (list, tuple)):
        return tuple(_structural_fingerprint(x) for x in obj)
    if isinstance(obj, (set, frozenset)):
        return frozenset(_structural_fingerprint(x) for x in obj)
    if isinstance(obj, dict):
        return tuple(sorted(
            (
                (_structural_fingerprint(k), _structural_fingerprint(v))
                for k, v in obj.items()
            ),
            key=repr,
        ))
    if isinstance(obj, Enum) or obj is None or isinstance(
        obj, (str, int, float, bool, bytes),
    ):
        return obj
    return (type(obj).__name__, repr(obj))


# Fields that carry datasets / schemas, never Mode-B value keys.
_NON_KEY_FIELDS = frozenset({"stage_bundle", "emitted_bundle", "render_source_model", "stage_schema"})


def _plan_children(obj) -> Iterable:
    if isinstance(obj, BaseModel):
        return [getattr(obj, n) for n in type(obj).model_fields if n not in _NON_KEY_FIELDS]
    if isinstance(obj, (list, tuple, set, frozenset)):
        return obj
    if isinstance(obj, dict):
        return [item for pair in obj.items() for item in pair]
    return ()


def _walk_plan_keys(obj, seen: set) -> Iterator[ValueKey]:
    if isinstance(obj, _FrozenKey):
        yield cast(ValueKey, obj)
        return
    if isinstance(obj, BaseModel):
        if id(obj) in seen:
            return
        seen.add(id(obj))
    for child in _plan_children(obj):
        yield from _walk_plan_keys(child, seen)


def plan_value_keys(planned) -> Iterator[ValueKey]:
    """Every root ``ValueKey`` a plan carries, nested producer plans included."""
    yield from _walk_plan_keys(planned, set())


def plan_own_value_keys(planned: PlannedQuery) -> Iterator[ValueKey]:
    """Every root ``ValueKey`` a plan carries, its producers' plans aside."""
    yield from _walk_plan_keys(planned, {id(a.producer_plan) for a in planned.regroup_attach_plans})


def plan_value_keys_by_root(
    planned: PlannedQuery, root: Optional[str] = None,
) -> Iterator[Tuple[Optional[str], ValueKey]]:
    """``plan_value_keys`` paired with the dataset each key is rooted at: a producer's keys at its ``producer_root``,
    the plan's own at ``root`` (``None``: the plan's own)."""
    attaches = list(planned.regroup_attach_plans)
    for key in _walk_plan_keys(planned, {id(a.producer_plan) for a in attaches}):
        yield root, key
    for attach in attaches:
        yield from plan_value_keys_by_root(attach.producer_plan, attach.producer_root)


def planned_keys(planned_list) -> Iterator[ValueKey]:
    """Every key, nested ones included, that rendering ``planned_list`` reads."""
    return (k for planned in planned_list for root in plan_value_keys(planned) for k in walk_value_keys(root))


def plans_read_clock(planned_list) -> bool:
    """Whether any plan reads the clock at execution: ``now()`` / ``current_time()`` anywhere, ``current_date()`` in
    a stage without a zone (under one it is that day's literal)."""
    def reads(planned, key) -> bool:
        zoned = planned.stage_bundle is not None and planned.stage_bundle.time_zone is not None
        return isinstance(key, ScalarCallKey) and (key.name in ("now", "current_time") or (key.name in CLOCK_FUNCTIONS and not zoned))

    return any(
        reads(planned, k)
        for planned in planned_list
        for root in plan_value_keys(planned)
        for k in walk_value_keys(root)
    )


def plan_has_semi_join_filters(planned) -> bool:
    """Whether any (nested) plan carries a pushed semi-join filter needing a correlated subquery."""
    return any(
        not group.outer_list_only
        for plan in _iter_plans_with_producers([planned])
        for group in getattr(plan, "semi_join_filters", None) or ()
    )


def _iter_plans_with_producers(planned_list):
    """Each planned query followed by every nested producer plan, each object once."""
    seen: set = set()
    for planned in planned_list:
        for plan in (planned, *(a.producer_plan for a in _walk_regroup_attaches(planned))):
            if id(plan) not in seen:
                seen.add(id(plan))
                yield plan


def _walk_regroup_attaches(planned: PlannedQuery) -> Iterator[RegroupAttachPlan]:
    """Every ``RegroupAttachPlan`` reachable from ``planned`` (a producer is a nested
    plan), each object once — a carried or interned one is reachable twice."""
    seen: set = set()

    def walk(plan: PlannedQuery) -> Iterator[RegroupAttachPlan]:
        if id(plan) in seen:
            return
        seen.add(id(plan))
        for attach in plan.regroup_attach_plans:
            if id(attach) not in seen:
                seen.add(id(attach))
                yield attach
            yield from walk(attach.producer_plan)

    yield from walk(planned)


def is_spliced(planned: PlannedQuery) -> bool:
    """Whether ``planned`` is a stage spliced in from a stored query-backed dataset."""
    schema = planned.stage_schema
    return schema is not None and schema.display is not None and schema.display.dataset is not None


def emitted_plans(planned_list: Sequence[PlannedQuery], *, kept_stages: AbstractSet[str]) -> list[PlannedQuery]:
    """The stages a rendered statement emits: the root, every own stage, each spliced stage it reaches."""
    root = planned_list[-1]
    return [
        p for p in planned_list
        if p is root or p.stage_schema is None or not is_spliced(p) or p.stage_schema.relation_name in kept_stages
    ]
