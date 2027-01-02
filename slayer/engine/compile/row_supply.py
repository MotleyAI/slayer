"""The row supply of an inferred stage and of every second-order operand, over bound keys (semantics Axioms 2.4,
12.2–12.4, 15): one rule for both, its cells planned by the caller."""

from __future__ import annotations

from typing import Callable, Dict, Iterator, List, Optional, Sequence, Tuple

from pydantic import BaseModel, InstanceOf, ConfigDict

from slayer.core.errors import (
    AmbiguousRelationshipPathError, NoRowSourceError, PopulationErrorReason, PopulationInferenceError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.keys import (
    display_token,
    KeyPath,
    AggregateKey,
    AttachedKey,
    FieldKey,
    FieldSqlKey,
    Grain,
    StarKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    WindowKey,
    constituent_grain,
    field_leaf,
    is_ranked_over_cells,
    is_reaggregation_key,
    is_transform,
    operand_constituents,
    source_anchor_path,
    transform_operands,
    window_kwarg_of,
)
from slayer.core.models import SlayerDataset
from slayer.core.time_spine import TIME_SPINE_DATASET, axis_field, names_spine
from slayer.engine.cardinality.relationship_safety import grain_member_attributable
from slayer.engine.compile.spine import spine_field
from slayer.engine.population.home_reading import (
    anchored_spelling, home_reach, lowered_read, outside_aggregates, reads_the_spine,
)
from slayer.engine.population.inference import items_anchor
from slayer.ir.bound import BoundExpr, bound_filter_from_key
from slayer.ir.planned import PlannedQuery, PlannedRowBranch, PlannedRowSupply, RowPlan
from slayer.ir.prebound import PreboundQuery, walk_key_path
from slayer.ir.source_bundle import LinkageAnchor, ResolvedSourceBundle, StageAnchor, linkage_sources
from slayer.ir.terms import AggregateHomes

#: ``row_sources`` of a stage with no dimensions.
UNIT = "unit"


class CellsSpec(BaseModel):
    """A dataset's cells on ``keys``, read from it by its own route (``path`` from the host); on the spine, kept where a
    witness is positive in a visible bucket."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    home: str
    keys: Tuple[ValueKey, ...]
    path: Optional[KeyPath] = None
    witnesses: Tuple[ValueKey, ...] = ()
    #: The anchor's datasets these cells stand for; empty for a home's.
    anchor: Tuple[str, ...] = ()
    #: The anchor's linkages, each listed in ``anchor`` by its reader.
    linkages: Tuple[LinkageAnchor, ...] = ()
    #: The spine buckets among ``keys``.
    buckets: Tuple[ValueKey, ...] = ()


class SupplyBranch(BaseModel):
    """``cells`` kept where they agree with each ``restrict`` branch; ``extra`` its keys beyond the grain it supplies."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    cells: CellsSpec
    restrict: Tuple["SupplyBranch", ...] = ()
    extra: Tuple[ValueKey, ...] = ()


SupplyBranch.model_rebuild()


class SupplyTyping(BaseModel):
    """What the supply rule reads of a bound stage: its host, its aggregates' homes and grains, its mode."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    host: InstanceOf[SlayerDataset]
    bundle: ResolvedSourceBundle
    homes: AggregateHomes
    projected_dim_keys: List[ValueKey]
    projected_td_keys: List[ValueKey]
    active_bucket: Optional[ValueKey] = None
    associates: bool = True
    #: The stage's spine buckets (none off the spine).
    buckets: Tuple[ValueKey, ...] = ()
    #: The stage lists filled dimensions: its rows are a supply of their own (semantics 12.6).
    filled: bool = False

    @property
    def datasets(self) -> Dict[str, SlayerDataset]:
        return {**self.bundle.datasets_by_name, self.host.name: self.host}

    def with_buckets(self, extra: Sequence[ValueKey]) -> "SupplyTyping":
        """This typing with ``extra`` spine buckets too."""
        return self.model_copy(update={"buckets": (*self.buckets, *(b for b in extra if b not in self.buckets))})

    def grain(self, c: ValueKey) -> Grain:
        return constituent_grain(c=c, projected_dim_keys=self.projected_dim_keys,
                                 projected_td_keys=self.projected_td_keys, active_bucket=self.active_bucket)

    def home_path(self, c: AggregateKey) -> KeyPath:
        """A constituent's home path; a normalized one (an ungrained parameter at the outer grain) homes as its
        source."""
        found = self.homes.by_key.get(c)
        return found.path if found is not None else source_anchor_path(c.source)

    def home(self, c: ValueKey) -> Optional[SlayerDataset]:
        """The dataset a first-order constituent is counted over; ``None`` for a transform or another operand."""
        if not isinstance(c, AggregateKey) or is_reaggregation_key(c):
            return None
        home = walk_key_path(dataset=self.host, path=self.home_path(c), bundle=self.bundle)
        return None if home is None else self.bundle.factor_free(home)

    def read(self, key: ValueKey, *, home: SlayerDataset, path: Optional[KeyPath] = None,
             source: Optional[ValueKey] = None) -> Optional[ValueKey]:
        """``key`` read from ``home`` through the frame ``path`` names (``source``: the aggregation's)."""
        return home_reach(key, home=home, host=self.host, datasets_by_name=self.datasets, path=path,
                          fanning=self.associates, source=source)

    def reads(self, keys: Sequence[ValueKey], *, home: SlayerDataset, path: Optional[KeyPath] = None,
              source: Optional[ValueKey] = None) -> Tuple[ValueKey, ...]:
        """The ``keys`` ``home`` determines, or associates when the stage associates."""
        bundle = self.bundle if home.name == self.host.name else self.bundle.rerooted(home)
        datasets = {**self.datasets, home.name: home}
        out: List[ValueKey] = []
        for k in keys:
            found = self.read(k, home=home, path=path, source=source)
            if found is not None and (self.associates or grain_member_attributable(
                    key=found, target_path=(), root_dataset=home, datasets_by_name=datasets, bundle=bundle,
                    host_dataset=home, host_name=home.name)):
                out.append(k)
        return tuple(out)

    def anchor(self, keys: Sequence[ValueKey]) -> StageAnchor:
        """The dimension anchor of a grain (semantics 12.2), a product's datasets and its linkages included: the
        anchor a query grouped by its keys gets."""
        items = list(dict.fromkeys(item for k in keys for item in self._items(k)))
        found = items_anchor(items, datasets_by_name=self.datasets)
        return StageAnchor(datasets=found.required() or (self.host.name,), linkages=found.linkages)

    def linked(self, key: ValueKey) -> bool:
        """``key`` reads aggregates whose grain members only a linkage relates (semantics 12.2): no one home reads it."""
        members = list(dict.fromkeys(item for r in outside_aggregates(key) if isinstance(r, (AggregateKey, AttachedKey))
                                     for item in self._items(r)))
        return bool(members) and bool(items_anchor(members, datasets_by_name=self.datasets).linkages)

    def _items(self, key: ValueKey) -> Iterator[str]:
        """A grain key's determination items: its field leaves outside aggregates, an attached value's partition
        keys'."""
        for r in outside_aggregates(key):
            if isinstance(r, (FieldKey, FieldSqlKey)):
                item = ".".join((*map(display_token, anchored_spelling(r, reader=self.host)), field_leaf(r)))
                if not names_spine(item):
                    yield item
            elif isinstance(r, AggregateKey):
                for p in r.partition_keys or ():
                    yield from self._items(p)
            elif isinstance(r, AttachedKey):
                for m in r.members:
                    yield from self._items(m)


# --------------------------------------------------------------------------- #
# The supply rule
# --------------------------------------------------------------------------- #
def is_nested_operand(c: ValueKey) -> bool:
    """A constituent with an operand of its own: a transform or a re-aggregation."""
    return is_transform(c) or (isinstance(c, AggregateKey) and is_reaggregation_key(c))


def inner_constituents(c: ValueKey) -> List[ValueKey]:
    """The constituents of a transform's or re-aggregation's own operand."""
    if isinstance(c, AggregateKey):
        operands: Sequence[ValueKey] = (c.source,)
    else:
        operands = transform_operands(c) if isinstance(c, (TransformKey, WindowKey)) else ()
    return [i for o in operands for i in operand_constituents(o)]


class _Rule(BaseModel):
    """One application of the supply rule: the typing it reads and the anchor of its outermost term."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    typing: SupplyTyping
    #: The stage's anchor, resolved where it is needed: the anchor of any term read on the stage's grain.
    stage_anchor: Optional[Callable[[], StageAnchor]] = None
    stage_keys: frozenset = frozenset()
    #: Keys only the stage's linkage supplies: never read from one home.
    linked: frozenset = frozenset()

    def _off_spine(self, grain: Grain) -> Grain:
        return Grain.of(k for k in grain if k not in self.typing.buckets)

    def term(self, constituents: Sequence[ValueKey], *, grain: Grain, keys: Sequence[ValueKey],
             shifts: Tuple[TransformKey, ...] = ()) -> List[SupplyBranch]:
        """A term's rows on ``keys`` (``grain`` its own): the cells of its constituents at ``grain`` whose home
        determines or associates every key, else the union over its constituents of its anchor's cells agreeing with
        that constituent's (semantics Axiom 12.3)."""
        if not keys:
            return []
        full: Dict[SupplyBranch, None] = {}
        for c in constituents:
            if self._at(c, grain=grain):
                for b in self.constituent(c, keys=keys, shifts=shifts, full=True) or ():
                    full.setdefault(b)
        if full:
            return list(full)
        tuple_keys = [k for k in keys if k not in self.typing.buckets]
        anchor = self.stage_anchor() if self.stage_anchor is not None and frozenset(tuple_keys) == self.stage_keys \
            else self.typing.anchor(tuple_keys)
        agreeing = [found for c in constituents for found in [self.constituent(
            c, keys=[k for k in keys if k in self.typing.grain(c) and k not in self.typing.buckets],
            shifts=shifts, full=False)] if found is not None]
        out: Dict[SupplyBranch, None] = {}
        for branch in self._anchor_branches(anchor, keys=keys, restrictions=[
                tuple(b) for b in agreeing] if constituents else [()]):
            out.setdefault(branch)
        return list(out)

    def read(self, constituents: Sequence[ValueKey], *, grain: Grain, keys: Sequence[ValueKey],
             on: Optional[Sequence[ValueKey]]) -> List[SupplyBranch]:
        """A term's rows on ``keys``, read on ``on`` (default ``keys``)."""
        if on is None or list(on) == list(keys):
            return self.term(constituents, grain=grain, keys=keys)
        wide = [*on, *(k for k in keys if k not in on)]
        return [_read_on(b, keys=on, buckets=self.typing.buckets)
                for b in self.term(constituents, grain=grain, keys=wide)]

    def _at(self, c: ValueKey, *, grain: Grain) -> bool:
        """``c`` is typed at ``grain``: its own grain, or, for an operand with no ``partition_by=`` of its own (a
        pick consuming its ranking key included), the grain it inherits."""
        inherits = is_ranked_over_cells(c) or (
            is_nested_operand(c) and isinstance(c, AggregateKey) and c.written_grain is None)
        return inherits or self._off_spine(self.typing.grain(c)) == self._off_spine(grain)

    def constituent(self, c: ValueKey, *, keys: Sequence[ValueKey], shifts: Tuple[TransformKey, ...],
                    full: bool) -> Optional[List[SupplyBranch]]:
        """``c``'s cells on ``keys``: an aggregate's are its home's, by its own route, whatever its ``FILTER``; a
        transform's or re-aggregation's are its own operand's, read on ``keys``. ``full``: ``None`` unless its home
        reads every key; else ``[]`` when it reads none (it agrees with every cell)."""
        buckets = self.typing.buckets
        if not keys and not buckets:
            return []
        if is_nested_operand(c):
            return self._operand(c, keys=keys, shifts=shifts, full=full)
        home = self.typing.home(c)
        if home is None:
            return None if full else []
        path, source = (self.typing.home_path(c), c.source) if isinstance(c, AggregateKey) else (None, None)
        tuple_keys = [k for k in keys if k not in buckets]
        read = tuple(k for k in self.typing.reads(tuple_keys, home=home, path=path, source=source)
                     if k not in self.linked)
        if full and len(read) != len(tuple_keys):
            return None
        if not read and not buckets:
            return []
        witnesses = (witness(c, shifts=shifts),) if buckets else ()
        return [SupplyBranch(cells=CellsSpec(home=home.name, keys=(*read, *buckets), path=path,
                                             witnesses=witnesses, buckets=tuple(buckets)))]

    def _operand(self, c: ValueKey, *, keys: Sequence[ValueKey], shifts: Tuple[TransformKey, ...],
                 full: bool) -> List[SupplyBranch]:
        """A transform's or re-aggregation's cells on ``keys``: its operand's rows at its union grain, read on them; a
        filled spine bucket of a re-aggregation's operand keeps its in-frame cells (semantics Axiom 15)."""
        buckets = self.typing.buckets
        inner = inner_constituents(c)
        grain = Grain.EMPTY
        for i in inner:
            grain = grain | self.typing.grain(i)
        filled = filled_spine_buckets(grain, outer=self.typing.grain(c), typing=self.typing) \
            if isinstance(c, AggregateKey) else ()
        rule = self if not filled else self.model_copy(update={"typing": self.typing.with_buckets(filled)})
        inner_buckets = rule.typing.buckets
        inner_keys = [*keys, *(k for k in _ordered(grain) if k not in keys and k not in inner_buckets)]
        inner_keys = [*inner_keys, *(b for b in inner_buckets if b not in inner_keys)]
        if not full and all(k in inner_buckets for k in inner_keys):
            return []
        shifted = (*shifts, c) if isinstance(c, TransformKey) and c.op == "time_shift" else shifts
        return [_read_on(b, keys=keys, buckets=buckets)
                for b in rule.term(inner, grain=grain, keys=inner_keys, shifts=shifted)]

    def _anchor_branches(self, found: StageAnchor, *, keys: Sequence[ValueKey],
                         restrictions: List[Tuple[SupplyBranch, ...]]) -> List[SupplyBranch]:
        """The anchor's cells restricted by each constituent's agreeing cells, one branch per choice; on the spine,
        its in-frame cells (semantics Axiom 15), a linkage having no axis."""
        anchor, linkages = found.datasets, found.linkages
        buckets = self.typing.buckets
        tuple_keys = tuple(k for k in keys if k not in buckets)
        whole = CellsSpec(home=anchor[0], keys=tuple_keys, anchor=anchor, linkages=linkages)
        choices = [r for options in restrictions for r in ([None] if not options else options)]
        if not buckets:
            return [SupplyBranch(cells=whole, restrict=() if r is None else (r,)) for r in choices]
        readers = {linkage.reader for linkage in linkages}
        framing = [d for d in anchor if d not in readers and _reaches_axis(d, datasets_by_name=self.typing.datasets)]
        star = {d: AggregateKey(source=StarKey(path=()), agg="count") for d in anchor}
        if len(anchor) == 1:
            in_frame = CellsSpec(home=anchor[0], keys=(*tuple_keys, *buckets), anchor=anchor, linkages=linkages,
                                 witnesses=(star[anchor[0]],) if framing else (), buckets=tuple(buckets))
            if all(r is None for r in choices):
                return [SupplyBranch(cells=in_frame)]
            framed: Tuple[SupplyBranch, ...] = (SupplyBranch(cells=in_frame),) if framing else ()
        else:
            framed = tuple(SupplyBranch(cells=CellsSpec(
                home=d, keys=(*(k for k in tuple_keys if self._anchored_at(k, d)), *buckets), witnesses=(star[d],),
                anchor=(d,), buckets=tuple(buckets)))
                for d in framing)
        return [SupplyBranch(cells=whole, restrict=(*framed, *(() if r is None else (r,)))) for r in choices]

    def _anchored_at(self, key: ValueKey, dataset: str) -> bool:
        return any(isinstance(r, (FieldKey, FieldSqlKey)) and anchored_spelling(r, reader=self.typing.host)[0] == dataset
                   for r in outside_aggregates(key))


def _ordered(grain: Grain) -> List[ValueKey]:
    return sorted(grain, key=repr)


def _read_on(branch: SupplyBranch, *, keys: Sequence[ValueKey], buckets: Sequence[ValueKey]) -> SupplyBranch:
    """``branch`` supplying ``keys``: an unrestricted one's cells projected onto them, else its other keys agreement
    keys projected away after its restrictions."""
    kept = set(keys) | set(buckets)
    # A cells' own spine bucket keeps its witness per bucket: projected away after, never before.
    framed = tuple(k for k in branch.cells.buckets if k not in kept)
    if not branch.restrict and not framed:
        return branch.model_copy(update={"cells": branch.cells.model_copy(update={
            "keys": tuple(k for k in branch.cells.keys if k in kept)})})
    extra = tuple(k for k in branch.cells.keys if k not in kept)
    return branch.model_copy(update={"extra": (*branch.extra, *(k for k in extra if k not in branch.extra))})


def witness(c: ValueKey, *, shifts: Tuple[TransformKey, ...] = ()) -> ValueKey:
    """``count(*)`` over ``c``'s home with ``c``'s window, under its enclosing shifts (outermost first): positive where
    ``c`` has home rows in a bucket."""
    window = window_kwarg_of(c)
    out: ValueKey = AggregateKey(source=StarKey(path=()), agg="count",
                                 kwargs=(("window", window),) if window is not None else ())
    for shift in reversed(shifts):
        out = shift.model_copy(update={"input": out})
    return out


def _reaches_axis(name: str, *, datasets_by_name: Dict[str, SlayerDataset]) -> bool:
    """Whether a relationship path (any direction) leads from ``name`` to a dataset with an axis."""
    seen, frontier = {name}, [name]
    while frontier:
        dataset = datasets_by_name.get(frontier.pop())
        if dataset is None:
            continue
        if axis_field(dataset) is not None:
            return True
        linked = {j.to for j in dataset.relationships} | {
            n for n, m in datasets_by_name.items() if any(j.to == dataset.name for j in m.relationships)}
        frontier.extend(sorted(linked - seen))
        seen |= linked
    return False


def _merged(branches: Sequence[SupplyBranch]) -> List[SupplyBranch]:
    """``branches`` deduplicated, one unrestricted branch per home cells with their witnesses united."""
    out: Dict[object, SupplyBranch] = {}
    for b in branches:
        if b.restrict or b.extra:
            out.setdefault(b, b)
            continue
        ident = b.cells.model_copy(update={"witnesses": ()})
        prior = out.get(ident)
        if prior is None:
            out[ident] = b
        else:
            witnesses = (*prior.cells.witnesses, *(w for w in b.cells.witnesses if w not in prior.cells.witnesses))
            out[ident] = prior.model_copy(update={"cells": prior.cells.model_copy(update={"witnesses": witnesses})})
    return list(out.values())


def stage_branches(metrics: Sequence[ValueKey], *, keys: Sequence[ValueKey], typing: SupplyTyping,
                   anchor: StageAnchor, on: Optional[Sequence[ValueKey]] = None) -> List[SupplyBranch]:
    """An inferred stage's rows: each metric's at the stage's dimensions, united (semantics 12.4); read on ``on``."""
    def stage_anchor() -> StageAnchor:
        # A grain reading no dataset anchors at the stage's host.
        return anchor if anchor.required() else StageAnchor(datasets=(anchor.host or typing.host.name,))

    rule = _Rule(typing=typing, stage_anchor=stage_anchor,
                 stage_keys=frozenset(k for k in keys if k not in typing.buckets),
                 linked=frozenset(k for k in keys if anchor.linkages and typing.linked(k)))
    grain = Grain.of(keys)
    terms = [t for m in metrics for t in _supplying_terms(m)] or [[]]
    return _merged([b for t in terms for b in rule.read(t, grain=grain, keys=keys, on=on)])


def _supplying_terms(metric: ValueKey) -> List[List[ValueKey]]:
    """``metric``'s term, unless every constituent is an attached value read per cell, which supplies no rows."""
    found = operand_constituents(metric)
    kept: List[ValueKey] = [c for c in found if not isinstance(c, AttachedKey)]
    return [kept] if kept or not found else []


def operand_branches(constituents: Sequence[ValueKey], *, grain: Grain, keys: Sequence[ValueKey],
                     typing: SupplyTyping, on: Optional[Sequence[ValueKey]] = None) -> List[SupplyBranch]:
    """A second-order aggregation's operand rows on ``keys``, ``grain`` its union grain (semantics Axiom 2.4); read
    on ``on``."""
    return _merged(_Rule(typing=typing).read(constituents, grain=grain, keys=keys, on=on))


def host_branches(*, keys: Sequence[ValueKey], typing: SupplyTyping) -> List[SupplyBranch]:
    """The host's own cells on ``keys``."""
    return _Rule(typing=typing)._anchor_branches(StageAnchor(datasets=(typing.host.name,)), keys=keys,
                                                 restrictions=[()])


# --------------------------------------------------------------------------- #
# The row plan
# --------------------------------------------------------------------------- #
def _homes(c: ValueKey, *, typing: SupplyTyping) -> Iterator[str]:
    """The datasets ``c`` is counted over: its home, or an operand's constituents' at its union grain (every
    constituent's when none is at it)."""
    if not is_nested_operand(c):
        if (home := typing.home(c)) is not None:
            yield home.name
        return
    inner = inner_constituents(c)
    grains = [typing.grain(i) for i in inner]
    union = Grain.EMPTY
    for g in grains:
        union = union | g
    for i in [i for i, g in zip(inner, grains) if g == union] or inner:
        yield from _homes(i, typing=typing)


def home_paths(c: ValueKey, *, typing: SupplyTyping) -> Iterator[KeyPath]:
    """The home path of every first-order aggregate ``c`` is computed from."""
    if is_nested_operand(c):
        for i in inner_constituents(c):
            yield from home_paths(i, typing=typing)
    elif isinstance(c, AggregateKey) and typing.home(c) is not None:
        yield typing.home_path(c)


def _reaches(c: ValueKey, key: ValueKey, *, typing: SupplyTyping) -> bool:
    """Some home ``c`` is counted over reaches ``key``; a constituent with no home of its own reaches every key."""
    if is_nested_operand(c):
        inner = inner_constituents(c)
        return not inner or any(_reaches(i, key, typing=typing) for i in inner)
    home = typing.home(c)
    if home is None or not isinstance(c, AggregateKey):
        return True
    return typing.read(key, home=home, path=typing.home_path(c), source=c.source) is not None


def unreached_keys(constituents: Sequence[ValueKey], *, keys: Sequence[ValueKey], typing: SupplyTyping,
                   ) -> Tuple[ValueKey, ...]:
    """The ``keys`` (spine buckets aside) no home of ``constituents`` reaches: broadcast across (semantics Axiom
    12.3)."""
    return tuple(k for k in keys if k not in typing.buckets and constituents
                 and not any(_reaches(c, k, typing=typing) for c in constituents))


def _unit_homes(metrics: Sequence[ValueKey], *, typing: SupplyTyping) -> Iterator[str]:
    """The homes supplying a dimensionless stage's one row: each unpartitioned constituent's."""
    for m in metrics:
        for c in operand_constituents(m):
            if not typing.grain(c):
                yield from _homes(c, typing=typing)


def row_plan(*, metrics: Sequence[ValueKey], keys: Sequence[ValueKey], typing: SupplyTyping,
             anchor: StageAnchor, lower: bool = True) -> RowPlan:
    """An inferred stage's emission base, whether its rows are a supply of their own, and the datasets supplying
    them; without ``lower``, one home's own cells are a supply too (semantics Law 6)."""
    if not keys:
        return _unit_plan(metrics, typing=typing, anchor=anchor, lower=lower)
    branches = stage_branches(metrics, keys=keys, typing=typing, anchor=anchor)
    stage_anchored = any(b.cells.anchor and b.cells.anchor == anchor.datasets for b in branches)
    homes = list(dict.fromkeys(b.cells.home for b in branches if not b.cells.anchor))
    sources = tuple(sorted({d for b in branches
                            for d in linkage_sources(b.cells.anchor or (b.cells.home,), b.cells.linkages)}))
    anchor_datasets = anchor.required() if stage_anchored else anchor.datasets
    single = anchor_datasets[0] if len(anchor_datasets) == 1 and not anchor.linkages else None
    if typing.buckets:
        base = (anchor_datasets or tuple(homes) or (anchor.host or TIME_SPINE_DATASET,))[0]
        return RowPlan(base=base, supplied=True, row_sources=sources, product=len(anchor_datasets) > 1,
                       anchor=single)
    if _own_cells(branches):
        return RowPlan(base=homes[0], supplied=not lower or typing.filled, row_sources=sources, anchor=anchor.single)
    base = single or _supplied_base(branches, anchor_datasets=anchor_datasets, anchor=anchor)
    return RowPlan(base=base, supplied=True, row_sources=sources or (base,), product=len(anchor_datasets) > 1,
                   anchor=single)


def reads_host_rows(*, metrics: Sequence[ValueKey], keys: Sequence[ValueKey], typing: SupplyTyping,
                    anchor: StageAnchor) -> bool:
    """A supplied stage reads its host's own rows: they supply cells, or an aggregation is homed on them."""
    host = typing.host.name
    if any(h == host for m in metrics for c in operand_constituents(m) for h in _homes(c, typing=typing)):
        return True
    pending = list(stage_branches(metrics, keys=keys, typing=typing, anchor=anchor)) if keys else []
    while pending:
        branch = pending.pop()
        if branch.cells.home == host or host in branch.cells.anchor:
            return True
        pending.extend(branch.restrict)
    return False


def _unit_plan(metrics: Sequence[ValueKey], *, typing: SupplyTyping, anchor: StageAnchor, lower: bool) -> RowPlan:
    """A dimensionless stage's one row, emitted from its first supplying home (else its host)."""
    homes = sorted(set(_unit_homes(metrics, typing=typing)))
    base = homes[0] if homes else anchor.host
    if base is None:
        raise NoRowSourceError(metrics=[])
    return RowPlan(base=base, supplied=not lower, row_sources=(UNIT,))


def _own_cells(branches: Sequence[SupplyBranch]) -> bool:
    """The rows are one home's own cells: one unrestricted branch, no anchor's, none kept by a witness."""
    return len(branches) == 1 and not branches[0].restrict and not branches[0].cells.anchor and not (
        branches[0].cells.witnesses)


def _supplied_base(branches: Sequence[SupplyBranch], *, anchor_datasets: Tuple[str, ...], anchor: StageAnchor) -> str:
    """A supplied stage's emission base with no single anchor: its first supplying dataset, else the anchor's first,
    else its host."""
    owned = sorted({b.cells.home for b in branches if not b.cells.anchor or b.cells.anchor != anchor.datasets})
    host = (owned or list(anchor_datasets) or [anchor.host])[0]
    if host is None:
        anchor.required()
        raise ValueError("an inferred stage with metrics names no dataset")
    return host


def read_at_base(prebound: PreboundQuery, *, base: SlayerDataset, host: SlayerDataset,
                 datasets_by_name: Dict[str, SlayerDataset], frame: Optional[KeyPath] = None) -> Optional[PreboundQuery]:
    """``prebound``, bound under ``host``, as the base its statement is emitted from reads it (semantics Law 6), by
    its cells' ``frame``; ``None`` when the base reaches some reference by no single relationship path."""
    datasets = {**datasets_by_name, base.name: base}
    failed = False

    def read(key: ValueKey) -> ValueKey:
        nonlocal failed
        try:
            out = lowered_read(key, home=base, host=host, datasets_by_name=datasets, path=frame)
        except (UnresolvableDimensionRelationshipError, AmbiguousRelationshipPathError):
            out = None
        failed = failed or out is None
        return key if out is None else out

    def bound(expr: BoundExpr) -> BoundExpr:
        return expr.model_copy(update={"value_key": read(expr.value_key)})

    declared = [dm.model_copy(update={"bound": bound(dm.bound)}) for dm in prebound.declared_metrics]
    filters = [bound_filter_from_key(read(bf.value_key)).model_copy(update={"row_restriction": bf.row_restriction})
               for bf in prebound.bound_filters]
    order = [spec.model_copy(update={"bound": bound(spec.bound)}) for spec in prebound.order_specs]
    candidates = tuple(read(k) for k in prebound.ranking_candidates)
    unshown = [read(k) for k in prebound.unshown_dimensions]
    main = prebound.main_time_key
    time_key = None if main is None else read(main)
    if failed or not isinstance(time_key, (TimeTruncKey, type(None))):
        return None
    return prebound.model_copy(update={
        "declared_metrics": declared, "bound_filters": filters, "order_specs": order, "ranking_candidates": candidates,
        "unshown_dimensions": unshown, "main_time_key": time_key, "unrouted": {}})


def stage_reads_host_rows(prebound: PreboundQuery, *, plan: RowPlan, homes: AggregateHomes, host: SlayerDataset,
                          bundle: ResolvedSourceBundle, anchor: StageAnchor) -> bool:
    """A bound inferred stage emitted from ``host`` reads the host's own rows."""
    if not plan.supplied:
        return True
    n_grain = prebound.n_dims + prebound.n_time_dimensions
    return reads_host_rows(metrics=[dm.bound.value_key for dm in prebound.declared_metrics[n_grain:]],
                           keys=prebound.grain_keys,
                           typing=stage_typing(prebound, homes=homes, host=host, bundle=bundle), anchor=anchor)


def stage_typing(prebound: PreboundQuery, *, homes: AggregateHomes, host: SlayerDataset,
                 bundle: ResolvedSourceBundle) -> SupplyTyping:
    """The supply rule's reading of a bound stage hosted at ``host``."""
    grain = prebound.grain_keys
    spine = spine_field(host, bundle=bundle) is not None
    return SupplyTyping(
        host=host, bundle=bundle, homes=homes, projected_dim_keys=prebound.dimension_keys,
        projected_td_keys=prebound.time_dimension_keys, active_bucket=prebound.main_time_key,
        associates=prebound.mode_policy.associates,
        buckets=spine_buckets(grain, host=host, datasets_by_name=bundle.datasets_by_name) if spine else (),
        filled=bool(prebound.dimension_fills),
    )


def stage_cells_frame(prebound: PreboundQuery, *, homes: AggregateHomes, host: SlayerDataset,
                      bundle: ResolvedSourceBundle, anchor: StageAnchor) -> Optional[KeyPath]:
    """A bound inferred stage whose rows are one home's own cells: their home path from ``host``, the frame the home
    reads the stage's references by."""
    n_grain = prebound.n_dims + prebound.n_time_dimensions
    keys = prebound.grain_keys
    if not keys:
        return None
    branches = stage_branches([dm.bound.value_key for dm in prebound.declared_metrics[n_grain:]], keys=keys,
                              typing=stage_typing(prebound, homes=homes, host=host, bundle=bundle), anchor=anchor)
    return branches[0].cells.path if _own_cells(branches) else None


def stage_row_plan(prebound: PreboundQuery, *, homes: AggregateHomes, host: SlayerDataset,
                   bundle: ResolvedSourceBundle, anchor: StageAnchor, lower: bool = True) -> RowPlan:
    """A bound inferred stage's row plan."""
    n_grain = prebound.n_dims + prebound.n_time_dimensions
    return row_plan(metrics=[dm.bound.value_key for dm in prebound.declared_metrics[n_grain:]],
                    keys=prebound.grain_keys,
                    typing=stage_typing(prebound, homes=homes, host=host, bundle=bundle), anchor=anchor, lower=lower)


# --------------------------------------------------------------------------- #
# Planning the cells
# --------------------------------------------------------------------------- #
PlanCells = Callable[[CellsSpec], Optional[PlannedQuery]]


def planned_supply(branches: Sequence[SupplyBranch], *, plan_cells: PlanCells,
                   name: Callable[[ValueKey], str]) -> PlannedRowSupply:
    """``branches`` with each cells planned by ``plan_cells`` (one plan per distinct cells); ``name`` names a key's
    column, each key not an agreement key a grain member."""
    plans: Dict[CellsSpec, PlannedQuery] = {}

    def cells(spec: CellsSpec) -> PlannedQuery:
        if spec not in plans:
            planned = plan_cells(spec)
            if planned is None:
                raise PopulationInferenceError(PopulationErrorReason.NO_VIABLE_CANDIDATE, candidates=[spec.home])
            plans[spec] = planned
        return plans[spec]

    def branch(b: SupplyBranch, agreeing: Tuple[ValueKey, ...] = ()) -> PlannedRowBranch:
        extra = (*agreeing, *b.extra)
        return PlannedRowBranch(cells=cells(b.cells), members={name(k): k for k in b.cells.keys if k not in extra},
                                restrict=[branch(b=r, agreeing=extra) for r in b.restrict], extra=[name(k) for k in b.extra])

    return PlannedRowSupply(branches=[branch(b) for b in branches])


def filled_spine_buckets(grain: Grain, *, outer: Grain, typing: SupplyTyping) -> Tuple[ValueKey, ...]:
    """The spine buckets of an operand ``grain`` finer than its consumer's ``outer`` grain: each filled with every
    in-frame bucket (semantics Axiom 15)."""
    if spine_field(typing.host, bundle=typing.bundle) is None:
        return ()
    return spine_buckets([g for g in _ordered(grain) if isinstance(g, TimeTruncKey) and g not in outer],
                         host=typing.host, datasets_by_name=typing.datasets)


def spine_buckets(keys: Sequence[ValueKey], *, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
                  ) -> Tuple[ValueKey, ...]:
    """The keys of a spine stage's grain reading the spine."""
    return tuple(k for k in keys if reads_the_spine(k, host=host, datasets_by_name=datasets_by_name))
