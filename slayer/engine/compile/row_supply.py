"""The row supply of an inferred stage and of every second-order operand, over bound keys (semantics Axioms 2.4,
12.2–12.4, 15): one rule for both, its cells planned by the caller."""

from __future__ import annotations

from typing import Callable, Dict, Iterator, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import (
    NoRowSourceError, PopulationErrorReason, PopulationInferenceError, UnrelatedDatasetError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.keys import (
    AggregateKey,
    AttachedKey,
    FieldKey,
    FieldSqlKey,
    Grain,
    StarKey,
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
from slayer.engine.cardinality.relationship_safety import grain_member_attributable, lower_axis_hops
from slayer.engine.cardinality.unrelated import crosses_product_hop
from slayer.engine.compile.spine import spine_field
from slayer.engine.population.anchors import anchor_route
from slayer.engine.population.home_reading import (
    anchored_spelling, home_frame, home_read, outside_aggregates, reads_the_spine,
)
from slayer.engine.population.inference import items_anchor
from slayer.ir.planned import PlannedQuery, PlannedRowBranch, PlannedRowSupply, RowPlan
from slayer.ir.prebound import PreboundQuery, walk_key_path
from slayer.ir.source_bundle import ResolvedSourceBundle, StageAnchor
from slayer.ir.terms import AggregateHomes

#: ``row_sources`` of a stage with no dimensions.
UNIT = "unit"


class CellsSpec(BaseModel):
    """A dataset's cells on ``keys``, read from it by its own route (``path`` from the host); on the spine, kept where a
    witness is positive in a visible bucket."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    home: str
    keys: Tuple[ValueKey, ...]
    path: Optional[Tuple[str, ...]] = None
    witnesses: Tuple[ValueKey, ...] = ()
    #: The anchor's datasets these cells stand for; empty for a home's.
    anchor: Tuple[str, ...] = ()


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

    host: SlayerDataset
    bundle: ResolvedSourceBundle
    homes: AggregateHomes
    projected_dim_keys: List[ValueKey]
    projected_td_keys: List[ValueKey]
    active_bucket: Optional[ValueKey] = None
    associates: bool = True
    #: The stage's spine buckets (none off the spine).
    buckets: Tuple[ValueKey, ...] = ()

    @property
    def datasets(self) -> Dict[str, SlayerDataset]:
        return {**self.bundle.datasets_by_name, self.host.name: self.host}

    def grain(self, c: ValueKey) -> Grain:
        return constituent_grain(c=c, projected_dim_keys=self.projected_dim_keys,
                                 projected_td_keys=self.projected_td_keys, active_bucket=self.active_bucket)

    def home_path(self, c: AggregateKey) -> Tuple[str, ...]:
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

    def read(self, key: ValueKey, *, home: SlayerDataset, path: Optional[Tuple[str, ...]] = None,
             ) -> Optional[ValueKey]:
        """``key`` read from ``home`` by its own route (from the frame ``path`` names)."""
        datasets = {**self.datasets, home.name: home}
        # A home met across a product hop shares no frame with the host: it reads only its own route.
        framed = path is not None and not crosses_product_hop(host=self.host, path=path, datasets_by_name=datasets)
        frame = home_frame(path, host=self.host, datasets_by_name=datasets) if framed and path is not None else None
        found = home_read(key, home=home, host=self.host, datasets_by_name=datasets, frame=frame,
                          fanning=self.associates)
        return None if found is None else lower_axis_hops(found, root_dataset=home, datasets_by_name=datasets)

    def reads(self, keys: Sequence[ValueKey], *, home: SlayerDataset, path: Optional[Tuple[str, ...]] = None,
              ) -> Tuple[ValueKey, ...]:
        """The ``keys`` ``home`` determines, or associates when the stage associates."""
        bundle = self.bundle if home.name == self.host.name else self.bundle.rerooted(home)
        datasets = {**self.datasets, home.name: home}
        out: List[ValueKey] = []
        for k in keys:
            found = self.read(k, home=home, path=path)
            if found is not None and (self.associates or grain_member_attributable(
                    key=found, target_path=(), root_dataset=home, datasets_by_name=datasets, bundle=bundle,
                    host_dataset=home, host_name=home.name)):
                out.append(k)
        return tuple(out)

    def anchor(self, keys: Sequence[ValueKey]) -> str:
        """The dimension anchor of a grain (semantics 12.2): the anchor a query grouped by its keys gets."""
        items = list(dict.fromkeys(item for k in keys for item in self._items(k)))
        found = items_anchor(items, datasets_by_name=self.datasets)
        datasets = found.required()
        if len(datasets) > 1:
            raise PopulationInferenceError(
                PopulationErrorReason.NO_VIABLE_CANDIDATE, candidates=list(datasets),
                detail=f"no join path connects the grain {items}")
        return datasets[0] if datasets else self.host.name

    def _items(self, key: ValueKey) -> Iterator[str]:
        """A grain key's determination items: its field leaves outside aggregates, an attached value's partition
        keys'."""
        for r in outside_aggregates(key):
            if isinstance(r, (FieldKey, FieldSqlKey)):
                item = ".".join((*anchored_spelling(r, reader=self.host), field_leaf(r)))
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
    stage_anchor: Optional[Callable[[], Tuple[str, ...]]] = None
    stage_keys: frozenset = frozenset()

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
            else (self.typing.anchor(tuple_keys),)
        agreeing = [found for c in constituents for found in [self.constituent(
            c, keys=[k for k in keys if k in self.typing.grain(c) and k not in self.typing.buckets],
            shifts=shifts, full=False)] if found is not None]
        out: Dict[SupplyBranch, None] = {}
        for branch in self._anchor_branches(anchor, keys=keys, restrictions=[
                tuple(b) for b in agreeing] if constituents else [()]):
            out.setdefault(branch)
        return list(out)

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
        if is_nested_operand(c):
            return self._operand(c, keys=keys, shifts=shifts, full=full)
        home = self.typing.home(c)
        if home is None:
            return None if full else []
        buckets = self.typing.buckets
        path = self.typing.home_path(c) if isinstance(c, AggregateKey) else None
        tuple_keys = [k for k in keys if k not in buckets]
        read = self.typing.reads(tuple_keys, home=home, path=path)
        if full and len(read) != len(tuple_keys):
            return None
        if not read and not buckets:
            return []
        witnesses = (_witness(c, shifts=shifts),) if buckets else ()
        return [SupplyBranch(cells=CellsSpec(home=home.name, keys=(*read, *buckets), path=path,
                                             witnesses=witnesses))]

    def _operand(self, c: ValueKey, *, keys: Sequence[ValueKey], shifts: Tuple[TransformKey, ...],
                 full: bool) -> List[SupplyBranch]:
        """A transform's or re-aggregation's cells on ``keys``: its operand's rows at its union grain, read on them."""
        buckets = self.typing.buckets
        inner = inner_constituents(c)
        grain = Grain.EMPTY
        for i in inner:
            grain = grain | self.typing.grain(i)
        inner_keys = [*keys, *(k for k in _ordered(grain) if k not in keys and k not in buckets)]
        inner_keys = [*inner_keys, *(b for b in buckets if b not in inner_keys)]
        if not full and all(k in buckets for k in inner_keys):
            return []
        shifted = (*shifts, c) if isinstance(c, TransformKey) and c.op == "time_shift" else shifts
        return [_read_on(b, keys=keys, buckets=buckets)
                for b in self.term(inner, grain=grain, keys=inner_keys, shifts=shifted)]

    def _anchor_branches(self, anchor: Tuple[str, ...], *, keys: Sequence[ValueKey],
                         restrictions: List[Tuple[SupplyBranch, ...]]) -> List[SupplyBranch]:
        """The anchor's cells restricted by each constituent's agreeing cells, one branch per choice; on the spine,
        its in-frame cells (semantics Axiom 15)."""
        buckets = self.typing.buckets
        tuple_keys = tuple(k for k in keys if k not in buckets)
        whole = CellsSpec(home=anchor[0], keys=tuple_keys, anchor=anchor)
        choices = [r for options in restrictions for r in ([None] if not options else options)]
        if not buckets:
            return [SupplyBranch(cells=whole, restrict=() if r is None else (r,)) for r in choices]
        framing = [d for d in anchor if _reaches_axis(d, datasets_by_name=self.typing.datasets)]
        star = {d: AggregateKey(source=StarKey(path=()), agg="count") for d in anchor}
        if len(anchor) == 1:
            in_frame = CellsSpec(home=anchor[0], keys=(*tuple_keys, *buckets), anchor=anchor,
                                 witnesses=(star[anchor[0]],) if framing else ())
            if all(r is None for r in choices):
                return [SupplyBranch(cells=in_frame)]
            framed: Tuple[SupplyBranch, ...] = (SupplyBranch(cells=in_frame),) if framing else ()
        else:
            framed = tuple(SupplyBranch(cells=CellsSpec(
                home=d, keys=(*(k for k in tuple_keys if self._anchored_at(k, d)), *buckets), witnesses=(star[d],),
                anchor=(d,)))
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
    if not branch.restrict:
        return branch.model_copy(update={"cells": branch.cells.model_copy(update={
            "keys": tuple(k for k in branch.cells.keys if k in kept)})})
    extra = tuple(k for k in branch.cells.keys if k not in kept)
    return branch.model_copy(update={"extra": (*branch.extra, *(k for k in extra if k not in branch.extra))})


def _witness(c: ValueKey, *, shifts: Tuple[TransformKey, ...]) -> ValueKey:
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
                   anchor: StageAnchor) -> List[SupplyBranch]:
    """An inferred stage's rows: each metric's at the stage's dimensions, united (semantics 12.4)."""
    def stage_anchor() -> Tuple[str, ...]:
        # A grain reading no dataset anchors at the stage's provisional host.
        return anchor.required() or ((anchor.provisional,) if anchor.provisional else (typing.host.name,))

    rule = _Rule(typing=typing, stage_anchor=stage_anchor,
                 stage_keys=frozenset(k for k in keys if k not in typing.buckets))
    grain = Grain.of(keys)
    terms = [operand_constituents(m) for m in metrics] or [[]]
    return _merged([b for t in terms for b in rule.term(t, grain=grain, keys=keys)])


def operand_branches(constituents: Sequence[ValueKey], *, grain: Grain, keys: Sequence[ValueKey],
                     typing: SupplyTyping) -> List[SupplyBranch]:
    """A second-order aggregation's operand rows on ``keys``, ``grain`` its union grain (semantics Axiom 2.4)."""
    return _merged(_Rule(typing=typing).term(constituents, grain=grain, keys=keys))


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


def _unit_homes(metrics: Sequence[ValueKey], *, typing: SupplyTyping) -> Iterator[str]:
    """The homes supplying a dimensionless stage's one row: each unpartitioned constituent's."""
    for m in metrics:
        for c in operand_constituents(m):
            if not typing.grain(c):
                yield from _homes(c, typing=typing)


def _connected(*, home: str, target: str, datasets_by_name: Dict[str, SlayerDataset]) -> bool:
    """Whether a join path (ambiguous or not) leads from ``home`` to ``target``."""
    reader, anchor = datasets_by_name.get(home), datasets_by_name.get(target)
    if reader is None or anchor is None:
        return False
    if reader.name == anchor.name:
        return True
    try:
        return not anchor_route(reader=reader, anchor=anchor, datasets_by_name=datasets_by_name).unrelated
    except UnresolvableDimensionRelationshipError:
        return True


def refuse_product_split(branches: Sequence[SupplyBranch], *, anchor: Tuple[str, ...],
                         datasets_by_name: Dict[str, SlayerDataset]) -> None:
    """A product anchor beside a metric homed in its first group's component is refused, as an anchored query reading
    the other groups' dimensions is."""
    if len(anchor) < 2:
        return
    homes = sorted({r.cells.home for b in branches if b.cells.anchor == anchor for r in b.restrict
                    if not r.cells.anchor})
    joined = [h for h in homes if _connected(home=h, target=anchor[0], datasets_by_name=datasets_by_name)]
    if joined:
        others = ", ".join(anchor[1:])
        raise UnrelatedDatasetError(
            summary=f"The dimensions of {others} meet {anchor[0]} as a product, and the metrics homed on "
            f"{', '.join(joined)} reach no relationship path to {others}: their values by those dimensions are "
            f"undefined.",
            suggestion=f"Drop the dimensions of {others}, or measure {others} only through its own aggregates.",
        )


def row_plan(*, metrics: Sequence[ValueKey], keys: Sequence[ValueKey], typing: SupplyTyping,
             anchor: StageAnchor) -> RowPlan:
    """An inferred stage's host, whether its rows are a supply of their own, and the datasets supplying them."""
    if not keys:
        return _unit_plan(metrics, typing=typing, anchor=anchor)
    branches = stage_branches(metrics, keys=keys, typing=typing, anchor=anchor)
    stage_anchored = any(b.cells.anchor and b.cells.anchor == anchor.datasets for b in branches)
    if stage_anchored:
        refuse_product_split(branches, anchor=anchor.datasets, datasets_by_name=typing.datasets)
    homes = list(dict.fromkeys(b.cells.home for b in branches if not b.cells.anchor))
    sources = tuple(sorted({d for b in branches for d in (b.cells.anchor or (b.cells.home,))}))
    anchor_datasets = anchor.required() if stage_anchored else anchor.datasets
    single = anchor_datasets[0] if len(anchor_datasets) == 1 else None
    if typing.buckets:
        host = (anchor_datasets or tuple(homes) or (anchor.provisional or TIME_SPINE_DATASET,))[0]
        return RowPlan(host=host, supplied=True, row_sources=sources, product=len(anchor_datasets) > 1,
                       anchor=single)
    if _own_cells(branches):
        own = anchor.datasets[0] if len(anchor.datasets) == 1 else None
        return RowPlan(host=homes[0], supplied=False, row_sources=sources, anchor=own)
    host = single or _supplied_host(branches, anchor_datasets=anchor_datasets, anchor=anchor)
    return RowPlan(host=host, supplied=True, row_sources=sources or (host,), product=len(anchor_datasets) > 1,
                   anchor=single)


def _unit_plan(metrics: Sequence[ValueKey], *, typing: SupplyTyping, anchor: StageAnchor) -> RowPlan:
    """A dimensionless stage's one row, hosted at its first supplying home (else its provisional host)."""
    homes = sorted(set(_unit_homes(metrics, typing=typing)))
    host = homes[0] if homes else anchor.provisional
    if host is None:
        raise NoRowSourceError(metrics=[])
    return RowPlan(host=host, supplied=False, row_sources=(UNIT,))


def _own_cells(branches: Sequence[SupplyBranch]) -> bool:
    """The rows are one home's own cells: one unrestricted branch, no anchor's."""
    return len(branches) == 1 and not branches[0].restrict and not branches[0].cells.anchor


def _supplied_host(branches: Sequence[SupplyBranch], *, anchor_datasets: Tuple[str, ...], anchor: StageAnchor) -> str:
    """A supplied stage's host with no single anchor: its first supplying dataset, else the anchor's first, else its
    provisional host."""
    owned = sorted({b.cells.home for b in branches if not b.cells.anchor or b.cells.anchor != anchor.datasets})
    host = (owned or list(anchor_datasets) or [anchor.provisional])[0]
    if host is None:
        anchor.required()
        raise ValueError("an inferred stage with metrics names no dataset")
    return host


def stage_typing(prebound: PreboundQuery, *, homes: AggregateHomes, host: SlayerDataset,
                 bundle: ResolvedSourceBundle) -> SupplyTyping:
    """The supply rule's reading of a bound stage hosted at ``host``."""
    grain = [dm.bound.value_key for dm in prebound.grain_declared_metrics]
    spine = spine_field(host, bundle=bundle) is not None
    return SupplyTyping(
        host=host, bundle=bundle, homes=homes, projected_dim_keys=grain[:prebound.n_dims],
        projected_td_keys=grain[prebound.n_dims:], active_bucket=prebound.main_time_key,
        associates=prebound.mode_policy.associates,
        buckets=spine_buckets(grain, host=host, datasets_by_name=bundle.datasets_by_name) if spine else (),
    )


def stage_row_plan(prebound: PreboundQuery, *, homes: AggregateHomes, host: SlayerDataset,
                   bundle: ResolvedSourceBundle, anchor: StageAnchor) -> RowPlan:
    """A bound inferred stage's row plan."""
    n_grain = prebound.n_dims + prebound.n_time_dimensions
    return row_plan(metrics=[dm.bound.value_key for dm in prebound.declared_metrics[n_grain:]],
                    keys=[dm.bound.value_key for dm in prebound.declared_metrics[:n_grain]],
                    typing=stage_typing(prebound, homes=homes, host=host, bundle=bundle), anchor=anchor)


# --------------------------------------------------------------------------- #
# Planning the cells
# --------------------------------------------------------------------------- #
PlanCells = Callable[[CellsSpec], Optional[PlannedQuery]]


def planned_supply(branches: Sequence[SupplyBranch], *, plan_cells: PlanCells,
                   name: Callable[[ValueKey], str]) -> PlannedRowSupply:
    """``branches`` with each cells planned by ``plan_cells`` (one plan per distinct cells); ``name`` names a key's
    column."""
    plans: Dict[CellsSpec, PlannedQuery] = {}

    def cells(spec: CellsSpec) -> PlannedQuery:
        if spec not in plans:
            planned = plan_cells(spec)
            if planned is None:
                raise PopulationInferenceError(PopulationErrorReason.NO_VIABLE_CANDIDATE, candidates=[spec.home])
            plans[spec] = planned
        return plans[spec]

    def branch(b: SupplyBranch) -> PlannedRowBranch:
        return PlannedRowBranch(cells=cells(b.cells), restrict=[branch(r) for r in b.restrict],
                                extra=[name(k) for k in b.extra])

    return PlannedRowSupply(branches=[branch(b) for b in branches])


def spine_buckets(keys: Sequence[ValueKey], *, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
                  ) -> Tuple[ValueKey, ...]:
    """The keys of a spine stage's grain reading the spine."""
    return tuple(k for k in keys if reads_the_spine(k, host=host, datasets_by_name=datasets_by_name))
