"""How a home reads what its population reads (``queries/references``): each reference read by the aggregation's
source anchor (its frame) and reached back from the home along the source's path, never through the population's
route."""

from __future__ import annotations

from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Dict, Iterable, Iterator, List, Optional, Sequence, Tuple, TypeVar, cast

from pydantic import BaseModel

from slayer.core.keys import (
    display_token,
    KeyPath,
    SPINE_TOKEN,
    AggregateKey,
    StarKey,
    TransformKey,
    VALUE_KEY_TYPES,
    anchor_token,
    FieldKey,
    FieldSqlKey,
    Grain,
    ValueKey,
    WindowKey,
    field_leaf,
    framed_aggregate,
    is_attached_source,
    is_framed_path,
    reroot_value_key,
    source_leaf_paths,
    substitute_value_keys,
    token_anchor,
    walk_value_keys,
)
from slayer.core.deprecation import scheduled_notice
from slayer.core.errors import AmbiguousRelationshipPathError, UnresolvableDimensionRelationshipError
from slayer.core.models import SlayerDataset
from slayer.core.relationship_search import Route, one_path
from slayer.core.relationship_walker import OrientedRelationship, follow, provably_to_one, neighbors, reaches_spine, reverse_token
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine
from slayer.core.warnings import ReadPathChangedWarning
from slayer.engine.cardinality.relationship_safety import home_spine_route, lower_axis_hops
from slayer.engine.cardinality.unrelated import crosses_product_hop
from slayer.engine.population.anchors import anchor_route, explicit_spellings

__all__ = [
    "Frame", "ReadNotice", "alias_behind", "anchored_spelling", "collect_read_notices", "home_frame", "home_reach",
    "home_read", "lowered_read", "outside_aggregates", "product_anchors", "reads_the_spine",
]

_KeyT = TypeVar("_KeyT", bound=ValueKey)

#: An aggregation's frame and its home's path from it.
Frame = Tuple[SlayerDataset, KeyPath]


class ReadNotice(BaseModel):
    """A home's changed reading of a reference, and the population (``host``) it was read for."""

    host: str
    warning: ReadPathChangedWarning


_read_notices: ContextVar[Optional[Dict[Tuple[str, str], ReadNotice]]] = ContextVar(
    "slayer_read_notices", default=None)


@contextmanager
def collect_read_notices() -> Generator[Dict[Tuple[str, str], ReadNotice], None, None]:
    """Collect, once per (population, message), the changed home readings inside the block."""
    notices: Dict[Tuple[str, str], ReadNotice] = {}
    token = _read_notices.set(notices)
    try:
        yield notices
    finally:
        _read_notices.reset(token)


def anchored_spelling(key: FieldKey | FieldSqlKey, *, reader: SlayerDataset) -> KeyPath:
    """A reference's anchor name and canonical route (Principle 1), read by ``reader``."""
    return key.anchor if key.anchor is not None else (reader.name, *key.path)


def home_frame(
    home_path: KeyPath, *, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[Frame]:
    """The frame an aggregation homed at ``home_path`` (from ``host``) is read from, and the home's path from it."""
    framed = token_anchor(home_path[0]) if home_path else None
    if framed is None:
        return host, home_path
    frame = datasets_by_name.get(framed)
    return None if frame is None else (frame, home_path[1:])


def alias_behind(
    frame: Frame, *, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[Tuple[SlayerDataset, KeyPath]]:
    """The rows of the last alias (semantics Axiom 16) the home's path from its frame leaves, and the path back to
    them from the home; ``None`` for a home no alias lies before."""
    reader, path = frame
    chain = follow(root=reader, path=path, datasets_by_name=datasets_by_name)
    if not chain or any(e.product is not None for e in chain):
        return None
    passed = [reader, *(datasets_by_name.get(e.to) for e in chain[:-1])]
    for i in range(len(passed) - 1, -1, -1):
        rows = passed[i]
        if rows is not None and rows.alias_key is not None and not rows.joint_members:
            return rows, tuple(reverse_token(e) for e in reversed(chain[i:]))
    return None


def _read_leaf(
    r: FieldKey | FieldSqlKey, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    frame: Optional[Frame] = None, fanning: bool = False,
) -> Optional[ValueKey]:
    """``r`` read from ``home``: its anchor reached by the aggregation's ``frame`` (the home itself without one),
    then back from the home along the source's path; ``None`` when no relationship path reaches it (an ambiguous
    route raises)."""
    if r.anchor is None and reaches_spine(root=host, path=r.path[:1], datasets_by_name=datasets_by_name):
        # Anchored at the spine: each home reaches it by its own nearest axis (Axiom 15).
        route = _spine_route(home, datasets_by_name=datasets_by_name, leaf=field_leaf(r), fanning=fanning)
        return None if route is None else r.model_copy(update={"path": (*route, *r.path[1:])})
    spelling = anchored_spelling(r, reader=host)
    anchor = _anchor_of(spelling, host=host, datasets_by_name=datasets_by_name)
    if anchor is None:
        return None
    if anchor.name == home.name:
        return r.model_copy(update={"path": spelling[1:], "anchor": None})
    member = _member_field(r, home=home, host=host, anchor=anchor, spelling=spelling)
    if member is not None:
        return member
    if is_spine(anchor):
        route = _spine_route(home, datasets_by_name=datasets_by_name, leaf=field_leaf(r), fanning=fanning)
        return None if route is None else r.model_copy(update={"path": (*route, *spelling[1:]), "anchor": None})
    return _read_through_frame(r, home=home, host=host, anchor=anchor, spelling=spelling, frame=frame,
                               datasets_by_name=datasets_by_name)


def _member_field(
    r: FieldKey | FieldSqlKey, *, home: SlayerDataset, host: SlayerDataset, anchor: SlayerDataset, spelling: KeyPath,
) -> Optional[ValueKey]:
    """A field of one of the aliases whose joint rows ``home`` is, as the joint rows hold it (semantics Axiom 16)."""
    if not home.joint_members or spelling[1:] or not isinstance(r, FieldKey):
        return None
    alias = next((j.name for j in host.relationships if j.to == anchor.name and j.name in home.joint_members), None)
    held = None if alias is None else home.joined_columns[alias].fields.get(r.leaf)
    return None if held is None else r.model_copy(update={"path": (), "leaf": held, "anchor": None})


def _read_through_frame(
    r: FieldKey | FieldSqlKey, *, home: SlayerDataset, host: SlayerDataset, anchor: SlayerDataset,
    spelling: KeyPath, frame: Optional[Frame], datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[ValueKey]:
    """``r``, anchored away from the home and the spine, read by ``frame`` and reached back from the home; the home's
    own route where no relationship path leads back to the frame."""
    back = None if frame is None or frame[0].name == home.name else _home_chain(frame, datasets_by_name)
    if frame is not None and back is None and anchor.name == frame[0].name:
        return _read_back_by_tokens(r, frame=frame, spelling=spelling, datasets_by_name=datasets_by_name)
    try:
        if frame is None or back is None:
            return _read_own(r, home=home, anchor=anchor, spelling=spelling, datasets_by_name=datasets_by_name)
        reached = anchor_route(reader=frame[0], anchor=anchor, datasets_by_name=datasets_by_name,
                               rest=(*spelling[1:], field_leaf(r)))
    except UnresolvableDimensionRelationshipError as e:
        if frame is None or frame[0].name == host.name:
            raise
        raise _FrameAmbiguity(e) from e
    if reached.unrelated:
        return _read_own(r, home=home, anchor=anchor, spelling=spelling, datasets_by_name=datasets_by_name)
    path, back_hops = _back_then_forward(frame[0], back=back, forward=(*reached.route, *spelling[1:]),
                                         datasets_by_name=datasets_by_name)
    _announce(r, home=home, host=host, anchor=anchor, spelling=spelling, path=path, back_hops=back_hops, frame=frame,
              datasets_by_name=datasets_by_name)
    return r.model_copy(update={"path": path, "anchor": spelling})


def _home_chain(frame: Frame, datasets_by_name: Dict[str, SlayerDataset]) -> Optional[List[OrientedRelationship]]:
    """The home's relationships from its frame; ``None`` when its path does not follow or crosses a product hop."""
    chain = follow(root=frame[0], path=frame[1], datasets_by_name=datasets_by_name)
    return None if chain is None or any(e.product is not None for e in chain) else chain


def _read_back_by_tokens(
    r: FieldKey | FieldSqlKey, *, frame: Frame, spelling: KeyPath, datasets_by_name: Dict[str, SlayerDataset],
) -> ValueKey:
    """``r`` anchored at a frame the home is not reached from by relationships alone: back along the source's written
    path to the frame, then forward; a reference at or beyond the home reads the home row itself."""
    home_path, route = frame[1], spelling[1:]
    if route[:len(home_path)] == home_path:
        return r.model_copy(update={"path": route[len(home_path):], "anchor": spelling})
    chain = follow(root=frame[0], path=home_path, datasets_by_name=datasets_by_name) or []
    return r.model_copy(update={"path": (*(reverse_token(e) for e in reversed(chain)), *route), "anchor": spelling})


class _FrameAmbiguity(UnresolvableDimensionRelationshipError):
    """An ambiguity met while a frame other than the population routes a reference."""

    def __init__(self, error: UnresolvableDimensionRelationshipError) -> None:
        self.error = error
        super().__init__(reference=error.reference, root_dataset=error.root_dataset, reason=error.reason,
                         available_relationships=error.available_relationships, suggested_path=error.suggested_path)


def _read_own(
    r: FieldKey | FieldSqlKey, *, home: SlayerDataset, anchor: SlayerDataset, spelling: KeyPath,
    datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[ValueKey]:
    """``r`` read by ``home``'s own route to its anchor."""
    route = _own_route(home, anchor=anchor, spelling=spelling, leaf=field_leaf(r), datasets_by_name=datasets_by_name)
    return None if route is None else r.model_copy(update={"path": route, "anchor": spelling})


def _own_route(
    home: SlayerDataset, *, anchor: SlayerDataset, spelling: KeyPath, leaf: str,
    datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[KeyPath]:
    reached = anchor_route(reader=home, anchor=anchor, datasets_by_name=datasets_by_name, rest=(*spelling[1:], leaf))
    if reached.unrelated and anchor.name not in home.unrelated_datasets:
        return None
    return (*reached.route, *spelling[1:])


def _anchor_of(
    spelling: KeyPath, *, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[SlayerDataset]:
    head = spelling[0]
    if head == host.name:
        return host
    return datasets_by_name.get(head) if isinstance(head, str) else None


def _back_then_forward(
    reader: SlayerDataset, *, back: List[OrientedRelationship], forward: KeyPath,
    datasets_by_name: Dict[str, SlayerDataset],
) -> Tuple[KeyPath, int]:
    """The path from the home (reached from ``reader`` by ``back``) to what ``reader`` reaches by ``forward``, and how
    many of its hops walk back: the home row when ``forward`` passes through the home, else back to the last shared
    relationship (in orientation) whose reverse is provably to-one, then forward (``a.b.a ≡ a``)."""
    ahead = follow(root=reader, path=forward, datasets_by_name=datasets_by_name)
    shared = 0
    if ahead is not None and len(ahead) == len(forward):
        while shared < min(len(back), len(ahead)) and back[shared] == ahead[shared]:
            shared += 1
        if shared < len(back):
            shared = next((i for i in range(shared) if not _back_to_one(back[i], datasets_by_name)), shared)
    return (*(reverse_token(e) for e in reversed(back[shared:])), *forward[shared:]), len(back) - shared


def _back_to_one(edge: OrientedRelationship, datasets_by_name: Dict[str, SlayerDataset]) -> bool:
    """``edge`` walked backwards is provably to-one, so cancelling it drops no row behind it."""
    rev = follow(root=datasets_by_name[edge.to], path=(reverse_token(edge),), datasets_by_name=datasets_by_name)
    return bool(rev) and provably_to_one(edge=rev[0], target_dataset=datasets_by_name[rev[0].to])


def _announce(
    r: FieldKey | FieldSqlKey, *, home: SlayerDataset, host: SlayerDataset, anchor: SlayerDataset,
    spelling: KeyPath, path: KeyPath, back_hops: int, frame: Frame,
    datasets_by_name: Dict[str, SlayerDataset],
) -> None:
    """Record the notice of a reading whose former path (the home's own route, or the full back-read of a reference
    anchored at the frame) selects other rows; ``back_hops``: how many of ``path``'s hops walk back."""
    notices = _read_notices.get()
    if notices is None:
        return
    reader, home_path = frame
    leaf = field_leaf(r)
    former_back = 0
    if anchor.name == reader.name:
        route = spelling[1:]
        if route[:len(home_path)] == home_path:
            return
        chain = follow(root=reader, path=home_path, datasets_by_name=datasets_by_name) or []
        former: Optional[KeyPath] = (*(reverse_token(e) for e in reversed(chain)), *route)
        former_back = len(chain)
    else:
        try:
            former = _own_route(home, anchor=anchor, spelling=spelling, leaf=leaf, datasets_by_name=datasets_by_name)
        except UnresolvableDimensionRelationshipError:
            return
    if former is None or former == path:
        return
    now = follow(root=home, path=path, datasets_by_name=datasets_by_name)
    then = follow(root=home, path=former, datasets_by_name=datasets_by_name)
    if now is None or then is None or one_path(Route(edges=tuple(now)), Route(edges=tuple(then))):
        return
    reference = ".".join((*map(display_token, spelling), leaf))
    path_text, former_text = _path_text(home, now, back=back_hops), _path_text(home, then, back=former_back)
    message = scheduled_notice(
        f"An aggregation over {home.spelling!r} reads `{reference}` along {path_text}, through {reader.spelling!r}, "
        f"the dataset its source is read from; it used to read it along {former_text}.",
        removal="3.0",
    )
    notices.setdefault((host.name, message), ReadNotice(host=host.name, warning=ReadPathChangedWarning(
        reference=reference, path=path_text, former_path=former_text, message=message)))


def _path_text(home: SlayerDataset, chain: List[OrientedRelationship], *, back: int) -> str:
    """``chain`` from ``home``: ``←`` for its first ``back`` hops (walking back to the frame), ``→`` after; a named
    relationship's name after its dataset."""
    parts = [home.name]
    for i, e in enumerate(chain):
        arrow = "←" if i < back else "→"
        named = f" ({e.name})" if e.name and e.name not in (e.to, e.source_dataset) else ""
        parts.append(f"{arrow} {e.to}{named}")
    return " ".join(parts)


def product_anchors(
    keys: Iterable[ValueKey], *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    path: Optional[KeyPath] = None,
) -> frozenset[str]:
    """The anchors of ``keys``' references that ``home`` (homed at ``path`` from ``host``) meets only as a product
    (semantics Axiom 3.1)."""
    frame = _frame_of(path, home=home, host=host, datasets_by_name=datasets_by_name)
    reader = home if frame is None else frame[0]
    met = (
        _product_anchor(r, home=home, reader=reader, host=host, datasets_by_name=datasets_by_name)
        for key in keys for r in outside_aggregates(key) if isinstance(r, (FieldKey, FieldSqlKey))
    )
    return frozenset(name for name in met if name is not None)


def _product_anchor(
    r: FieldKey | FieldSqlKey, *, home: SlayerDataset, reader: SlayerDataset, host: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[str]:
    """``r``'s anchor when ``home``'s frame ``reader`` meets it only as a product, else ``None``."""
    spelling = anchored_spelling(r, reader=host)
    anchor = _anchor_of(spelling, host=host, datasets_by_name=datasets_by_name)
    if anchor is None or anchor.name in (home.name, reader.name) or is_spine(anchor) or reaches_spine(
            root=anchor, path=spelling[1:], datasets_by_name=datasets_by_name):
        return None
    try:
        unrelated = anchor_route(reader=reader, anchor=anchor, datasets_by_name=datasets_by_name).unrelated
    except UnresolvableDimensionRelationshipError:
        return None
    return anchor.name if unrelated else None


def _frame_of(
    path: Optional[KeyPath], *, home: SlayerDataset, host: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[Frame]:
    """The frame of an aggregation homed at ``path`` from ``host``; ``None`` across a product hop or without a path."""
    datasets = {**datasets_by_name, home.name: home}
    if path is None or crosses_product_hop(host=host, path=path, datasets_by_name=datasets):
        return None
    return home_frame(path, host=host, datasets_by_name=datasets)


def reads_the_spine(key: ValueKey, *, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset]) -> bool:
    """``key`` reads a reference anchored at the time spine."""
    return any(isinstance(r, (FieldKey, FieldSqlKey)) and (
        reaches_spine(root=host, path=r.path[:1], datasets_by_name=datasets_by_name)
        or (r.anchor is None and is_spine(host))) for r in outside_aggregates(key))


def _spine_route(
    home: SlayerDataset, *, datasets_by_name: Dict[str, SlayerDataset], leaf: str, fanning: bool = False,
) -> Optional[KeyPath]:
    """``home``'s route to the spine (across its nearest fanning axis when ``fanning``); equal-length routes fail
    spelled from the spine."""
    hops = [e for e in neighbors(dataset=home, datasets_by_name=datasets_by_name)
            if e.to == TIME_SPINE_DATASET and e.product is None]
    if len(hops) > 1:  # parallel hops to the spine are refused
        raise AmbiguousRelationshipPathError(source_dataset=home.name, target_dataset=TIME_SPINE_DATASET,
                                             candidates=hops, token=TIME_SPINE_DATASET,
                                             source_spelling=home.spelling)
    return home_spine_route(root_dataset=home, datasets_by_name=datasets_by_name, leaf=leaf, fanning=fanning)


def outside_aggregates(key: ValueKey) -> Iterator[ValueKey]:
    """``key``'s nodes, an aggregate yielded whole (its interior is its own)."""
    yield key
    if not isinstance(key, AggregateKey):
        for c in key.children():
            yield from outside_aggregates(c)


def _aggregate_at_home(
    agg: AggregateKey, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    frame: Optional[Frame] = None, fanning: bool = False, settled: Iterable[ValueKey] = (),
) -> Optional[AggregateKey]:
    """An aggregate the population reads, as ``home`` reads it: its interior from its own frame (no anchor hop when
    that frame is the home), its grain as the home reads any reference, through ``frame``, ``settled`` values kept
    as they are; ``None`` when the home reaches a grain key by no relationship path."""
    leaf_paths = source_leaf_paths(agg.source)
    framed = any(is_framed_path(p) for p in leaf_paths)
    own_frame = anchor_token(home.name)
    if framed and own_frame in {p[0] for p in leaf_paths if p}:
        interior = reroot_value_key(agg.ungrained(), target_path=(own_frame,))
    elif leaf_paths and not framed and host.name != home.name:
        interior = framed_aggregate(agg, frame=host.name)
    else:
        interior = agg
    if agg.partition_keys is None:
        return interior
    grain: List[ValueKey] = []
    for p in agg.partition_keys:
        read = home_read(p, home=home, host=host, datasets_by_name=datasets_by_name, frame=frame, fanning=fanning,
                         settled=settled)
        if read is None:
            return None
        grain.append(read)
    return interior.model_copy(update={"partition_keys": Grain.of(grain), "grain_defaulted": agg.grain_defaulted})


def home_read(
    key: _KeyT, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    frame: Optional[Frame] = None, fanning: bool = False, settled: Iterable[ValueKey] = (),
) -> Optional[_KeyT]:
    """``key``, as the population ``host`` reads it, read from ``home``: each reference routed from the home by its
    anchored spelling (queries/references), an aggregate read from its own frame, a value already read there
    (``settled``) kept; ``None`` when the home reaches a reference by no relationship path."""
    mapping: Dict[ValueKey, ValueKey] = {k: k for k in settled}
    for r in outside_aggregates(key):
        if r in mapping:
            continue
        if isinstance(r, AggregateKey):
            at_home = _aggregate_at_home(r, home=home, host=host, datasets_by_name=datasets_by_name, frame=frame,
                                         fanning=fanning)
            if at_home is None:
                return None
            mapping[r] = at_home
        elif isinstance(r, (FieldKey, FieldSqlKey)):
            read = _read_leaf(r, home=home, host=host, datasets_by_name=datasets_by_name, frame=frame, fanning=fanning)
            if read is None:
                return None
            mapping[r] = read
    return substitute_value_keys(key, mapping) if mapping else key


def lowered_read(
    key: _KeyT, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    path: Optional[KeyPath] = None,
) -> Optional[_KeyT]:
    """``key``, as the population ``host`` reads it, read by ``home`` for a statement emitted from it (semantics Law
    6): ``home_read``, by the frame of the cells homed at ``path`` as the row supply reads them; a re-aggregation's
    operand and a filled member's values read there too."""
    frame = _frame_of(path, home=home, host=host, datasets_by_name=datasets_by_name)

    def read(r: AggregateKey | FieldKey | FieldSqlKey | StarKey) -> Optional[ValueKey]:
        return _lowered_reference(r, home=home, host=host, datasets_by_name=datasets_by_name, frame=frame)

    mapping: Dict[ValueKey, ValueKey] = {}
    for r in outside_aggregates(key):
        if r not in mapping and isinstance(r, (AggregateKey, FieldKey, FieldSqlKey, StarKey)):
            found = read(r)
            if found is None:
                return None
            mapping[r] = found
    star_anchors = _star_window_anchors(key, read=read)
    if star_anchors is None:
        return None
    read_key = substitute_value_keys(key, mapping) if mapping else key
    return _reanchored(read_key, star_anchors={substitute_value_keys(w, mapping): a for w, a in star_anchors.items()})


def _star_window_anchors(
    key: ValueKey, *, read: Callable[[StarKey], Optional[ValueKey]],
) -> Optional[Dict[WindowKey, KeyPath]]:
    """Each row-level window of ``key`` reading a star, with its bound anchor read at the home: a star's key does not
    keep the spelling its window is anchored by; ``None`` when the home cannot read one."""
    anchors: Dict[WindowKey, KeyPath] = {}
    for w in outside_aggregates(key):
        if isinstance(w, WindowKey) and w.row_level and w.anchor is not None and _reads_a_star(w):
            anchor = read(StarKey(path=w.anchor))
            if not isinstance(anchor, StarKey):
                return None
            anchors[w] = anchor.path
    return anchors


def _reanchored(key: _KeyT, *, star_anchors: Dict[ValueKey, KeyPath]) -> _KeyT:
    """``key`` with each row-level window anchored where its references, read at the home, meet."""
    windows: Dict[ValueKey, ValueKey] = {}
    for w in outside_aggregates(key):
        if isinstance(w, WindowKey) and w.row_level and w not in windows:
            anchor = star_anchors[w] if w in star_anchors else _window_anchor(w)
            if anchor != w.anchor:
                windows[w] = w.model_copy(update={"anchor": anchor})
    return substitute_value_keys(key, windows) if windows else key


def _reads_a_star(window: WindowKey) -> bool:
    return any(isinstance(leaf, StarKey) for leaf in walk_value_keys(window))


def _lowered_reference(
    r: AggregateKey | FieldKey | FieldSqlKey | StarKey, *, home: SlayerDataset, host: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], frame: Optional[Frame],
) -> Optional[ValueKey]:
    """An aggregate or a reference of ``lowered_read``, read by ``home``: a reference by the cells' ``frame``, else from
    its anchor's frame; a row-level star as a reference at its path."""
    if isinstance(r, AggregateKey):
        return _lowered_aggregate(r, home=home, host=host, datasets_by_name=datasets_by_name)
    if isinstance(r, StarKey):
        found = _lowered_reference(FieldKey(path=r.path, leaf="*"), home=home, host=host,
                                   datasets_by_name=datasets_by_name, frame=frame)
        return None if not isinstance(found, (FieldKey, FieldSqlKey)) else StarKey(path=found.path)
    return _read_leaf(r if frame is not None else _frame_anchored(r), home=home, host=host,
                      datasets_by_name=datasets_by_name, frame=frame)


def _frame_anchored(r: FieldKey | FieldSqlKey) -> FieldKey | FieldSqlKey:
    """A grain reference keyed by its anchor alone (read from that anchor's frame) with its anchored spelling."""
    framed = token_anchor(r.path[0]) if r.anchor is None and r.path else None
    return r if framed is None else r.model_copy(update={"anchor": (framed, *r.path[1:])})


def _window_anchor(window: WindowKey) -> Optional[KeyPath]:
    """The route to the dataset a row-level window's references meet at: the common prefix of each reference's route
    to its anchor; ``None`` when it names none."""
    routes: List[KeyPath] = []
    for leaf in walk_value_keys(window):
        path = tuple(getattr(leaf, "path", ()) or ())
        if path and path[0] in (TIME_SPINE_DATASET, SPINE_TOKEN):
            continue
        if isinstance(leaf, (FieldKey, FieldSqlKey)):
            routes.append(() if leaf.anchor is None else path[:max(0, len(path) - (len(leaf.anchor) - 1))])
        elif isinstance(leaf, StarKey) and not leaf.path:
            routes.append(())
    return _common_prefix(routes) if routes else None


def _common_prefix(routes: Sequence[KeyPath]) -> KeyPath:
    prefix = routes[0]
    for route in routes[1:]:
        n = 0
        while n < min(len(prefix), len(route)) and prefix[n] == route[n]:
            n += 1
        prefix = prefix[:n]
    return prefix


def _lowered_aggregate(
    agg: AggregateKey, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[AggregateKey]:
    """An aggregate read by the home a statement is emitted from: a re-aggregation's operand read there whole."""
    lower = _reaggregation_at_home if is_attached_source(agg.source) else _first_order_at_home
    read = lower(agg, home=home, host=host, datasets_by_name=datasets_by_name)
    if read is None or not agg.fills:
        return read
    fills = [f.model_copy(update={
        "member": lowered_read(f.member, home=home, host=host, datasets_by_name=datasets_by_name),
        "values": lowered_read(f.values, home=home, host=host, datasets_by_name=datasets_by_name)})
        for f in agg.fills]
    if any(f.member is None or f.values is None for f in fills):
        return None
    return read.model_copy(update={"fills": tuple(fills)})


def _reaggregation_at_home(
    agg: AggregateKey, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[AggregateKey]:
    """A re-aggregation read whole by the home: its operand, parameters and grain are the host's coordinates."""
    failed = False

    def at_home(k: _KeyT) -> _KeyT:
        nonlocal failed
        read = lowered_read(k, home=home, host=host, datasets_by_name=datasets_by_name)
        failed = failed or read is None
        return k if read is None else read

    def param(v: object) -> object:
        """A parameter as the home reads it; a literal value as written."""
        return at_home(cast(ValueKey, v)) if isinstance(v, VALUE_KEY_TYPES) else v

    read = agg.model_copy(update={
        "source": at_home(agg.source), "args": tuple(param(a) for a in agg.args),
        "kwargs": tuple((k, param(v)) for k, v in agg.kwargs),
        "filter": None if agg.filter is None else at_home(agg.filter),
        "order": tuple(at_home(o) for o in agg.order),
        "partition_keys": None if agg.partition_keys is None else Grain.of(at_home(p) for p in agg.partition_keys)})
    return None if failed else read


def _first_order_at_home(
    agg: AggregateKey, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[AggregateKey]:
    """A first-order aggregate read by the home: its interior in its own frame, its grain through the home."""
    lowered = _nested_lowered(agg, home=home, host=host, datasets_by_name=datasets_by_name)
    if lowered is None:
        return None
    nested, settled = lowered
    try:
        return _aggregate_at_home(nested, home=home, host=host, datasets_by_name=datasets_by_name, settled=settled)
    except (UnresolvableDimensionRelationshipError, AmbiguousRelationshipPathError):
        return _framed_at_host(nested, home=home, host=host)


def _nested_lowered(
    agg: AggregateKey, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[Tuple[AggregateKey, Tuple[ValueKey, ...]]]:
    """``agg`` with each aggregate in its interior read by ``home`` first (their grain is the host's coordinates), and
    those reads."""
    mapping: Dict[ValueKey, ValueKey] = {}
    for child in agg.children():
        for n in outside_aggregates(child):
            if isinstance(n, AggregateKey) and n not in mapping:
                read = _lowered_aggregate(n, home=home, host=host, datasets_by_name=datasets_by_name)
                if read is None:
                    return None
                mapping[n] = read
    return (substitute_value_keys(agg, mapping) if mapping else agg), tuple(mapping.values())


def _framed_at_host(agg: AggregateKey, *, home: SlayerDataset, host: SlayerDataset) -> Optional[AggregateKey]:
    """An aggregate whose grain ``home`` routes ambiguously, read from the host's frame whole, as a bind under the
    home frames it (semantics Axiom 2.6); ``None`` for a grain key that is not a field."""
    if host.name == home.name or any(is_framed_path(p) for p in source_leaf_paths(agg.source)):
        return None
    token = anchor_token(host.name)
    grain: List[ValueKey] = []
    for p in agg.partition_keys or ():
        if not isinstance(p, (FieldKey, FieldSqlKey)) or p.anchor is not None or is_framed_path(p.path):
            return None
        grain.append(_frame_anchored(p.model_copy(update={"path": (token, *p.path)})))
    framed = framed_aggregate(agg, frame=host.name)
    return framed if agg.partition_keys is None else framed.model_copy(update={"partition_keys": Grain.of(grain)})


def home_reach(
    key: _KeyT, *, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    path: Optional[KeyPath] = None, fanning: bool = False, source: Optional[ValueKey] = None,
) -> Optional[_KeyT]:
    """``key`` as ``home`` (homed at ``path`` from ``host``) reaches it, its axis hops lowered: the one reading of what
    a home determines or associates (semantics Axiom 12.3). A home met across a product hop shares no frame with the
    host. An ambiguity met by a frame other than ``host`` names the aggregation's ``source`` spelled from ``host``."""
    datasets = {**datasets_by_name, home.name: home}
    frame = _frame_of(path, home=home, host=host, datasets_by_name=datasets)
    try:
        found = home_read(key, home=home, host=host, datasets_by_name=datasets, frame=frame, fanning=fanning)
    except _FrameAmbiguity as e:
        if frame is None or source is None:
            raise e.error from None
        reader = frame[0]
        spellings = _source_from_host(source, frame=reader, host=host, datasets_by_name=datasets)
        if not spellings:
            raise e.error from None
        raise UnresolvableDimensionRelationshipError(
            reference=e.reference, root_dataset=reader.spelling,
            reason=f"{e.reference!r} is reached by more than one path from {reader.spelling!r}, the dataset the "
            f"aggregation's source is read from; spell the source from the population {host.spelling!r}: "
            f"{', '.join(repr(s) for s in spellings)}.",
            suggested_path=spellings[0],
        ) from e
    return None if found is None else lower_axis_hops(found, root_dataset=home, datasets_by_name=datasets)


def _source_from_host(
    source: ValueKey, *, frame: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> List[str]:
    """Each spelling from ``host`` of ``source``'s first leaf anchored at ``frame``, one per path to it."""
    framed = anchor_token(frame.name)
    for leaf in _leaves(source):
        if leaf.path[:1] == (framed,):
            name = "*" if isinstance(leaf, StarKey) else field_leaf(leaf)
            return explicit_spellings(reader=host, anchor=frame, datasets_by_name=datasets_by_name,
                                      rest=(*leaf.path[1:], name))
    return []


def _leaves(key: ValueKey) -> Iterator[FieldKey | FieldSqlKey | StarKey]:
    if isinstance(key, (FieldKey, FieldSqlKey, StarKey)):
        yield key
    elif not isinstance(key, (AggregateKey, TransformKey)):
        for c in key.children():
            yield from _leaves(c)
