"""Save-time well-formedness of a dataset's derived fields (arity + cycles) and filters.

A row definition (a field's ``expression`` in every form, its ``filter``, a dataset's ``filters``) reads source
columns by bare name and fields by path; each path must be a function of its declaring dataset's row (Axiom 1): it may
cross only provably to-one hops. Called
from ``StorageBackend.save_dataset`` (skipped under ``_validate=False``), this
early-failure layer rejects a path that revisits a dataset already on it
(``DerivedFieldCircularError``) or provably fans (``DerivedFieldFanningError``),
warns on an unproven hop (query-time input-safety gate is the backstop), and
rejects a derived-field cycle (``DatasetFieldCycleError``). A reference crossing an ambiguous hop is rejected
(``DerivedFieldAmbiguousError``); a save that changes the dataset's edges warns
about other datasets' definitions it breaks. Dataset filters naming a metric, or reading
their own dataset (``DatasetFilterCycleError``; a windowed column reads its own dataset), are
refused here and, for every dataset a query reads, at query time. Best-effort, same-datasource;
unresolved/unloaded targets are skipped and the compile-time/query-time guards
remain authoritative.
"""
from __future__ import annotations

import contextlib
import warnings
from collections.abc import Iterable, Iterator, Sequence, Set as AbstractSet


from slayer.core.keys import display_token, KeyPath
from slayer.core.errors import (
    AggArgumentError,
    AggregationFilterError,
    AggInFieldError,
    AmbiguousRelationshipPathError,
    CircularRelationshipPathError,
    DatasetFieldCycleError,
    DerivedFieldAmbiguousError,
    DerivedFieldCircularError,
    DerivedFieldFanningError,
    DatasetFilterCycleError,
    FieldExpressionError,
    MeasureReadError,
    UnevaluableEntityError,
    UnreachableDefinitionError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.field_expression import portable_text, running_form
from slayer.core.ossie_validity import distinct_source_agg, reads_source_measure
from slayer.core.source_measures import (
    MeasureRelation, MeasureRelationColumn, catalog_measure, source_measure_reason,
)
from slayer.core.relationship_search import unreachable_target
from slayer.core.relationship_walker import OrientedRelationship, provably_to_one, walk, walk_miss, walk_terminal
from slayer.core.models import (
    DatasetField, DatasetMetric, SlayerDataset, is_source_qualifier,
)
from slayer.core.deprecation import outside_stacklevel
from slayer.core.enums import normalize_aggregation_name
from slayer.core.models import aggregation_definition, builtin_semantics
from slayer.core.names import match_name
from slayer.core.query import mask_placeholders
from slayer.core.scope import DatasetScope, peek_dataset_member
from slayer.core.semantic_model import ModelScopedMetric
from slayer.core.syntax import (
    AggCall, DottedRef, Filtered, ParsedExpr, Ref, drop_root_hop, parse_template, walk_parsed,
)
from slayer.engine.binding import bind_expr
from slayer.engine.elaborate_env import validate_dataset_filter
from slayer.engine.cardinality.relationship_safety import provably_fans
from slayer.engine.dataset_reads import stages_read_by
from slayer.engine.model_scope_tree import ModelScope
from slayer.engine.param_binding import check_percentile_fraction
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.definitions import qualified_siblings, sibling_names
from slayer.sql.dialects import SqlDialect, dialect_for_ds_type
from slayer.sql.ossie_source import measure_relation_of
from slayer.sql.field_expansion import (
    definition_owner_or_none,
    is_trivial_base,
    reads_source_column,
    resolve_ref_target,
)
from slayer.sql.window_detect import holds_window

#: A definition's text and whether it is portable (Mode B) rather than native SQL.
Fragment = tuple[str, bool]


def _native(text: str) -> Fragment:
    return (text, False)


def value_fragments(field: DatasetField, *, host: SlayerDataset) -> list[Fragment]:
    """Every form of ``field``'s value that can run: its resolved native SQL, else its portable ``sql``, each dialect
    entry, and a deprecated ``sql`` (sibling references read as paths)."""
    if field.resolved:
        text = field.definition_sql
        return [] if text is None or is_trivial_base(field=field) else [_native(text)]
    out: list[Fragment] = []
    portable = portable_text(field.expression)
    if portable is not None:
        out.append((portable, True))
    out += [_native(t) for t in field.native_texts if t != field.sql]
    if field.sql is not None:
        out.append(_native(qualified_siblings(field.sql, dataset=host.name,
                                              siblings=sibling_names(host, field=field.name), dialect="postgres")))
    return out


RefSite = tuple[tuple[str, ...], str, bool]


def _portable_refs(text: str) -> list[RefSite] | None:
    try:
        parsed = parse_template(text)
    except Exception:  # noqa: BLE001 — binding reports an unparseable definition
        return None
    return [((), n.name, n.quoted) if isinstance(n, Ref)
            else (tuple(n.parts[:-1]), n.parts[-1], n.quoted_at(len(n.parts) - 1))
            for n in walk_parsed(parsed) if isinstance(n, (Ref, DottedRef))]


def _sites(fragment: Fragment, *, dialect: SqlDialect) -> list[RefSite]:
    """Every reference of ``fragment``, native text read in ``dialect``; none when it does not parse."""
    text, portable = fragment
    return (_portable_refs(text) if portable else dialect.fragment_references(text)) or []


def _ref_sites(fragment: Fragment, *, host: SlayerDataset, dialect: SqlDialect) -> list[RefSite]:
    """``(qualifiers, leaf, leaf quoted)`` for each field path ``fragment`` reads from ``host``, bar source-column
    reads."""
    return [site for site in _sites(fragment, dialect=dialect) if not reads_source_column(tuple(site[0]), dataset=host)]


def _refs(fragment: Fragment, *, host: SlayerDataset, dialect: SqlDialect) -> list[tuple[tuple[str, ...], str]]:
    """The field paths ``fragment`` reads from ``host``: its references bar source-column reads."""
    return [(quals, leaf) for quals, leaf, _quoted in _ref_sites(fragment, host=host, dialect=dialect)]


def definition_reads(
    *, field: DatasetField, host: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect,
) -> list[tuple[str, str]]:
    """Every ``(dataset, field)`` the definition or ``filter`` of ``field`` reads by path, base fields included; a
    source column it reads counts as a read of the host's physical readers of that column."""
    out: list[tuple[str, str]] = []
    for fragment in _arity_reference_sources(field, host=host):
        out += _source_column_reads(fragment, field=field, host=host, dialect=dialect)
        for quals, leaf, quoted in _ref_sites(fragment, host=host, dialect=dialect):
            target = resolve_ref_target(qualifiers=quals, source_dataset=host, datasets_by_name=reachable)
            read = target.get_field(leaf, quoted=quoted) if target is not None else None
            if target is not None and read is not None:
                out.append((target.name, read.name))
    return out


def value_reads(
    field: DatasetField, *, host: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect,
) -> list[tuple[SlayerDataset, str, bool]]:
    """What the value of derived ``field`` reads: ``(host, column, True)`` per source column, ``(dataset, field,
    False)`` per field a path reaches; its ``filter`` is not part of its value."""
    sites = [site for fragment in value_fragments(field, host=host) for site in _sites(fragment, dialect=dialect)]
    return [read for site in sites if (read := _value_read(site, host=host, reachable=reachable)) is not None]


def _value_read(
    site: RefSite, *, host: SlayerDataset, reachable: dict[str, SlayerDataset],
) -> tuple[SlayerDataset, str, bool] | None:
    """One reference site of a value as ``value_reads`` reports it; ``None`` when its target is unresolved."""
    quals, leaf, quoted = site
    if reads_source_column(tuple(quals), dataset=host):
        return host, leaf, True
    target = resolve_ref_target(qualifiers=quals, source_dataset=host, datasets_by_name=reachable)
    if target is None:
        return None
    read = target.get_field(leaf, quoted=quoted)
    return target, read.name if read is not None else leaf, False


def _source_column_reads(
    fragment: Fragment, *, field: DatasetField, host: SlayerDataset, dialect: SqlDialect,
) -> list[tuple[str, str]]:
    """``(host, reader)`` for each physical reader of a source column ``fragment`` reads, other than ``field``."""
    columns = [leaf for quals, leaf, _quoted in _sites(fragment, dialect=dialect)
               if reads_source_column(tuple(quals), dataset=host)]
    return [(host.name, c.name) for leaf in columns for c in host.fields
            if c.name != field.name and c.is_physical_reader and c.physical_name == leaf]


def _field_dependencies(
    *,
    field: DatasetField,
    host: SlayerDataset,
    reachable: dict[str, SlayerDataset],
    dialect: SqlDialect,
    known_but_unloaded: frozenset[str] = frozenset(),
) -> list[tuple[str, str]]:
    """Root-scope dependency edges ``(dataset, field)`` of ``field`` — every form of its
    definition and its ``filter``, pointing at any field a path reads that itself needs
    expansion (a path to its own field is a cycle; a dotted filter path that does not
    walk from ``host`` fails the save)."""
    return [
        *_sql_dependencies(field=field, host=host, reachable=reachable, dialect=dialect),
        *_filter_dependencies(
            field=field, host=host, reachable=reachable, dialect=dialect,
            known_but_unloaded=known_but_unloaded,
        ),
    ]


def _sql_dependencies(
    *, field: DatasetField, host: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect,
) -> list[tuple[str, str]]:
    """Edges from every form of a field's definition to each expanding field a path reads."""
    deps: list[tuple[str, str]] = []
    for fragment in value_fragments(field, host=host):
        for quals, leaf, quoted in _ref_sites(fragment, host=host, dialect=dialect):
            target = resolve_ref_target(
                qualifiers=quals, source_dataset=host, datasets_by_name=reachable,
            )
            if target is None:
                continue
            col = target.get_field(leaf, quoted=quoted)
            if col is not None and col.needs_expansion:
                deps.append((target.name, col.name))
    return deps


def _filter_dependencies(
    *, field: DatasetField, host: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect,
    known_but_unloaded: frozenset[str] = frozenset(),
) -> list[tuple[str, str]]:
    """Edges from a ``DatasetField.filter`` to every expanding field a path reads (its own field by path
    is a cycle; a bare own name reads the source column)."""
    if not field.filter:
        return []
    deps: list[tuple[str, str]] = []
    for quals, leaf, quoted in _ref_sites(_native(field.filter), host=host, dialect=dialect):
        target = _filter_ref_target(
            field=field, host=host, quals=quals, leaf=leaf, reachable=reachable,
            known_but_unloaded=known_but_unloaded,
        )
        if target is None:
            continue  # a real relationship hop whose target is not loaded here — skip
        col = target.get_field(leaf, quoted=quoted)
        if col is not None and col.needs_expansion:
            deps.append((target.name, col.name))
    return deps


def _filter_ref_target(
    *, field: DatasetField, host: SlayerDataset, quals, leaf: str,
    reachable: dict[str, SlayerDataset],
    known_but_unloaded: frozenset[str] = frozenset(),
) -> SlayerDataset | None:
    """The dataset a filter reference resolves to; a leading hop naming no relationship edge
    on ``host`` fails the save (a known-but-unloaded target returns ``None`` — its
    reverse relationship may exist but is invisible here — only an unknown token raises).
    An ambiguous or revisiting path is judged elsewhere and skipped here."""
    path = _hop_path(quals=quals, host=host)
    if not path:
        return host
    try:
        walked = walk_terminal(judge_revisits=True, root=host, path=path, datasets_by_name=reachable)
        miss = walk_miss(judge_revisits=True, root=host, path=path, datasets_by_name=reachable) if walked is None else None
    except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
        return None
    if walked is not None:
        return walked[0]
    if miss is not None and miss.index == 0 and miss.kind == "no_edge" and path[0] not in known_but_unloaded:
        raise UnresolvableDimensionRelationshipError(
            reference=".".join((*quals, leaf)), root_dataset=host.name,
            reason=f"the filter of field {field.name!r} names {path[0]!r}, which does not resolve to a joined dataset "
                   f"of {host.name!r}.",
        )
    return None


def _node_dependencies(
    *,
    node: tuple[str, str],
    reachable: dict[str, SlayerDataset],
    dialect: SqlDialect,
    known_but_unloaded: frozenset[str] = frozenset(),
) -> list[tuple[str, str]]:
    """Dependency edges leaving ``node = (dataset, col)``; empty when the dataset or
    field is missing (a dead-end, not an error)."""
    dataset_name, col_name = node
    host = reachable.get(dataset_name)
    if host is None:
        return []
    col = host.get_field(col_name, exact=True)
    if col is None:
        return []
    return _field_dependencies(
        field=col, host=host, reachable=reachable, dialect=dialect,
        known_but_unloaded=known_but_unloaded,
    )


def _dfs_visit(
    *,
    node: tuple[str, str],
    reachable: dict[str, SlayerDataset],
    on_stack: list[tuple[str, str]],
    on_stack_set: set[tuple[str, str]],
    visited: set[tuple[str, str]],
    dialect: SqlDialect,
    known_but_unloaded: frozenset[str] = frozenset(),
) -> list[tuple[str, str]] | None:
    """First cycle reachable from ``node`` (or ``None``); mutates the
    ``on_stack``/``on_stack_set``/``visited`` accumulators in place."""
    if node in on_stack_set:
        idx = on_stack.index(node)
        return [*on_stack[idx:], node]
    if node in visited:
        return None
    on_stack.append(node)
    on_stack_set.add(node)
    for dep in _node_dependencies(
        node=node, reachable=reachable, dialect=dialect, known_but_unloaded=known_but_unloaded,
    ):
        found = _dfs_visit(
            node=dep, reachable=reachable,
            on_stack=on_stack, on_stack_set=on_stack_set, visited=visited, dialect=dialect,
            known_but_unloaded=known_but_unloaded,
        )
        if found is not None:
            return found
    on_stack.pop()
    on_stack_set.discard(node)
    visited.add(node)
    return None


def _detect_cycle_dfs(
    *,
    start: tuple[str, str],
    reachable: dict[str, SlayerDataset],
    dialect: SqlDialect,
    known_but_unloaded: frozenset[str] = frozenset(),
) -> list[tuple[str, str]] | None:
    """First cycle from ``start`` as an ordered list (``start`` may appear at
    both ends when the cycle closes through it), or ``None`` if acyclic."""
    return _dfs_visit(
        node=start, reachable=reachable,
        on_stack=[], on_stack_set=set(), visited=set(), dialect=dialect,
        known_but_unloaded=known_but_unloaded,
    )


def _hop_path(*, quals, host: SlayerDataset) -> tuple[str, ...]:
    """A reference's relationship-hop tokens with ``host``'s own name dropped; empty = host-local."""
    return drop_root_hop(quals, host.spelling, head_quoted=True)


def _classify_hop_path(
    *, host: SlayerDataset, path: KeyPath, reachable: dict[str, SlayerDataset],
) -> tuple[str, str] | None:
    """Classify a reference's hop ``path`` from ``host``: ``("fanning", token)`` on
    the first fanning hop (beats any later hop), ``("unproven", token)`` on the first
    hop neither provably to-one nor fanning, else ``None``. Empty/unresolvable/
    unloaded → ``None`` (``walk`` returns ``None`` for a target absent from
    ``reachable``, so arity is never proven on topology this prefetch cannot see); a
    revisit propagates its ``CircularRelationshipPathError`` (caught one level up)."""
    if not path:
        return None
    chain = walk(judge_revisits=True, root=host, path=path, datasets_by_name=reachable)
    if chain is None:
        return None
    unproven: str | None = None
    for token, edge in zip(path, chain):
        target = reachable.get(edge.to)
        if target is None:
            return None
        if provably_fans(edge=edge, target_dataset=target):
            return ("fanning", display_token(token))
        if unproven is None and not provably_to_one(edge=edge, target_dataset=target):
            unproven = display_token(token)
    return ("unproven", unproven) if unproven is not None else None


def _arity_reference_sources(field: DatasetField, *, host: SlayerDataset) -> list[Fragment]:
    """The fragments carrying arity: every form of the field's definition and its ``filter``."""
    return [*value_fragments(field, host=host), *([_native(field.filter)] if field.filter else [])]


def _unproven_arity_message(*, field: str, dataset: str, hop: str) -> str:
    return (
        f"Derived field {field!r} on dataset {dataset!r} has a reference crossing "
        f"an unproven relationship hop to {hop!r} (cardinality not declared to-one and no "
        f"covering unique key): aggregating it as a field of {dataset!r} fails "
        f"at query time. Declare the hop's cardinality, or aggregate the target field "
        f"(<aggregation>({hop}.<field>)) instead."
    )


def _iter_arity_refs(
    *, dataset: SlayerDataset, dialect: SqlDialect,
) -> Iterator[tuple[DatasetField, tuple[str, ...], str, tuple[str, ...]]]:
    """Yield ``(field, hop_path, leaf, quals)`` for every arity-bearing reference —
    ``quals`` is the raw pre-strip spelling, for the error's ``reference``."""
    for field in dataset.fields:
        for fragment in _arity_reference_sources(field, host=dataset):
            for quals, leaf in _refs(fragment, host=dataset, dialect=dialect):
                yield field, _hop_path(quals=quals, host=dataset), leaf, tuple(quals)


def _check_reference_arity(
    *, dataset: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect,
) -> None:
    """Arity gate over the saved dataset's fields: a revisiting reference raises
    ``DerivedFieldCircularError`` (the walk aborts before arity is judged, so it
    precedes any fanning verdict); a fanning-crossing reference raises
    ``DerivedFieldFanningError``; an unproven hop warns once per
    ``(field, hop)``; to-one/unresolvable/unloaded/ambiguous skip."""
    warned: set[tuple[str, str]] = set()
    for field, path, leaf, quals in _iter_arity_refs(dataset=dataset, dialect=dialect):
        reference = ".".join((*quals, leaf))
        try:
            verdict = _classify_hop_path(host=dataset, path=path, reachable=reachable)
        except CircularRelationshipPathError as exc:
            raise DerivedFieldCircularError(
                field=field.name, reference=reference, root_dataset=dataset.spelling,
                revisited=exc.revisited, hop=exc.hop, via=exc.via,
            ) from exc
        if verdict is None:
            continue
        status, hop = verdict
        if status == "fanning":
            raise DerivedFieldFanningError(
                field=field.name, dataset=dataset.name, hop=hop, reference=reference,
            )
        key = (field.name, hop)
        if key in warned:
            continue
        warned.add(key)
        warnings.warn(
            _unproven_arity_message(field=field.name, dataset=dataset.name, hop=hop),
            UserWarning, stacklevel=2,
        )


def _definitions(dataset: SlayerDataset) -> Iterator[tuple[DatasetField | None, Fragment]]:
    """``(field or None for a dataset filter, fragment)`` for every row definition on ``dataset``."""
    for field in dataset.fields:
        for fragment in _arity_reference_sources(field, host=dataset):
            yield field, fragment
    for sql in dataset.filters or []:
        yield None, _native(sql)


def _definition_label(*, field: DatasetField | None, fragment: Fragment) -> str:
    return f"field {field.name!r}" if field is not None else f"dataset filter {fragment[0]!r}"


def definition_heads(datasets: list[SlayerDataset], *, dialect: SqlDialect) -> list[str]:
    """The first relationship hops ``datasets``' row definitions and metrics spell, deduplicated in order."""
    heads = (
        path[0]
        for dataset in datasets
        for _field, fragment in _definitions(dataset)
        for quals, _leaf in _refs(fragment, host=dataset, dialect=dialect)
        if (path := _hop_path(quals=quals, host=dataset))
    )
    return list(dict.fromkeys(heads))


def check_definition_reach(
    *, dataset: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect,
) -> None:
    """Reject a row definition on ``dataset`` naming a dataset no relationship path reaches from it."""
    datasets = {**reachable, dataset.name: dataset}
    for field, fragment in _definitions(dataset):
        for quals, leaf in _refs(fragment, host=dataset, dialect=dialect):
            path = _hop_path(quals=quals, host=dataset)
            unreached = unreachable_target(root=dataset, token=path[0], datasets_by_name=datasets) if path else None
            if unreached is not None:
                raise UnreachableDefinitionError(
                    dataset=dataset.name, reference=".".join((*quals, leaf)), unreached=unreached,
                    definition=_definition_label(field=field, fragment=fragment),
                )


def check_definition_ambiguity(
    *, dataset: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect,
) -> None:
    """Reject a Mode-A definition on ``dataset`` whose path crosses an ambiguous hop: a field's
    as :class:`DerivedFieldAmbiguousError`, a dataset filter's as the base error naming it. A
    revisit met first on the path is left to the circular verdict."""
    datasets = {**reachable, dataset.name: dataset}
    for field, fragment in _definitions(dataset):
        for quals, leaf in _refs(fragment, host=dataset, dialect=dialect):
            reference = ".".join((*quals, leaf))
            try:
                walk(judge_revisits=True, root=dataset, path=_hop_path(quals=quals, host=dataset), datasets_by_name=datasets)
            except CircularRelationshipPathError:
                continue
            except AmbiguousRelationshipPathError as exc:
                if field is not None:
                    raise DerivedFieldAmbiguousError(
                        field=field.name, dataset=dataset.name, reference=reference, error=exc,
                    ) from exc
                raise AmbiguousRelationshipPathError(
                    source_dataset=exc.source_dataset, target_dataset=exc.target_dataset,
                    candidates=exc.candidates, token=exc.token,
                    context=f"Dataset filter {fragment[0]!r} on dataset {dataset.name!r} references {reference!r}",
                    source_spelling=exc.source_spelling, target_spelling=exc.target_spelling,
                    lost_name=exc.lost_name,
                ) from exc


def _ref_break(
    *, host: SlayerDataset, path: KeyPath, before: dict[str, SlayerDataset], after: dict[str, SlayerDataset],
) -> str | None:
    """How a reference path that resolved under ``before`` breaks under ``after``, else ``None``."""
    try:
        if walk_terminal(judge_revisits=True, root=before[host.name], path=path, datasets_by_name=before) is None:
            return None
    except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
        return None
    try:
        if walk_terminal(judge_revisits=True, root=after[host.name], path=path, datasets_by_name=after) is not None:
            return None
        miss = walk_miss(judge_revisits=True, root=after[host.name], path=path, datasets_by_name=after)
    except AmbiguousRelationshipPathError as exc:
        return (f"crosses {exc.source_dataset!r}↔{exc.target_dataset!r}, which two or more edges now connect; "
                f"spell that hop by an edge name")
    except CircularRelationshipPathError:
        return None
    assert miss is not None
    return (f"is no longer resolvable: the hop {display_token(miss.token)!r} no longer exists; reconnect it, "
            f"or spell the path through the remaining relationships (by edge name where a pair has several)")


def warn_broken_dependents(
    *, dataset: SlayerDataset, stored: SlayerDataset | None, peers: dict[str, SlayerDataset], dialect: SqlDialect,
) -> None:
    """When ``dataset``'s edges differ from ``stored``, warn once per other dataset's Mode-A
    definition reference that resolved before the save and breaks after it."""
    def edge_set(m: SlayerDataset | None) -> list[str]:
        return sorted(j.model_dump_json() for j in (m.relationships if m is not None else []))

    if edge_set(dataset) == edge_set(stored):
        return
    others = {n: p for n, p in peers.items() if n != dataset.name}
    before = {**others, **({dataset.name: stored} if stored is not None else {})}
    after = {**others, dataset.name: dataset}
    for name in sorted(others):
        for label, reference, broken in _broken_references(host=others[name], before=before, after=after,
                                                             dialect=dialect):
            warnings.warn(
                f"Saving dataset {dataset.name!r}: {label} on dataset {name!r} references {reference!r}, which {broken}.",
                UserWarning, stacklevel=outside_stacklevel(),
            )


def _broken_references(
    *, host: SlayerDataset, before: dict[str, SlayerDataset], after: dict[str, SlayerDataset], dialect: SqlDialect,
) -> Iterator[tuple[str, str, str]]:
    """``(definition label, reference, how it broke)`` for each of ``host``'s references broken by the save."""
    for field, fragment in _definitions(host):
        for quals, leaf in _refs(fragment, host=host, dialect=dialect):
            path = _hop_path(quals=quals, host=host)
            broken = _ref_break(host=host, path=path, before=before, after=after) if path else None
            if broken is not None:
                yield _definition_label(field=field, fragment=fragment), ".".join((*quals, leaf)), broken


def validate_derived_fields(
    *,
    dataset: SlayerDataset,
    peers: dict[str, SlayerDataset],
    unloaded: frozenset[str],
    dialect: SqlDialect,
) -> None:
    """Reject ``dataset``'s ill-formed derived fields at save time: the arity gate
    (:func:`_check_reference_arity`) then a :class:`DatasetFieldCycleError` if any derived
    field on ``dataset`` or a same-datasource peer cycles. ``unloaded`` names peers that
    failed to load, whose reverse relationships can't be proved absent. Best-effort; the
    compile-time / query-time guards remain authoritative."""
    reachable = {**peers, dataset.name: dataset}
    check_definition_reach(dataset=dataset, reachable=reachable, dialect=dialect)
    check_definition_ambiguity(dataset=dataset, reachable=reachable, dialect=dialect)
    _check_reference_arity(dataset=dataset, reachable=reachable, dialect=dialect)
    # Iterate roots in a deterministic order so the reported cycle is
    # stable across runs.
    roots: list[tuple[str, str]] = []
    for entity_name in sorted(reachable.keys()):
        entity = reachable[entity_name]
        for col in entity.fields:
            if not col.needs_expansion:
                continue
            roots.append((entity_name, col.name))
    for root in roots:
        cycle = _detect_cycle_dfs(
            start=root, reachable=reachable, dialect=dialect, known_but_unloaded=unloaded,
        )
        if cycle is not None:
            raise DatasetFieldCycleError(cycle=cycle)


def filter_references(
    fragment: str, *, host: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect | None = None,
) -> Iterator[tuple[SlayerDataset, str, tuple[str, ...]]]:
    """``(owner, leaf, datasets on its path)`` for each field path ``fragment`` reads from ``host``,
    recursing through the derived fields it names; unresolvable references are skipped. ``None``: the dialect is
    unknown."""
    yield from _references(_native(fragment), host=host, reachable=reachable, via=(), seen=set(), dialect=dialect)


def _resolve_owner(
    *, quals, host: SlayerDataset, reachable: dict[str, SlayerDataset],
) -> tuple[SlayerDataset, list[OrientedRelationship]] | None:
    """The dataset owning a reference and the chain reaching it, else ``None`` when unresolvable."""
    return definition_owner_or_none(qualifiers=tuple(quals), source_dataset=host, datasets_by_name=reachable)


def windowed_field(field: DatasetField, *, dialect: SqlDialect | None = None) -> bool:
    """Whether ``field`` is windowed: as resolved, else its form running on ``dialect`` holds a window (any native
    form, when the dialect or that form is unknown)."""
    if field.resolved:
        return field.windowed
    if dialect is not None and field.expression is not None:
        with contextlib.suppress(FieldExpressionError):
            return holds_window(running_form(owner=field.name, expression=field.expression,
                                             dialect=dialect.ossie_token).text)
    return any(holds_window(text) for text in field.native_texts)


def _references(
    fragment: Fragment, *, host: SlayerDataset, reachable: dict[str, SlayerDataset], via: tuple[str, ...],
    seen: set[tuple[str, str]], dialect: SqlDialect | None,
) -> Iterator[tuple[SlayerDataset, str, tuple[str, ...]]]:
    """A windowed column reads its owner's dataset: its owner joins the path, its definition is the owner's read; a hop
    keyed by a windowed column reads that column."""
    for quals, leaf, quoted in _ref_sites(fragment, host=host, dialect=dialect or dialect_for_ds_type(None)):
        resolved = _resolve_owner(quals=quals, host=host, reachable=reachable)
        if resolved is None:
            continue
        owner, chain = resolved
        yield from _windowed_keys(chain, via=via, reachable=reachable, dialect=dialect)
        on_path = (*via, *(edge.to for edge in chain))
        field = owner.get_field(leaf, quoted=quoted)
        name = leaf if field is None else field.name
        if field is not None and windowed_field(field, dialect=dialect):
            yield owner, name, (*on_path, owner.name)
            continue
        yield owner, name, on_path
        if field is None or (owner.name, leaf) in seen:
            continue
        seen.add((owner.name, leaf))
        for inner in _running_fragments(field, host=owner, dialect=dialect):
            yield from _references(inner, host=owner, reachable=reachable, via=on_path, seen=seen, dialect=dialect)


def _windowed_keys(
    chain: list[OrientedRelationship], *, via: tuple[str, ...], reachable: dict[str, SlayerDataset],
    dialect: SqlDialect | None,
) -> Iterator[tuple[SlayerDataset, str, tuple[str, ...]]]:
    """Each windowed key column ``chain``'s hops join on, read of its dataset."""
    path = via
    for edge in chain:
        for name, keys in ((edge.source_dataset, [s for s, _ in edge.column_pairs]),
                           (edge.to, [t for _, t in edge.column_pairs])):
            dataset = reachable.get(name)
            if dataset is None:
                continue
            for key in keys:
                field = dataset.get_field(key)
                if field is not None and windowed_field(field, dialect=dialect):
                    yield dataset, key, (*path, name)
        path = (*path, edge.to)


def _running_fragments(field: DatasetField, *, host: SlayerDataset, dialect: SqlDialect | None) -> list[Fragment]:
    """``field``'s fragments that run on ``dialect``: its running form and ``filter`` (every form when unknown)."""
    if field.resolved or dialect is None or field.expression is None:
        return _arity_reference_sources(field, host=host)
    try:
        form = running_form(owner=field.name, expression=field.expression, dialect=dialect.ossie_token)
    except FieldExpressionError:
        return _arity_reference_sources(field, host=host)
    return [_native(form.text) if form.native else (form.text, True), *([_native(field.filter)] if field.filter else [])]


def _dataset_reads(
    dataset: SlayerDataset, *, windowed: AbstractSet[str], reachable: dict[str, SlayerDataset],
    dialect: SqlDialect | None,
) -> dict[str, set[str]]:
    """The datasets ``dataset``'s rows read through its filters and its ``windowed`` columns' definitions, each with
    the windowed columns read of it."""
    fragments = [_native(f) for f in dataset.filters]
    fragments += [fragment for name in sorted(windowed) if (field := dataset.get_field(name)) is not None
                  for fragment in _running_fragments(field, host=dataset, dialect=dialect)]
    out: dict[str, set[str]] = {}
    for fragment in fragments:
        for owner, leaf, path in _references(fragment, host=dataset, reachable=reachable, via=(), seen=set(),
                                             dialect=dialect):
            for name in path:
                out.setdefault(name, set())
            field = owner.get_field(leaf, exact=True)
            if field is not None and windowed_field(field, dialect=dialect):
                out[owner.name].add(field.name)
    return out


def _stage_leg(
    dataset: SlayerDataset, *, reachable: dict[str, SlayerDataset], cache: dict[str, set[str]],
) -> set[str]:
    """The datasets of its own datasource query-backed ``dataset``'s stages read, cached by name."""
    if dataset.name not in cache:
        cache[dataset.name] = {n for ds, n in stages_read_by(dataset, datasets=list(reachable.values()))
                               if ds == dataset.data_source}
    return cache[dataset.name]


def _reads_stages(dataset: SlayerDataset) -> bool:
    """Whether ``dataset``'s rows read stages: a query-backed dataset's, or a composite's reading."""
    return bool(dataset.source_queries) or dataset.composite is not None


def _row_read_chains(
    start: str, *, reachable: dict[str, SlayerDataset], dialect: SqlDialect | None, stages: bool,
) -> Iterator[tuple[list[str], set[str], bool]]:
    """Each chain of row reads from ``start``, depth-first, with the windowed columns read of its last dataset and
    whether a filter or windowed column reads along it; with ``stages``, a query-backed dataset's rows also read what
    its stages read. ``start`` is never re-entered."""
    stack = [start]
    done: set[tuple[str, frozenset[str], bool]] = set()
    active: set[tuple[str, frozenset[str], bool]] = set()
    stage_reads: dict[str, set[str]] = {}

    def reads_of(name: str, windowed: frozenset[str]) -> dict[str, tuple[set[str], bool]]:
        current = reachable.get(name)
        if current is None:
            return {}
        reads = {dep: (columns, True) for dep, columns in
                 _dataset_reads(current, windowed=windowed, reachable=reachable, dialect=dialect).items()}
        if stages and _reads_stages(current):
            for dep in sorted(_stage_leg(current, reachable=reachable, cache=stage_reads)):
                reads.setdefault(dep, (set(), False))
        return reads

    def visit(name: str, windowed: frozenset[str], crossed: bool) -> Iterator[tuple[list[str], set[str], bool]]:
        for dep, (columns, row) in reads_of(name, windowed).items():
            through = crossed or row
            yield [*stack, dep], columns, through
            key = (dep, frozenset(columns), through)
            if dep == start or key in done or key in active:
                continue
            stack.append(dep)
            active.add(key)
            yield from visit(dep, frozenset(columns), through)
            stack.pop()
            active.discard(key)
            done.add(key)

    yield from visit(start, frozenset(), False)


def row_read_closure(
    seeds: Iterable[SlayerDataset], *, reachable: dict[str, SlayerDataset], dialect: SqlDialect | None,
) -> set[str]:
    """Every dataset that reading ``seeds`` reads through their row definitions: what their filters and windowed
    columns read, at any depth."""
    out: set[str] = set()
    for seed in seeds:
        datasets = {**reachable, seed.name: seed}
        out |= {chain[-1] for chain, _, _ in _row_read_chains(seed.name, reachable=datasets, dialect=dialect,
                                                                 stages=False)}
    return out


def _filter_cycle(
    *, dataset: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect | None,
) -> tuple[list[str], str | None] | None:
    """The first chain of row reads from ``dataset`` back to it through a filter or windowed column, with the windowed
    column of ``dataset`` that closes it, else ``None``; stage reads alone are a query-backed cycle."""
    for chain, columns, crossed in _row_read_chains(dataset.name, reachable=reachable, dialect=dialect, stages=True):
        if chain[-1] == dataset.name and crossed:
            return chain, min(columns, default=None)
    return None


def calls_agg(text: str) -> bool:
    """Whether Mode-B ``text`` calls ``AGG``; unparseable text is left to binding."""
    try:
        parsed = parse_template(text)
    except Exception:  # noqa: BLE001 — binding reports an unparseable definition
        return False
    return any(isinstance(n, (Ref, DottedRef)) and n.evaluated for n in walk_parsed(parsed))


def check_field_agg(dataset: SlayerDataset) -> None:
    """Refuse a field whose Mode-B ``expression`` calls ``AGG`` (``AggInFieldError``)."""
    for field in dataset.fields:
        text = portable_text(field.expression)
        if text is not None and calls_agg(text):
            raise AggInFieldError(field=field.name)


def check_metric_fractions(*, dataset: SlayerDataset, peers: dict[str, SlayerDataset]) -> None:
    """Refuse a metric calling a built-in percentile with an invalid ``p`` (``AggregationArgumentError``); the
    aggregated source's owner decides whether the call is built-in."""
    datasets = {**peers, dataset.name: dataset}
    for node in _metric_aggregates(dataset):
        owner = _aggregation_owner(node.source, host=dataset, datasets=datasets)
        if owner is not None and builtin_semantics(aggregation_definition(owner=owner, agg=node.agg)):
            check_percentile_fraction(agg=normalize_aggregation_name(node.agg), args=node.args, kwargs=node.kwargs)


def _metric_aggregates(dataset: SlayerDataset) -> Iterator[AggCall]:
    """The aggregate calls in ``dataset``'s Mode-B metrics; an unparseable metric is left to binding."""
    for metric in dataset.metrics:
        text = portable_text(metric.expression)
        try:
            parsed = parse_template(text) if text is not None else None
        except Exception:  # noqa: BLE001 — binding reports an unparseable metric
            continue
        yield from (n for n in walk_parsed(parsed) if isinstance(n, AggCall)) if parsed is not None else ()


def _aggregation_owner(
    source: object, *, host: SlayerDataset, datasets: dict[str, SlayerDataset],
) -> SlayerDataset | None:
    """The dataset declaring ``source``'s aggregation; ``None`` when its path does not resolve."""
    if not isinstance(source, DottedRef):
        return host
    quals = source.parts[:-1]
    path = _hop_path(quals=quals, host=host)
    if not path:
        return host
    quoted = source.quoted_parts[:-1][len(quals) - len(path):] if source.quoted_parts else ()
    try:
        found = walk_terminal(judge_revisits=True, root=host, path=path, datasets_by_name=datasets, quoted=quoted)
    except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
        return None
    return None if found is None else found[0]


def check_evaluated_metrics(
    *, dataset: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect | None = None,
    model_metrics: AbstractSet[str] = frozenset(), stored: SlayerDataset | None = None,
) -> None:
    """Refuse a metric of ``dataset`` whose ``AGG(…)`` is malformed or reads a field or one of the datasource's
    ``model_metrics`` (``AggArgumentError``), or evaluates a source measure where its source on ``dialect``'s engine
    is no measure relation (``UnevaluableEntityError``); an argument whose path misses is left to query time, and a
    metric unchanged from a warned ``stored`` one passes."""
    datasets = {**reachable, dataset.name: dataset}
    for metric in dataset.metrics:
        text = portable_text(metric.expression)
        if text is None or _unchanged_warned(metric, stored=stored):
            continue
        _check_source_measure_read(text, metric_name=metric.name, dataset=dataset, dialect=dialect)
        for node in walk_parsed(parse_template(text)):
            if not isinstance(node, (Ref, DottedRef)) or not node.evaluated or _reads_source(node, dataset=dataset):
                continue
            _check_agg_argument(node, metric_name=metric.name, dataset=dataset, datasets=datasets,
                                model_metrics=model_metrics)


def _check_source_measure_read(
    text: str, *, metric_name: str, dataset: SlayerDataset, dialect: SqlDialect | None,
) -> None:
    """Refuse metric ``text``'s ``AGG(DISTINCT source.…)``, and its source measure read off a source that is no
    measure relation."""
    distinct = distinct_source_agg(text)
    if distinct is not None:
        raise AggArgumentError(expression=f"Metric {metric_name!r}: AGG(DISTINCT source.{distinct})",
                               reason="AGG takes no DISTINCT; a measure is read only as AGG(source.<measure>)")
    if reads_source_measure(text):
        found = measure_relation_of(dataset, dialect=dialect or dialect_for_ds_type(None))
        if not isinstance(found, MeasureRelation):
            raise UnevaluableEntityError(entity=f"Metric {metric_name!r}", reason=source_measure_reason(found.reason))


def _measure_in(columns: Iterable[str], measures: AbstractSet[str]) -> str | None:
    """The first of ``columns`` that is one of ``measures``, as the catalog names it."""
    return next((m for c in columns if (m := catalog_measure(measures, c)) is not None), None)


def field_reads_measure(
    field: DatasetField, *, host: SlayerDataset, measures: AbstractSet[str], dialect: SqlDialect,
) -> str | None:
    """The source measure ``field``'s value or its ``filter`` reads, if any; a measure reader reads its measure only
    inside ``AGG``."""
    role = field.role
    if role is not None and role.kind == "measure":
        return None
    if field.filter is not None:
        found = filter_reads_measure(field.filter, host=host, measures=measures, dialect=dialect)
        if found is not None:
            return found
    if role is not None and role.kind == "source" and role.column is not None:
        return _measure_in([role.column], measures)
    if field.is_physical_reader:
        return _measure_in([field.physical_name], measures)
    return _measure_in([name for _, name, source in value_reads(field, host=host, reachable={}, dialect=dialect)
                        if source], measures)


def filter_reads_measure(
    text: str, *, host: SlayerDataset, measures: AbstractSet[str], dialect: SqlDialect,
) -> str | None:
    """The source measure dataset filter ``text`` reads, if any."""
    return _measure_in([leaf for quals, leaf, _ in _sites(_native(text), dialect=dialect)
                        if reads_source_column(tuple(quals), dataset=host)], measures)


def _source_refs(text: str | None, *, dataset: SlayerDataset) -> Iterator[DottedRef]:
    """Each ``source.<column>`` of metric ``text``."""
    try:
        parsed = parse_template(text) if text is not None else None
    except Exception:  # noqa: BLE001 — binding reports an unparseable metric
        parsed = None
    yield from (n for n in walk_parsed(parsed) if isinstance(n, DottedRef) and _reads_source(n, dataset=dataset)) \
        if parsed is not None else ()


def measure_reads(
    dataset: SlayerDataset, *, measures: AbstractSet[str], dialect: SqlDialect,
) -> tuple[str, str] | None:
    """``(entity, measure)`` for the first definition of ``dataset`` reading one of its source ``measures`` outside
    ``AGG`` (Ossie Metric Scoping rule 9): a field (a key field included), a dataset filter or a metric's text."""
    for field in dataset.fields:
        found = field_reads_measure(field, host=dataset, measures=measures, dialect=dialect)
        if found is not None:
            return f"Field {field.name!r}", found
    for text in dataset.filters or []:
        found = filter_reads_measure(text, host=dataset, measures=measures, dialect=dialect)
        if found is not None:
            return f"Filter {text!r}", found
    for metric in dataset.metrics:
        found = _measure_in([n.parts[1] for n in _source_refs(portable_text(metric.expression), dataset=dataset)
                             if not n.evaluated], measures)
        if found is not None:
            return f"Metric {metric.name!r}", found
    return None


def check_source_measures(
    dataset: SlayerDataset, *, columns: Sequence[MeasureRelationColumn], dialect: SqlDialect,
) -> None:
    """Refuse a metric of measure-relation ``dataset`` calling ``AGG`` on a column the catalog ``columns`` show is no
    measure (``AggArgumentError``), and any read of a measure outside ``AGG`` (``MeasureReadError``)."""
    measures = {c.name for c in columns if c.is_measure}
    for metric in dataset.metrics:
        for node in _source_refs(portable_text(metric.expression), dataset=dataset):
            if node.evaluated and _measure_in([node.parts[1]], measures) is None:
                raise AggArgumentError(expression=f"Metric {metric.name!r}: AGG(source.{node.parts[1]})",
                                       reason=f"{node.parts[1]!r} is not a measure of its source")
    found = measure_reads(dataset, measures=measures, dialect=dialect)
    if found is not None:
        raise MeasureReadError(entity=found[0], measure=found[1])


def _reads_source(node: Ref | DottedRef, *, dataset: SlayerDataset) -> bool:
    """Whether ``node`` is ``source.<column>``: checked against the source's catalog, not as a metric."""
    return isinstance(node, DottedRef) and len(node.parts) == 2 and is_source_qualifier(node.parts[0], dataset=dataset)


def check_metric_filters(*, dataset: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: str) -> None:
    """Refuse a metric of ``dataset`` whose ``FILTER`` a query reading it refuses (``AggregationFilterError``); its
    other binding errors are left to query time."""
    peers = list({**reachable, dataset.name: dataset}.values())
    for metric in dataset.metrics:
        text = portable_text(metric.expression)
        parsed = _filter_reading(text) if text is not None else None
        if parsed is not None:
            _refuse_filter(parsed, metric=metric.name, population=dataset, datasets=peers, dialect=dialect,
                           anchored=False)


def check_model_metric_filters(
    *, name: str, text: str, datasets: Sequence[SlayerDataset], metrics: Sequence[ModelScopedMetric], dialect: str,
    population: SlayerDataset | None = None,
) -> None:
    """Refuse model-scoped metric ``name`` whose ``FILTER`` a query reading it refuses (``AggregationFilterError``),
    bound as a query does from ``population``, by default the first of ``datasets`` it names; its other errors are
    left to query time."""
    parsed = _filter_reading(text)
    if parsed is None:
        return
    try:
        expanded = ModelScope(metrics).expanded(parsed, aliases=())
    except ValueError:
        return
    named = [r.parts[0].casefold() for r in walk_parsed(parsed) if isinstance(r, DottedRef)]
    home = population or next((d for n in named for d in datasets if d.name.casefold() == n), None) or next(
        iter(datasets), None)
    if home is not None:
        _refuse_filter(expanded, metric=name, population=home, datasets=datasets, dialect=dialect, anchored=True)


def _filter_reading(text: str) -> ParsedExpr | None:
    """``text`` parsed, each ``{name}`` bound as NULL, when it holds a ``FILTER``."""
    try:
        parsed = parse_template(mask_placeholders(text, lambda _name: "NULL"))
    except ValueError:
        return None
    filtered = any(isinstance(n, Filtered) or (isinstance(n, AggCall) and n.filter is not None)
                   for n in walk_parsed(parsed))
    return parsed if filtered else None


def _refuse_filter(parsed: ParsedExpr, *, metric: str, population: SlayerDataset, datasets: Sequence[SlayerDataset],
                   dialect: str, anchored: bool) -> None:
    """Raise the ``AggregationFilterError`` binding ``parsed`` from ``population`` raises, naming ``metric``."""
    bundle = ResolvedSourceBundle(dialect=dialect, population=population, referenced_datasets=list(datasets))
    try:
        bind_expr(parsed, scope=DatasetScope(population=population, anchored=anchored), bundle=bundle)
    except AggregationFilterError as exc:
        raise AggregationFilterError(summary=f"Metric {metric!r}: {exc.summary}", location=exc.location,
                                     suggestion=exc.suggestion) from exc
    except ValueError:
        return


def _unchanged_warned(metric: DatasetMetric, *, stored: SlayerDataset | None) -> bool:
    old = stored.get_metric(metric.name) if stored is not None else None
    return old is not None and old.load_warning is not None and old.expression == metric.expression


def _check_agg_argument(
    node: Ref | DottedRef, *, metric_name: str, dataset: SlayerDataset, datasets: dict[str, SlayerDataset],
    model_metrics: AbstractSet[str],
) -> None:
    """Refuse ``AGG(node)`` reading a field or a model-scoped metric; a path that misses passes."""
    parts = (node.name,) if isinstance(node, Ref) else node.parts
    quoted = (node.quoted,) if isinstance(node, Ref) else tuple(node.quoted_at(i) for i in range(len(parts)))
    found = walk_terminal(judge_revisits=True, root=dataset, path=parts[:-1], datasets_by_name=datasets, quoted=quoted[:-1]) if (
        parts[:-1]) else (dataset, ())
    if found is None:
        return
    member = peek_dataset_member(dataset=found[0], name=parts[-1], quoted=quoted[-1])
    if isinstance(member, DatasetField):
        raise AggArgumentError(expression=f"Metric {metric_name!r}: AGG({'.'.join(parts)})",
                               reason=f"{'.'.join(parts)!r} is a field")
    if (len(parts) == 1 and member is None
            and match_name(name=parts[0], declared=model_metrics, quoted=quoted[0]) is not None):
        raise AggArgumentError(expression=f"Metric {metric_name!r}: AGG({parts[0]})",
                               reason=f"{parts[0]!r} is a model-scoped metric")


def check_dataset_filters(
    *, dataset: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect | None = None,
) -> None:
    """Refuse ``dataset``'s filters naming a metric (``DatasetFilterError``) or reading its own dataset
    (:class:`DatasetFilterCycleError`, only a cycle through ``dataset``, which a query-backed dataset's stages may
    close); an unresolved field is windowed by its form running on ``dialect`` (any form when ``None``)."""
    if not dataset.filters and not dataset.source_queries:
        return
    if any(holds_window(f, dialect=dialect.sqlglot_name if dialect else None) for f in dataset.filters):
        # A window reads every row of the dataset the filters define.
        raise DatasetFilterCycleError([dataset.name, dataset.name])
    datasets = {**reachable, dataset.name: dataset}
    for fragment in dataset.filters:
        validate_dataset_filter(mf=fragment, references=(
            (owner, leaf) for owner, leaf, _path in filter_references(
                fragment, host=dataset, reachable=datasets, dialect=dialect)
        ))
    refuse_filter_cycle(dataset=dataset, reachable=datasets, dialect=dialect)


def refuse_filter_cycle(
    *, dataset: SlayerDataset, reachable: dict[str, SlayerDataset], dialect: SqlDialect | None = None,
) -> None:
    """Refuse ``dataset`` closing a filter cycle through itself (:class:`DatasetFilterCycleError`)."""
    found = _filter_cycle(dataset=dataset, reachable={**reachable, dataset.name: dataset}, dialect=dialect)
    if found is not None:
        raise DatasetFilterCycleError(found[0], windowed=found[1])
