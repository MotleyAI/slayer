"""Expansion of row definitions (a field's native SQL, its ``filter``, a dataset's ``filters``).

A bare name (or ``source.x``) reads a source column; a path reads a field, qualified if base, inlined if derived.
"""
from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Dict, List, Optional, Protocol, Set, Tuple, cast

import sqlglot
from pydantic import BaseModel, ConfigDict, SkipValidation
from sqlglot import exp
from sqlglot.errors import ParseError
from sqlglot.expressions.core import Expression

from slayer.core.keys import display_token, KeyPath
from slayer.core.errors import (
    AmbiguousRelationshipPathError,
    CircularRelationshipPathError,
    DatasetFieldCycleError,
    LegacyDunderAliasError,
    ModeASqlParseError,
    UnreachableDefinitionError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.relationship_search import unreachable_target
from slayer.core.relationship_walker import (
    OrientedRelationship,
    canonical_path,
    follow,
    resolve_hop,
    walk,
    walk_miss,
    walk_terminal,
    with_list_children,
)
from slayer.core.models import DatasetField, SlayerDataset, is_source_qualifier
from slayer.core.scope import resolve_generated_field
from slayer.core.syntax import drop_root_hop
from slayer.core.vocabulary import old_keywords
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.naming import as_sql_dialect, windowed_column
from slayer.sql.render.clock import mark_clock_reads
from slayer.sql.reserved_keywords import prequote_reserved_identifiers
from slayer.sql.root_scope import root_scope_field_ids
from slayer.sql.zoned_reads import STORED, VALUE, Context, ReadSite, field_for_column
from slayer.sql.root_scope import reference_sites

__all__ = [
    "reads_source_column",
    "collect_root_scope_joined_paths",
    "definition_owner",
    "definition_owner_or_none",
    "ExpansionSinks",
    "expand_derived_refs_ast",
    "expand_field_definition_ast",
    "expand_field_definition_parts_sync",
    "expand_field_definition_sync",
    "expand_derived_refs_sync",
    "is_trivial_base",
    "raise_if_legacy_split_alias",
    "resolve_ref_target",
    "root_scope_field_ids",
    "wrap_field_filter",
]

Path = KeyPath



def is_trivial_base(*, field: DatasetField) -> bool:
    """Whether the definition is missing or just the field's own name (re-qualification only)."""
    if field.definition_sql is None:
        return True
    sql = field.definition_sql.strip()
    # A quoted self-identity (mixed-case column) is still base, not a derived self-cycle.
    if len(sql) >= 2 and sql[0] == '"' and sql[-1] == '"':
        sql = sql[1:-1].replace('""', '"')
    return sql == field.name


class _PathSink(Protocol):
    """An insertion-ordered collector of relationship-path tuples."""

    def add(self, path: KeyPath, /) -> None: ...


#: The read path: a qualified column read at its site, as SLayer reads it there.
ReadHook = Callable[[exp.Column, ReadSite], Expression]


class ExpansionSinks(BaseModel):
    """One expansion's collectors (crossed path prefixes, dataset paths read) and the read path for its column reads."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    crossed: SkipValidation[Optional[_PathSink]] = None
    reads: SkipValidation[Optional[_PathSink]] = None
    read: SkipValidation[Optional[ReadHook]] = None
    context: Context = VALUE


_NO_SINKS = ExpansionSinks()


def _record(sink: Optional[_PathSink], path: KeyPath) -> None:
    if sink is not None:
        sink.add(path)


def _read(
    node: Expression, *, sinks: ExpansionSinks, dataset: SlayerDataset, field: Optional[DatasetField], path: Path,
) -> Expression:
    """``node`` (a qualified column read) through the read path, replaced in its tree."""
    if sinks.read is None or not isinstance(node, exp.Column):
        return node
    stub = exp.Placeholder()
    node.replace(stub)
    site = ReadSite(dataset=dataset, field=field, column=node.name, path=path, context=sinks.context, reads_naive=False,
                    definition=True)
    out = sinks.read(node, site)
    stub.replace(out)
    return out


# Mode-A qualifiers: an exact name or a dotted chain of exact hops; user input is never split on ``__``.

DatasetsByName = Dict[str, SlayerDataset]


@old_keywords({"source_model": "source_dataset", "models_by_name": "datasets_by_name"})
def resolve_ref_target(
    *,
    qualifiers: Tuple[str, ...],
    source_dataset: SlayerDataset,
    datasets_by_name: DatasetsByName,
    quoted: Sequence[bool] = (),
) -> Optional[SlayerDataset]:
    """Best-effort target dataset of a Mode-A qualifier chain (``quoted`` flags quoted hops), else ``None``."""
    quals = drop_root_hop(qualifiers, source_dataset.spelling, head_quoted=True)
    if not quals:
        return source_dataset
    flags = tuple(quoted)[len(qualifiers) - len(quals):]
    try:
        walked = walk_terminal(judge_revisits=True, root=source_dataset, path=quals, datasets_by_name=datasets_by_name, quoted=flags)
    except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
        return None
    return walked[0] if walked is not None else None


#: A stored definition's qualifier resolved: the dataset it reads and the chain reaching it.
DefinitionOwner = Tuple[SlayerDataset, List[OrientedRelationship]]

#: The refusals of :func:`definition_owner`; :func:`definition_owner_or_none` reads each as unresolved.
_RESOLUTION_ERRORS = (
    AmbiguousRelationshipPathError, CircularRelationshipPathError, LegacyDunderAliasError,
    UnreachableDefinitionError, UnresolvableDimensionRelationshipError,
)


def definition_owner(
    *,
    qualifiers: Tuple[str, ...],
    leaf: str,
    source_dataset: SlayerDataset,
    datasets_by_name: DatasetsByName,
    field: Optional[str] = None,
) -> Optional[DefinitionOwner]:
    """What a Mode-A qualifier chain read from its declaring dataset resolves to, ``None`` for an opaque qualifier.
    Fails closed on a split-alias, broken, unloaded, ambiguous or revisiting hop."""
    path = drop_root_hop(qualifiers, source_dataset.spelling, head_quoted=True)
    if not path:
        return source_dataset, []
    # A definition is judged from its dataset as stored: it never sees a query frame's product hops.
    source_dataset = source_dataset.with_unrelated(frozenset()) if source_dataset.unrelated_datasets else source_dataset
    dataset = unreachable_target(root=source_dataset, token=path[0], datasets_by_name=datasets_by_name)
    if dataset is not None:
        raise UnreachableDefinitionError(
            dataset=source_dataset.name, reference=".".join((*qualifiers, leaf)), unreached=dataset,
            definition=f"field {field!r}" if field else None,
        )
    datasets = with_list_children({**datasets_by_name, source_dataset.name: datasets_by_name.get(
        source_dataset.name, source_dataset)})
    # Re-raise a revisit with the full pre-strip reference and the field being expanded.
    try:
        chain = walk(judge_revisits=True, root=source_dataset, path=path, datasets_by_name=datasets)
        if chain is not None:
            return (datasets[chain[-1].to] if chain else source_dataset), chain
        if len(path) == 1:
            raise_if_legacy_split_alias(
                qualifier=path[0], leaf=leaf,
                source_dataset=source_dataset, datasets_by_name=datasets_by_name,
            )
        _raise_if_broken_relationship_walk(
            path=path, leaf=leaf,
            source_dataset=source_dataset, datasets_by_name=datasets,
        )
        return None  # opaque
    except CircularRelationshipPathError as exc:
        raise CircularRelationshipPathError(
            reference=".".join((*qualifiers, leaf)),
            root_dataset=source_dataset.spelling,
            revisited=exc.revisited, hop=exc.hop, via=exc.via,
            field=field,
        ) from exc


def _resolve_qualifiers(
    *,
    qualifiers: Tuple[str, ...],
    leaf: str,
    source_dataset: SlayerDataset,
    datasets_by_name: DatasetsByName,
    field: Optional[str] = None,
) -> Optional[KeyPath]:
    """Canonical path of :func:`definition_owner`: ``()`` for the declaring dataset, ``None`` for an opaque qualifier."""
    resolved = definition_owner(qualifiers=qualifiers, leaf=leaf, source_dataset=source_dataset,
                                datasets_by_name=datasets_by_name, field=field)
    return None if resolved is None else canonical_path(resolved[1])


def definition_owner_or_none(
    *, qualifiers: Tuple[str, ...], source_dataset: SlayerDataset, datasets_by_name: DatasetsByName,
) -> Optional[DefinitionOwner]:
    """:func:`definition_owner`, ``None`` where it is opaque or refuses."""
    try:
        return definition_owner(qualifiers=qualifiers, leaf="", source_dataset=source_dataset,
                                datasets_by_name=datasets_by_name)
    except _RESOLUTION_ERRORS:
        return None


def raise_if_legacy_split_alias(
    *,
    qualifier: str,
    leaf: str,
    source_dataset: SlayerDataset,
    datasets_by_name: DatasetsByName,
) -> None:
    """Raise :class:`LegacyDunderAliasError` when a single ``a__b`` qualifier naive-splits into a relationship walk."""
    if "__" not in qualifier:
        return
    naive = tuple(qualifier.split("__"))
    try:
        walkable = walk_terminal(judge_revisits=True, root=source_dataset, path=naive, datasets_by_name=datasets_by_name) is not None
    except AmbiguousRelationshipPathError:
        walkable = True  # ambiguously walkable is still the legacy spelling
    if walkable:
        raise LegacyDunderAliasError(
            alias=qualifier, dotted=".".join((*naive, leaf)),
            dataset=source_dataset.name,
        )


def _raise_if_broken_relationship_walk(
    *,
    path: KeyPath,
    leaf: str,
    source_dataset: SlayerDataset,
    datasets_by_name: DatasetsByName,
) -> None:
    """Raise when a chain's first hop is a relationship but the walk misses; any other chain is opaque."""
    datasets = {**datasets_by_name, source_dataset.name: datasets_by_name.get(source_dataset.name, source_dataset)}
    if resolve_hop(current=source_dataset, token=path[0], datasets_by_name=datasets) is None:
        return
    miss = walk_miss(judge_revisits=True, root=source_dataset, path=path, datasets_by_name=datasets)
    if miss is None:
        return
    raise UnresolvableDimensionRelationshipError(
        reference=".".join((*map(display_token, path), leaf)),
        root_dataset=source_dataset.spelling,
        reason={
            "no_edge": f"'{display_token(miss.token)}' is not a joined dataset on the preceding hop.",
            "unloaded": f"joined dataset '{display_token(miss.token)}' is not in the resolved bundle.",
            "spine": f"'{display_token(miss.token)}' would cross the time spine, which a path may end at but never pass through.",
        }[miss.kind],
    )


def _lenient_path(
    *,
    qualifiers: Tuple[str, ...],
    source_dataset: SlayerDataset,
    owner_alias: str,
    datasets_by_name: DatasetsByName,
) -> Optional[KeyPath]:
    """Non-raising qualifier resolution for the path scanner, which also sees internal ``__`` aliases; ``None`` skips."""
    quals = list(qualifiers)
    if quals and quals[0] in (owner_alias, source_dataset.name):
        quals = quals[1:]
    if not quals:
        return ()
    try:
        walked = walk_terminal(judge_revisits=True, root=source_dataset, path=quals, datasets_by_name=datasets_by_name)
        if walked is not None:
            return walked[1]
        if len(quals) == 1 and "__" in quals[0]:
            # An internal join alias spells a bound, possibly composed, path.
            chain = follow(root=source_dataset, path=quals[0].split("__"),
                           datasets_by_name={**datasets_by_name, source_dataset.name: source_dataset})
            return canonical_path(chain) if chain is not None else None
    except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
        return None
    return None


def collect_root_scope_joined_paths(
    *,
    parsed: Expression,
    source_dataset: SlayerDataset,
    source_relation: str,
    bundle: ResolvedSourceBundle,
) -> List[KeyPath]:
    """Ordered, de-duplicated relationship-path prefixes a fragment's root-scope references cross (lenient: it also
    scans expanded fragments with internal ``__`` aliases)."""
    root_ids = root_scope_field_ids(parsed=parsed)
    datasets_by_name = bundle.datasets_by_name
    seen: Set[KeyPath] = set()
    ordered: List[KeyPath] = []
    for _node, quals, _leaf in reference_sites(parsed, root_ids):
        if quals and reads_source_column(quals, dataset=source_dataset):
            continue
        path = _lenient_path(
            qualifiers=quals, source_dataset=source_dataset,
            owner_alias=source_relation,
            datasets_by_name=datasets_by_name,
        )
        if not path:
            continue  # host-anchored or opaque
        for i in range(1, len(path) + 1):
            prefix = path[:i]
            if prefix not in seen:
                seen.add(prefix)
                ordered.append(prefix)
    return ordered


# Synchronous expansion over a pre-loaded ``ResolvedSourceBundle``.

#: Root-relative path → collision-safe internal alias; ``None`` falls back to ``"__".join``.
AliasResolver = Callable[[KeyPath], str]


def _alias_for_path(
    full_path: KeyPath,
    *,
    alias_resolver: Optional[AliasResolver],
) -> str:
    """The internal qualifier alias for a root-relative ``full_path``."""
    return alias_resolver(full_path) if alias_resolver else "__".join(map(display_token, full_path))


def _requalify(node: Expression, *, alias: str, leaf: str, field: Optional[DatasetField] = None) -> Expression:
    """Re-qualify ``node`` to ``alias.leaf``, keeping a quoted leaf's quoting; a field spelled exactly is read quoted."""
    if isinstance(node, exp.Column):
        node.set("table", exp.to_identifier(alias))
        node.set("db", None)
        node.set("catalog", None)
        if node.name != leaf:  # a respelled stale leaf
            node.set("this", exp.to_identifier(leaf))
        if field is not None and field.is_base and field.physical_quoted:
            node.set("this", field.column(None))
        return node
    tail = (
        node.expression.copy()
        if isinstance(node, exp.Dot) and isinstance(node.expression, exp.Identifier)
        and node.expression.name == leaf
        else exp.to_identifier(leaf)
    )
    replacement = exp.column(tail, table=alias)
    node.replace(replacement)
    return replacement


def _locate_site_target(
    *,
    path: KeyPath,
    full_path: KeyPath,
    dataset: SlayerDataset,
    alias_path: str,
    datasets_by_name: DatasetsByName,
    alias_resolver: Optional[AliasResolver],
    crossed_paths: Optional[_PathSink],
) -> Optional[Tuple[SlayerDataset, str]]:
    """``(target_dataset, canonical_alias)`` of a resolved site path, recording crossed relationships."""
    if not path:
        return dataset, alias_path
    walked = walk_terminal(judge_revisits=True, root=dataset, path=path, datasets_by_name=datasets_by_name)
    if walked is None:
        return None
    if crossed_paths is not None:
        for i in range(1, len(full_path) + 1):
            crossed_paths.add(full_path[:i])
    return walked[0], _alias_for_path(full_path, alias_resolver=alias_resolver)


def reads_siblings_first(field: DatasetField) -> bool:
    """A deprecated field ``sql`` not yet converted keeps its pre-2.0 meaning: a bare name reads a sibling field."""
    return field.sql is not None and not field.resolved


def _expanding_sibling(dataset: SlayerDataset, *, leaf: str) -> bool:
    col = resolve_generated_field(dataset=dataset, name=leaf, exact=True)
    return col is not None and col.needs_expansion


def reads_source_column(qualifiers: Tuple[str, ...], *, dataset: SlayerDataset) -> bool:
    """Whether a reference reads a source column: bare, or ``source.`` when no field is named ``source``."""
    if not qualifiers:
        return True
    return len(qualifiers) == 1 and is_source_qualifier(qualifiers[0], dataset=dataset)


def _process_reference_site(
    *,
    node: Expression,
    qualifiers: Tuple[str, ...],
    leaf: str,
    dataset: SlayerDataset,
    alias_path: str,
    owner_path: KeyPath,
    datasets_by_name: DatasetsByName,
    dialect: str,
    visited: Tuple[Tuple[str, str], ...],
    alias_resolver: Optional[AliasResolver],
    sinks: ExpansionSinks,
    site: Optional[Tuple[str, str]] = None,
    sibling_first: bool = False,
) -> Optional[Expression]:
    """Qualify a source column or a path's base field, inline a path's derived field; the replacement, or ``None``.

    ``owner_path`` is ``dataset``'s root-relative path; ``sibling_first`` reads a bare name as an expanding sibling."""
    sibling = sibling_first and not qualifiers and _expanding_sibling(dataset, leaf=leaf)
    if not sibling and reads_source_column(qualifiers, dataset=dataset):
        _record(sinks.reads, owner_path)
        reader = field_for_column(dataset, leaf)
        return _read(_requalify(node=node, alias=alias_path, leaf=leaf, field=reader), sinks=sinks, dataset=dataset,
                     field=reader, path=owner_path)
    path = _resolve_qualifiers(
        qualifiers=qualifiers, leaf=leaf, source_dataset=dataset, datasets_by_name=datasets_by_name,
        field=visited[-1][1] if visited else None,
    )
    if path is None:
        return None  # opaque — leave untouched
    full_path = owner_path + path
    located = _locate_site_target(
        path=path, full_path=full_path, dataset=dataset, alias_path=alias_path,
        datasets_by_name=datasets_by_name, alias_resolver=alias_resolver,
        crossed_paths=sinks.crossed,
    )
    if located is None:
        return None
    target_dataset, canonical_alias = located
    owner = visited[-1] if visited else site
    # Mode-A SQL names a field exactly.
    target_col = resolve_generated_field(
        dataset=target_dataset, name=leaf, location=".".join(owner) if owner else None, exact=True,
    )
    if target_col is not None:
        leaf = target_col.name
    if target_col is None or not target_col.needs_expansion:
        _record(sinks.reads, full_path)
        reader = target_col or field_for_column(target_dataset, leaf)
        return _read(_requalify(node=node, alias=canonical_alias, leaf=leaf, field=reader), sinks=sinks,
                     dataset=target_dataset, field=reader, path=full_path)
    key = (target_dataset.name, leaf)
    if key in visited:
        cycle_start = visited.index(key)
        cycle = (*visited[cycle_start:], key)
        raise DatasetFieldCycleError(cycle=list(cycle))
    expanded_ast = _expand_target_field(
        target_col=target_col, target_dataset=target_dataset,
        canonical_alias=canonical_alias, full_path=full_path,
        datasets_by_name=datasets_by_name, dialect=dialect, visited=(*visited, key),
        alias_resolver=alias_resolver, sinks=sinks,
    )
    if expanded_ast is None:
        return None
    replacement = exp.Paren(this=expanded_ast)
    node.replace(replacement)
    return replacement


def _expand_target_field(
    *,
    target_col: DatasetField,
    target_dataset: SlayerDataset,
    canonical_alias: str,
    full_path: KeyPath,
    datasets_by_name: DatasetsByName,
    dialect: str,
    visited: Tuple[Tuple[str, str], ...],
    alias_resolver: Optional[AliasResolver],
    sinks: ExpansionSinks,
) -> Optional[Expression]:
    """A derived / filtered target field's value masked by its filter, which reads stored values; a field whose
    definition did not bind raises why."""
    if target_col.binding_error is not None:
        raise target_col.binding_error

    def _expand_child(sql: str, *, sibling_first: bool = False, context: Context) -> Optional[Expression]:
        return expand_derived_refs_ast(
            sql=sql, dataset=target_dataset, alias_path=canonical_alias,
            owner_path=full_path, datasets_by_name=datasets_by_name, dialect=dialect,
            visited=visited, alias_resolver=alias_resolver, sibling_first=sibling_first,
            site=(target_dataset.name, target_col.name), sinks=sinks.model_copy(update={"context": context}),
        )

    definition = target_col.definition_sql
    value: Optional[Expression]
    if target_col.windowed:
        _record(sinks.reads, full_path)
        value = windowed_column_ast(field=target_col, dataset=target_dataset, alias_path=canonical_alias)
    elif definition is None or is_trivial_base(field=target_col):
        # The target's own spelling, so a quoted self-identity keeps its quoting.
        _record(sinks.reads, full_path)
        value = _qualified_base_ast(
            field=target_col, dataset=target_dataset, alias_path=canonical_alias, dialect=dialect, path=full_path,
            sinks=sinks,
        )
    else:
        value = _expand_child(definition, sibling_first=reads_siblings_first(target_col), context=sinks.context)
    if value is None or not target_col.filter:
        return value
    predicate = _expand_child(target_col.filter, context=STORED)
    if predicate is None:
        predicate = cast(Expression, sqlglot.parse_one(target_col.filter, dialect=dialect))
    return wrap_field_filter_ast(value=value, predicate=predicate)


def expand_derived_refs_sync(
    *,
    sql: Optional[str],
    dataset: SlayerDataset,
    alias_path: str,
    datasets_by_name: DatasetsByName,
    dialect: str,
    visited: Optional[Tuple[Tuple[str, str], ...]] = None,
    owner_path: KeyPath = (),
    alias_resolver: Optional[AliasResolver] = None,
    crossed_paths: Optional[_PathSink] = None,
    site: Optional[Tuple[str, str]] = None,
    sibling_first: bool = False,
    read_paths: Optional[_PathSink] = None,
) -> Optional[str]:
    """``expand_derived_refs_ast`` rendered, its reads as stored."""
    if not sql:
        return sql
    expanded = expand_derived_refs_ast(
        sql=sql, dataset=dataset, alias_path=alias_path, datasets_by_name=datasets_by_name, dialect=dialect,
        visited=visited, owner_path=owner_path, alias_resolver=alias_resolver, site=site,
        sibling_first=sibling_first, sinks=ExpansionSinks(crossed=crossed_paths, reads=read_paths),
    )
    return prequote_reserved_identifiers(sql, dialect=dialect) if expanded is None else expanded.sql(dialect=dialect)


def expand_derived_refs_ast(
    *,
    sql: Optional[str],
    dataset: SlayerDataset,
    alias_path: str,
    datasets_by_name: DatasetsByName,
    dialect: str,
    visited: Optional[Tuple[Tuple[str, str], ...]] = None,
    owner_path: KeyPath = (),
    alias_resolver: Optional[AliasResolver] = None,
    site: Optional[Tuple[str, str]] = None,
    sibling_first: bool = False,
    sinks: ExpansionSinks = _NO_SINKS,
) -> Optional[Expression]:
    """Expand a row definition: qualify source-column and base-field reads to internal aliases, inline derived fields.

    Recursive, with cycle detection via ``visited``; ``site`` names the definition, for errors and warnings."""
    if not sql:
        return None
    visited = visited or ()
    parsed = _parsed_definition(sql, dialect=dialect, site=site, dataset=dataset)
    if parsed is None:
        return None
    if sinks.read is not None and sinks.context == VALUE:
        mark_clock_reads(parsed, dialect=dialect)  # its own calls only: an inlined definition marks its own
    root_scope_ids = root_scope_field_ids(parsed=parsed)
    for node, quals, leaf in reference_sites(parsed, root_scope_ids):
        replacement = _process_reference_site(
            node=node,
            qualifiers=quals,
            leaf=leaf,
            dataset=dataset,
            alias_path=alias_path,
            owner_path=owner_path,
            datasets_by_name=datasets_by_name,
            dialect=dialect,
            visited=visited,
            alias_resolver=alias_resolver,
            sinks=sinks,
            site=site,
            sibling_first=sibling_first,
        )
        # A whole-fragment reference has no parent, so ``node.replace`` was a no-op: rebind the root.
        if replacement is not None and node is parsed:
            parsed = replacement
    return parsed


def _parsed_definition(
    sql: str, *, dialect: str, site: Optional[Tuple[str, str]], dataset: SlayerDataset,
) -> Optional[Expression]:
    """A definition's text parsed; ``None`` when a statement-shaped call holds no expression."""
    # Unquoted reserved-word qualifiers (``grant.amount``) parse as ``Command``; prequoting is idempotent.
    sql = prequote_reserved_identifiers(sql, dialect=dialect)
    try:
        parsed = cast(Expression, sqlglot.parse_one(sql, dialect=dialect))
    except ParseError as exc:
        raise ModeASqlParseError(
            fragment=sql,
            location=f"definition of field {'.'.join(site)!r}" if site else f"a definition on dataset {dataset.name!r}",
            reason=str(exc).splitlines()[0] if str(exc) else None,
        ) from exc
    if not isinstance(parsed, exp.Command):
        return parsed
    # A call spelled like a statement (``replace(...)`` on SQLite / MySQL) is read as an expression.
    where = sqlglot.parse_one(f"SELECT 1 WHERE {sql}", dialect=dialect).args.get("where")
    if where is None or where.this is None:
        return None
    out = cast(Expression, where.this)
    out.pop()
    return out


def wrap_field_filter(*, value_sql: str, filter_sql: Optional[str]) -> str:
    """``CASE WHEN <filter> THEN <value> END`` when filtered, else the value; both are expanded, so no extra parens."""
    if not filter_sql:
        return value_sql
    return f"CASE WHEN {filter_sql} THEN {value_sql} END"


def wrap_field_filter_ast(*, value: Expression, predicate: Optional[Expression]) -> Expression:
    """``wrap_field_filter`` as AST."""
    if predicate is None:
        return value
    return exp.Case(ifs=[exp.If(this=predicate, true=value)])


def expand_field_definition_ast(
    *,
    field: DatasetField,
    dataset: SlayerDataset,
    alias_path: str,
    datasets_by_name: DatasetsByName,
    dialect: str,
    owner_path: KeyPath = (),
    alias_resolver: Optional[AliasResolver] = None,
    crossed_paths: Optional[_PathSink] = None,
    read: Optional[ReadHook] = None,
    context: Context = VALUE,
) -> Expression:
    """A field's value (in ``context``) masked by its filter (stored context) as AST, reads through ``read``."""
    value, predicate = expand_field_definition_parts_ast(
        field=field, dataset=dataset, alias_path=alias_path, datasets_by_name=datasets_by_name, dialect=dialect,
        owner_path=owner_path, alias_resolver=alias_resolver, crossed_paths=crossed_paths, read=read, context=context,
    )
    return wrap_field_filter_ast(value=value, predicate=predicate)


def expand_field_definition_sync(
    *,
    field: DatasetField,
    dataset: SlayerDataset,
    alias_path: str,
    datasets_by_name: DatasetsByName,
    dialect: str,
    owner_path: KeyPath = (),
    visited: Optional[Tuple[Tuple[str, str], ...]] = None,
    alias_resolver: Optional[AliasResolver] = None,
    crossed_paths: Optional[_PathSink] = None,
) -> str:
    """A field's expanded value SQL, masked by its ``filter`` when set."""
    value, filter_sql = expand_field_definition_parts_sync(
        field=field, dataset=dataset, alias_path=alias_path,
        datasets_by_name=datasets_by_name, dialect=dialect, owner_path=owner_path,
        visited=visited, alias_resolver=alias_resolver, crossed_paths=crossed_paths,
    )
    return wrap_field_filter(value_sql=value, filter_sql=filter_sql)


def expand_field_definition_parts_sync(
    *,
    field: DatasetField,
    dataset: SlayerDataset,
    alias_path: str,
    datasets_by_name: DatasetsByName,
    dialect: str,
    owner_path: KeyPath = (),
    visited: Optional[Tuple[Tuple[str, str], ...]] = None,
    alias_resolver: Optional[AliasResolver] = None,
    crossed_paths: Optional[_PathSink] = None,
) -> Tuple[str, Optional[str]]:
    """``expand_field_definition_parts_ast`` rendered, its reads as stored."""
    value, predicate = expand_field_definition_parts_ast(
        field=field, dataset=dataset, alias_path=alias_path, datasets_by_name=datasets_by_name, dialect=dialect,
        owner_path=owner_path, visited=visited, alias_resolver=alias_resolver, crossed_paths=crossed_paths,
    )
    return value.sql(dialect=dialect), (predicate.sql(dialect=dialect) if predicate is not None else None)


def expand_field_definition_parts_ast(
    *,
    field: DatasetField,
    dataset: SlayerDataset,
    alias_path: str,
    datasets_by_name: DatasetsByName,
    dialect: str,
    owner_path: KeyPath = (),
    visited: Optional[Tuple[Tuple[str, str], ...]] = None,
    alias_resolver: Optional[AliasResolver] = None,
    crossed_paths: Optional[_PathSink] = None,
    read: Optional[ReadHook] = None,
    context: Context = VALUE,
) -> Tuple[Expression, Optional[Expression]]:
    """``(value, expanded filter or None)`` of a field: value in ``context``, filter in the stored one. The field is on
    ``visited``, so a definition reading its own field by path is a cycle."""
    key = (dataset.name, field.name)
    visited = (*(visited or ()), *(() if key in (visited or ()) else (key,)))

    def _expand(sql: str, *, sibling_first: bool = False, ctx: Context) -> Expression:
        out = expand_derived_refs_ast(
            sql=sql, dataset=dataset, alias_path=alias_path,
            datasets_by_name=datasets_by_name, dialect=dialect, owner_path=owner_path,
            visited=visited, alias_resolver=alias_resolver, site=key, sibling_first=sibling_first,
            sinks=ExpansionSinks(crossed=crossed_paths, read=read, context=ctx),
        )
        return out if out is not None else cast(Expression, sqlglot.parse_one(sql, dialect=dialect))

    definition = field.definition_sql
    if field.windowed:
        value = windowed_column_ast(field=field, dataset=dataset, alias_path=alias_path)
    elif definition is None or is_trivial_base(field=field):
        value = _qualified_base_ast(field=field, dataset=dataset, alias_path=alias_path, dialect=dialect,
                                    path=owner_path, sinks=ExpansionSinks(read=read, context=context))
    else:
        value = _expand(definition, sibling_first=reads_siblings_first(field), ctx=context)
    return value, (_expand(field.filter, ctx=STORED) if field.filter else None)


def _qualified_base_ast(
    *, field: DatasetField, dataset: SlayerDataset, alias_path: str, dialect: str, path: Path, sinks: ExpansionSinks,
) -> Expression:
    """A trivial-base field as ``alias.<its column>`` through the read path (a guessed form re-qualified as written)."""
    reader = as_sql_dialect(dialect)
    if field.is_base:
        node: Expression = exp.Column(this=field.column(reader), table=exp.to_identifier(alias_path))
    else:
        parsed = exp.maybe_parse(prequote_reserved_identifiers(field.running_sql(reader), dialect=dialect),
                                 dialect=dialect)
        node = _requalify(node=parsed, alias=alias_path, leaf=field.name, field=field)
    return _read(node, sinks=sinks, dataset=dataset, field=field, path=path)


def windowed_column_ast(*, field: DatasetField, dataset: SlayerDataset, alias_path: str) -> Expression:
    """A windowed field as the column its dataset's relation materialises it in: ``alias.<column>``."""
    return exp.column(windowed_column(field.name, dataset=dataset), table=exp.to_identifier(alias_path))
