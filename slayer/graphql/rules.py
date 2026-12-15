"""The limit rules: refusals of the operation that runs, read through the selection walker before any query runs."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from graphql import FieldNode, GraphQLError, OperationDefinitionNode, Undefined, get_named_type, value_from_ast
from pydantic import BaseModel, ConfigDict

from slayer.graphql.catalog import AGGREGATE, COMBINATORS, BuiltSchema, DatasetEntry, DatasetSpec, function_input
from slayer.graphql.members import COUNT, Member
from slayer.graphql.selection import Fragments, Path, RootField, aliases, collect, dataset_root_fields
from slayer.graphql.settings import GraphQLSettings
from slayer.graphql.translate import TIME_TYPES, order_leaves, wording


class _Paths:
    """Checks the relationship paths below one dataset root field: no dataset twice, not too deep."""

    def __init__(
        self, entry: DatasetEntry, *, max_depth: int, fragments: Fragments, variables: Mapping[str, Any],
    ) -> None:
        self.entry = entry
        self.max_depth = max_depth
        self.fragments = fragments
        self.variables = variables

    def hop(self, *, spec: DatasetSpec, key: str, visited: tuple[str, ...], tokens: tuple[str, ...]) -> str | None:
        """The refusal for following ``key`` from ``spec``, if any."""
        target = spec.hops[key].target
        path = ".".join(tokens)
        if target in visited:
            return f"The path {path!r} visits the dataset {target!r} twice."
        if len(tokens) > self.max_depth:
            return f"The path {path!r} nests {len(tokens)} relationship fields; at most {self.max_depth} are allowed."
        return None

    def selection(self, field: FieldNode, *, spec: DatasetSpec, visited: tuple[str, ...],
                  tokens: tuple[str, ...] = ()) -> str | None:
        """The first refusal among the relationship fields a selection follows."""
        for inner in collect(field.selection_set, fragments=self.fragments, variables=self.variables):
            key = inner.name.value
            if key not in spec.hops:
                continue
            at = (*tokens, key)
            target = spec.hops[key].target
            refusal = self.hop(spec=spec, key=key, visited=visited, tokens=at) or self.selection(
                inner, spec=self.entry.datasets[target], visited=(*visited, target), tokens=at)
            if refusal:
                return refusal
        return None

    def value(
        self, value: Any, *, spec: DatasetSpec, visited: tuple[str, ...], tokens: tuple[str, ...] = (),
    ) -> str | None:
        """The first refusal among the relationship keys a ``where`` or ``orderBy`` value follows."""
        if isinstance(value, list):
            return next((r for r in (self.value(v, spec=spec, visited=visited, tokens=tokens) for v in value) if r),
                        None)
        if not isinstance(value, dict):
            return None
        for key, inner in value.items():
            refusal: str | None = None
            if key in COMBINATORS:
                refusal = self.value(inner, spec=spec, visited=visited, tokens=tokens)
            elif key in spec.hops and inner is not None:
                at = (*tokens, key)
                target = spec.hops[key].target
                refusal = self.hop(spec=spec, key=key, visited=visited, tokens=at) or self.value(
                    inner, spec=self.entry.datasets[target], visited=(*visited, target), tokens=at)
            if refusal:
                return refusal
        return None


def _arguments(root: FieldNode, *, args: Mapping[str, Any], variables: Mapping[str, Any]) -> dict[str, Any]:
    """The arguments ``root`` passes, coerced to their declared types; a null or absent one is left out."""
    out: dict[str, Any] = {}
    for argument in root.arguments or ():
        value = value_from_ast(argument.value, args[argument.name.value].type, dict(variables))
        if value is not Undefined and value is not None:
            out[argument.name.value] = value
    return out


def _order_refusal(order_by: list[Any], *, entry: DatasetEntry, at: str) -> str | None:
    """Why an ``orderBy`` value is refused: an entry names no leaf or several, not counting parameter keys."""
    for item in order_by:
        leaves = order_leaves(item, entry=entry)
        if not leaves:
            return f"An orderBy entry of {at} names no key; each names exactly one."
        if len(leaves) > 1:
            named = ", ".join(wording(path, grain=None) for path, _direction in leaves)
            return f"An orderBy entry of {at} names {named}; each names exactly one key."
    return None


def _paging_refusal(arguments: Mapping[str, Any], *, at: str, max_limit: int) -> str | None:
    """Why ``limit`` or ``offset`` is refused: negative, or a ``limit`` above the maximum."""
    for name in ("limit", "offset"):
        value = arguments.get(name)
        if value is not None and value < 0:
            return f"'{name}' of {at} cannot be negative."
    limit = arguments.get("limit")
    if limit is not None and limit > max_limit:
        return f"'limit' of {at} is {limit}; at most {max_limit} rows are allowed."
    return None


class _WhereSize:
    """Counts the conditions of one ``where`` and its longest list: one per operator on a member, one per element
    of an ``in`` or ``notIn`` list on a time member or granularity."""

    def __init__(self, entry: DatasetEntry) -> None:
        self.entry = entry
        self.conditions = 0
        self.longest = 0

    def where(self, value: Mapping[str, Any] | None, *, spec: DatasetSpec) -> None:
        for key, inner in (value or {}).items():
            if inner is not None:
                self.input(key, inner=inner, spec=spec)

    def input(self, key: str, *, inner: Any, spec: DatasetSpec) -> None:
        if key in ("and", "or"):
            for sub in inner:
                self.where(sub, spec=spec)
        elif key == "not":
            self.where(inner, spec=spec)
        elif key == AGGREGATE:
            self.aggregate(inner, spec=spec)
        elif key in spec.hops:
            self.where(inner, spec=self.entry.datasets[spec.hops[key].target])
        elif spec.members[key].is_time:
            for ops in inner.values():
                self.ops(ops, by_element=True)
        else:
            self.ops(inner, by_element=_by_element(spec.members[key]))

    def aggregate(self, value: Mapping[str, Any], *, spec: DatasetSpec) -> None:
        """The conditions under ``aggregate``; a parameter key of a function is no condition."""
        for function, ops in value.items():
            if function == COUNT:
                self.ops(ops, by_element=False)
            elif ops is not None:
                _arguments_given, fields = function_input(ops, parameters=spec.parameters.get(function, []))
                for field_ops in fields.values():
                    self.ops(field_ops, by_element=False)

    def ops(self, ops: Mapping[str, Any] | None, *, by_element: bool) -> None:
        for op, value in (ops or {}).items():
            if value is None and op == "isNull":
                continue
            if isinstance(value, list):
                self.longest = max(self.longest, len(value))
                self.conditions += len(value) if by_element and op in ("in", "notIn") else 1
            else:
                self.conditions += 1


def _by_element(member: Member) -> bool:
    return member.data_type in TIME_TYPES


def _elements(value: Any) -> int:
    """The elements of every list in ``value``, at every level of nesting."""
    count, pending = 0, [value]
    while pending:
        found = pending.pop()
        if isinstance(found, list):
            count += len(found)
            pending.extend(found)
    return count


def _where_refusal(where: Mapping[str, Any] | None, *, entry: DatasetEntry, at: str,
                   settings: GraphQLSettings) -> str | None:
    """Why a root field's ``where`` is refused: a list or a condition count over its maximum."""
    size = _WhereSize(entry)
    size.where(where, spec=entry.root)
    if size.longest > settings.max_list_values:
        return f"A list in the where of {at} holds {size.longest} values; at most {settings.max_list_values} are allowed."
    if size.conditions > settings.max_where_conditions:
        return (f"The where of {at} holds {size.conditions} conditions; at most {settings.max_where_conditions} are "
                "allowed.")
    return None


def _root_refusal(
    nodes: list[FieldNode], *, entry: DatasetEntry, arguments: Mapping[str, Any], at: str, settings: GraphQLSettings,
    fragments: Fragments, variables: Mapping[str, Any],
) -> str | None:
    """The first refusal of one dataset root field: its paths, its ``orderBy`` entries, its paging."""
    paths = _Paths(entry, max_depth=settings.max_depth, fragments=fragments, variables=variables)
    visited = (entry.dataset,)
    for node in nodes:
        refusal = paths.selection(node, spec=entry.root, visited=visited)
        if refusal:
            return refusal
    for name in ("where", "orderBy"):
        refusal = paths.value(arguments.get(name), spec=entry.root, visited=visited)
        if refusal:
            return refusal
    largest = max((_elements(v) for v in (arguments.get("variables") or {}).values()), default=0)
    if largest > settings.max_list_values:
        return (f"A value in the variables of {at} holds {largest} list elements; at most {settings.max_list_values} "
                "are allowed.")
    return _where_refusal(arguments.get("where"), entry=entry, at=at, settings=settings) or _order_refusal(
        arguments.get("orderBy", []), entry=entry, at=at) or _paging_refusal(arguments, at=at, max_limit=settings.max_limit)


class RuleCheck(BaseModel):
    """The refusals the limit rules find, and the rows each dataset root field without ``limit`` may return."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    errors: list[GraphQLError]
    share: int
    arguments: dict[Path, dict[str, Any]] = {}


def _share(
    limits: list[int | None], *, operation: OperationDefinitionNode, settings: GraphQLSettings,
) -> RuleCheck:
    """The row budget: explicit limits within it, and what they leave shared, rounded down and capped at the
    default limit, among the root fields without ``limit``."""
    explicit = sum(limit for limit in limits if limit is not None)
    if explicit > settings.max_rows:
        return RuleCheck(errors=[GraphQLError(f"The limits of the operation add up to {explicit} rows; at most "
                                              f"{settings.max_rows} are allowed.", operation)], share=0)
    unlimited = limits.count(None)
    share = min((settings.max_rows - explicit) // unlimited, settings.default_limit) if unlimited else 0
    if unlimited and share < 1:
        return RuleCheck(errors=[GraphQLError(f"The limits of the operation leave {settings.max_rows - explicit} of "
                                              f"{settings.max_rows} rows for {unlimited} fields without a limit; "
                                              "give them a limit or lower the others.", operation)], share=0)
    return RuleCheck(errors=[], share=share)


def check_rules(
    built: BuiltSchema, *, operation: OperationDefinitionNode, fragments: Fragments, variables: Mapping[str, Any],
    settings: GraphQLSettings,
) -> RuleCheck:
    """The refusals the limit rules find in ``operation``, the operation that runs, with its coerced ``variables``,
    and the share of the row budget of each dataset root field without ``limit``."""
    roots = dataset_root_fields(operation, fragments=fragments, variables=variables, namespaces=built.entries)
    if len(roots) > settings.max_root_fields:
        return RuleCheck(errors=[GraphQLError(f"The operation selects {len(roots)} dataset fields; at most "
                                              f"{settings.max_root_fields} are allowed.", operation)], share=0)
    count = aliases(operation, fragments=fragments, variables=variables)
    if count > settings.max_aliases:
        return RuleCheck(errors=[GraphQLError(f"The operation uses {count} aliases; at most {settings.max_aliases} "
                                              "are allowed.", operation)], share=0)
    errors: list[GraphQLError] = []
    limits: list[int | None] = []
    by_path: dict[Path, dict[str, Any]] = {}
    for path, root in roots.items():
        arguments = by_path[path] = _arguments(root.nodes[0], args=_args(built, root=root), variables=variables)
        refusal = _root_refusal(root.nodes, entry=built.entries[root.namespace][root.name], arguments=arguments,
                                at=".".join(path), settings=settings, fragments=fragments, variables=variables)
        if refusal:
            errors.append(GraphQLError(refusal, root.nodes[0]))
        limits.append(arguments.get("limit"))
    if errors:
        return RuleCheck(errors=errors, share=0)
    return _share(limits, operation=operation, settings=settings).model_copy(update={"arguments": by_path})


def _args(built: BuiltSchema, *, root: RootField) -> Mapping[str, Any]:
    """The schema arguments of a dataset root field."""
    query_type = built.graphql_schema.query_type
    if query_type is None:
        return {}
    return get_named_type(query_type.fields[root.namespace].type).fields[root.name].args
