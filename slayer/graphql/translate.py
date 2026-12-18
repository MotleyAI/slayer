"""One dataset root field to one query and its rows back to nested objects; filter operands become variables, and
the query's own names are written back as the GraphQL paths they stand for."""

from __future__ import annotations

import decimal
import re
from collections.abc import Iterable, Mapping
from typing import Any

from graphql import FieldNode, Undefined, value_from_ast_untyped
from pydantic import BaseModel

from slayer.core.minting import mint
from slayer.core.enums import DataType
from slayer.core.format import finite_or_null
from slayer.core.query import SlayerQuery
from slayer.core.syntax import (
    BoolOp,
    Cmp,
    DateTrunc,
    Literal,
    ParsedExpr,
    Placeholder,
    Ref,
    ScalarCall,
    TupleLit,
    UnaryOp,
    canonical_metric_text,
    metric_text_at_path,
    parse_expr,
)
from slayer.core.time_zones import check_zone
from slayer.graphql.catalog import AGGREGATE, Call, DatasetEntry, DatasetSpec, Resolved, SchemaPath, function_input
from slayer.graphql.members import COUNT, Member, function_text
from slayer.graphql.scalars import SCALARS
from slayer.graphql.selection import Fragments, collect
from slayer.graphql.types import scalar_of

# A filter folds to a ``core.syntax`` node, or to ``True`` / ``False`` when it is constant.
Condition = ParsedExpr | bool
_COMPARISONS = {"eq": "==", "ne": "!=", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}
# Each pattern operator: the query language's function, and whether it is negated.
_PATTERNS = {"like": ("like", False), "notLike": ("like", True), "ilike": ("ilike", False)}
TIME_TYPES = frozenset({DataType.DATE, DataType.TIME, DataType.DATETIME, DataType.DATETIME_TZ})
_TEXT_TYPES = TIME_TYPES | {DataType.STRING}


class QueryRefused(ValueError):
    """A path the root field's dataset does not have."""


class Selected(BaseModel):
    """What a root field selects: each leaf, and each nested object, by schema field names in first-seen order. A
    function field is named by its ``Call``, so two calls of one function stay two."""

    leaves: list[SchemaPath]
    objects: list[SchemaPath]


class Translated(BaseModel):
    """The query for one root field, its variables, the path of each result column in the result object, and the
    GraphQL wording of each name the query uses for a field or operand."""

    query: SlayerQuery
    variables: dict[str, Any]
    columns: dict[str, SchemaPath]
    names: dict[str, str]


def _segment(field: FieldNode, *, prefix: SchemaPath, variables: Mapping[str, Any]) -> str | Call:
    """The path segment of a selected field: its name, or for a function field its ``Call``, its arguments read on
    the coerced ``variables``."""
    name = field.name.value
    if prefix[-1:] != (AGGREGATE,) or name == COUNT:
        return name
    given = {a.name.value: value_from_ast_untyped(a.value, dict(variables)) for a in field.arguments or ()}
    return Call.of(name, arguments={k: v for k, v in given.items() if v is not Undefined})


def selected(nodes: list[FieldNode], *, fragments: Fragments, variables: Mapping[str, Any]) -> Selected:
    """The leaves and nested objects a root field's merged ``nodes`` select, through fragments and directives."""
    seen: dict[tuple[SchemaPath, bool], None] = {}

    def walk(field: FieldNode, prefix: SchemaPath) -> None:
        for inner in collect(field.selection_set, fragments=fragments, variables=variables):
            if inner.name.value.startswith("__"):
                continue
            path = (*prefix, _segment(inner, prefix=prefix, variables=variables))
            seen[(path, inner.selection_set is None)] = None
            walk(inner, path)

    for node in nodes:
        walk(node, ())
    found = list(seen)
    return Selected(leaves=[p for p, leaf in found if leaf], objects=[p for p, leaf in found if not leaf])


def order_leaves(
    item: Mapping[str, Any], *, entry: DatasetEntry, prefix: tuple[str, ...] = (),
) -> list[tuple[SchemaPath, str]]:
    """Every member path an ``orderBy`` entry names, with its direction. A parameter key of a function is no leaf:
    it is part of the call that the function's field keys name."""
    spec = entry.spec_at(prefix)
    found: list[tuple[SchemaPath, str]] = []
    for key, value in item.items():
        if value is None:
            continue
        if key == AGGREGATE:
            found.extend(_aggregate_leaves(value, spec=spec, prefix=(*prefix, key)))
        elif key in spec.hops:
            found.extend(order_leaves(value, entry=entry, prefix=(*prefix, key)))
        elif isinstance(value, Mapping):
            found.extend(((*prefix, key, grain), direction) for grain, direction in value.items()
                         if direction is not None)
        else:
            found.append(((*prefix, key), value))
    return found


def _aggregate_leaves(
    value: Mapping[str, Any], *, spec: DatasetSpec, prefix: tuple[str, ...],
) -> list[tuple[SchemaPath, str]]:
    """The leaves of an ``orderBy`` entry's ``aggregate`` object: each function's field keys under its call."""
    found: list[tuple[SchemaPath, str]] = []
    for function, inner in value.items():
        if isinstance(inner, Mapping):
            arguments, fields = function_input(inner, parameters=spec.parameters.get(function, []))
            call = Call.of(function, arguments=arguments)
            found.extend(((*prefix, call, field), direction) for field, direction in fields.items()
                         if direction is not None)
        elif inner is not None:
            found.append(((*prefix, function), inner))
    return found


def _flat(*, op: str, parts: list[Condition]) -> list[Condition]:
    """``parts`` with each nested ``op`` of the same kind spliced in."""
    out: list[Condition] = []
    for part in parts:
        out.extend(part.operands if isinstance(part, BoolOp) and part.op == op else (part,))
    return out


def _all(parts: list[Condition]) -> Condition:
    """The conjunction of ``parts``, folding the constants and flattening nested conjunctions."""
    if any(p is False for p in parts):
        return False
    kept = _flat(op="and", parts=[p for p in parts if p is not True])
    if not kept:
        return True
    return kept[0] if len(kept) == 1 else BoolOp(op="and", operands=tuple(kept))


def _any(parts: list[Condition]) -> Condition:
    """The disjunction of ``parts``, folding the constants and flattening nested disjunctions."""
    if any(p is True for p in parts):
        return True
    kept = _flat(op="or", parts=[p for p in parts if p is not False])
    if not kept:
        return False
    return kept[0] if len(kept) == 1 else BoolOp(op="or", operands=tuple(kept))


def _negated(part: Condition) -> Condition:
    """``not part``, a double negation removed."""
    if isinstance(part, bool):
        return not part
    if isinstance(part, UnaryOp) and part.op == "not":
        return part.operand
    return UnaryOp(op="not", operand=part)


def _binds_as_text(member: Member, *, grain: str | None, value: Any) -> bool:
    """Whether an operand binds in a text slot: a ``Value`` operand by its JSON type, any other by its scalar."""
    if grain is not None:
        return True
    if scalar_of(member) is SCALARS["Value"]:
        return isinstance(value, str)
    return member.data_type in _TEXT_TYPES


def _bound(value: Any) -> Any:
    """``value`` as a query variable holds it: a decimal as its exact digits."""
    if isinstance(value, list):
        return [_bound(v) for v in value]
    return str(value) if isinstance(value, decimal.Decimal) else value


def wording(path: SchemaPath, *, grain: str | None) -> str:
    """How a GraphQL client names the member at ``path``: dotted, with a granularity in braces; a call is named by
    its function."""
    names = [segment.function if isinstance(segment, Call) else segment for segment in path]
    return f"{'.'.join(names[:-1])} {{ {names[-1]} }}" if grain is not None else ".".join(names)


class _Builder:
    """Builds one root field's references and filter nodes, collecting each operand as a variable named by its path."""

    def __init__(self, entry: DatasetEntry, *, client: Iterable[str] = ()) -> None:
        self.entry = entry
        #: The variables a translator variable must differ from: every dataset's of the schema and the client's.
        self.taken = {*client, *(v for spec in entry.datasets.values() for v in spec.query_variables)}
        self.variables: dict[str, Any] = {}
        self.operands: dict[str, str] = {}
        self._calls: dict[tuple[tuple[str, ...], Call], tuple[tuple[str, Any], ...]] = {}

    def resolve(self, path: SchemaPath, *, site: str | None = None) -> Resolved:
        """The member ``path`` names; ``site`` is the GraphQL path of the function where an input names it."""
        found = self.entry.resolve(path)
        if found is None:
            raise QueryRefused(f"{wording(path, grain=None)!r} is not a field of {self.entry.dataset}.")
        if found.call is None:
            return found
        return found.model_copy(update={"site": site or wording(path[:-1], grain=None)})

    def _arguments(self, resolved: Resolved, *, call: Call) -> tuple[tuple[str, Any], ...]:
        """The arguments of ``call`` as syntax nodes, in parameter order: a number in a number slot, a field as a
        reference. Equal calls of one function at one relationship path share their variables."""
        arguments = dict(call.arguments)
        given = [(p, arguments[p.name]) for p in resolved.parameters if p.name in arguments]
        key = (resolved.tokens, call)
        found = self._calls.get(key)
        if found is None:
            found = self._calls[key] = tuple(
                (p.name, self.slot(value, as_text=False, at=f"{resolved.site}.{p.name}") if p.kind == "number"
                 else Ref(name=str(value))) for p, value in given)
        return found

    def text(self, resolved: Resolved) -> str:
        """The member's qualified text: read from the root dataset along its relationship path; a call is written
        with its arguments."""
        expression, call = resolved.member.expression, resolved.call
        if call is not None and call.arguments and resolved.field is not None:
            expression = function_text(resolved.field, function=call.function,
                                       arguments=self._arguments(resolved, call=call))
        return metric_text_at_path(expression, path=(self.entry.dataset, *resolved.tokens))

    def operand(self, resolved: Resolved) -> ParsedExpr:
        node = parse_expr(self.text(resolved))
        return node if resolved.grain is None else DateTrunc(unit=resolved.grain, value=node)

    def key(self, resolved: Resolved, *, names: dict[str, str], path: SchemaPath) -> str:
        """The member's qualified text, which orders by it; ``names`` learns the GraphQL wording of the text and, for
        a time bucket, of the text relative to the root dataset, which warnings use."""
        key = canonical_metric_text(self.operand(resolved))
        names[key] = wording(path, grain=resolved.grain)
        if resolved.grain is not None:
            relative = metric_text_at_path(resolved.member.expression, path=resolved.tokens)
            bucket = DateTrunc(unit=resolved.grain, value=parse_expr(relative))
            names[canonical_metric_text(bucket)] = names[key]
        return key

    def slot(self, value: Any, *, as_text: bool, at: str) -> Any:
        """A variable holding ``value``: a text slot, or a number, boolean or list slot."""
        name = mint(f"w{len(self.variables)}", taken=self.taken | set(self.variables))
        self.variables[name] = _bound(value)
        self.operands[name] = at
        return Literal(value=f"{{{name}}}") if as_text else Placeholder(name=name)

    def members(self, resolved: Resolved, *, values: list[Any], at: str) -> Any:
        """The right side of ``in`` / ``notIn``: a parenthesized list of text slots on a time member, else one list
        slot."""
        if resolved.grain is None and resolved.member.data_type not in TIME_TYPES:
            return self.slot(values, as_text=False, at=at)
        return TupleLit(elements=tuple(self.slot(v, as_text=True, at=f"{at}.{i}") for i, v in enumerate(values)))

    def leaf(self, resolved: Resolved, *, ops: Mapping[str, Any], at: str) -> Condition:
        """The conditions one filter input puts on a member, all of which must hold."""
        left = self.operand(resolved)
        return _all([self._operator(resolved, left=left, op=op, value=value, at=f"{at}.{op}")
                     for op, value in ops.items() if op != "isNull" or value is not None])

    def _operator(self, resolved: Resolved, *, left: Any, op: str, value: Any, at: str) -> Condition:
        """The condition one filter operator puts on a member."""
        if op == "isNull":
            return Cmp(op="is" if value else "is not", left=left, right=Literal(value=None))
        if value is None and op in ("eq", "ne"):
            return Cmp(op="is" if op == "eq" else "is not", left=left, right=Literal(value=None))
        if op in ("in", "notIn"):
            right = (self.members(resolved, values=value, at=at) if isinstance(value, list)
                     else self.slot(value, as_text=False, at=at))
            return Cmp(op="in" if op == "in" else "not in", left=left, right=right)
        if op in _PATTERNS:
            name, negated = _PATTERNS[op]
            match = ScalarCall(name=name, args=(left, self.slot(value, as_text=True, at=at)))
            return UnaryOp(op="not", operand=match) if negated else match
        text = _binds_as_text(resolved.member, grain=resolved.grain, value=value)
        return Cmp(op=_COMPARISONS[op], left=left, right=self.slot(value, as_text=text, at=at))

    def where(self, where: Mapping[str, Any], *, prefix: tuple[str, ...] = (), at: str = "where") -> Condition:
        """The condition a ``where`` input sets at the relationship path ``prefix``: every entry holds."""
        spec = self.entry.spec_at(prefix)
        parts: list[Condition] = []
        for key, value in where.items():
            if value is None:
                continue
            here = f"{at}.{key}"
            if key == "and":
                parts.append(_all([self.where(sub, prefix=prefix, at=f"{here}.{i}") for i, sub in enumerate(value)]))
            elif key == "or":
                parts.append(_any([self.where(sub, prefix=prefix, at=f"{here}.{i}") for i, sub in enumerate(value)]))
            elif key == "not":
                parts.append(_negated(self.where(value, prefix=prefix, at=here)))
            elif key == AGGREGATE:
                parts.append(self._aggregate(value, prefix=prefix, at=here, parameters=spec.parameters))
            elif key in spec.hops:
                parts.append(self.where(value, prefix=(*prefix, key), at=here))
            elif spec.members[key].is_time:
                parts.append(_all([self.leaf(self.resolve((*prefix, key, grain)), ops=ops, at=f"{here}.{grain}")
                                   for grain, ops in value.items() if ops is not None]))
            else:
                parts.append(self.leaf(self.resolve((*prefix, key)), ops=value, at=here))
        return _all(parts)

    def _aggregate(
        self, where: Mapping[str, Any], *, prefix: tuple[str, ...], at: str, parameters: Mapping[str, Any],
    ) -> Condition:
        """The conditions under ``aggregate``: on the row count, and on each field key of a function, whose
        parameter keys are the arguments of the call."""
        parts: list[Condition] = []
        for function, value in where.items():
            if value is None:
                continue
            if function == COUNT:
                parts.append(self.leaf(self.resolve((*prefix, AGGREGATE, COUNT)), ops=value, at=f"{at}.{COUNT}"))
                continue
            arguments, fields = function_input(value, parameters=parameters.get(function, []))
            call = Call.of(function, arguments=arguments)
            parts.extend(self.leaf(self.resolve((*prefix, AGGREGATE, call, field), site=f"{at}.{function}"),
                                   ops=ops, at=f"{at}.{function}.{field}")
                         for field, ops in fields.items() if ops is not None)
        return _all(parts)


def _filters(condition: Condition) -> list[str] | None:
    """The query's filter list for a folded condition: none when it always holds."""
    if condition is True:
        return None
    return [canonical_metric_text(Literal(value=False) if condition is False else condition)]


def _selected_alias(
    resolved: Resolved,
    *,
    text: str,
    dimensions: list[dict[str, str]],
    time_dimensions: list[dict[str, str]],
    metrics: list[dict[str, str]],
) -> str:
    """The alias of a selected member's column, added to the query's metrics, dimensions or time dimensions."""
    if resolved.member.kind == "metric":
        alias = f"_m{len(metrics)}"
        metrics.append({"metric": text, "alias": alias})
    elif resolved.grain is None:
        alias = f"_d{len(dimensions)}"
        dimensions.append({"field": text, "alias": alias})
    else:
        alias = f"_t{len(time_dimensions)}"
        time_dimensions.append({"field": text, "granularity": resolved.grain, "alias": alias})
    return alias


def _order(
    order_by: list[Mapping[str, Any]], *, entry: DatasetEntry, builder: _Builder, names: dict[str, str],
    key_by_path: dict[SchemaPath, str], tie_breakers: list[str],
) -> list[dict[str, str]]:
    """``orderBy``'s entries, then the ``tie_breakers`` it does not name; none without ``orderBy``."""
    order: list[dict[str, str]] = []
    for item in order_by:
        ((path, direction),) = order_leaves(item, entry=entry)
        key = key_by_path.get(path) or builder.key(builder.resolve(path), names=names, path=path)
        order.append({"field": key, "direction": direction})
    if order:
        named = {o["field"] for o in order}
        order.extend({"field": key, "direction": "asc"} for key in tie_breakers if key not in named)
    return order


def translate(
    entry: DatasetEntry,
    *,
    selection: Selected,
    where: Mapping[str, Any] | None,
    order_by: list[Mapping[str, Any]] | None,
    limit: int | None,
    offset: int | None,
    time_zone: str | None = None,
    variables: Mapping[str, Any] | None = None,
) -> Translated:
    """The query a root field of ``entry`` runs, columns aliased to their paths and ordered by member text. With
    ``orderBy``, the selected dimensions that are not lists follow its entries, in document order, to break ties. An unknown ``time_zone``
    raises the query's own ``TimeZoneError``."""
    check_zone(time_zone, owner="a query")
    builder = _Builder(entry, client=variables or {})
    dimensions: list[dict[str, str]] = []
    time_dimensions: list[dict[str, str]] = []
    metrics: list[dict[str, str]] = []
    columns: dict[str, SchemaPath] = {}
    names: dict[str, str] = {}
    key_by_path: dict[SchemaPath, str] = {}
    tie_breakers: list[str] = []
    for path in selection.leaves:
        resolved = builder.resolve(path)
        alias = _selected_alias(resolved, text=builder.text(resolved), dimensions=dimensions,
                                 time_dimensions=time_dimensions, metrics=metrics)
        key = key_by_path[path] = builder.key(resolved, names=names, path=path)
        if resolved.member.kind == "dimension" and not resolved.member.is_list:
            tie_breakers.append(key)
        columns[alias] = path
        names[alias] = wording(path, grain=resolved.grain)
    if not dimensions and not time_dimensions and not metrics:
        metrics.append({"metric": metric_text_at_path(f"{COUNT}(*)", path=(entry.dataset,)), "alias": "_m0"})
    order = _order(order_by or [], entry=entry, builder=builder, names=names, key_by_path=key_by_path,
                   tie_breakers=tie_breakers)
    query = SlayerQuery.model_validate({
        "population": entry.dataset,
        "dimensions": dimensions or None,
        "time_dimensions": time_dimensions or None,
        "metrics": metrics,
        "filters": _filters(builder.where(where or {})),
        "order": order or None,
        "limit": limit,
        "offset": offset,
        "time_zone": time_zone,
    })
    given = {name: value for name, value in (variables or {}).items() if value is not None}
    return Translated(query=query, variables={**given, **builder.variables}, columns=columns,
                      names={**names, **builder.operands})


def _pattern(names: Mapping[str, str]) -> re.Pattern[str] | None:
    if not names:
        return None
    alternatives = "|".join(re.escape(n) for n in sorted(names, key=len, reverse=True))
    return re.compile(rf"(?<![\w.])(?:{alternatives})(?!\w)")


def in_graphql_terms(value: Any, *, names: Mapping[str, str]) -> Any:
    """``value`` (text, or a warning's lists and objects) with each name of the query written as the GraphQL path it
    stands for."""
    pattern = _pattern(names)
    if pattern is None:
        return value

    def rewrite(item: Any) -> Any:
        if isinstance(item, str):
            return pattern.sub(lambda m: names[m.group(0)], item)
        if isinstance(item, list):
            return [rewrite(v) for v in item]
        if isinstance(item, dict):
            return {k: rewrite(v) for k, v in item.items()}
        return item

    return rewrite(value)


def shape(
    rows: list[dict[str, Any]], *, columns: dict[str, SchemaPath], objects: list[SchemaPath],
) -> list[dict[str | Call, Any]]:
    """Flat result rows as nested objects keyed by schema field names; each selected object is present, if empty.
    A row without one of ``columns`` raises ``KeyError``."""
    shaped: list[dict[str | Call, Any]] = []
    for row in rows:
        out: dict[str | Call, Any] = {}
        for path in objects:
            node = out
            for segment in path:
                node = node.setdefault(segment, {})
        for alias, path in columns.items():
            node = out
            for segment in path[:-1]:
                node = node.setdefault(segment, {})
            node[path[-1]] = finite_or_null(row[alias])
        shaped.append(out)
    return shaped
