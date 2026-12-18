"""Calls to an aggregation a dataset of a document declares: which calls they are, and whether the dataset owning the
aggregated value declares them, and calls to functions SLayer does not know, for dataset-scoped and model-scoped
metrics at load and at save."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from pydantic import BaseModel, ConfigDict
from sqlglot import exp

from slayer.core.enums import BUILTIN_AGGREGATIONS
from slayer.core.errors import AmbiguousAggregationError, UnevaluableEntityError
from slayer.core.field_expression import portable_text
from slayer.core.keys import RESERVED_SCALAR_NAMES
from slayer.core.models import SlayerDataset, aggregation_definition, is_source_qualifier
from slayer.core.ossie_validity import is_agg_call
from slayer.core.relationship_walker import terminal_dataset
from slayer.core.syntax import (
    AggCall, DottedRef, Ref, ScalarCall, parse_expr, unknown_calls, unknown_calls_reason, walk_parsed,
)

__all__ = ["AggregateCalls", "declared_names", "keyword_argument", "refuse_undeclared_aggregations", "resolves",
           "undeclared_aggregation", "undeclared_dataset_metric_call", "unknown_call_problem"]

_PREFIXES = (0, len("SELECT "))


def declared_names(datasets: Iterable[SlayerDataset]) -> frozenset[str]:
    """The non-built-in aggregation names ``datasets`` declare, case-folded."""
    return frozenset(a.name.casefold() for d in datasets for a in d.aggregations
                     if a.name.lower() not in BUILTIN_AGGREGATIONS)


def _written_name(node: exp.Func, *, text: str | None) -> str:
    """A call's function name as ``text`` spells it, else its class's (as Ossie's validator reads it)."""
    if isinstance(node, exp.Anonymous):
        return node.name
    start, end = node.meta.get("start"), node.meta.get("end")
    if text is not None and isinstance(start, int) and isinstance(end, int):
        spellings = {s.upper() for s in type(node).sql_names()}
        for shift in _PREFIXES:
            written = text[start - shift:end + 1 - shift] if start >= shift else ""
            if written.upper() in spellings:
                return written
    return node.sql_name()


def _value_argument(call: exp.Func) -> exp.Expr | None:
    if isinstance(call, exp.Anonymous):
        return call.expressions[0] if call.expressions else None
    return call.this if isinstance(call.this, exp.Expr) else None


def keyword_argument(name: exp.Column) -> bool:
    """A bare name left of ``=`` in an argument of a function SLayer's reader does not know, after its value: a
    parameter's name, not a field."""
    eq = name.parent
    call = eq.parent if isinstance(eq, exp.EQ) else None
    return (not name.table and isinstance(eq, exp.EQ) and eq.this is name and isinstance(call, exp.Anonymous)
            and not is_agg_call(call) and eq is not _value_argument(call))


class AggregateCalls(BaseModel):
    """Which calls of a model-scoped metric's tree (parsed from ``text``) aggregate: a built-in aggregate, ``AGG(…)``,
    or a call to one of the ``declared`` aggregations by its written name, a library function's name only where its
    value's dataset declares it (``owned``: each dataset's declared names); the function a window applies is none."""

    model_config = ConfigDict(frozen=True)

    declared: frozenset[str] = frozenset()
    owned: dict[str, frozenset[str]] = {}
    text: str | None = None

    @classmethod
    def of(cls, datasets: Iterable[SlayerDataset], *, text: str | None) -> AggregateCalls:
        """The calls aggregating over ``datasets``' declarations, all case-folded."""
        owned = {d.name.casefold(): declared_names([d]) for d in datasets}
        return cls(declared=frozenset().union(*owned.values()), owned=owned, text=text)

    def declared_call(self, node: exp.Expr) -> str | None:
        """The written name of a call to a declared aggregation, else ``None``."""
        if not self.declared or not isinstance(node, exp.Func) or isinstance(node, exp.AggFunc) or is_agg_call(node):
            return None
        name = _written_name(node, text=self.text)
        folded = name.casefold()
        if folded not in self.declared:
            return None
        library = folded in RESERVED_SCALAR_NAMES
        return name if not library or folded in self.owned.get(_value_table(node) or "", frozenset()) else None

    def plain(self, node: exp.Expr) -> bool:
        """An aggregate call, ``AGG`` aside: what Ossie lets a ``FILTER`` follow."""
        return (isinstance(node, exp.AggFunc) and not is_agg_call(node)) or self.declared_call(node) is not None

    def aggregate(self, node: exp.Expr) -> bool:
        """An aggregate call or ``AGG(d.m)``, not applied by a window."""
        if isinstance(_unfiltered(node).parent, exp.Window):
            return False
        return isinstance(node, exp.AggFunc) or is_agg_call(node) or self.declared_call(node) is not None

    def ownership_problems(self, tree: exp.Expr, *, datasets: Mapping[str, SlayerDataset]) -> list[str]:
        """Why each declared call of ``tree`` is not declared by the single dataset its value reads (``datasets``:
        the document's, by case-folded name)."""
        out = []
        for node in tree.walk():
            name = self.declared_call(node)
            table = _value_table(node) if name is not None else None
            owner = datasets.get(table) if table is not None else None
            problem = undeclared_aggregation(agg=name, owner=owner) if name is not None and owner else None
            if problem is not None:
                out.append(problem)
        return out


def _value_table(call: exp.Expr) -> str | None:
    """The one dataset a call's value argument reads, case-folded."""
    value = _value_argument(call) if isinstance(call, exp.Func) else None
    owners = {c.table.casefold() for c in value.find_all(exp.Column) if c.table} if value is not None else set()
    return next(iter(owners)) if len(owners) == 1 else None


def _unfiltered(node: exp.Expr) -> exp.Expr:
    return node.parent if isinstance(node.parent, exp.Filter) and node.parent.this is node else node


def undeclared_aggregation(*, agg: str, owner: SlayerDataset) -> str | None:
    """Why ``owner`` does not resolve a call to ``agg``: it declares none, or several by case; a library function's
    name it does not declare is that function."""
    try:
        found = aggregation_definition(owner=owner, agg=agg)
    except AmbiguousAggregationError as exc:
        return (f"calls `{agg}`, which is ambiguous on `{owner.name}`: it matches {', '.join(exc.candidates)} "
                f"case-insensitively")
    if found is not None or agg.lower() in RESERVED_SCALAR_NAMES:
        return None
    return f"calls `{agg}`, which `{owner.name}` does not declare"


def _mode_b_call(node: Any, *, declared: frozenset[str]) -> tuple[str, Any] | None:
    """``(written name, value)`` of a call to a declared aggregation in a Mode B tree."""
    if isinstance(node, AggCall) and node.agg.casefold() in declared:
        return node.agg, node.source
    if isinstance(node, ScalarCall) and (node.written or node.name).casefold() in declared:
        args = node.written_args or node.args
        return node.written or node.name, args[0] if args else None
    return None


def _value_owner(value: Any, *, home: SlayerDataset, datasets: dict[str, SlayerDataset]) -> SlayerDataset | None:
    """The one dataset ``value`` reads (``home`` for its own fields and source columns), or ``None`` when that is not
    one resolved dataset."""
    owners: dict[str, SlayerDataset] = {}
    for ref in walk_parsed(value):
        if isinstance(ref, Ref) and not ref.evaluated:
            owner = home
        elif isinstance(ref, DottedRef) and not ref.evaluated and len(ref.parts) == 2 and is_source_qualifier(
                ref.parts[0], dataset=home):
            owner = home
        elif isinstance(ref, DottedRef) and not ref.evaluated:
            owner = terminal_dataset(root=home, path=ref.parts[:-1], datasets_by_name=datasets)
        else:
            continue
        if owner is None:
            return None
        owners[owner.name] = owner
    return next(iter(owners.values())) if len(owners) == 1 else None


def resolves(value: Any, *, home: SlayerDataset | None, datasets: Mapping[str, SlayerDataset]) -> bool:
    """Whether every qualified reference of ``value`` reads a dataset of ``datasets`` (by name): a path from ``home``
    (qualified by it or not), else (no ``home``) from the dataset it starts with."""
    by_name = {d.name: d for d in datasets.values()}
    return all(_hops_resolve(ref.parts[:-1], home=home, by_name=by_name) for ref in walk_parsed(value)
               if isinstance(ref, DottedRef) and not ref.evaluated)


def _hops_resolve(hops: tuple[str, ...], *, home: SlayerDataset | None, by_name: dict[str, SlayerDataset]) -> bool:
    if home is not None and len(hops) == 1 and is_source_qualifier(hops[0], dataset=home):
        return True
    start = home if home is not None and hops[0].casefold() != home.name.casefold() else None
    root = start or next((d for d in by_name.values() if d.name.casefold() == hops[0].casefold()), None)
    path = hops if start is not None else hops[1:]
    return root is not None and terminal_dataset(root=root, path=path, datasets_by_name=by_name) is not None


def unknown_call_problem(text: str | None, *, home: SlayerDataset | None,
                         datasets: Mapping[str, SlayerDataset]) -> str | None:
    """Why a metric (of ``home``, else model-scoped) calls a function SLayer does not know (``datasets``: its
    document's); a call whose value reads beyond them gets no verdict."""
    if text is None:
        return None
    names = unknown_calls(text, declared=declared_names(datasets.values()),
                          judged=lambda call: resolves(call.source, home=home, datasets=datasets))
    return unknown_calls_reason(names)


def undeclared_dataset_metric_call(text: str | None, *, home: SlayerDataset,
                                   datasets: dict[str, SlayerDataset]) -> str | None:
    """Why a metric of ``home`` is not evaluable (``datasets``: its document's, by name): it calls an aggregation its
    value's owner does not declare, or a function SLayer does not know."""
    if text is None:
        return None
    declared = declared_names(datasets.values())
    try:
        parsed = parse_expr(text) if declared else None
    except ValueError:
        parsed = None
    for node in walk_parsed(parsed):
        call = _mode_b_call(node, declared=declared)
        owner = _value_owner(call[1], home=home, datasets=datasets) if call is not None else None
        problem = undeclared_aggregation(agg=call[0], owner=owner) if call is not None and owner is not None else None
        if problem is not None:
            return problem
    return unknown_call_problem(text, home=home, datasets=datasets)


def refuse_undeclared_aggregations(dataset: SlayerDataset, *, stored: SlayerDataset | None,
                                   peers: Mapping[str, SlayerDataset]) -> None:
    """Refuse a metric ``dataset`` adds or changes that calls an aggregation its value's owner does not declare, or a
    function SLayer does not know (``stored``: its stored form; ``peers``: the datasource's other datasets)."""
    held = {m.name: m.expression for m in stored.metrics} if stored is not None else {}
    document = dataset.semantic_model or (stored.semantic_model if stored is not None else None)
    members = {n: p for n, p in peers.items() if p.semantic_model == document}
    members[dataset.name] = dataset
    for metric in dataset.metrics:
        if metric.name in held and held[metric.name] == metric.expression:
            continue
        problem = undeclared_dataset_metric_call(portable_text(metric.expression), home=dataset, datasets=members)
        if problem is not None:
            raise UnevaluableEntityError(entity=f"Metric {metric.name!r}", reason=problem)
