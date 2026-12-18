"""Rules for model-scoped metrics: the save-time rules for those SLayer authors (names, references read like a query,
``AGG`` and cycles), and the one resolver of their references that saves, loads and guards share.

A stored or imported document is never judged by the authoring rules; it loads, and what Ossie rejects at query time
loads unevaluable."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import AbstractSet

from pydantic import BaseModel
from sqlglot import exp

from slayer.core.enums import ALL_TRANSFORMS, BUILTIN_AGGREGATIONS
from slayer.core.errors import (
    AggArgumentError, MetricCycleError, ModelMetricNameError, ModelMetricReferenceError,
    UnevaluableEntityError, UnqualifiedModelMetricReferenceError,
)
from slayer.core.field_expression import Expression, ExpressionObject, portable_text
from slayer.core.keys import RESERVED_SCALAR_NAMES
from slayer.core.ossie_validity import agg_calls, columns, is_agg_call, parse_ossie_sql, parse_slayer_reading
from slayer.core.models import SlayerDataset
from slayer.core.semantic_model import ModelScopedMetric
from slayer.core.syntax import WindowCall, parse_expr, unwindowable_function, unwindowable_reason, walk_parsed
from slayer.sql.ossie_dialects import metric_translation
from slayer.storage.declared_aggregations import AggregateCalls, keyword_argument, unknown_call_problem

__all__ = ["DocumentScope", "aggregate_window_key", "chain_warning", "check_model_metric",
           "metric_cycle", "metric_references", "unevaluable_chain", "unresolved_metrics", "unresolved_references",
           "visible_model_metrics"]

_OSSIE_SQL = "OSSIE_SQL_2026"
RESERVED_WORDS = frozenset({"true", "false", "null", "and", "or", "not", "is", "in", "between", "like", "case", "when",
                            "then", "else", "end", "distinct", "filter", "where", "over", "as", "select", "from"})

#: A metric's unresolved references by case-folded reference (``d.f`` when qualified): ``(spelling, why)``, read as
#: "reads <spelling>, which <why>".
Unresolved = dict[str, tuple[str, str]]


def unevaluable_chain(reads: set[str], *, targets: dict[str, tuple[str, str]],
                      graph: dict[str, tuple[str, set[str]]]) -> tuple[list[str], str] | None:
    """The shortest chain from ``reads`` through model-scoped metrics (``graph``: folded name → spelling, reads) to an
    unevaluable target, and that target's warning; cycle-safe."""
    frontier = [(name, []) for name in sorted(reads)]
    seen: set[str] = set()
    while frontier:
        nxt = []
        for name, path in frontier:
            if name in seen:
                continue
            seen.add(name)
            if name in targets:
                spelling, warning = targets[name]
                return [*path, spelling], warning
            if name in graph:
                spelling, further = graph[name]
                nxt += [(n, [*path, spelling]) for n in sorted(further)]
        frontier = nxt
    return None


def chain_warning(chain: list[str], warning: str) -> str:
    return f"reads {' → '.join(chain)}, which {warning}"


class DocumentScope(BaseModel):
    """What a model-scoped metric of one document may name; every name case-folded."""

    #: This document's datasets: their field and dataset-metric names.
    fields: dict[str, set[str]]
    dataset_metrics: dict[str, set[str]]
    #: Every dataset name of the datasource (any document or standalone).
    datasource_datasets: set[str]
    #: Every model-scoped metric name of the datasource, this edit's included.
    model_metrics: set[str]
    #: Entities SLayer cannot evaluate (this document's ``d.m``, or a datasource metric name): spelling and warning.
    unevaluable: dict[str, tuple[str, str]] = {}
    #: The datasource's model-scoped metrics this edit keeps: spelling and what each reads.
    metric_graph: dict[str, tuple[str, set[str]]] = {}
    #: This document's datasets, for the aggregations they declare.
    datasets: dict[str, SlayerDataset] = {}

    def calls(self, text: str) -> AggregateCalls:
        return AggregateCalls.of(self.datasets.values(), text=text)


def _aggregated(node: exp.Expr, *, calls: AggregateCalls) -> bool:
    """Inside an aggregate call (``AGG`` aside) or a ``FILTER``'s condition."""
    child, parent = node, node.parent
    while parent is not None:
        if calls.plain(parent) or (isinstance(parent, exp.Filter) and child is parent.expression):
            return True
        child, parent = parent, parent.parent
    return False


def _enclosing_condition_datasets(node: exp.Expr) -> set[str]:
    """The datasets read by the condition of each ``FILTER`` whose filtered term holds ``node``, case-folded."""
    out: set[str] = set()
    child, parent = node, node.parent
    while parent is not None:
        if isinstance(parent, exp.Filter) and child is parent.this and parent.expression is not None:
            out |= {c.table.casefold() for c in parent.expression.find_all(exp.Column) if c.table}
        child, parent = parent, parent.parent
    return out


def _inside_agg(node: exp.Expr) -> bool:
    parent = node.parent
    while parent is not None:
        if is_agg_call(parent):
            return True
        parent = parent.parent
    return False


def _unfiltered(node: exp.Expr) -> exp.Expr:
    return node.parent if isinstance(node.parent, exp.Filter) and node.parent.this is node else node


def aggregate_window_key(column: exp.Column, *, calls: AggregateCalls) -> bool:
    """Whether ``column`` is a partition or order key of a window over an aggregate."""
    node: exp.Expr = column
    while node.parent is not None:
        parent = node.parent
        if isinstance(parent, exp.Window) and node is not parent.this:
            head = _unfiltered(parent.this) if parent.this is not None else None
            return any(calls.aggregate(n) for n in parent.walk() if n is not parent.this and n is not head)
        node = parent
    return False


def _check_name(name: str, *, scope: DocumentScope) -> None:
    folded = name.casefold()
    if folded in RESERVED_WORDS:
        raise ModelMetricNameError(name=name, reason="it is a reserved word")
    if folded in BUILTIN_AGGREGATIONS | RESERVED_SCALAR_NAMES | ALL_TRANSFORMS:
        raise ModelMetricNameError(name=name, reason="it is a library function name")
    if folded in scope.datasource_datasets:
        raise ModelMetricNameError(name=name, reason="a dataset of the datasource has that name")


def _check_agg(args: list[exp.Expr], *, text: str, scope: DocumentScope) -> None:
    arg = args[0] if len(args) == 1 else None
    if not isinstance(arg, exp.Column):
        raise AggArgumentError(expression=text, reason="its argument is not a single dataset.metric reference")
    if not arg.table:
        what = "a model-scoped metric" if arg.name.casefold() in scope.model_metrics else "not qualified"
        raise AggArgumentError(expression=text, reason=f"{arg.name!r} is {what}")
    table, leaf = arg.table.casefold(), arg.name.casefold()
    if table not in scope.fields:
        raise AggArgumentError(expression=text, reason=f"{arg.table!r} is not a dataset of this semantic model")
    if leaf in scope.fields[table]:
        raise AggArgumentError(expression=text, reason=f"{arg.table}.{arg.name} is a field")
    if leaf not in scope.dataset_metrics.get(table, set()):
        raise AggArgumentError(expression=text, reason=f"{arg.name!r} is not a metric of {arg.table!r}")


def _check_column(column: exp.Column, *, name: str, scope: DocumentScope, unresolved: Unresolved,
                  calls: AggregateCalls) -> None:
    table, leaf = column.table.casefold(), column.name.casefold()
    reference = f"{column.table}.{column.name}" if column.table else column.name
    if not table:
        if leaf in scope.model_metrics:
            return
        if _aggregated(column, calls=calls):
            raise UnqualifiedModelMetricReferenceError(metric=name, reference=reference)
        raise ModelMetricReferenceError(metric=name, reference=reference,
                                        reason="it is neither a model-scoped metric nor a qualified field")
    if table not in scope.fields:
        raise ModelMetricReferenceError(metric=name, reference=reference, reason=_foreign_table_reason(column, scope=scope))
    if f"{table}.{leaf}" in unresolved:
        reason = (f"a dataset metric is evaluated as AGG({reference})" if leaf in scope.dataset_metrics.get(table, set())
                  else f"{column.table!r} declares no field {column.name!r}")
        raise ModelMetricReferenceError(metric=name, reference=reference, reason=reason)
    if not _aggregated(column, calls=calls) and not aggregate_window_key(column, calls=calls):
        raise ModelMetricReferenceError(metric=name, reference=reference,
                                        reason="a field is read only inside an aggregate")


def _foreign_table_reason(column: exp.Column, *, scope: DocumentScope) -> str:
    table = column.table.casefold()
    if table == "source":
        return "a model-scoped metric reads fields, never source columns"
    if table in scope.datasource_datasets:
        return f"{column.table!r} is not a dataset of this semantic model"
    return f"{column.table!r} is not a dataset"


def _check_windows(name: str, *, text: str) -> None:
    """Refuse a window applying a function Ossie does not window; text the expression reader rejects passes."""
    try:
        parsed = parse_expr(text)
    except ValueError:
        return
    for node in walk_parsed(parsed):
        refused = unwindowable_function(node) if isinstance(node, WindowCall) else None
        if refused is not None:
            raise ModelMetricReferenceError(metric=name, reference=text, reason=unwindowable_reason(refused))


def check_model_metric(*, name: str, text: str, scope: DocumentScope) -> bool:
    """Refuse a model-scoped metric SLayer authors that breaks a naming or reference rule; ``True`` when Ossie does not
    define it (it reads another model-scoped metric by name, calls a declared aggregation, an aggregate reads several
    datasets or filters on another, or a ``FILTER`` follows anything but an aggregate function call), so it is stored
    in a ``SLAYER`` entry. Its ``FILTER`` legality is the query binder's (``check_model_metric_filters``)."""
    _check_name(name, scope=scope)
    tree, problem = parse_slayer_reading(text, _OSSIE_SQL)
    if tree is None:
        raise ModelMetricReferenceError(metric=name, reference=text, reason=f"it does not parse ({problem})")
    unknown = unknown_call_problem(text, home=None, datasets=scope.datasets)
    if unknown is not None:
        raise UnevaluableEntityError(entity=f"Metric {name!r}", reason=unknown)
    _check_windows(name, text=text)
    for _call, args in agg_calls(tree):
        _check_agg(args, text=text, scope=scope)
    reads = {(f"{c.table}.{c.name}" if c.table else c.name).casefold() for c in tree.find_all(exp.Column)
             if not keyword_argument(c)}
    found = unevaluable_chain(reads - {name.casefold()}, targets=scope.unevaluable, graph=scope.metric_graph)
    if found is not None:
        raise UnevaluableEntityError(entity=f"Metric {name!r}", reason=chain_warning(*found))
    calls = scope.calls(text)
    owned = calls.ownership_problems(tree, datasets=scope.datasets)
    if owned:
        raise UnevaluableEntityError(entity=f"Metric {name!r}", reason=owned[0])
    unresolved = unresolved_references(text, fields=scope.fields, dataset_metrics=scope.dataset_metrics,
                                       metric_names=scope.model_metrics, document="", data_source="")
    reads_metric = False
    for column in columns(tree, _OSSIE_SQL):
        if _inside_agg(column) or keyword_argument(column):
            continue
        _check_column(column, name=name, scope=scope, unresolved=unresolved, calls=calls)
        reads_metric = reads_metric or (not column.table and column.name.casefold() in scope.model_metrics)
    filtered_term = any(not calls.plain(f.this) for f in tree.find_all(exp.Filter))
    declared_call = any(calls.declared_call(n) is not None for n in tree.walk())
    return reads_metric or filtered_term or declared_call or parse_ossie_sql(text, _OSSIE_SQL)[0] is None or any(
        _beyond_ossie(aggregate) for aggregate in tree.walk()
        if calls.plain(aggregate) and not _aggregated(aggregate, calls=calls))


def _beyond_ossie(aggregate: exp.Expr) -> bool:
    """Whether an aggregate reads several datasets, or a ``FILTER`` on it (its own or enclosing) reads a dataset it
    does not."""
    homes = {c.table.casefold() for c in aggregate.find_all(exp.Column) if c.table}
    return len(homes) > 1 or bool(_enclosing_condition_datasets(aggregate) - homes)


def _cycle_path(path: list[str], nxt: str) -> list[str]:
    return [*path[path.index(nxt):], nxt] if nxt in path else [*path, nxt]


def metric_cycle(dependencies: dict[str, set[str]]) -> None:
    """Refuse a cycle among model-scoped metrics (``name → names it reads``, case-folded)."""
    state: dict[str, int] = {}

    def visit(node: str, path: list[str]) -> None:
        state[node] = 1
        for nxt in sorted(dependencies.get(node, set())):
            if state.get(nxt) == 1:
                raise MetricCycleError(_cycle_path(path, nxt=nxt))
            if nxt in dependencies and state.get(nxt) is None:
                visit(nxt, [*path, nxt])
        state[node] = 2

    for start in sorted(dependencies):
        if state.get(start) is None:
            visit(start, [start])


def _texts(expression: Expression, *, every_form: bool = False) -> list[str]:
    """The text a model-scoped metric runs: its portable ``sql``, else the entry a load translates
    (``metric_translation``); with ``every_form``, every text it holds."""
    entries = expression.nonportable_dialects or [] if isinstance(expression, ExpressionObject) else []
    portable = portable_text(expression)
    if every_form:
        return [*([portable] if portable is not None else []), *(e.expression for e in entries)]
    if portable is None:
        portable = metric_translation(entries).text
    return [portable] if portable is not None else []


def metric_references(expression: Expression, *, every_form: bool = False) -> tuple[set[str], set[str]]:
    """``(datasets, model-scoped metrics)`` the text a model-scoped metric runs names, case-folded; with
    ``every_form``, what any of its texts names (what an access check reads)."""
    datasets: set[str] = set()
    metrics: set[str] = set()
    for text in _texts(expression, every_form=every_form):
        tree, _ = parse_slayer_reading(text, _OSSIE_SQL)
        for column in tree.find_all(exp.Column) if tree is not None else []:
            if keyword_argument(column):
                continue
            (datasets if column.table else metrics).add((column.table or column.name).casefold())
    return datasets, metrics


def _unresolved(column: exp.Column, *, fields: Mapping[str, AbstractSet[str]],
                dataset_metrics: Mapping[str, AbstractSet[str]], metric_names: AbstractSet[str],
                gone_metrics: AbstractSet[str], document: str, data_source: str,
                bare_metrics: bool) -> tuple[str, str, str] | None:
    """``(key, spelling, why)`` when ``column`` names what is not there."""
    table, leaf = column.table.casefold(), column.name.casefold()
    if not table:
        if leaf in metric_names or (leaf not in gone_metrics and not bare_metrics):
            return None  # any other bare name is an unqualified field, which Ossie rejects as such
        return leaf, column.name, f"is not a model-scoped metric of datasource {data_source!r}"
    if table not in fields:
        return None if table == "source" else (
            f"{table}.{leaf}", column.table, f"is not a dataset of semantic model {document!r}")
    if isinstance(column.this, exp.Star):
        return None
    key = f"{table}.{leaf}"
    if _inside_agg(column):
        return None if leaf in dataset_metrics.get(table, set()) else (
            key, f"AGG({column.table}.{column.name})", f"{column.table!r} declares no metric {column.name!r}")
    if leaf in fields[table]:
        return None
    if leaf in dataset_metrics.get(table, set()):
        return key, f"{column.table}.{column.name}", f"is a dataset metric, evaluated as AGG({column.table}.{column.name})"
    return key, f"{column.table}.{column.name}", f"{column.table!r} declares no field {column.name!r}"


def unresolved_references(expression: Expression, *, fields: Mapping[str, AbstractSet[str]],
                          dataset_metrics: Mapping[str, AbstractSet[str]], metric_names: AbstractSet[str],
                          document: str, data_source: str, gone_metrics: AbstractSet[str] = frozenset(),
                          bare_metrics: bool = False) -> Unresolved:
    """The references of a model-scoped metric of ``document`` that its datasets (``fields`` and ``dataset_metrics``
    by dataset) and the datasource's ``metric_names`` do not resolve, every name case-folded; a bare name is a metric
    reference while it names a metric, is one of ``gone_metrics`` a change removes, or always under ``bare_metrics``
    (a metric held in ``SLAYER``). Never raises."""
    out: Unresolved = {}
    for text in _texts(expression):
        tree, _ = parse_slayer_reading(text, _OSSIE_SQL)
        if tree is None:
            continue
        stars = (c for c in tree.find_all(exp.Column) if isinstance(c.this, exp.Star) and c.table)
        for column in (*(c for c in columns(tree, _OSSIE_SQL) if not keyword_argument(c)), *stars):
            found = _unresolved(column, fields=fields, dataset_metrics=dataset_metrics, metric_names=metric_names,
                                gone_metrics=gone_metrics, document=document, data_source=data_source,
                                bare_metrics=bare_metrics)
            if found is not None:
                out.setdefault(found[0], (found[1], found[2]))
    return out


def document_names(datasets: Sequence[SlayerDataset]) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """``(fields, dataset metrics)`` of a document's ``datasets`` by dataset, case-folded."""
    return ({d.name.casefold(): {f.name.casefold() for f in d.fields} for d in datasets},
            {d.name.casefold(): {m.name.casefold() for m in d.metrics} for d in datasets})


def unresolved_metrics(direct: Mapping[str, Unresolved], *,
                       graph: Mapping[str, tuple[str, set[str]]]) -> dict[str, list[str]]:
    """Each model-scoped metric (case-folded) with ``direct`` unresolved references, or reading one through others
    (``graph``: folded name → spelling, reads): why, naming the chain for the latter."""
    out = {k: list(dict.fromkeys(chain_warning([s], why) for s, why in v.values())) for k, v in direct.items() if v}
    targets = {}
    for k, v in direct.items():
        if v and k in graph:
            spelling, why = v[min(v)]
            targets[k] = (f"{graph[k][0]} → {spelling}", why)
    for name, (_, reads) in graph.items():
        found = None if name in out else unevaluable_chain(reads - {name}, targets=targets, graph=dict(graph))
        if found is not None:
            out[name] = [chain_warning(*found)]
    return out


def visible_model_metrics(metrics: list[ModelScopedMetric], *, hidden_datasets: set[str]) -> list[ModelScopedMetric]:
    """``metrics`` without any that reads a hidden dataset or such a metric, transitively."""
    references = {m.name.casefold(): metric_references(m.expression) for m in metrics}
    hidden: set[str] = set()
    changed = True
    while changed:
        changed = False
        for name, (datasets, names) in references.items():
            if name not in hidden and (datasets & hidden_datasets or names & hidden):
                hidden.add(name)
                changed = True
    return [m for m in metrics if m.name.casefold() not in hidden]
