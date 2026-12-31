"""Variable substitution — ``{var}`` placeholder handling for the pipeline.

- :func:`merge_query_variables` collapses the four variable layers into the
  effective dict (runtime > stage > outer > model_defaults).
- :func:`apply_variables_to_query` binds ``{var}`` as literals into a query's
  filters, metric expressions, computed- and time-dimension expressions,
  order expressions and join conditions, and substitutes its ``date_range`` bounds.
- :func:`substitute_dataset_sql_surfaces` binds a dataset's four Mode-A
  surfaces (as literals, by the caller's dialect binder) and its saved metric expressions;
  :func:`bind_extension_metrics` binds a query's extension metrics.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any, Dict, List, Optional, Tuple

from slayer.core.date_only import date_comparisons
from slayer.core.errors import VariableError
from slayer.core.field_expression import token
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.names import match_name
from slayer.core.syntax import bind_variables, has_bindings, variable_names
from slayer.core.time_points import is_date_only
from slayer.core.query import (
    JoinedRelation,
    OrderItem,
    QueryDimension,
    QueryMetric,
    ReplacedName,
    SlayerQuery,
    TimeDimension,
    _contains_block_delimiter,
    binds_anything,
    coerce_declared_list_variables,
    declares_variables,
    extract_placeholder_names,
    extract_variable_refs,
    list_valued_variable_names,
    map_filter,
)


def merge_query_variables(
    *,
    runtime: Optional[Dict[str, Any]],
    stage: Optional[Dict[str, Any]],
    outer: Optional[Dict[str, Any]],
    dataset_defaults: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Collapse the four variable layers into the effective dict.

    Precedence (highest wins): runtime > stage > outer > model_defaults.
    ``None`` and empty-dict layers are identities.
    """
    return {
        **(dataset_defaults or {}),
        **(outer or {}),
        **(stage or {}),
        **(runtime or {}),
    }


def _substituted_metric(m: QueryMetric, variables: Dict[str, Any], *, statement: bool) -> QueryMetric:
    if not has_bindings(m.metric):
        return m
    return m.substituted(bind_variables(m.metric, variables, statement=statement), variables=variables)


def _substituted_replaced(entry: QueryDimension | TimeDimension, variables: Dict[str, Any], *,
                          statement: bool) -> Tuple[ReplacedName, ...]:
    """The names a step before binding replaced in ``entry``, each read as its substituted text."""
    return tuple(r.model_copy(update={"text": bind_variables(r.text, variables, statement=statement)})
                 for r in entry.replaced)


def _substituted_dimension(d: QueryDimension, variables: Dict[str, Any], *, statement: bool) -> QueryDimension:
    text = bind_variables(d.field, variables, statement=statement)
    if text == d.field:
        return d
    bound = d.model_copy(update={"field": text})
    bound._template = d.template
    bound._replaced = _substituted_replaced(d, variables, statement=statement)
    return bound


def _substituted_order(o: OrderItem, variables: Dict[str, Any], *, statement: bool) -> OrderItem:
    if not o.raw_expression:
        return o
    text = bind_variables(o.raw_expression, variables, statement=statement)
    return o if text == o.raw_expression else o.model_copy(update={"raw_expression": text})


_BOUND_VARIABLE_RE = re.compile(r"\{([A-Za-z_]\w*)\}", re.ASCII)


def _date_range_bound(text: str, variables: Dict[str, Any]) -> str:
    """A ``date_range`` bound with each ``{name}`` replaced by its value's text (a string or a whole number);
    the result is then checked as a time point."""
    def _value(match: "re.Match[str]") -> str:
        name = match.group(1)
        if name not in variables:
            raise ValueError(
                f"Undefined variable '{name}' in date_range bound {text!r}. Available variables: {sorted(variables)}"
            )
        value = variables[name]
        if isinstance(value, bool) or not isinstance(value, (str, int)):
            raise ValueError(f"Variable '{name}' in a date_range bound must be a string or an integer year.")
        return str(value)

    return _BOUND_VARIABLE_RE.sub(_value, text)


def _substituted_time_dimension(td: TimeDimension, variables: Dict[str, Any], *, statement: bool) -> TimeDimension:
    dimension = bind_variables(td.field, variables, statement=statement)
    bounds = td.date_range and [None if b is None else _date_range_bound(b, variables) for b in td.date_range]
    if dimension == td.field and bounds == td.date_range:
        return td
    # Revalidated so a substituted bound is shape-checked like a literal one.
    bound = TimeDimension.model_validate({
        "field": dimension, "granularity": td.granularity, "date_range": bounds, "alias": td.alias,
        "label": td.label,
    })
    bound._template = td.template
    bound._written = td._written
    bound._fill = td.fill
    bound._replaced = _substituted_replaced(td, variables, statement=statement)
    return bound


def apply_variables_to_query(
    *,
    query: SlayerQuery,
    variables: Optional[Dict[str, Any]] = None,
) -> SlayerQuery:
    """A fresh copy of ``query`` with ``{var}`` substituted on every Mode-B surface.

    Changed metrics and computed dimensions keep their template in ``_template``;
    the query is rebuilt so construction validators re-run on the substituted text.
    """
    effective: Dict[str, Any] = dict(variables or {})
    statement = query.statement_values
    date_variables = _date_variables(query, effective)
    changed: Dict[str, Any] = {}
    if query.filters is not None:
        changed["filters"] = map_filter(query.filters, lambda f: bind_variables(f, effective, statement=statement))
    if isinstance(query.population, JoinedRelation) and query.population.conditions():
        changed["population"] = query.population.with_conditions(
            lambda on: bind_variables(on, effective, statement=statement))
    surfaces = (
        ("metrics", lambda m: _substituted_metric(m, effective, statement=statement)),
        ("dimensions", lambda d: _substituted_dimension(d, effective, statement=statement)),
        ("order", lambda o: _substituted_order(o, effective, statement=statement)),
        ("time_dimensions", lambda td: _substituted_time_dimension(td, effective, statement=statement)),
    )
    for field, substitute in surfaces:
        entries = getattr(query, field)
        if entries:
            new = [substitute(e) for e in entries]
            if any(n is not o for n, o in zip(new, entries)):
                changed[field] = new
    if not changed:
        return _with_date_variables(_carrying(query.model_copy(), effective), date_variables)
    # ``name`` may already be a minted stage identity the user-name validator refuses.
    data = {f: getattr(query, f) for f in query.model_fields_set | {"version"} if f != "name"}
    rebuilt = SlayerQuery.model_validate(data | changed)
    # It keeps the private state (row filters, deprecated inputs, …) the unchanged path's copy keeps.
    object.__setattr__(rebuilt, "__pydantic_private__", dict(query.__pydantic_private__ or {}))
    rebuilt = rebuilt.model_copy(update={"name": query.name}) if "name" in query.model_fields_set else rebuilt
    return _with_date_variables(_carrying(rebuilt, effective), date_variables)


def _with_date_variables(query: SlayerQuery, date_variables: DateVariables) -> SlayerQuery:
    query._date_variables = date_variables
    return query


def _texts(query: SlayerQuery) -> List[str]:
    return [
        *query.filter_conditions, *(m.metric for m in query.metrics or []),
        *(d.field for d in query.dimensions or []),
        *(o.raw_expression for o in query.order or [] if o.raw_expression),
        *(query.population.conditions() if isinstance(query.population, JoinedRelation) else []),
    ]


def _carrying(query: SlayerQuery, variables: Dict[str, Any]) -> SlayerQuery:
    """``query`` carrying ``variables`` when a whole-``IN`` placeholder stays unwritten in it."""
    if any(variable_names(t) for t in _texts(query)):
        query._bound_variables = variables
    return query


#: Stand-in dates, one of which marks a variable's comparisons (the first the text and the values do not hold).
_SENTINELS = ("0001-01-01", "0001-01-02", "0001-01-03")


#: ``(operand field path as spelled, operand-left op, date, literal on the left)`` → the variables binding it there.
DateVariables = Dict[Tuple[Tuple[str, ...], str, str, bool], Tuple[str, ...]]


def _date_variables(query: SlayerQuery, variables: Dict[str, Any]) -> DateVariables:
    """Each changed comparison a date-only variable binds, mapped to every variable binding it; a qualifier naming the
    query's source dataset is dropped."""
    dated = {n: v.strip() for n, v in variables.items() if isinstance(v, str) and is_date_only(v)}
    roots = [query.population] if isinstance(query.population, str) else []
    texts = [*((t, None) for t in _texts(query)),
             *((m.text, e.dataset) for e in query.extensions or [] for m in e.metrics or [])]
    out: DateVariables = {}
    for text, owner in texts:
        for name in (n for n in variable_names(text) if n in dated):
            for parts, op, literal_left in _variable_slots(text, name=name, variables=variables,
                                                           statement=query.statement_values):
                key = (_from_root(parts, owner=owner, roots=roots), op, dated[name], literal_left)
                out[key] = tuple(sorted({*out.get(key, ()), name}))
    return out


def _from_root(parts: Tuple[str, ...], *, owner: Optional[str], roots: List[str]) -> Tuple[str, ...]:
    """``parts`` as a path from the query's source dataset: an extension's own qualifier replaced by its owner, a
    qualifier naming the source dataset dropped."""
    if owner is not None:
        own = len(parts) > 1 and match_name(name=parts[0], declared=[owner], quoted=False) is not None
        parts = (owner, *(parts[1:] if own else parts))
    rooted = len(parts) > 1 and match_name(name=parts[0], declared=roots, quoted=False) is not None
    return parts[1:] if rooted else parts


def _variable_slots(
    text: str, *, name: str, variables: Dict[str, Any], statement: bool = False,
) -> List[Tuple[Tuple[str, ...], str, bool]]:
    """``(operand field parts, operand-left op, literal on the left)`` per changed comparison of ``text`` with
    ``'{name}'``."""
    taken = {*(str(v).strip() for v in variables.values())}
    marker = next((s for s in _SENTINELS if s not in text and s not in taken), None)
    if marker is None:
        return []
    try:
        bound = bind_variables(text, {**variables, name: marker}, statement=statement)
    except ValueError:
        return []
    return [(parts, op, left) for parts, op, date, left in date_comparisons(bound) if date == marker and parts]


def _mode_a_surfaces(dataset: SlayerDataset) -> list:
    fields = [t for c in dataset.fields for t in (*c.native_texts, c.definition_sql if c.resolved else None, c.filter)]
    return [dataset.source_query(), *(dataset.filters or []), *fields]


def _metric_needs_pass(metric: DatasetMetric) -> bool:
    return has_bindings(metric.text)


def dataset_needs_substitution_pass(dataset: SlayerDataset) -> bool:
    """True if substitution must run with no variables (a Mode-A ``{? ?}`` block, declared
    variables, or any ``{...}`` token in a saved metric expression)."""
    return (
        any(s and _contains_block_delimiter(s) for s in _mode_a_surfaces(dataset))
        or declares_variables(dataset)
        or any(_metric_needs_pass(m) for m in dataset.metrics)
    )


def metric_placeholder_names(metric: DatasetMetric) -> set:
    """Every ``{var}`` a saved metric's expression reads, bound or not."""
    return set(variable_names(metric.template))


def dataset_placeholder_names(dataset: SlayerDataset, *, metrics: bool = True) -> set:
    """Every ``{var}`` a dataset's Mode-A surfaces read, and with ``metrics`` its saved metric expressions."""
    out: set = {name for m in dataset.metrics for name in metric_placeholder_names(m)} if metrics else set()
    for text in _mode_a_surfaces(dataset):
        if text:
            bare, blocked = extract_variable_refs(text)
            out |= bare | blocked
    return out


#: Binds one Mode-A text: ``bind(text, variables, field=...)``.
ModeABind = Callable[..., str]


def substitute_dataset_sql_surfaces(
    *, dataset: SlayerDataset, variables: Dict[str, Any], bind_mode_a: ModeABind, strict_mode_b: bool = True,
    runs: Optional[str] = None,
) -> SlayerDataset:
    """Copy of ``dataset`` with ``{var}`` bound as literals into its Mode-A surfaces by ``bind_mode_a`` and, when
    needed, into its Mode-B texts (portable field expressions, saved metrics). A Mode-A surface or a saved metric
    lacking a value keeps its template and carries the error (``binding_error``: the dataset's for
    ``sql``/``filters``, else the field's or metric's; a dialect entry's only when its dialect is ``runs``, or ``runs``
    is ``None``); a portable field expression lacking one raises, or without ``strict_mode_b`` stays unbound."""
    mode_b = bool(variables) or dataset_needs_substitution_pass(dataset)
    if not mode_b and not any(s and binds_anything(s) for s in _mode_a_surfaces(dataset)):
        return dataset
    variables = coerce_declared_list_variables(
        variables, list_valued=list_valued_variable_names(dataset)
    )

    def bind(text: str, field: str) -> str:
        return bind_mode_a(text, variables, field=field)

    def portable(text: Optional[str]) -> Optional[str]:
        return _mode_b_bound(text, variables, strict=strict_mode_b) if mode_b else text

    update: Dict[str, Any] = {"fields": _substituted_fields(dataset.fields, bind, portable, runs=runs)}
    rows = _Binder(bind=bind)
    if (query := dataset.source_query()) is not None:
        update["source"] = rows(query, f"Dataset {dataset.name!r} source")
    if dataset.filters:
        update["filters"] = [rows(f, f"Dataset {dataset.name!r} filters[{i}]") for i, f in enumerate(dataset.filters)]
    if dataset.metrics and mode_b:
        update["metrics"] = _substituted_metrics(dataset.metrics, variables)
    return dataset.model_copy(update=update).with_binding_error(rows.error)


def _mode_b_bound(text: Optional[str], variables: Dict[str, Any], *, strict: bool) -> Optional[str]:
    """``text`` bound as Mode B; lacking a value it raises, or without ``strict`` stays unbound."""
    if not text or not has_bindings(text):
        return text
    try:
        return bind_variables(text, variables)
    except VariableError:
        if strict:
            raise
        return text


class _Binder:
    """Binds Mode-A texts, keeping each that lacks a value as its template and its first error in ``error``."""

    def __init__(self, *, bind: Callable[[str, str], str]) -> None:
        self.bind = bind
        self.error: Optional[VariableError] = None

    def __call__(self, text: str, field: str) -> str:
        try:
            return self.bind(text, field)
        except VariableError as exc:
            self.error = self.error or exc
            return text


def _substituted_expression(
    col: DatasetField, sub: _Binder, portable: Callable[[Optional[str]], Optional[str]], *, runs: Optional[str],
) -> Any:
    """``col``'s expression with portable text bound by ``portable`` and each dialect entry as native SQL; only the
    entry ``runs`` reads records its error in ``sub``."""
    expression = col.expression
    label = f"Field {col.name!r} expression"
    if isinstance(expression, str):
        return portable(expression)
    if expression is None:
        return None
    entries = [e.model_copy(update={"expression": (sub if runs is None or token(e.dialect) == token(runs)
                                                   else _Binder(bind=sub.bind))(e.expression, label)})
               for e in expression.nonportable_dialects or []]
    return expression.model_copy(update={"sql": portable(expression.sql),
                                         "nonportable_dialects": entries or expression.nonportable_dialects})


def _substituted_fields(
    fields: List[DatasetField], bind: Callable[[str, str], str], portable: Callable[[Optional[str]], Optional[str]],
    *, runs: Optional[str],
) -> List[DatasetField]:
    out = []
    for col in fields:
        sub = _Binder(bind=bind)
        updates: Dict[str, Any] = {"expression": _substituted_expression(col, sub, portable, runs=runs)}
        if col.sql is not None:
            updates["sql"] = sub(col.sql, f"Field {col.name!r} sql")
        if col.filter is not None:
            updates["filter"] = sub(col.filter, f"Field {col.name!r} filter")
        copy = col.model_copy(update=updates)
        native = col.definition_sql if col.resolved else None
        if native is not None:
            copy = copy.with_native(sub(native, f"Field {col.name!r} expression"), windowed=col.windowed,
                                    states_nulls=col.states_nulls)
        out.append(copy.with_binding_error(sub.error))
    return out


def _substituted_metric_entry(metric: DatasetMetric, variables: Dict[str, Any], *,
                              statement: bool = False) -> DatasetMetric:
    """``metric`` bound on its own; on a missing value its template, carrying the error for a read to raise."""
    if not _metric_needs_pass(metric):
        return metric
    try:
        return metric.substituted(bind_variables(metric.text, variables, statement=statement), variables=variables)
    except VariableError as exc:
        return metric.unbound(exc)


def _substituted_metrics(metrics: List[DatasetMetric], variables: Dict[str, Any], *,
                         statement: bool = False) -> List[DatasetMetric]:
    return [_substituted_metric_entry(m, variables, statement=statement) for m in metrics]


def bind_dataset_metrics(dataset: SlayerDataset, *, variables: Dict[str, Any]) -> SlayerDataset:
    """Copy of ``dataset`` with only its saved metric expressions bound, each on its own."""
    if not any(_metric_needs_pass(m) for m in dataset.metrics):
        return dataset
    variables = coerce_declared_list_variables(variables, list_valued=list_valued_variable_names(dataset))
    return dataset.model_copy(update={"metrics": _substituted_metrics(dataset.metrics, variables)})


def bind_extension_metrics(*, query: SlayerQuery, variables: Dict[str, Any]) -> SlayerQuery:
    """``query`` with ``{var}`` bound into its extensions' metrics."""
    if not any(e.metrics for e in query.extensions or []):
        return query
    extensions = [
        e.model_copy(update={"metrics": _substituted_metrics(e.metrics, variables, statement=query.statement_values)})
        if e.metrics else e
        for e in query.extensions or []
    ]
    return query.model_copy(update={"extensions": extensions})


__all__ = [
    "apply_variables_to_query",
    "dataset_needs_substitution_pass",
    "dataset_placeholder_names",
    "metric_placeholder_names",
    "bind_dataset_metrics",
    "bind_extension_metrics",
    "substitute_dataset_sql_surfaces",
    "extract_placeholder_names",
    "merge_query_variables",
]
