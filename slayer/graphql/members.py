"""The members of one dataset's GraphQL types: fields, saved metrics, and the functions under ``aggregate``."""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Mapping
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel

from slayer.core.aggregation_eligibility import AggregationParameter
from slayer.core.enums import (
    BUILTIN_AGGREGATION_DESCRIPTIONS,
    LIST_AGGREGATIONS,
    PERCENTILE_AGGREGATIONS,
    TEMPORAL_DATATYPES,
    TIME_TRANSFORMS,
    DataType,
    TimeGranularity,
)
from slayer.core.granularity import (
    CustomGranularity,
    Granularity,
    granularity_key,
    is_sub_day,
    nests_into,
    resolve_granularity,
)
from slayer.graphql.names import ROW_COUNT, GraphQLNames, OfferedFunction
from slayer.core.field_expression import portable_text
from slayer.core.models import DatasetField, SlayerDataset, builtin_semantics
from slayer.core.names import RESERVED_NAME_PREFIX
from slayer.core.query import extract_variable_refs, mode_a_texts
from slayer.core.syntax import (
    ORDER_BY_ARGUMENT,
    AggCall,
    Literal as SyntaxLiteral,
    Ref,
    TransformCall,
    call_keywords,
    canonical_metric_text,
    metric_text_at_path,
    parse_expr,
    variable_names,
    walk_parsed,
)
from slayer.engine.query_engine import SlayerQueryEngine

logger = logging.getLogger(__name__)
_DATE_GRAINS = ("day", "week", "week_sunday", "month", "quarter", "year")
_TIME_GRAINS = ("hour", "minute", "second", *_DATE_GRAINS)
COUNT = ROW_COUNT
TIME_NOTE = "Needs a time granularity selected beside it, such as a time field's month."


class ReturnedType(BaseModel, frozen=True):
    """The type of the value a query returns for one metric (its projection cast's), and a list's element type."""

    data_type: DataType
    element_type: DataType | None = None


# Each metric's returned type by datasource, dataset and canonical text; a metric with none is a ``Value``.
ReturnedTypes = dict[str, dict[str, dict[str, ReturnedType]]]


class Member(BaseModel):
    """One dimension or metric of a dataset: its GraphQL name, its canonical text relative to the dataset, and for a
    time dimension the granularities its time object offers."""

    kind: Literal["dimension", "metric"]
    name: str
    expression: str
    data_type: DataType | None = None
    element_type: DataType | None = None
    grains: tuple[Granularity, ...] = ()
    description: str | None = None
    #: The field's time role (``DatasetField.time_role``).
    time_role: bool = False

    @property
    def is_time(self) -> bool:
        return self.kind == "dimension" and self.time_role and self.data_type in TEMPORAL_DATATYPES

    @property
    def is_list(self) -> bool:
        return self.data_type is DataType.ARRAY

    def grain(self, name: str) -> Granularity | None:
        """The granularity of the time object's field ``name``."""
        return next((g for g in self.grains if str(g) == name), None)


def _grains(
    field: DatasetField, *, customs: list[CustomGranularity], defined: list[CustomGranularity],
) -> tuple[Granularity, ...]:
    """The granularities of a time field: the built-ins and the ``customs`` whose base its type supports; a stamped
    field keeps those its buckets nest into, and none when its stamp is not ``defined``."""
    if not field.axis_candidate:
        return ()
    date = field.datatype == DataType.DATE
    candidates: list[Granularity] = [TimeGranularity(g) for g in (_DATE_GRAINS if date else _TIME_GRAINS)]
    candidates.extend(c for c in customs if not (date and is_sub_day(c)))
    if field.granularity is None:
        return tuple(candidates)
    stamped = resolve_granularity(field.granularity, defined={granularity_key(c.name): c for c in defined})
    if stamped is None:
        return ()
    return tuple(g for g in candidates if nests_into(stamped, g))


def describe(*, label: str | None, description: str | None) -> str | None:
    """The GraphQL description of a member: its label, a blank line, then its description; either alone."""
    return "\n\n".join(text for text in (label, description) if text) or None


def _ref(name: str) -> str:
    return canonical_metric_text(Ref(name=name))


def function_text(field: str, *, function: str, arguments: tuple[tuple[str, Any], ...] = ()) -> str:
    """The call of ``function`` on ``field`` with ``arguments``, each a syntax node by parameter name."""
    return canonical_metric_text(AggCall(source=Ref(name=field), agg=function, kwargs=arguments))


def _stand_ins(function: str, *, offered: OfferedFunction) -> tuple[tuple[str, Any], ...]:
    """A value for each parameter of ``function`` that has no default, so that its call plans: ``0.5`` for a
    percentile's fraction, ``0`` for any other number, and the first field a field parameter takes."""
    out: list[tuple[str, Any]] = []
    for parameter in offered.parameters:
        if not parameter.required:
            continue
        if parameter.kind == "number":
            fraction = function in PERCENTILE_AGGREGATIONS
            out.append((parameter.name, SyntaxLiteral(value=Decimal("0.5") if fraction else Decimal(0))))
        else:
            out.append((parameter.name, Ref(name=offered.choices[parameter.name][0])))
    return tuple(out)


def dimensions(
    dataset: SlayerDataset, *, granularities: list[CustomGranularity], defined: list[CustomGranularity],
) -> list[Member]:
    """Each listed field, in dataset order; a time field offers ``granularities`` beside the built-ins, its stamp
    read from the ``defined`` ones."""
    return [
        Member(kind="dimension", name=f.name, expression=_ref(f.name), data_type=f.datatype,
               element_type=f.element_type, grains=_grains(f, customs=granularities, defined=defined),
               time_role=f.time_role,
               description=describe(label=f.label, description=f.description))
        for f in dataset.listed_fields
    ]


def _metric(*, name: str, expression: str, returned: dict[str, ReturnedType], description: str | None) -> Member:
    """A metric typed from the value the query returns for ``expression``; a ``Value`` when the query gives none."""
    found = returned.get(expression)
    return Member(kind="metric", name=name, expression=expression, description=description,
                  data_type=found.data_type if found else None, element_type=found.element_type if found else None)


def _needs_time(dataset: SlayerDataset, *, name: str, seen: frozenset[str] = frozenset()) -> bool:
    """Whether the saved metric ``name`` applies an ordered transform with no ``order_by=``, itself or through a
    saved metric it reads."""
    metric = next((m for m in dataset.metrics if m.name == name), None)
    if metric is None or name in seen:
        return False
    for node in walk_parsed(parse_expr(metric.text)):
        if isinstance(node, TransformCall) and node.op in TIME_TRANSFORMS and all(
                keyword != ORDER_BY_ARGUMENT for keyword, _ in call_keywords(node)):
            return True
        if isinstance(node, Ref) and _needs_time(dataset, name=node.name, seen=seen | {name}):
            return True
    return False


def saved_metrics(dataset: SlayerDataset, *, returned: dict[str, ReturnedType]) -> list[Member]:
    """Each named listed saved metric, in dataset order; one that needs a time dimension says so last in its
    description."""
    out: list[Member] = []
    for m in dataset.listed_metrics:
        if m.name is None:
            continue
        note = TIME_NOTE if _needs_time(dataset, name=m.name) else None
        description = "\n\n".join(t for t in (describe(label=m.label, description=m.description), note) if t)
        out.append(_metric(name=m.name, expression=_ref(m.name), returned=returned, description=description or None))
    return out


def row_count() -> Member:
    return Member(kind="metric", name=COUNT, expression="count(*)", data_type=DataType.INTEGER)


def functions(
    dataset: SlayerDataset, *, offered: dict[str, OfferedFunction], returned: dict[str, ReturnedType],
) -> dict[str, list[Member]]:
    """Each ``offered`` function under ``aggregate``, a metric per exposed field taking it."""
    fields: dict[str, DatasetField] = {f.name: f for f in dataset.fields}
    return {fn: [_function_member(fields[name], function=fn, returned=returned) for name in found.fields]
            for fn, found in offered.items()}


def _function_member(field: DatasetField, *, function: str, returned: dict[str, ReturnedType]) -> Member:
    """One field under a function: a list function is a list of the field's type, any other is typed by the value
    its query returns."""
    description = describe(label=field.label, description=field.description)
    expression = function_text(field.name, function=function)
    if function in LIST_AGGREGATIONS:
        return Member(kind="metric", name=field.name, expression=expression, data_type=DataType.ARRAY,
                      element_type=field.datatype, description=description)
    return _metric(name=field.name, expression=expression, returned=returned, description=description)


_PARAMETER_MEANINGS = {
    "p": "The fraction of the ordered values at or below the result, from 0 to 1.",
    "weight": "The field that weighs each value.",
    "other": "The second field of the pair.",
}


def parameter_description(dataset: SlayerDataset, *, function: str, parameter: AggregationParameter) -> str:
    """The description of one parameter: what a built-in's parameter is, and the default the dataset gives it."""
    definition = next((a for a in dataset.aggregations if a.name == function), None)
    builtin = function in BUILTIN_AGGREGATION_DESCRIPTIONS and builtin_semantics(definition)
    about = _PARAMETER_MEANINGS[parameter.name] if builtin else f"The parameter {parameter.name} of {function}."
    if parameter.default is None:
        return f"{about} The dataset sets no default, so a value is required."
    return f"{about} Without a value, the dataset's default applies: {parameter.default}."


def function_description(dataset: SlayerDataset, *, function: str) -> str | None:
    """The description of a function under ``aggregate``: the dataset's own, else the built-in one with the
    parameters the dataset binds."""
    definition = next((a for a in dataset.aggregations if a.name == function), None)
    if definition is not None and definition.description:
        return definition.description
    builtin = BUILTIN_AGGREGATION_DESCRIPTIONS.get(function)
    if builtin is None or definition is None or not builtin_semantics(definition) or not definition.params:
        return builtin
    bound = ", ".join(f"{p.name} to {p.sql}" for p in definition.params)
    return f"{builtin} This dataset sets {bound}."


async def _types_of(
    engine: SlayerQueryEngine, *, dataset: SlayerDataset, expressions: list[str], variables: dict[str, Any],
    time: dict[str, str] | None = None,
) -> dict[str, ReturnedType]:
    """The returned type of each of ``expressions`` over ``dataset`` with ``variables``, planned together, else one by
    one; one that does not plan is left out and logged. ``time`` is a time dimension planned beside them."""
    if not expressions:
        return {}
    try:
        return await _planned(engine, dataset=dataset, expressions=expressions, variables=variables, time=time)
    except Exception:  # one expression that does not plan sinks the batch; each is then typed alone
        found: dict[str, ReturnedType] = {}
        for expression in expressions:
            try:
                found.update(await _planned(engine, dataset=dataset, expressions=[expression], variables=variables,
                                            time=time))
            except Exception as error:  # a member that does not plan is a ``Value``; the schema still builds
                logger.warning("GraphQL schema: metric %r of dataset %r, datasource %r has no returned type, so it "
                               "is a Value: %s", expression, dataset.name, dataset.data_source, error)
        return found


async def _planned(
    engine: SlayerQueryEngine, *, dataset: SlayerDataset, expressions: list[str], variables: dict[str, Any],
    time: dict[str, str] | None,
) -> dict[str, ReturnedType]:
    metrics = [{"metric": metric_text_at_path(e, path=(dataset.name,)), "alias": f"m{i}"}
               for i, e in enumerate(expressions)]
    query: dict[str, Any] = {"population": dataset.name, "metrics": metrics}
    if time is not None:
        query["time_dimensions"] = [time]
    if variables:
        query["variables"] = variables
    types = (await engine.returned_column_types(query, data_source=dataset.data_source))[-len(expressions):]
    return {e: ReturnedType(data_type=t[0], element_type=t[1]) for e, t in zip(expressions, types) if t is not None}


def _default_time(dataset: SlayerDataset) -> dict[str, str] | None:
    """The dataset's default time dimension at its stamped granularity, else by month; ``None`` without one."""
    name = dataset.default_time_dimension
    field = next((f for f in dataset.fields if f.name == name), None)
    if name is None or field is None:
        return None
    return {"field": metric_text_at_path(_ref(name), path=(dataset.name,)), "granularity": field.granularity or "month"}


class TypeCache:
    """The returned types of each dataset, kept by what typing reads: the dataset, the datasets related to it and
    its datasource's database type."""

    def __init__(self) -> None:
        self._kept: dict[tuple[str, ...], dict[str, ReturnedType]] = {}
        self._used: set[tuple[str, ...]] = set()

    def get(self, key: tuple[str, ...]) -> dict[str, ReturnedType] | None:
        found = self._kept.get(key)
        if found is not None:
            self._used.add(key)
        return found

    def put(self, key: tuple[str, ...], typed: dict[str, ReturnedType]) -> None:
        self._kept[key] = typed
        self._used.add(key)

    def prune(self) -> None:
        """Forget every dataset's types not used since the last prune."""
        self._kept = {k: v for k, v in self._kept.items() if k in self._used}
        self._used = set()


def _component(start: str, *, links: dict[str, set[str]]) -> set[str]:
    """The names reachable from ``start`` over ``links``, itself included."""
    seen, frontier = {start}, [start]
    while frontier:
        for linked in links[frontier.pop()] - seen:
            seen.add(linked)
            frontier.append(linked)
    return seen


def _components(datasets: list[SlayerDataset]) -> dict[str, frozenset[str]]:
    """Each dataset's connected datasets through relationships either way, itself included."""
    by_name = {d.name: d for d in datasets}
    links: dict[str, set[str]] = {name: set() for name in by_name}
    for d in datasets:
        for r in d.relationships:
            if r.to in by_name:
                links[d.name].add(r.to)
                links[r.to].add(d.name)
    out: dict[str, frozenset[str]] = {}
    for name in by_name:
        if name not in out:
            seen = frozenset(_component(name, links=links))
            out.update(dict.fromkeys(seen, seen))
    return out


def _component_digests(datasets: list[SlayerDataset]) -> dict[str, str]:
    """Each dataset's digest of the content of its connected datasets, itself included."""
    by_name = {d.name: d for d in datasets}
    out: dict[str, str] = {}
    for name, seen in _components(datasets).items():
        if name in out:
            continue
        digest = hashlib.sha256()
        for linked in sorted(seen):
            digest.update(by_name[linked].model_dump_json().encode())
            digest.update(b"\0")
        out.update(dict.fromkeys(seen, digest.hexdigest()))
    return out


def _undefaulted(dataset: SlayerDataset) -> set[str]:
    """The query variables ``dataset`` reads outside a ``{? ?}`` block and gives no default, ``__slayer_`` ones
    left out."""
    read = {name for _, text in mode_a_texts(dataset) for name in extract_variable_refs(text)[0]}
    portable = (portable_text(f.expression) for f in dataset.fields)
    read.update(name for text in [*portable, *(m.text for m in dataset.metrics)] if text
                for name in variable_names(text))
    return {n for n in read - set(dataset.query_variables) if not n.startswith(RESERVED_NAME_PREFIX)}


def _typing_variables(datasets: list[SlayerDataset]) -> dict[str, dict[str, Any]]:
    """Each dataset's stand-in for each variable a connected dataset reads with no default: its own default, else
    ``0``; only typing queries carry them."""
    by_name = {d.name: d for d in datasets}
    needed = {d.name: _undefaulted(d) for d in datasets}
    out: dict[str, dict[str, Any]] = {}
    for name, seen in _components(datasets).items():
        own = by_name[name].query_variables
        out[name] = {v: own.get(v, 0) for v in sorted(set().union(*(needed[d] for d in seen)))}
    return out


async def _dataset_types(
    engine: SlayerQueryEngine, *, dataset: SlayerDataset, metrics: list[str], calls: list[str],
    variables: dict[str, Any],
) -> dict[str, ReturnedType]:
    """The types of ``metrics`` and ``calls`` with ``variables``; metrics that need a time dimension are planned
    apart, with the default one, and are a ``Value`` without it."""
    timed = [m for m in metrics if _needs_time(dataset, name=m)]
    plain = [_ref(m) for m in metrics if m not in timed]
    typed = await _types_of(engine, dataset=dataset, expressions=[*plain, *calls], variables=variables)
    if timed:
        time = _default_time(dataset)
        if time is None:
            logger.warning("GraphQL schema: metrics %s of dataset %r, datasource %r need a time dimension and the "
                           "dataset has no default one, so they are a Value", ", ".join(map(repr, timed)), dataset.name,
                           dataset.data_source)
        else:
            typed.update(await _types_of(engine, dataset=dataset, expressions=[_ref(m) for m in timed],
                                         variables=variables, time=time))
    return typed


async def returned_types(
    engine: SlayerQueryEngine, *, datasets_by_datasource: dict[str, list[SlayerDataset]], names: GraphQLNames,
    database_types: Mapping[str, str | None], kept: TypeCache,
) -> ReturnedTypes:
    """The returned type of every exposed saved metric and function of every exposed dataset; reads no database.
    A dataset whose inputs ``kept`` holds is not planned again."""
    out: ReturnedTypes = {}
    for datasource, by_name in names.datasets.items():
        components = _component_digests(datasets_by_datasource[datasource])
        stand_ins = _typing_variables(datasets_by_datasource[datasource])
        for dataset in datasets_by_datasource[datasource]:
            if dataset.name not in by_name:
                continue
            left_out = names.left_out(datasource=datasource, dataset=dataset.name)
            metrics = [m.name for m in dataset.listed_metrics if m.name is not None and ("metric", m.name) not in left_out]
            stands_for = _representatives(dataset, functions=names.offered(datasource=datasource, dataset=dataset.name))
            calls = list(dict.fromkeys(stands_for.values()))
            key = (database_types.get(datasource) or "", dataset.name, *metrics, "|", *calls, "|",
                   components[dataset.name])
            typed = kept.get(key)
            if typed is None:
                typed = await _dataset_types(engine, dataset=dataset, metrics=metrics, calls=calls,
                                             variables=stand_ins[dataset.name])
                kept.put(key, typed)
            out.setdefault(datasource, {})[dataset.name] = {
                **{_ref(m): typed[_ref(m)] for m in metrics if _ref(m) in typed},
                **{call: typed[rep] for call, rep in stands_for.items() if rep in typed},
            }
    return out


def _representatives(dataset: SlayerDataset, *, functions: dict[str, OfferedFunction]) -> dict[str, str]:
    """Each function call to type, with the call typed in its place: the first call of the same function over a
    field of the same declared type, since the planned type follows the declared type; a field with no declared
    type, or that cannot run, stands for itself. The call typed gives each parameter without a default a stand-in
    value, which no request's query ever holds."""
    declared = {f.name: (f.datatype, f.element_type) for f in dataset.fields
                if f.datatype is not None and f.load_warning is None}
    first: dict[tuple[str, object], str] = {}
    out: dict[str, str] = {}
    for fn, offered in functions.items():
        if fn in LIST_AGGREGATIONS:
            continue
        arguments = _stand_ins(fn, offered=offered)
        for field in offered.fields:
            key = (fn, declared.get(field, field))
            out[function_text(field, function=fn)] = first.setdefault(
                key, function_text(field, function=fn, arguments=arguments))
    return out
