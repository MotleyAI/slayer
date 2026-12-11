"""The members of one dataset's GraphQL types: fields, saved metrics, and the functions under ``aggregate``."""

from __future__ import annotations

import logging
from typing import Literal

from pydantic import BaseModel

from slayer.core.enums import (
    BUILTIN_AGGREGATION_DESCRIPTIONS,
    LIST_AGGREGATIONS,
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
from slayer.core.graphql_names import ROW_COUNT, GraphQLNames, exposed_functions
from slayer.core.models import DatasetField, SlayerDataset, builtin_semantics
from slayer.core.syntax import (
    AggCall,
    Ref,
    TransformCall,
    canonical_metric_text,
    metric_text_at_path,
    parse_expr,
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

    @property
    def is_time(self) -> bool:
        return self.kind == "dimension" and self.data_type in TEMPORAL_DATATYPES

    @property
    def is_list(self) -> bool:
        return self.data_type is DataType.ARRAY

    def grain(self, name: str) -> Granularity | None:
        """The granularity of the time object's field ``name``."""
        return next((g for g in self.grains if str(g) == name), None)


def _grains(field: DatasetField, *, customs: list[CustomGranularity]) -> tuple[Granularity, ...]:
    """The granularities of a time field: the built-ins and custom ones whose base its type supports; a stamped
    field keeps those its buckets nest into, and none when its stamp is unknown."""
    if field.datatype not in TEMPORAL_DATATYPES:
        return ()
    date = field.datatype == DataType.DATE
    candidates: list[Granularity] = [TimeGranularity(g) for g in (_DATE_GRAINS if date else _TIME_GRAINS)]
    candidates.extend(c for c in customs if not (date and is_sub_day(c)))
    if field.granularity is None:
        return tuple(candidates)
    stamped = resolve_granularity(field.granularity, defined={granularity_key(c.name): c for c in customs})
    if stamped is None:
        return ()
    return tuple(g for g in candidates if nests_into(stamped, g))


def describe(*, label: str | None, description: str | None) -> str | None:
    """The GraphQL description of a member: its label, a blank line, then its description; either alone."""
    return "\n\n".join(text for text in (label, description) if text) or None


def _ref(name: str) -> str:
    return canonical_metric_text(Ref(name=name))


def _function_text(field: str, *, function: str) -> str:
    return canonical_metric_text(AggCall(source=Ref(name=field), agg=function))


def dimensions(dataset: SlayerDataset, *, granularities: list[CustomGranularity]) -> list[Member]:
    """Each non-hidden field, in dataset order; a time field offers ``granularities`` beside the built-ins."""
    return [
        Member(kind="dimension", name=f.name, expression=_ref(f.name), data_type=f.datatype,
               element_type=f.element_type, grains=_grains(f, customs=granularities),
               description=describe(label=f.label, description=f.description))
        for f in dataset.fields if not f.hidden
    ]


def _metric(*, name: str, expression: str, returned: dict[str, ReturnedType], description: str | None) -> Member:
    """A metric typed from the value the query returns for ``expression``; a ``Value`` when the query gives none."""
    found = returned.get(expression)
    return Member(kind="metric", name=name, expression=expression, description=description,
                  data_type=found.data_type if found else None, element_type=found.element_type if found else None)


def _needs_time(dataset: SlayerDataset, *, name: str, seen: frozenset[str] = frozenset()) -> bool:
    """Whether the saved metric ``name`` applies a time-ordered transform, itself or through a saved metric it
    reads."""
    metric = next((m for m in dataset.metrics if m.name == name), None)
    if metric is None or name in seen:
        return False
    for node in walk_parsed(parse_expr(metric.text)):
        if isinstance(node, TransformCall) and node.op in TIME_TRANSFORMS:
            return True
        if isinstance(node, Ref) and _needs_time(dataset, name=node.name, seen=seen | {name}):
            return True
    return False


def saved_metrics(dataset: SlayerDataset, *, returned: dict[str, ReturnedType]) -> list[Member]:
    """Each named saved metric, in dataset order; one that needs a time dimension says so last in its
    description."""
    out: list[Member] = []
    for m in dataset.metrics:
        if m.name is None:
            continue
        note = TIME_NOTE if _needs_time(dataset, name=m.name) else None
        description = "\n\n".join(t for t in (describe(label=m.label, description=m.description), note) if t)
        out.append(_metric(name=m.name, expression=_ref(m.name), returned=returned, description=description or None))
    return out


def row_count() -> Member:
    return Member(kind="metric", name=COUNT, expression="count(*)", data_type=DataType.INTEGER)


def functions(
    dataset: SlayerDataset, *, left_out: set[tuple[str, str]], returned: dict[str, ReturnedType],
) -> dict[str, list[Member]]:
    """Each function under ``aggregate``, a metric per exposed field taking it; built-ins by name, then custom."""
    fields: dict[str, DatasetField] = {f.name: f for f in dataset.fields}
    return {fn: [_function_member(fields[name], function=fn, returned=returned) for name in names]
            for fn, names in exposed_functions(dataset, left_out=left_out).items()}


def _function_member(field: DatasetField, *, function: str, returned: dict[str, ReturnedType]) -> Member:
    """One field under a function: a list function is a list of the field's type, any other is typed by the value
    its query returns."""
    description = describe(label=field.label, description=field.description)
    expression = _function_text(field.name, function=function)
    if function in LIST_AGGREGATIONS:
        return Member(kind="metric", name=field.name, expression=expression, data_type=DataType.ARRAY,
                      element_type=field.datatype, description=description)
    return _metric(name=field.name, expression=expression, returned=returned, description=description)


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
    engine: SlayerQueryEngine, *, dataset: SlayerDataset, expressions: list[str],
) -> dict[str, ReturnedType]:
    """The returned type of each of ``expressions`` over ``dataset``, planned together, else one by one; one that
    does not plan is left out and logged."""
    if not expressions:
        return {}
    try:
        return await _planned(engine, dataset=dataset, expressions=expressions)
    except Exception:  # one expression that does not plan sinks the batch; each is then typed alone
        found: dict[str, ReturnedType] = {}
        for expression in expressions:
            try:
                found.update(await _planned(engine, dataset=dataset, expressions=[expression]))
            except Exception as error:  # a member that does not plan is a ``Value``; the schema still builds
                logger.warning("GraphQL schema: metric %r of dataset %r, datasource %r has no returned type, so it "
                               "is a Value: %s", expression, dataset.name, dataset.data_source, error)
        return found


async def _planned(
    engine: SlayerQueryEngine, *, dataset: SlayerDataset, expressions: list[str],
) -> dict[str, ReturnedType]:
    metrics = [{"metric": metric_text_at_path(e, path=(dataset.name,)), "alias": f"m{i}"}
               for i, e in enumerate(expressions)]
    types = await engine.returned_column_types({"population": dataset.name, "metrics": metrics},
                                               data_source=dataset.data_source)
    return {e: ReturnedType(data_type=t[0], element_type=t[1]) for e, t in zip(expressions, types) if t is not None}


async def returned_types(
    engine: SlayerQueryEngine, *, datasets_by_datasource: dict[str, list[SlayerDataset]], names: GraphQLNames,
) -> ReturnedTypes:
    """The returned type of every exposed saved metric and function of every exposed dataset; reads no database."""
    out: ReturnedTypes = {}
    for datasource, by_name in names.datasets.items():
        for dataset in datasets_by_datasource[datasource]:
            if dataset.name not in by_name:
                continue
            left_out = names.left_out(datasource=datasource, dataset=dataset.name)
            metrics = [_ref(m.name) for m in dataset.metrics
                       if m.name is not None and ("metric", m.name) not in left_out]
            stands_for = _representatives(dataset, functions=exposed_functions(dataset, left_out=left_out))
            typed = await _types_of(engine, dataset=dataset, expressions=[*metrics, *dict.fromkeys(stands_for.values())])
            out.setdefault(datasource, {})[dataset.name] = {
                **{m: typed[m] for m in metrics if m in typed},
                **{call: typed[rep] for call, rep in stands_for.items() if rep in typed},
            }
    return out


def _representatives(dataset: SlayerDataset, *, functions: dict[str, list[str]]) -> dict[str, str]:
    """Each function call to type, with the call typed in its place: the first call of the same function over a
    field of the same declared type, since the planned type follows the declared type; a field with no declared
    type stands for itself."""
    declared = {f.name: (f.datatype, f.element_type) for f in dataset.fields if f.datatype is not None}
    first: dict[tuple[str, object], str] = {}
    out: dict[str, str] = {}
    for fn, fields in functions.items():
        if fn in LIST_AGGREGATIONS:
            continue
        for field in fields:
            call = _function_text(field, function=fn)
            key = (fn, declared.get(field, field))
            out[call] = first.setdefault(key, call)
    return out
