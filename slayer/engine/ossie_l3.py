"""The strict Ossie Layer 3 binding (a native query under ``conformance="ossie"``, ``wide_table_semantics.md``):
Ossie's query shape, its §8 errors in their order, and its result bindings over native evaluation of every query it
admits."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Tuple

from pydantic import BaseModel, InstanceOf, ConfigDict

from slayer.core.enums import DataType, ResultBinding, TypeKind
from slayer.core.errors import (
    OssieErrorCode, OssieQueryError, PopulationErrorReason, PopulationInferenceError, QueryTypeError,
)
from slayer.core.models import SlayerDataset, is_key_set_unique
from slayer.core.names import (
    is_regular_name, match_name, name_taken, normalized_identifier, qualified_reference, quoted_segment, spelled_name,
)
from slayer.core.ossie_conformance import FilterReading, LiteralComparison, is_iso_temporal, read_filter
from slayer.core.ossie_steps import ossie_step_directions
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery, deprecated_inputs_of, query_stages
from slayer.core.semantic_model import MetricProblem, ModelScopedMetric
from slayer.core.syntax import DottedRef, Ref, bind_variables, parse_expr
from slayer.engine.population.inference import query_datasource
from slayer.engine.response_meta import FieldMetadata, ResponseAttributes, ResultColumn
from slayer.storage.model_scope import ModelScopedStorage

if TYPE_CHECKING:
    from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

__all__ = ["execute_strict"]

Code = OssieErrorCode
_PARTS = ("dimensions", "metrics", "filters")
_TEMPORAL = (TypeKind.DATE, TypeKind.TIMESTAMP)
_LAYER_2 = "write the query in SLayer's own language (conformance='slayer'), which answers it with warnings"
#: A native column's positional alias.
_ALIAS = "ossie_column_"


def _invalid(why: str) -> OssieQueryError:
    return OssieQueryError(code=Code.E_INVALID_QUERY, summary=why)


# --------------------------------------------------------------------------- #
# Rows 1 and 2: the query as submitted
# --------------------------------------------------------------------------- #
class _Entry(BaseModel):
    """A dimension or metric entry: its reference as written and parsed, and its alias without quotes."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    written: str
    reference: Any
    alias_name: Optional[str] = None
    alias_quoted: bool = False


class _Query(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    dimensions: List[_Entry]
    metrics: List[_Entry]
    #: The one entry of ``filters``, when the query has one.
    filter: Optional[str] = None
    reading: FilterReading = FilterReading()


def _alias(value: Any) -> Tuple[str, bool]:
    """An alias's name without its quotes and whether it is quoted; raises unless it is one Layer 1 identifier."""
    if isinstance(value, str) and is_regular_name(value):
        return value, False
    if isinstance(value, str) and (inner := quoted_segment(value)) is not None:
        return inner, True
    raise _invalid(f"the alias {value!r} is not an identifier; write a regular identifier or a double-quoted one")


def _reference(value: Any) -> Any:
    if isinstance(value, str):
        try:
            node = parse_expr(value)
        except ValueError:
            node = None
        if isinstance(node, (Ref, DottedRef)) and not node.evaluated:
            return node
    raise _invalid(f"{value!r} is not a reference; an entry names a field or metric as dataset.name or a bare metric")


def _entries(value: Any, *, part: str, key: str) -> List[_Entry]:
    if not isinstance(value, list):
        raise _invalid(f"{part} is a list of entries")
    out = []
    for item in value:
        if isinstance(item, str):
            out.append(_Entry(written=item, reference=_reference(item)))
            continue
        if not isinstance(item, dict) or key not in item or set(item) - {key, "alias"}:
            raise _invalid(f"a {part} entry is a reference string or an object with {key!r} and an optional 'alias'")
        name, quoted = _alias(item["alias"]) if "alias" in item else (None, False)
        out.append(_Entry(written=item[key] if isinstance(item[key], str) else repr(item[key]),
                          reference=_reference(item[key]), alias_name=name, alias_quoted=quoted))
    return out


def _filters(value: Any, *, variables: Mapping[str, Any]) -> List[Tuple[str, FilterReading]]:
    """Each entry of ``filters`` with its reading; every entry is judged (row 1)."""
    if not isinstance(value, list):
        raise _invalid("filters is a list of expression strings")
    out = []
    for text in value:
        if not isinstance(text, str):
            raise _invalid(f"the filters entry {text!r} is not an expression string")
        reading = read_filter(_bound(text, variables), variables=variables)
        if reading.problem is not None:
            raise _invalid(reading.problem)
        out.append((text, reading))
    return out


def _shape(raw: Any, *, variables: Mapping[str, Any]) -> _Query:
    """Rows 1 and 2 on the query as submitted, before any conversion."""
    if not isinstance(raw, dict):
        raise _invalid("a query is one object with the parts dimensions, metrics and filters")
    unknown = [k for k in raw if k not in _PARTS]
    if unknown:
        raise _invalid(f"{unknown[0]!r} is not a part of an Ossie query (dimensions, metrics, filters)")
    nulls = [k for k, v in raw.items() if v is None]
    if nulls:
        raise _invalid(f"the part {nulls[0]!r} is null")
    query = _Query(dimensions=_entries(raw.get("dimensions", []), part="dimensions", key="field"),
                   metrics=_entries(raw.get("metrics", []), part="metrics", key="metric"))
    filters = _filters(raw.get("filters", []), variables=variables)
    if len(filters) > 1:
        raise OssieQueryError(code=Code.E_DEFERRED_MULTIPLE_FILTERS,
                              summary=f"the query has {len(filters)} filters; Ossie defers "
                              "a query with more than one", suggestion="combine the conditions into one filter with "
                              "AND, or " + _LAYER_2)
    if filters:
        query.filter, query.reading = filters[0]
    return query


def _bound(text: str, variables: Mapping[str, Any]) -> str:
    if not variables:
        return text
    try:
        return bind_variables(text, variables)
    except ValueError:
        return text


def _query_parts(query: SlayerQuery, *, stored: bool) -> Dict[str, Any]:
    """The parts a query object sets (a stored stage: those off their default, bookkeeping stripped), in the JSON
    binding's shape."""
    names = _set_fields(query, stored=stored) - {"version"}
    if stored:
        names -= _stored_bookkeeping(query)
    elif deprecated_inputs_of([query]):
        raise _invalid("the query uses a SLayer input form that is not part of an Ossie query")
    return {name: _part_value(query, name, stored=stored) for name in sorted(names)}


_ENTRY_KEYS = {"dimensions": "field", "metrics": "metric"}


def _stored_bookkeeping(query: SlayerQuery) -> set[str]:
    out = {"name"}
    if query.population_inferred:
        out |= {"population", "population_inferred"}
    if not query.variables:
        out.add("variables")
    return out


def _part_value(query: SlayerQuery, name: str, *, stored: bool) -> Any:
    if name == "filters":
        return query.filter_conditions
    value = getattr(query, name)
    if value is None:
        return None
    if name in _ENTRY_KEYS:
        return [_entry_parts(e, key=_ENTRY_KEYS[name], stored=stored) for e in value]
    return value


def _set_fields(model: BaseModel, *, stored: bool) -> set[str]:
    if not stored:
        return set(model.model_fields_set)
    return {n for n, f in type(model).model_fields.items()
            if getattr(model, n) != f.get_default(call_default_factory=True)}


def _entry_parts(entry: QueryDimension | QueryMetric, *, key: str, stored: bool) -> Any:
    names = _set_fields(entry, stored=stored) | {key}
    if names == {key}:
        return getattr(entry, key)
    return {name: getattr(entry, name) for name in sorted(names)}


# --------------------------------------------------------------------------- #
# The model view
# --------------------------------------------------------------------------- #
class _Step(BaseModel):
    source: str
    target: str
    name: str


class _Model(BaseModel):
    """The identified model document read as an Ossie model: its datasets, Ossie steps and model-scoped metrics."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    data_source: str
    datasets: Dict[str, InstanceOf[SlayerDataset]]
    metrics: List[ModelScopedMetric]
    steps: List[_Step]

    def dataset(self, name: str, *, quoted: bool) -> Optional[SlayerDataset]:
        found = match_name(name=name, declared=list(self.datasets), quoted=quoted)
        return self.datasets[found] if found is not None else None

    def metric(self, name: str, *, quoted: bool) -> Optional[ModelScopedMetric]:
        found = match_name(name=name, declared=[m.name for m in self.metrics], quoted=quoted)
        return next((m for m in self.metrics if m.name == found), None)

    def paths(self, source: str, target: str, *, cap: int = 2) -> List[List[str]]:
        """Up to ``cap`` paths of Ossie steps ``source → target``, each as its relationships' names; every step taken
        can still reach ``target`` off the path so far, so the walk expands at most ``cap`` paths' steps."""
        if source == target:
            return [[]]
        out: List[List[str]] = []

        def walk(node: str, seen: set[str], names: List[str]) -> None:
            for step in self.steps:
                if len(out) >= cap or step.source != node or step.target in seen:
                    continue
                if step.target == target:
                    out.append([*names, step.name])
                elif self._reaches(step.target, target, avoiding=seen):
                    walk(step.target, seen | {step.target}, [*names, step.name])

        walk(source, {source}, [])
        return out

    def _reaches(self, start: str, target: str, *, avoiding: set[str]) -> bool:
        """Whether a path of Ossie steps leads ``start → target`` through none of ``avoiding``."""
        found, frontier = {start}, [start]
        while frontier:
            node = frontier.pop()
            for step in self.steps:
                if step.source != node or step.target in found or step.target in avoiding:
                    continue
                if step.target == target:
                    return True
                found.add(step.target)
                frontier.append(step.target)
        return False


def _steps(datasets: Mapping[str, SlayerDataset]) -> List[_Step]:
    def keyed(name: str, keys: Sequence[str]) -> bool:
        return is_key_set_unique(key_fields=list(keys), unique_key_sets=datasets[name].key_sets)

    out = []
    for name, dataset in datasets.items():
        for rel in dataset.relationships:
            if rel.to not in datasets or rel.to == name:
                continue
            directions = ossie_step_directions(declaring=name, to=rel.to, cardinality=rel.cardinality,
                                               declaring_keys=rel.from_columns, to_keys=rel.to_columns, keyed=keyed)
            out += [_Step(source=source, target=target, name=rel.name or f"{name}→{rel.to}")
                    for source, target in directions]
    return out


class _Holdings(BaseModel):
    """A datasource's model documents: the one owning each dataset and each model-scoped metric."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    data_source: str
    datasets: Dict[str, InstanceOf[SlayerDataset]]
    metrics: List[ModelScopedMetric]
    #: Each dataset's owning model; a dataset of no named document belongs to the datasource model.
    owners: Dict[str, str]

    def models_of(self, query: _Query) -> set[str]:
        """The models holding the datasets and bare model-scoped metrics ``query`` names."""
        heads, bare = _heads(query)
        out = {self.owners[found] for name, quoted in heads
               if (found := match_name(name=name, declared=list(self.datasets), quoted=quoted)) is not None}
        for name, quoted in bare:
            found = match_name(name=name, declared=[m.name for m in self.metrics], quoted=quoted)
            out |= {m.semantic_model for m in self.metrics if m.name == found}
        return out

    def default_model(self) -> str:
        """The model of a query naming nothing the datasource holds: its one model, else its datasource model."""
        models = set(self.owners.values()) | {m.semantic_model for m in self.metrics}
        return models.pop() if len(models) == 1 else self.data_source

    def model(self, name: str) -> _Model:
        datasets = {n: d for n, d in self.datasets.items() if self.owners[n] == name}
        return _Model(name=name, data_source=self.data_source, datasets=datasets, steps=_steps(datasets),
                      metrics=[m for m in self.metrics if m.semantic_model == name])


async def _holdings(*, engine: "SlayerQueryEngine", data_source: str) -> _Holdings:
    storage = engine.storage
    loaded, _unloaded = await storage.load_datasets(data_source=data_source)
    owners: Dict[str, str] = {}
    for _ds, name in await storage.list_semantic_models(data_source):
        owners |= dict.fromkeys(await storage.semantic_model_members(name=name, data_source=data_source), name)
    return _Holdings(data_source=data_source, datasets={d.name: d for d in loaded},
                     metrics=await storage.list_model_scoped_metrics(data_source),
                     owners={d.name: owners.get(d.name, data_source) for d in loaded})


def _row_one(query: _Query, model: _Model) -> None:
    """Row 1's checks that read the model."""
    _zoned_stages(query, model)
    _temporal_literals(query, model)


def _spanning(*, query: _Query, holdings: Sequence[_Holdings], models: set[str]) -> OssieQueryError:
    """``E_NAME_NOT_FOUND`` naming ``models``, once row 1 holds of none of them."""
    for held in holdings:
        for name in sorted(models):
            _row_one(query, held.model(name))
    return OssieQueryError(code=Code.E_NAME_NOT_FOUND, summary="the query names datasets or metrics of the models "
                           f"{', '.join(repr(m) for m in sorted(models))}; an Ossie query reads one model",
                           suggestion="query one model at a time, or " + _LAYER_2)


async def _model(*, engine: "SlayerQueryEngine", query: _Query, data_source: Optional[str]) -> _Model:
    """The one model document ``query`` reads, of its identified datasource."""
    holdings = await _holdings(engine=engine, data_source=await _identify(engine=engine, query=query,
                                                                           data_source=data_source))
    models = holdings.models_of(query)
    if len(models) > 1:
        raise _spanning(query=query, holdings=[holdings], models=models)
    return holdings.model(models.pop() if models else holdings.default_model())


def _zoned_stages(query: _Query, model: _Model) -> None:
    """A query-backed dataset the query reads whose stored stage sets a time zone runs a SLayer query part."""
    heads, bare = _heads(query)
    read = [d.name for head, quoted in heads if (d := model.dataset(head, quoted=quoted)) is not None]
    for name, quoted in bare:
        metric = model.metric(name, quoted=quoted)
        if metric is not None:
            read += _homes(_Target(kind="model_metric", name=metric.name, model_metric=metric), model)
    for name in dict.fromkeys(read):
        if any(q.time_zone is not None for q in query_stages(model.datasets[name].source_queries or ())):
            raise _invalid(f"'time_zone' is not a part of an Ossie query; the query-backed dataset {name!r} it reads "
                           f"sets one")


def _heads(query: _Query) -> Tuple[List[Tuple[str, bool]], List[Tuple[str, bool]]]:
    """The first segments of the query's dotted references and its bare names, each with whether it is quoted."""
    refs = [*(e.reference for e in (*query.dimensions, *query.metrics)), *query.reading.references]
    heads = [(r.parts[0], r.quoted_at(0)) for r in refs if isinstance(r, DottedRef)]
    bare = [(r.name, r.quoted) for r in refs if isinstance(r, Ref)]
    return heads, bare


async def _identify(*, engine: "SlayerQueryEngine", query: _Query, data_source: Optional[str]) -> str:
    """The query's datasource: the given one, else the one native resolution picks (its errors raised)."""
    if data_source is not None:
        return data_source
    heads, bare = _heads(query)
    try:
        found = await query_datasource(storage=engine.storage, anchors=heads, metrics=bare)
    except PopulationInferenceError as exc:
        if exc.reason is not PopulationErrorReason.NO_DATASOURCE or not exc.datasources:
            raise
        holdings = [await _holdings(engine=engine, data_source=ds) for ds in exc.datasources]
        raise _spanning(query=query, holdings=holdings, models={m for h in holdings for m in h.models_of(query)}) from exc
    if found is not None:
        return found
    first = (query.dimensions or query.metrics)[0]
    raise OssieQueryError(code=Code.E_NAME_NOT_FOUND, summary=f"{first.written!r} names nothing in any model")


# --------------------------------------------------------------------------- #
# Rows 3–17
# --------------------------------------------------------------------------- #
class _Target(BaseModel):
    """What a reference resolves to: a field or metric of a dataset, or a model-scoped metric."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    kind: Literal["field", "metric", "model_metric"]
    dataset: Optional[str] = None
    name: str
    model_metric: Optional[ModelScopedMetric] = None
    datatype: Optional[DataType] = None


def _resolve(ref: Any, model: _Model) -> Optional[_Target]:
    if isinstance(ref, Ref):
        metric = model.metric(ref.name, quoted=ref.quoted)
        return _Target(kind="model_metric", name=metric.name, model_metric=metric) if metric is not None else None
    if len(ref.parts) != 2:
        return None
    dataset = model.dataset(ref.parts[0], quoted=ref.quoted_at(0))
    if dataset is None:
        return None
    names = [f.name for f in dataset.fields] + [m.name for m in dataset.metrics if m.name]
    found = match_name(name=ref.parts[1], declared=names, quoted=ref.quoted_at(1))
    if found is None:
        return None
    field = dataset.get_field(found)
    if field is not None:
        return _Target(kind="field", dataset=dataset.name, name=found, datatype=field.datatype)
    return _Target(kind="metric", dataset=dataset.name, name=found)


def _written(ref: Any) -> str:
    return ref.name if isinstance(ref, Ref) else ".".join(ref.parts)


class _Judged(BaseModel):
    """An admitted query's resolved entries and filter dataset."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    dimensions: List[_Target]
    metrics: List[_Target]
    filter_dataset: Optional[str] = None


def _names_and_kinds(query: _Query, model: _Model) -> _Judged:
    """Rows 3–8."""
    resolved = _resolved(query, model)
    judged = _Judged(dimensions=[resolved[id(e.reference)] for e in query.dimensions],
                     metrics=[resolved[id(e.reference)] for e in query.metrics])
    _kinds(query, judged)
    judged.filter_dataset = _filter_dataset(query, [resolved[id(r)] for r in query.reading.references])
    return judged


def _resolved(query: _Query, model: _Model) -> Dict[int, _Target]:
    """Every reference's target by the reference's ``id``; raises ``E_NAME_NOT_FOUND`` (row 3)."""
    out: Dict[int, _Target] = {}
    for ref in [*(e.reference for e in (*query.dimensions, *query.metrics)), *query.reading.references]:
        target = _resolve(ref, model)
        if target is None:
            raise OssieQueryError(code=Code.E_NAME_NOT_FOUND,
                                  summary=f"{_written(ref)!r} names no field or metric of the model "
                                  f"{model.name!r}", suggestion="reference a field or metric as dataset.name, "
                                  "or a model-scoped metric by its bare name")
        out[id(ref)] = target
    return out


def _kinds(query: _Query, judged: _Judged) -> None:
    for entry, target in zip(query.dimensions, judged.dimensions):
        if target.kind != "field":
            raise OssieQueryError(code=Code.E_METRIC_IN_DIMENSIONS,
                                  summary=f"the dimension {entry.written!r} names a metric",
                                  dimension=entry.written, suggestion="move it to metrics")
    for entry, target in zip(query.metrics, judged.metrics):
        if target.kind == "field":
            raise OssieQueryError(code=Code.E_FIELD_IN_METRICS, summary=f"the metric {entry.written!r} names a field",
                                  metric=entry.written, suggestion="move it to dimensions, or name a metric over it")


def _filter_dataset(query: _Query, targets: List[_Target]) -> Optional[str]:
    """The one dataset the filter reads; raises rows 6–8."""
    if query.reading.aggregate or any(t.kind != "field" for t in targets):
        raise OssieQueryError(code=Code.E_AGGREGATE_IN_WHERE,
                              summary=f"the filter {query.filter!r} contains an aggregate or a "
                              "metric reference", filter=query.filter, suggestion=_LAYER_2)
    if query.reading.window:
        raise OssieQueryError(code=Code.E_WINDOW_IN_WHERE,
                              summary=f"the filter {query.filter!r} contains a window function",
                              filter=query.filter, suggestion=_LAYER_2)
    datasets = list(dict.fromkeys(t.dataset for t in targets if t.dataset))
    if len(datasets) > 1:
        raise OssieQueryError(code=Code.E_CROSS_DATASET_FILTER, summary=f"the filter {query.filter!r} reads fields of "
                              f"{', '.join(datasets)}; a filter reads one dataset", filter=query.filter,
                              suggestion=_LAYER_2)
    return datasets[0] if datasets else None


def _temporal_literals(query: _Query, model: _Model) -> None:
    """A temporal field compared with a string literal takes ISO-8601 dates and timestamps only (row 1)."""
    for comparison in query.reading.comparisons:
        _literal_comparison(comparison, model)
    for ref in query.reading.references:
        target = _resolve(ref, model)
        if target is not None and target.datatype is DataType.ARRAY:
            raise _invalid(f"{_written(ref)!r} is a list field, which Ossie has no type for")


def _literal_comparison(comparison: LiteralComparison, model: _Model) -> None:
    target = _resolve(comparison.reference, model)
    dataset = model.datasets.get(target.dataset or "") if target is not None else None
    field = dataset.get_field(target.name) if dataset is not None and target is not None else None
    if field is None or field.datatype is None:
        return
    if field.datatype is DataType.ARRAY:
        raise _invalid(f"{_written(comparison.reference)!r} is a list field, which Ossie has no type for")
    bad = [t for t in comparison.texts if not is_iso_temporal(t)]
    if field.datatype.kind in _TEMPORAL and bad:
        raise _invalid(f"{bad[0]!r} is not an ISO-8601 date or timestamp; a period or relative time is SLayer syntax")


def _model_metric_problems(judged: _Judged, query: _Query, model: _Model) -> None:
    """Rows 10–12, each judged across every model-scoped metric of the query."""
    found: List[Tuple[str, Any]] = []
    for entry, target in zip(query.metrics, judged.metrics):
        if target.model_metric is not None:
            found += [(entry.written, p) for p in _metric_problems(target.model_metric, model, chain=())]
    for code in (Code.E_UNAGGREGATED_FINER_GRAIN_REFERENCE, Code.E_DEFERRED_WINDOWED_METRIC,
                 Code.E_AMBIGUOUS_MEASURE_GRAIN):
        hit = next(((w, p) for w, p in found if p.code is code), None)
        if hit is not None:
            raise OssieQueryError(code=code, summary=f"the model-scoped metric {hit[0]!r} {hit[1].reason}",
                                  metric=hit[0],
                                  suggestion="define it as a dataset-scoped metric, or query it with "
                                             "conformance='slayer'")


def _metric_problems(metric: ModelScopedMetric, model: _Model, *, chain: Tuple[str, ...]) -> List[Any]:
    out = list(metric.analysis.problems)
    for name in metric.analysis.metrics:
        named = model.metric(name, quoted=False)
        if named is not None and named.name not in chain:
            out += _metric_problems(named, model, chain=(*chain, metric.name))
    for filtered in metric.analysis.filtered:
        named = model.metric(filtered.name, quoted=False)
        if named is not None and named.name not in chain:
            out += _filter_problems(named, filtered.datasets, model, chain=(*chain, metric.name))
    return out


def _filter_problems(named: ModelScopedMetric, datasets: List[str], model: _Model, *,
                     chain: Tuple[str, ...]) -> List[MetricProblem]:
    """A ``FILTER`` on ``named`` reading ``datasets``: Ossie refuses it when it reads another dataset than a component's
    home."""
    homes = _homes(_Target(kind="model_metric", name=named.name, model_metric=named), model, chain=chain)
    for home in homes:
        others = sorted({d for d in datasets if d.casefold() != home.casefold()})
        if others:
            return [MetricProblem(code=OssieErrorCode.E_AMBIGUOUS_MEASURE_GRAIN, evaluable=True, reason=(
                f"filters {named.name} on {', '.join(others)}, not its component's own dataset {home}"))]
    return []


def _homes(target: _Target, model: _Model, *, chain: Tuple[str, ...] = ()) -> List[str]:
    """A metric's datasets: its components' home datasets."""
    if target.model_metric is None:
        return [target.dataset] if target.dataset else []
    metric = target.model_metric
    out: List[str] = []
    for home in metric.analysis.homes:
        dataset = model.dataset(home, quoted=False)
        if dataset is not None:
            out.append(dataset.name)
    for name in metric.analysis.metrics:
        named = model.metric(name, quoted=False)
        if named is not None and named.name not in chain:
            out += _homes(_Target(kind="model_metric", name=named.name, model_metric=named), model,
                          chain=(*chain, metric.name))
    return list(dict.fromkeys(out))


def _paths(query: _Query, judged: _Judged, model: _Model) -> None:
    """Rows 13–17."""
    if judged.metrics:
        homes = [_homes(m, model) for m in judged.metrics]
        _metric_reachability(query, judged, model, homes)
        _metric_ambiguity(query, judged, model, homes)
    else:
        _anchor_paths(query, judged, model)


#: The reachability rows in Ossie's order, each holding of the per-metric reachability of one dimension.
_REACH_ROWS: Tuple[Tuple[Code, Callable[[List[bool]], bool]], ...] = (
    (Code.E_NO_PATH, lambda ok: not any(ok)),
    (Code.E_PARTIAL_DIMENSION_REACHABILITY, lambda ok: any(ok) and not all(ok)),
)


def _reaches(model: _Model, homes: List[str], dataset: str) -> bool:
    return all(model.paths(h, dataset, cap=1) for h in homes)


def _metric_reachability(query: _Query, judged: _Judged, model: _Model, homes: List[List[str]]) -> None:
    for code, holds in _REACH_ROWS:
        for entry, target in zip(query.dimensions, judged.dimensions):
            ok = [_reaches(model, h, target.dataset or "") for h in homes]
            if holds(ok):
                metric = query.metrics[ok.index(False)].written
                raise _unreached(code, dimension=entry.written, dataset=target.dataset, metric=metric)
    if judged.filter_dataset is None:
        return
    for entry, metric_homes in zip(query.metrics, homes):
        if not _reaches(model, metric_homes, judged.filter_dataset):
            raise OssieQueryError(code=Code.E_UNSUPPORTED_FILTER_PATH,
                                  summary=f"the metric {entry.written!r} has no path to "
                                  f"{judged.filter_dataset!r}, the dataset of the filter {query.filter!r}",
                                  filter=query.filter, metric=entry.written, suggestion=_LAYER_2)


def _metric_ambiguity(query: _Query, judged: _Judged, model: _Model, homes: List[List[str]]) -> None:
    for entry, target in zip(query.dimensions, judged.dimensions):
        for metric, metric_homes in zip(query.metrics, homes):
            _unambiguous(model, metric_homes, target.dataset or "", dimension=entry.written, metric=metric.written)
    if judged.filter_dataset is not None:
        for metric, metric_homes in zip(query.metrics, homes):
            _unambiguous(model, metric_homes, judged.filter_dataset, filter=query.filter, metric=metric.written)


def _anchor_paths(query: _Query, judged: _Judged, model: _Model) -> None:
    """A dimension-only query's anchor and its paths."""
    datasets = list(dict.fromkeys(t.dataset or "" for t in judged.dimensions))
    anchors = [a for a in datasets if all(model.paths(a, d, cap=1) for d in datasets)]
    if not anchors:
        raise OssieQueryError(code=Code.E_NO_ANCHOR,
                              summary=f"no dataset among {', '.join(datasets)} reaches every other "
                              "dimension's dataset", suggestion="add a metric whose dataset reaches every dimension")
    reaching = [a for a in anchors if judged.filter_dataset is None or model.paths(a, judged.filter_dataset, cap=1)]
    if not reaching:
        raise OssieQueryError(code=Code.E_UNSUPPORTED_FILTER_PATH, summary=f"the anchor {anchors[0]!r} has no path to "
                              f"{judged.filter_dataset!r}, the dataset of the filter {query.filter!r}",
                              filter=query.filter, anchor=anchors[0], suggestion=_LAYER_2)
    if len(anchors) > 1:
        raise OssieQueryError(code=Code.E_AMBIGUOUS_PATH,
                              summary=f"the datasets {', '.join(anchors)} each qualify as the anchor "
                              "of the query", suggestion="add a metric to choose the rows")
    anchor = anchors[0]
    for entry, target in zip(query.dimensions, judged.dimensions):
        _unambiguous(model, [anchor], target.dataset or "", dimension=entry.written, anchor=anchor)
    if judged.filter_dataset is not None:
        _unambiguous(model, [anchor], judged.filter_dataset, filter=query.filter, anchor=anchor)


def _unreached(code: Code, *, dimension: str, dataset: Optional[str], metric: str) -> OssieQueryError:
    what = "no metric reaches" if code is Code.E_NO_PATH else "not every metric reaches"
    return OssieQueryError(code=code,
                           summary=f"{what} {dataset!r}, the dataset of the dimension {dimension!r}: {metric!r} has no "
                           "path of to-one relationship steps to it", dimension=dimension, metric=metric,
                           suggestion=_LAYER_2)


def _unambiguous(model: _Model, sources: Sequence[str], target: str, *, dimension: Optional[str] = None,
                 filter: Optional[str] = None, metric: Optional[str] = None,  # noqa: A002
                 anchor: Optional[str] = None) -> None:
    for source in sources:
        found = model.paths(source, target)
        if len(found) > 1:
            spelled = " and ".join(" → ".join(p) for p in found)
            what = f"the dimension {dimension!r}" if dimension is not None else f"the filter {filter!r}"
            raise OssieQueryError(code=Code.E_AMBIGUOUS_PATH,
                                  summary=f"{source!r} reaches {target!r} ({what}) by more than one "
                                  f"path: {spelled}", dimension=dimension, filter=filter, metric=metric,
                                  anchor=anchor, suggestion=_LAYER_2)


# --------------------------------------------------------------------------- #
# The result bindings
# --------------------------------------------------------------------------- #
class _Column(BaseModel):
    """A result column before evaluation: its names under both bindings and its native alias."""

    name: str
    expression: str
    sql_name: str
    alias: str
    #: The name's normalized identifier (each segment of a reference normalized).
    normalized: str


def _expression(target: _Target) -> str:
    """A reference in the model's spelling: its declared names, quoted where not regular identifiers."""
    if target.kind == "model_metric":
        return spelled_name(target.name)
    return qualified_reference(target.dataset or "", target.name)


def _columns(query: _Query, judged: _Judged, model: _Model) -> List[_Column]:
    """The result's columns in order: the dimensions, then the metrics."""
    taken = [*model.datasets, *(m.name for m in model.metrics),
             *(f.name for d in model.datasets.values() for f in d.fields)]
    out = []
    for i, (entry, target) in enumerate(zip([*query.dimensions, *query.metrics], [*judged.dimensions,
                                                                                  *judged.metrics])):
        expression = _expression(target)
        alias = f"{_ALIAS}{i + 1}"
        while name_taken(alias, taken):
            alias = f"_{alias}"
        if entry.alias_name is not None:
            name, sql_name = entry.alias_name, entry.alias_name
            normalized = normalized_identifier(name, quoted=entry.alias_quoted)
        else:
            name, sql_name = expression, target.name
            normalized = ".".join(normalized_identifier(s, quoted=not is_regular_name(s))
                                  for s in _declared_segments(target))
        out.append(_Column(name=name, expression=expression, sql_name=sql_name, alias=alias, normalized=normalized))
    return out


def _declared_segments(target: _Target) -> List[str]:
    return [target.name] if target.kind == "model_metric" else [target.dataset or "", target.name]


def _collisions(columns: List[_Column]) -> None:
    """The JSON result binding's names are unique as strings and as normalized identifiers."""
    for j, column in enumerate(columns):
        for i in range(j):
            if columns[i].name == column.name or columns[i].normalized == column.normalized:
                raise OssieQueryError(code=Code.E_NAME_COLLISION,
                                      summary=f"the columns {i + 1} and {j + 1} are both named "
                                      f"{column.name!r}", suggestion="give one of them another alias, or run the "
                                      "query with result_binding='sql', whose names may repeat")


def _native_query(query: _Query, columns: List[_Column]) -> Dict[str, Any]:
    """The admitted query in SLayer's language, each entry under its column's positional alias."""
    entries = [*query.dimensions, *query.metrics]
    dimensions = [{"field": e.written, "alias": c.alias} for e, c in zip(entries, columns[:len(query.dimensions)])]
    metrics = [{"metric": e.written, "alias": c.alias}
               for e, c in zip(entries[len(query.dimensions):], columns[len(query.dimensions):])]
    out: Dict[str, Any] = {"dimensions": dimensions, "metrics": metrics}
    if query.filter is not None:
        out["filters"] = [query.filter]
    return {k: v for k, v in out.items() if v}


def _bound_result(response: "SlayerResponse", columns: List[_Column], binding: ResultBinding) -> "SlayerResponse":
    """The native result under the run's result binding, read by position."""
    attributes = response.attributes
    names = [c.sql_name if binding is ResultBinding.SQL else c.name for c in columns]
    metas = [attributes.get(c.alias) or FieldMetadata() for c in columns]
    described = [ResultColumn(name=name, expression=c.expression, sql_name=c.sql_name, label=meta.label,
                              format=meta.format) for name, c, meta in zip(names, columns, metas)]
    values = [[row.get(c.alias) for c in columns] for row in response.data]
    if binding is ResultBinding.SQL:
        update: Dict[str, Any] = {"columns": names, "rows": values, "data": []}
    else:
        update = {"columns": names, "rows": [], "data": [dict(zip(names, row)) for row in values]}
    return response.model_copy(update={**update, "result_columns": described, "attributes": ResponseAttributes(),
                                       "warnings": _relabelled(response.warnings, columns, binding)})


def _relabelled(value: Any, columns: List[_Column], binding: ResultBinding) -> Any:
    """``value`` (warnings, or a part of one) with each native column alias spelled as its column's name."""
    names = {c.alias: c.sql_name if binding is ResultBinding.SQL else c.name for c in columns}
    pattern = re.compile("|".join(re.escape(a) for a in sorted(names, key=len, reverse=True)) + r"(?!\d)")

    def swap(item: Any) -> Any:
        if isinstance(item, str):
            return pattern.sub(lambda m: names[m.group(0)], item)
        if isinstance(item, BaseModel):
            return item.model_copy(update={k: swap(getattr(item, k)) for k in type(item).model_fields})
        if isinstance(item, (list, tuple)):
            return type(item)(swap(v) for v in item)
        if isinstance(item, dict):
            return {swap(k): swap(v) for k, v in item.items()}
        return item

    return swap(value) if names else value


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #
class _Input(BaseModel):
    """The query to judge, in the JSON binding's shape, with what a saved query run by name brings."""

    raw: Any
    data_source: Optional[str] = None
    #: The saved dataset's variable defaults, under the run's variables.
    defaults: Dict[str, Any] = {}


async def _raw_input(engine: "SlayerQueryEngine", query: Any, *, refine: Any, data_source: Optional[str]) -> _Input:
    if isinstance(query, str):
        stages, pinned, defaults = await engine.saved_query_stages(query, refine=refine, data_source=data_source)
        if len(stages) != 1:
            raise _invalid(f"the saved query {query!r} has {len(stages)} stages; an Ossie query has one")
        return _Input(raw=_query_parts(stages[0], stored=True), data_source=pinned, defaults=defaults)
    if refine is not None:
        raise ValueError("refine applies only to a saved query run by name; put these clauses in the query object instead")
    if isinstance(query, SlayerQuery):
        return _Input(raw=_query_parts(query, stored=False), data_source=data_source)
    return _Input(raw=query, data_source=data_source)


async def _evaluated(run: Callable[..., Any], native: Dict[str, Any], **kwargs: Any) -> "SlayerResponse":
    """The native evaluation of an admitted query; a query type error declines it (row 18)."""
    try:
        return await run(native, **kwargs)
    except QueryTypeError as exc:
        raise OssieQueryError(code=Code.E_UNSUPPORTED_QUERY, summary="SLayer cannot evaluate this admitted query: "
                              f"{str(exc).splitlines()[0]}", suggestion=_LAYER_2) from exc


async def execute_strict(
    engine: "SlayerQueryEngine", query: Any, *, variables: Optional[Dict[str, Any]], dry_run: bool, explain: bool,
    data_source: Optional[str], cache: bool, refine: Any, binding: ResultBinding,
    run: Callable[..., Any],
) -> "SlayerResponse":
    """Judge ``query`` by Ossie Layer 3 (§8, in order), answer it natively, and name its columns by ``binding``."""
    submitted = await _raw_input(engine, query, refine=refine, data_source=data_source)
    bindings = {**submitted.defaults, **(variables or {})}
    shaped = _shape(submitted.raw, variables=bindings)
    if not shaped.dimensions and not shaped.metrics:
        raise OssieQueryError(code=Code.E_EMPTY_AGGREGATION_QUERY,
                              summary="the query has neither dimensions nor metrics")
    model = await _model(engine=engine, query=shaped, data_source=submitted.data_source)
    _row_one(shaped, model)
    judged = _names_and_kinds(shaped, model)
    _model_metric_problems(judged, shaped, model)
    _paths(shaped, judged, model)
    columns = _columns(shaped, judged, model)
    scoped = engine.viewing(ModelScopedStorage(engine.storage, data_source=model.data_source, model=model.name,
                                               datasets=model.datasets))
    response = await _evaluated(partial(run, scoped), _native_query(shaped, columns), variables=bindings or None, dry_run=dry_run,
                                explain=explain, data_source=model.data_source, cache=cache, refine=None)
    if binding is ResultBinding.JSON:
        _collisions(columns)
    if explain:
        return response.model_copy(update={"warnings": _relabelled(response.warnings, columns, binding)})
    return _bound_result(response, columns, binding)
