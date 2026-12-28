"""The built-in time spine: a virtual per-datasource dataset of all instants, and its edges."""

from __future__ import annotations

from functools import lru_cache
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from slayer.core.enums import TEMPORAL_DATATYPES, RelationshipCardinality, JoinType
from slayer.core.errors import DefaultTimeDimensionTypeError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.names import normalized_name
from slayer.core.query import DatasetExtension, OrderItem, QueryDimension, QueryMetric, SlayerQuery, map_filter
from slayer.core.spine_names import TIME_SPINE_FIELD, TIME_SPINE_FIELD_TYPE, TIME_SPINE_DATASET
from slayer.core.syntax import (
    AggCall, DottedRef, NamedArg, RelativeGrain, parse_expr, respell_path_heads, text_paths, walk_parsed,
)
from slayer.core.warnings import NameCollisionWarning


def spine_field() -> DatasetField:
    """The spine's one field: a column of SLayer's own bucket series, so exactly spelled."""
    return DatasetField(name=TIME_SPINE_FIELD, datatype=TIME_SPINE_FIELD_TYPE).exactly_spelled()


def spine_dataset(*, data_source: str, wired: Optional[Sequence[SlayerDataset]] = None) -> SlayerDataset:
    """The virtual ``time_spine`` dataset; never stored, its rows are rendered as a bucket series.
    With ``wired`` (the datasource's datasets) its description is the full one naming each axis;
    without, a listing summary pointing at it."""
    status = (
        f"Built-in virtual dataset (not stored; every datasource has one): every instant. Group by "
        f"{TIME_SPINE_DATASET}.{TIME_SPINE_FIELD} at a granularity to get every bucket in range, empty ones included."
    )
    if wired is None:
        details = (
            f" For the datasets wired to it and its rules: "
            f"inspect(reference='{data_source}.{TIME_SPINE_DATASET}', entity_type='dataset')."
        )
    else:
        axes = [f"{m.name} via {j.column_pairs[0][0]}" for m in wired if (j := axis_relationship(m)) is not None]
        details = (
            " Needs a lower bound (a date_range or a >= filter on the timestamp); the upper bound defaults to "
            "the current bucket. Each dataset is attributed through its axis — its default_time_dimension, "
            "else its only date/time field; it has no countable rows, and coalesce(<metric>, 0) fills empty "
            "buckets." + (f" Wired: {', '.join(axes)}." if axes else " No dataset is wired to it yet.")
        )
    return SlayerDataset(
        name=TIME_SPINE_DATASET, data_source=data_source, source=TIME_SPINE_DATASET, primary_key=[TIME_SPINE_FIELD],
        description=status + details,
        fields=[spine_field()],
    )


def is_spine(dataset: SlayerDataset) -> bool:
    return dataset.name == TIME_SPINE_DATASET


def is_spine_spelling(name: str) -> bool:
    """``name`` equals the spine's name in any case."""
    return name.casefold() == TIME_SPINE_DATASET


def spine_variant_warnings(dataset: SlayerDataset) -> List[NameCollisionWarning]:
    """The name-collision warning of a stored dataset named like the spine in another case."""
    if dataset.name == TIME_SPINE_DATASET or not is_spine_spelling(dataset.name):
        return []
    return [NameCollisionWarning(
        dataset=dataset.name, namespace="datasource's dataset names", names=sorted([dataset.name, TIME_SPINE_DATASET]),
    )]


class _SpineRespeller:
    """Respells the unquoted spine spellings a query writes, bar those ``keep`` holds, recording each one."""

    def __init__(self, keep: Callable[[str], bool]) -> None:
        self.keep = keep
        self.found: Set[str] = set()

    def name(self, spelling: str) -> Optional[str]:
        if spelling == TIME_SPINE_DATASET or not is_spine_spelling(spelling) or self.keep(spelling):
            return None
        self.found.add(spelling)
        return TIME_SPINE_DATASET

    def quoted_name(self, spelling: str) -> Optional[str]:
        """A quoted head in the spine's Ossie normalized form."""
        if spelling != normalized_name(TIME_SPINE_DATASET) or self.keep(spelling):
            return None
        self.found.add(spelling)
        return TIME_SPINE_DATASET

    def text(self, text: str) -> str:
        return respell_path_heads(text, respell=self.name, respell_quoted=self.quoted_name)

    def relationships(self, relationships: List[DatasetRelationship]) -> List[DatasetRelationship]:
        return [j.model_copy(update={"to": self.name(j.to) or j.to}) for j in relationships]

    def extension(self, ext: DatasetExtension) -> DatasetExtension:
        return ext.model_copy(update={
            "dataset": self.name(ext.dataset) or ext.dataset,
            "relationships": self.relationships(ext.relationships) if ext.relationships is not None else None,
        })

    def dimension(self, dim: QueryDimension) -> QueryDimension:
        return dim.model_copy(update={"field": self.text(dim.field)})

    def metric(self, metric: QueryMetric) -> QueryMetric:
        return metric.model_copy(update={"metric": self.text(metric.metric)})

    def order(self, item: OrderItem) -> OrderItem:
        raw = self.text(item.raw_expression) if item.raw_expression is not None else None
        return item.model_copy(update={"field": self.text(item.field), "raw_expression": raw})


def respell_spine(query: SlayerQuery, *, keep: Callable[[str], bool]) -> Tuple[SlayerQuery, frozenset[str]]:
    """``query`` with each unquoted spelling of the spine in a dataset-name position, bar those ``keep`` holds, spelled
    ``time_spine``; and the spellings respelled."""
    r = _SpineRespeller(keep)
    update: Dict[str, Any] = {}
    if isinstance(query.population, str):
        update["population"] = r.name(query.population) or query.population
    elif query.population is not None:
        update["population"] = query.population.respelled(lambda name: r.name(name) or name)
    if query.extensions is not None:
        update["extensions"] = [r.extension(e) for e in query.extensions]
    if query.dimensions is not None:
        update["dimensions"] = [r.dimension(d) for d in query.dimensions]
    if query.time_dimensions is not None:
        update["time_dimensions"] = [
            td.model_copy(update={"field": r.text(td.field)}) for td in query.time_dimensions]
    if query.metrics is not None:
        update["metrics"] = [r.metric(m) for m in query.metrics]
    if query.filters is not None:
        update["filters"] = map_filter(query.filters, r.text)
    if query.order is not None:
        update["order"] = [r.order(o) for o in query.order]
    if query.main_time_dimension is not None:
        update["main_time_dimension"] = r.text(query.main_time_dimension)
    if isinstance(query.complete, list):
        update["complete"] = [r.text(entry) for entry in query.complete]
    return (query.model_copy(update=update) if r.found else query), frozenset(r.found)


def axis_field(dataset: SlayerDataset) -> Optional[str]:
    """``dataset``'s axis, a P factor's included: its default time field, else its sole one."""
    axis = None if is_spine(dataset) else dataset.effective_default_time_dimension
    return axis if axis is not None and dataset.get_field(axis) is not None else None


def default_time_field(dataset: SlayerDataset) -> Optional[DatasetField]:
    """The field ``dataset``'s ``default_time_dimension`` names, if any."""
    return dataset.get_field(dataset.default_time_dimension) if dataset.default_time_dimension else None


def check_default_time_dimension(dataset: SlayerDataset) -> None:
    """A declared ``default_time_dimension`` must name an axis candidate: it is the dataset's time axis."""
    field = default_time_field(dataset)
    if field is None or field.axis_candidate:
        return
    is_time = field.dimension.is_time if field.dimension is not None else None
    if field.datatype is None and is_time is not False:
        return
    reason = None
    if field.datatype in TEMPORAL_DATATYPES or field.datatype is None:
        reason = ("is marked dimension.is_time: false, so it is not a time dimension; remove the default_time_dimension "
                  "or the is_time flag.")
    elif field.time_role:
        reason = (f"has the time role but no calendar type ({field.datatype}); define a Date field over it and name "
                  "that one instead.")
    raise DefaultTimeDimensionTypeError(dataset=dataset.name, field=field.name, field_type=field.datatype or "unset",
                                        reason=reason)


def axis_relationship(dataset: SlayerDataset) -> Optional[DatasetRelationship]:
    """``dataset``'s virtual many-to-one edge from its axis to the spine, when it has an axis."""
    axis = None if dataset.population_spine else axis_field(dataset)
    if axis is None:
        return None
    return _axis_template(axis).model_copy(update={"from_columns": [axis], "to_columns": [TIME_SPINE_FIELD]})


@lru_cache(maxsize=1024)
def _axis_template(axis: str) -> DatasetRelationship:
    """The axis edge of ``axis``, validated once; callers take a copy with their own key lists."""
    return DatasetRelationship(
        to=TIME_SPINE_DATASET, from_columns=[axis], to_columns=[TIME_SPINE_FIELD],
        cardinality=RelationshipCardinality.MANY_TO_ONE,
    )


def spine_relationships(dataset: SlayerDataset, *, datasets_by_name: Mapping[str, SlayerDataset]) -> list[DatasetRelationship]:
    """``dataset``'s declared relationships plus its axis edge when the spine is in the universe."""
    if TIME_SPINE_DATASET not in datasets_by_name:
        return list(dataset.relationships)
    axis = axis_relationship(dataset)
    return [*dataset.relationships, axis] if axis is not None else list(dataset.relationships)


PRODUCT_JOIN_TYPE = JoinType.INNER


def names_spine(ref: str) -> bool:
    """A dotted reference into the spine dataset."""
    return ref.split(".")[0] == TIME_SPINE_DATASET


def reads_spine(text: str) -> bool:
    """A query text reading the spine: a dotted reference anchored at it."""
    return any(len(path) > 1 and path[0] == TIME_SPINE_DATASET for path in text_paths(text, root=None))


def is_spine_query(query: SlayerQuery) -> bool:
    """A query rooted at the spine, or reading it in a time dimension, dimension or filter, or filling an inner level
    with its buckets."""
    dims = [d.field for d in query.dimensions or []]
    tds = [td.field for td in query.time_dimensions or []]
    return query.population_name == TIME_SPINE_DATASET or any(
        reads_spine(t) for t in [*dims, *tds, *(query.filter_conditions)]
    ) or any(fills_spine(m.metric) for m in query.metrics or [] if isinstance(m.metric, str))


def fills_spine(text: str) -> bool:
    """``text`` partitions an aggregation inside another by a spine bucket: a filled inner level."""
    if not reads_spine(text):
        return False
    try:
        parsed = parse_expr(text)
    except ValueError:
        return False
    return any(_partitions_on_spine(inner) for outer in walk_parsed(parsed) if isinstance(outer, AggCall)
               for inner in walk_parsed(outer.source) if isinstance(inner, AggCall))


def _partitions_on_spine(call: AggCall) -> bool:
    values = [a.value for a in call.args if isinstance(a, NamedArg) and a.name.lower() == "partition_by"]
    values += [v for k, v in call.kwargs if k.lower() == "partition_by"]
    # An ``except`` key removes a member, never adds a spine bucket.
    return any(isinstance(r, DottedRef) and r.parts[0] == TIME_SPINE_DATASET for v in values
               if not (isinstance(v, RelativeGrain) and v.op == "except") for r in walk_parsed(v))


def query_host(dataset: SlayerDataset, *, query: SlayerQuery) -> SlayerDataset:
    """``dataset`` as ``query``'s host: a spine query's P is the factor of ``time_spine × P``."""
    return dataset.as_population_factor() if is_spine_query(query) and not is_spine(dataset) else dataset
