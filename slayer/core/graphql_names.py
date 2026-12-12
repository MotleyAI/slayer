"""The one rule for the names the GraphQL API gives or leaves out; the save warning and the schema both read it."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from slayer.core.aggregation_eligibility import custom_aggregations, offered_aggregations
from slayer.core.enums import GRAPHQL_RESERVED_MEMBER_NAMES, TEMPORAL_DATATYPES
from slayer.core.granularity import CustomGranularity
from slayer.core.models import SlayerDataset
from slayer.core.query import extract_dataset_variables
from slayer.core.relationship_search import addressable_hops, unaddressable_pairs
from slayer.core.relationship_walker import OrientedRelationship, canonical_token
from slayer.core.syntax import variable_names
from slayer.core.warnings import GraphQLNameWarning

GRAPHQL_NAME = re.compile(r"[_A-Za-z][_0-9A-Za-z]*")
META_FIELD = "_meta"
# The field of a time object that holds the dimension itself.
TIME_VALUE_FIELD = "value"
# ``count`` under ``aggregate`` is the row count, so a dataset aggregation of that name, in any case, is left out.
ROW_COUNT = "count"
FIXED_TYPE_NAMES = frozenset({
    "Query", "_Meta", "_MetaAdjusted", "_MetaSkipped", "SortDirection",
    *(f"{scalar}{suffix}"
      for scalar in ("String", "Boolean", "Float", "Long", "Decimal", "Date", "LocalTime", "DateTime", "DateTimeTz",
                     "Value")
      for suffix in ("", "Filter", "ListFilter")),
})
_DATASET_TYPE_SUFFIXES = ("", "_Aggregate", "_Where", "_AggregateWhere", "_Order", "_AggregateOrder",
                          "_AggregateFunctions", "_AggregateFunctionsWhere", "_AggregateFunctionsOrder")
_FUNCTION_TYPE_KINDS = ("Aggregate", "AggregateWhere", "AggregateOrder")
_TIME_TYPE_KINDS = ("Time", "TimeWhere", "TimeOrder")
_NAME_ADVICE = "name the relationships so that each has a token of its own"

SkipKind = Literal["datasource", "dataset", "field", "metric", "relationship", "aggregation", "granularity"]
MemberKind = Literal["field", "metric", "relationship", "aggregation"]
SkipReason = Literal["invalid name", "reserved name", "collision", "coinciding type names", "needs a variable",
                     "not a simple path", "unaddressable relationship", "failed to load", "failed to build"]
_Key = tuple[str, str]


class SkippedName(BaseModel):
    """A name the GraphQL API leaves out: where it is, its kind, why, and the words that differ per entry."""

    model_config = ConfigDict(frozen=True)

    datasource: str
    dataset: str | None = None
    member: str | None = None
    kind: SkipKind
    reason: SkipReason
    detail: str | None = None


class AdjustedName(BaseModel):
    """A datasource or dataset name the GraphQL API writes another way."""

    model_config = ConfigDict(frozen=True)

    datasource: str
    dataset: str | None = None
    original: str
    name: str


class GraphQLNames(BaseModel):
    """The GraphQL name of each exposed datasource and dataset, and every name adjusted or left out."""

    namespaces: dict[str, str] = Field(default_factory=dict)
    datasets: dict[str, dict[str, str]] = Field(default_factory=dict)
    adjusted: list[AdjustedName] = Field(default_factory=list)
    skipped: list[SkippedName] = Field(default_factory=list)

    def left_out(self, *, datasource: str, dataset: str) -> set[tuple[str, str]]:
        """The ``(kind, name)`` of each member of a dataset that is left out."""
        return {(s.kind, s.member) for s in self.skipped
                if s.datasource == datasource and s.dataset == dataset and s.member is not None}


def valid_graphql_name(name: str) -> bool:
    """Whether ``name`` is a GraphQL name that GraphQL does not reserve for itself (a leading ``__``)."""
    return GRAPHQL_NAME.fullmatch(name) is not None and not name.startswith("__")


def adjusted_name(name: str) -> str:
    """``name`` as a GraphQL name: other characters become ``_``, a leading digit gets a ``_`` prefix."""
    adjusted = re.sub(r"[^0-9A-Za-z_]", "_", name)
    return f"_{adjusted}" if adjusted[:1].isdigit() else adjusted


def name_problem(name: str, *, member: bool) -> tuple[SkipReason, str] | None:
    """Why the GraphQL API cannot give ``name`` to a member, with the detail; ``member`` adds the reserved names."""
    if GRAPHQL_NAME.fullmatch(name) is None:
        return "invalid name", "not a valid GraphQL name"
    if name.startswith("__"):
        return "invalid name", "GraphQL reserves names that start with '__'"
    if member and name in GRAPHQL_RESERVED_MEMBER_NAMES:
        return "reserved name", "the GraphQL API uses this name itself"
    return None


def exposed_granularities(
    granularities: Iterable[CustomGranularity], *, datasource: str,
) -> tuple[list[CustomGranularity], list[SkippedName]]:
    """The custom granularities of a datasource that time objects offer, and each one left out: a name the member
    rule refuses, or ``value``. Loading renames one named like a built-in granularity, so none arrives here."""
    exposed: list[CustomGranularity] = []
    skipped: list[SkippedName] = []
    for granularity in granularities:
        problem = name_problem(granularity.name, member=True)
        if problem is None and granularity.name == TIME_VALUE_FIELD:
            problem = "reserved name", "a time object's own value field has the name"
        if problem is None:
            exposed.append(granularity)
        else:
            skipped.append(SkippedName(datasource=datasource, member=granularity.name, kind="granularity",
                                       reason=problem[0], detail=problem[1]))
    return exposed, skipped


def graphql_hops(dataset: SlayerDataset, *, datasets_by_name: dict[str, SlayerDataset]) -> list[OrientedRelationship]:
    """The relationship hops that become fields of ``dataset``'s types, reverse hops included."""
    return [edge for edge in addressable_hops(dataset=dataset, datasets_by_name=datasets_by_name)
            if edge.to in datasets_by_name]


def unexposed_members(
    dataset: SlayerDataset, *, datasource: str, datasets_by_name: dict[str, SlayerDataset],
) -> list[SkippedName]:
    """Every member of ``dataset`` left out. Within a type the first name wins: dimensions, saved metrics, then
    relationships. A relationship to the dataset itself is left out too."""
    out: list[SkippedName] = []
    taken: dict[str, str] = {}
    named: list[tuple[str, MemberKind]] = [
        *((f.name, "field") for f in dataset.fields if not f.hidden),
        *((m.name, "metric") for m in dataset.metrics if m.name is not None),
        *((canonical_token(e), "relationship") for e in graphql_hops(dataset, datasets_by_name=datasets_by_name)),
    ]
    for name, kind in named:
        problem = name_problem(name, member=True)
        if problem is None and name in taken:
            problem = "collision", f"the {taken[name]} {name!r} has the name"
        if problem is None:
            taken[name] = kind
        else:
            out.append(SkippedName(datasource=datasource, dataset=dataset.name, member=name, kind=kind,
                                   reason=problem[0], detail=problem[1]))
    out.extend(SkippedName(datasource=datasource, dataset=dataset.name, member=r.name or r.to, kind="relationship",
                           reason="not a simple path", detail="it leads back to its own dataset")
               for r in dataset.relationships if r.to == dataset.name)
    for aggregation in dataset.aggregations:
        if aggregation.name.lower() == ROW_COUNT:
            problem = "reserved name", "count under aggregate is the row count"
        elif aggregation.name in custom_aggregations(dataset):
            problem = name_problem(aggregation.name, member=False)
        else:
            continue
        if problem is not None:
            out.append(SkippedName(datasource=datasource, dataset=dataset.name, member=aggregation.name,
                                   kind="aggregation", reason=problem[0], detail=problem[1]))
    return out


def exposed_functions(dataset: SlayerDataset, *, left_out: set[tuple[str, str]]) -> dict[str, list[str]]:
    """Each function under ``aggregate`` with the exposed fields it takes: built-ins by name, then the dataset's own."""
    by_function: dict[str, list[str]] = {}
    for field, aggregations in offered_aggregations(dataset).items():
        if ("field", field) in left_out:
            continue
        for aggregation in aggregations:
            if ("aggregation", aggregation) not in left_out:
                by_function.setdefault(aggregation, []).append(field)
    custom = custom_aggregations(dataset)
    order = [*sorted(n for n in by_function if n not in custom), *(n for n in custom if n in by_function)]
    return {n: by_function[n] for n in order}


def time_fields(dataset: SlayerDataset, *, left_out: set[tuple[str, str]]) -> list[str]:
    """The exposed fields that are time objects: a date or a timestamp."""
    return [f.name for f in dataset.fields
            if not f.hidden and f.datatype in TEMPORAL_DATATYPES and ("field", f.name) not in left_out]


def namespace_type_name(namespace: str) -> str:
    return f"Namespace_{namespace}"


def dataset_type_names(*, stem: str, functions: Iterable[str], times: Iterable[str]) -> list[str]:
    """Every type name of a dataset: its stem with a fixed suffix, or with a function or time field's name."""
    return [
        *(stem + suffix for suffix in _DATASET_TYPE_SUFFIXES),
        *(f"{stem}_{kind}_{fn}" for fn in functions for kind in _FUNCTION_TYPE_KINDS),
        *(f"{stem}_{kind}_{name}" for name in times for kind in _TIME_TYPE_KINDS),
    ]


def _claim(originals: list[str], *, reserved: frozenset[str]) -> tuple[dict[str, str], dict[str, tuple[SkipReason, str]]]:
    """The GraphQL name of each original, and why each other one is refused; adjusted names that collide are all
    refused, in any order, and a name that needs no adjusting keeps it."""
    wanted = {original: adjusted_name(original) for original in originals}
    claimants: dict[str, list[str]] = {}
    for original, name in wanted.items():
        claimants.setdefault(name, []).append(original)
    claimed: dict[str, str] = {}
    refused: dict[str, tuple[SkipReason, str]] = {}
    for original, name in wanted.items():
        rivals = sorted(r for r in claimants[name] if r != original)
        if name in reserved:
            refused[original] = "reserved name", f"the GraphQL API uses the name {name!r} itself"
        elif not valid_graphql_name(name):
            refused[original] = "invalid name", f"its GraphQL name {name!r} starts with '__'"
        elif name != original and rivals:
            refused[original] = "collision", f"its GraphQL name {name!r} is also that of {', '.join(map(repr, rivals))}"
        else:
            claimed[original] = name
    return claimed, refused


class _Round(BaseModel):
    """One pass of the name rule over the datasets still in play."""

    namespaces: dict[str, str] = Field(default_factory=dict)
    datasets: dict[str, dict[str, str]] = Field(default_factory=dict)
    skipped: list[SkippedName] = Field(default_factory=list)


def _queryable(datasets: list[SlayerDataset], *, datasource: str, skipped: list[SkippedName]) -> list[SlayerDataset]:
    """The non-hidden datasets a GraphQL query can run on; one whose query needs a caller's variable is left out."""
    out: list[SlayerDataset] = []
    for dataset in datasets:
        if dataset.hidden:
            continue
        required = extract_dataset_variables(dataset).required
        if required:
            skipped.append(SkippedName(datasource=datasource, dataset=dataset.name, kind="dataset",
                                       reason="needs a variable", detail=", ".join(sorted(required))))
        else:
            out.append(dataset)
    return out


def _round(by_datasource: dict[str, list[SlayerDataset]], *, excluded: set[_Key]) -> _Round:
    """Claim dataset names per datasource, then datasource names among the datasources that keep a dataset."""
    out = _Round()
    for datasource, datasets in by_datasource.items():
        claimed, refused = _claim([d.name for d in datasets if (datasource, d.name) not in excluded],
                                  reserved=frozenset())
        out.skipped.extend(SkippedName(datasource=datasource, dataset=name, kind="dataset", reason=reason,
                                       detail=detail) for name, (reason, detail) in refused.items())
        if claimed:
            out.datasets[datasource] = claimed
    out.namespaces, refused = _claim(list(out.datasets), reserved=frozenset({META_FIELD}))
    out.skipped = [s for s in out.skipped if s.datasource not in refused]
    out.skipped.extend(SkippedName(datasource=datasource, kind="datasource", reason=reason, detail=detail)
                       for datasource, (reason, detail) in refused.items())
    out.datasets = {ds: names for ds, names in out.datasets.items() if ds in out.namespaces}
    return out


def _type_skips(
    names: _Round, *, by_key: dict[_Key, SlayerDataset], by_datasource: dict[str, list[SlayerDataset]],
) -> dict[_Key, SkippedName]:
    """Each dataset whose type names are invalid, or meet a fixed type, a namespace type or another dataset's."""
    fixed = {namespace_type_name(n): f"the namespace type of {ds!r}" for ds, n in names.namespaces.items()}
    fixed.update({n: "a type of the GraphQL API itself" for n in FIXED_TYPE_NAMES})
    owned: dict[_Key, list[str]] = {}
    for datasource, datasets in names.datasets.items():
        in_play = {d.name: d for d in by_datasource[datasource] if d.name in datasets}
        for dataset_name, field in datasets.items():
            dataset = by_key[(datasource, dataset_name)]
            left_out = {(s.kind, s.member) for s in
                        unexposed_members(dataset, datasource=datasource, datasets_by_name=in_play)
                        if s.member is not None}
            owned[(datasource, dataset_name)] = dataset_type_names(
                stem=f"{names.namespaces[datasource]}_{field}",
                functions=exposed_functions(dataset, left_out=left_out),
                times=time_fields(dataset, left_out=left_out))
    owners: dict[str, list[_Key]] = {}
    for key, type_names in owned.items():
        for name in type_names:
            owners.setdefault(name, []).append(key)
    skips: dict[_Key, SkippedName] = {}
    for key, type_names in owned.items():
        problem = _type_problem(key, type_names=type_names, owners=owners, fixed=fixed)
        if problem is not None:
            skips[key] = SkippedName(datasource=key[0], dataset=key[1], kind="dataset", reason=problem[0],
                                     detail=problem[1])
    return skips


def _type_problem(
    key: _Key, *, type_names: list[str], owners: dict[str, list[_Key]], fixed: dict[str, str],
) -> tuple[SkipReason, str] | None:
    for name in type_names:
        if not valid_graphql_name(name):
            return "invalid name", f"its type name {name!r} is not a valid GraphQL name"
    for name in type_names:
        if name in fixed:
            return "coinciding type names", f"its type name {name!r} is {fixed[name]}"
        rivals = sorted(f"{ds}.{ds_name}" for ds, ds_name in owners[name] if (ds, ds_name) != key)
        if rivals:
            return "coinciding type names", f"its type name {name!r} is also one of {', '.join(map(repr, rivals))}"
    return None


def graphql_names(datasets_by_datasource: dict[str, list[SlayerDataset]]) -> GraphQLNames:
    """The GraphQL names of the stored models; only datasources and datasets that expose something claim a name.
    A dataset left out for its type names stays out of the next pass, until no more are left out."""
    skipped: list[SkippedName] = []
    by_datasource = {ds: _queryable(datasets, datasource=ds, skipped=skipped)
                     for ds, datasets in sorted(datasets_by_datasource.items())}
    by_key = {(ds, d.name): d for ds, datasets in by_datasource.items() for d in datasets}
    type_skips: dict[_Key, SkippedName] = {}
    while True:
        names = _round(by_datasource, excluded=set(type_skips))
        found = _type_skips(names, by_key=by_key, by_datasource=by_datasource)
        if not found:
            break
        type_skips.update(found)
    out = GraphQLNames(namespaces=names.namespaces, datasets=names.datasets,
                       skipped=[*skipped, *names.skipped, *type_skips.values()])
    for datasource, datasets in names.datasets.items():
        namespace = names.namespaces[datasource]
        if namespace != datasource:
            out.adjusted.append(AdjustedName(datasource=datasource, original=datasource, name=namespace))
        in_play = {d.name: d for d in by_datasource[datasource] if d.name in datasets}
        for dataset_name, field in datasets.items():
            if field != dataset_name:
                out.adjusted.append(AdjustedName(datasource=datasource, dataset=dataset_name, original=dataset_name,
                                                 name=field))
            out.skipped.extend(unexposed_members(in_play[dataset_name], datasource=datasource, datasets_by_name=in_play))
        out.skipped.extend(_unaddressable(in_play, datasource=datasource))
    out.skipped.sort(key=lambda s: (s.datasource, s.dataset or "", s.kind, s.member or ""))
    return out


def _unaddressable(datasets_by_name: dict[str, SlayerDataset], *, datasource: str) -> list[SkippedName]:
    """Both ends of each pair of datasets joined by relationships the engine cannot address by a token."""
    out: list[SkippedName] = []
    for pair in unaddressable_pairs(datasets_by_name=datasets_by_name):
        detail = f"the relationships between {pair.source_dataset!r} and {pair.to!r} have no token of their own; " \
                 f"{_NAME_ADVICE}"
        for here, there in ((pair.source_dataset, pair.to), (pair.to, pair.source_dataset)):
            out.append(SkippedName(datasource=datasource, dataset=here, member=there, kind="relationship",
                                   reason="unaddressable relationship", detail=detail))
    return out


def graphql_name_warnings(
    *, before: dict[str, list[SlayerDataset]], after: dict[str, list[SlayerDataset]], saved: SlayerDataset,
) -> list[GraphQLNameWarning]:
    """The save warnings of ``saved``: every name left out in it, and every name in another dataset that the save
    leaves out, and every saved metric of it whose query needs a variable GraphQL cannot pass. A skip a datasource's
    name or configuration causes is no dataset's to warn about."""
    was = {_identity(s) for s in graphql_names(before).skipped}
    warned: list[GraphQLNameWarning] = []
    for skip in graphql_names(after).skipped:
        own = (skip.datasource, skip.dataset) == (saved.data_source, saved.name)
        kind = skip.kind
        if skip.dataset is None or kind == "datasource" or kind == "granularity" or not (
                own or _identity(skip) not in was):
            continue
        if skip.kind == "dataset" and skip.reason not in ("collision", "coinciding type names"):
            continue
        warned.append(GraphQLNameWarning(
            data_source=skip.datasource, dataset=skip.dataset, member=skip.member, member_kind=kind,
            reason=skip.reason, detail=skip.detail))
    defaults = set(saved.query_variables or {})
    for metric in saved.metrics:
        needed = sorted(set(variable_names(metric.text)) - defaults)
        if needed and not saved.hidden:
            warned.append(GraphQLNameWarning(
                data_source=saved.data_source, dataset=saved.name, member=metric.name, member_kind="metric",
                reason="needs a variable", detail=f"the GraphQL API cannot pass the variable {', '.join(needed)}, so it leaves the whole dataset out"))
    return warned


def _identity(skip: SkippedName) -> tuple[str, str | None, str | None, str, str]:
    """A skip without its detail, which names rivals that a save can add to."""
    return skip.datasource, skip.dataset, skip.member, skip.kind, skip.reason
