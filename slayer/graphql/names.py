"""The one rule for the names the GraphQL API gives or leaves out; the save warning and the schema both read it."""

from __future__ import annotations

import re
import threading
from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import Final, Literal

from pydantic import BaseModel, ConfigDict, Field

from slayer.core.aggregation_eligibility import (
    AggregationParameter,
    ParameterKind,
    aggregation_parameters,
    custom_aggregations,
    offered_aggregations,
    parameter_fields,
)
from slayer.core.errors import SlayerError
from slayer.core.granularity import CustomGranularity
from slayer.core.models import SlayerDataset
from slayer.core.query import extract_dataset_variables, extract_variable_refs
from slayer.core.relationship_search import addressable_hops, unaddressable_pairs
from slayer.core.relationship_walker import OrientedRelationship, canonical_token
from slayer.core.spine_names import TIME_SPINE_DATASET
from slayer.core.syntax import variable_names
from slayer.core.warnings import GraphQLNameWarning, SlayerWarning
from slayer.engine.definitions import running_dialect, running_field
from slayer.engine.field_dependency import definition_reads
from slayer.engine.param_binding import aggregation_parameter_names
from slayer.engine.query_engine import SlayerQueryEngine

# Member names the GraphQL API cannot expose (exact case).
GRAPHQL_RESERVED_MEMBER_NAMES: frozenset[str] = frozenset({"aggregate", "and", "or", "not", "null", "true", "false"})

GRAPHQL_NAME = re.compile(r"[_A-Za-z]\w*", re.ASCII)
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
                          "_AggregateFunctions", "_AggregateFunctionsWhere", "_AggregateFunctionsOrder",
                          "_NumericField", "_Field", "_Variables")
_FUNCTION_TYPE_KINDS = ("Aggregate", "AggregateWhere", "AggregateOrder")
_TIME_TYPE_KINDS = ("Time", "TimeWhere", "TimeOrder")
_NAME_ADVICE = "name the relationships so that each has a token of its own"

SkipKind = Literal["datasource", "dataset", "semantic_model", "field", "metric", "relationship", "aggregation",
                   "granularity"]
MemberKind = Literal["field", "metric", "relationship", "aggregation"]
SkipReason = Literal["invalid name", "reserved name", "collision", "coinciding type names", "needs a variable",
                     "not a simple path", "unaddressable relationship", "failed to load", "failed to build"]
_Key = tuple[str, str]
_INVALID_NAME: Final = "invalid name"
_RESERVED_NAME: Final = "reserved name"
_COINCIDING_TYPE_NAMES: Final = "coinciding type names"
_NEEDS_A_VARIABLE: Final = "needs a variable"


class SkippedName(BaseModel):
    """A name the GraphQL API leaves out: where it is, its kind, why, and the words that differ per entry."""

    model_config = ConfigDict(frozen=True)

    datasource: str
    dataset: str | None = None
    member: str | None = None
    kind: SkipKind
    reason: SkipReason
    detail: str | None = None
    # The functions whose ``where`` and ``orderBy`` inputs alone leave the member out; none: every type does.
    functions: tuple[str, ...] = ()


class AdjustedName(BaseModel):
    """A datasource or dataset name the GraphQL API writes another way."""

    model_config = ConfigDict(frozen=True)

    datasource: str
    dataset: str | None = None
    original: str
    name: str


class OfferedFunction(BaseModel):
    """A function under ``aggregate``: the exposed fields it takes, the parameters a caller sets, in argument order,
    and the exposed fields each field parameter takes, by parameter name."""

    model_config = ConfigDict(frozen=True)

    fields: list[str]
    parameters: list[AggregationParameter] = Field(default_factory=list)
    choices: dict[str, list[str]] = Field(default_factory=dict)


class GraphQLNames(BaseModel):
    """The GraphQL name of each exposed datasource and dataset, and every name adjusted or left out."""

    namespaces: dict[str, str] = Field(default_factory=dict)
    datasets: dict[str, dict[str, str]] = Field(default_factory=dict)
    adjusted: list[AdjustedName] = Field(default_factory=list)
    skipped: list[SkippedName] = Field(default_factory=list)
    # The functions under ``aggregate`` of each exposed dataset, by datasource and dataset.
    functions: dict[str, dict[str, dict[str, OfferedFunction]]] = Field(default_factory=dict)

    def offered(self, *, datasource: str, dataset: str) -> dict[str, OfferedFunction]:
        """The functions under ``aggregate`` of an exposed dataset."""
        return self.functions.get(datasource, {}).get(dataset, {})

    def left_out(self, *, datasource: str, dataset: str) -> set[tuple[str, str]]:
        """The ``(kind, name)`` of each member of a dataset that is left out."""
        return {(s.kind, s.member) for s in self.skipped
                if s.datasource == datasource and s.dataset == dataset and s.member is not None and not s.functions}

    def shadowed(self, *, datasource: str, dataset: str) -> dict[str, set[str]]:
        """Each function of a dataset with the fields its ``where`` and ``orderBy`` inputs leave out for a
        parameter of their name."""
        out: dict[str, set[str]] = {}
        for s in self.skipped:
            if s.datasource == datasource and s.dataset == dataset and s.member is not None:
                for function in s.functions:
                    out.setdefault(function, set()).add(s.member)
        return out


def valid_graphql_name(name: str) -> bool:
    """Whether ``name`` is a GraphQL name that GraphQL does not reserve for itself (a leading ``__``)."""
    return GRAPHQL_NAME.fullmatch(name) is not None and not name.startswith("__")


def adjusted_name(name: str) -> str:
    """``name`` as a GraphQL name: other characters become ``_``, a leading digit gets a ``_`` prefix."""
    adjusted = re.sub(r"\W", "_", name, flags=re.ASCII)
    return f"_{adjusted}" if adjusted[:1].isdigit() else adjusted


def name_problem(name: str, *, member: bool) -> tuple[SkipReason, str] | None:
    """Why the GraphQL API cannot give ``name`` to a member, with the detail; ``member`` adds the reserved names."""
    if GRAPHQL_NAME.fullmatch(name) is None:
        return _INVALID_NAME, "not a valid GraphQL name"
    if name.startswith("__"):
        return _INVALID_NAME, "GraphQL reserves names that start with '__'"
    if member and name in GRAPHQL_RESERVED_MEMBER_NAMES:
        return _RESERVED_NAME, "the GraphQL API uses this name itself"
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
            problem = _RESERVED_NAME, "a time object's own value field has the name"
        if problem is None:
            exposed.append(granularity)
        else:
            skipped.append(SkippedName(datasource=datasource, member=granularity.name, kind="granularity",
                                       reason=problem[0], detail=problem[1]))
    return exposed, skipped


def graphql_hops(
    dataset: SlayerDataset, *, universe: dict[str, SlayerDataset], exposed: Collection[str],
) -> list[OrientedRelationship]:
    """The relationship hops that become fields of ``dataset``'s types, reverse hops included: those the engine
    addresses among every dataset of the ``universe``, to an ``exposed`` dataset."""
    return [edge for edge in addressable_hops(dataset=dataset, datasets_by_name=universe)
            if edge.to in exposed and isinstance(canonical_token(edge), str)]


def hop_token(edge: OrientedRelationship) -> str:
    """A GraphQL hop's token: always a name (``graphql_hops`` keeps no generated hop)."""
    token = canonical_token(edge)
    assert isinstance(token, str)
    return token


def hop_field_name(edge: OrientedRelationship) -> str:
    """A hop's field name: its token, or the far dataset's GraphQL name when the token is that dataset's name."""
    token = hop_token(edge)
    return adjusted_name(token) if token == edge.to else token


def unexposed_members(
    dataset: SlayerDataset, *, datasource: str, universe: dict[str, SlayerDataset], exposed: Collection[str],
    needing: dict[str, list[str]],
) -> list[SkippedName]:
    """Every member of ``dataset`` left out, ``needing`` its fields that need a variable GraphQL cannot name. Within a
    type the first name wins: dimensions, saved metrics, then relationships, each listed by its token. A relationship
    to the dataset itself is left out too."""
    out: list[SkippedName] = []
    taken: dict[str, str] = {}
    named: list[tuple[str, str, MemberKind]] = [
        *((f.name, f.name, "field") for f in dataset.listed_fields),
        *((m.name, m.name, "metric") for m in dataset.listed_metrics if m.name is not None),
        *((hop_token(e), hop_field_name(e), "relationship")
          for e in graphql_hops(dataset, universe=universe, exposed=exposed)),
    ]
    needs = {**{("field", f): v for f, v in needing.items()},
             **{("metric", m): v for m, v in metrics_needing_variables(dataset)}}
    for member, name, kind in named:
        problem = _member_problem(member, name=name, kind=kind, needing=needs, taken=taken)
        if problem is None:
            taken[name] = kind
        else:
            out.append(SkippedName(datasource=datasource, dataset=dataset.name, member=member, kind=kind,
                                   reason=problem[0], detail=problem[1]))
    out.extend(SkippedName(datasource=datasource, dataset=dataset.name, member=r.name or r.to, kind="relationship",
                           reason="not a simple path", detail="it leads back to its own dataset")
               for r in dataset.relationships if r.to == dataset.name)
    return [*out, *_aggregation_skips(dataset, datasource=datasource)]


def _member_problem(
    member: str, *, name: str, kind: MemberKind, needing: dict[tuple[str, str], list[str]], taken: dict[str, str],
) -> tuple[SkipReason, str] | None:
    """Why the member ``name`` is left out of its type: its name, a variable its field or metric needs that GraphQL
    cannot name (``needing``, by kind and member), or a collision."""
    problem = name_problem(name, member=True)
    needed = needing.get((kind, member))
    if problem is None and needed:
        unset = ", and the dataset sets no default" if kind == "metric" else ""
        problem = _NEEDS_A_VARIABLE, f"it needs the variable {', '.join(needed)}, which a GraphQL client cannot name{unset}"
    if problem is None and name in taken:
        problem = "collision", f"the {taken[name]} {name!r} has the name"
    return problem


def _aggregation_skips(dataset: SlayerDataset, *, datasource: str) -> list[SkippedName]:
    """Each custom aggregation of ``dataset`` left out for its name."""
    out: list[SkippedName] = []
    for aggregation in dataset.aggregations:
        if aggregation.name.lower() == ROW_COUNT:
            problem = _RESERVED_NAME, "count under aggregate is the row count"
        elif aggregation.name in custom_aggregations(dataset):
            problem = name_problem(aggregation.name, member=False)
        else:
            continue
        if problem is not None:
            out.append(SkippedName(datasource=datasource, dataset=dataset.name, member=aggregation.name,
                                   kind="aggregation", reason=problem[0], detail=problem[1]))
    return out


def parameter_choices(dataset: SlayerDataset, *, kind: ParameterKind, left_out: set[tuple[str, str]]) -> list[str]:
    """The exposed fields a field parameter of ``kind`` takes: the values of its enum."""
    return [f for f in parameter_fields(dataset, kind=kind) if ("field", f) not in left_out]


def _caller_parameters(
    dataset: SlayerDataset, *, function: str, fields: list[str], left_out: set[tuple[str, str]],
    data_source_type: str | None,
) -> OfferedFunction | tuple[SkipReason, str] | None:
    """``function`` with the parameters a caller sets and their choices, or why it is skipped, or ``None`` when a
    required field parameter has no field to take. A defaulted parameter that GraphQL cannot name, or with no field
    to take, is no argument."""
    try:
        names = aggregation_parameter_names(dataset, agg=function, data_source_type=data_source_type)
    except SlayerError as e:  # the engine cannot read the expression on this dialect
        return "failed to build", str(e)
    parameters = aggregation_parameters(dataset, agg=function, names=names)
    choices = {p.name: parameter_choices(dataset, kind=p.kind, left_out=left_out)
               for p in parameters if p.kind != "number"}
    usable: list[AggregationParameter] = []
    for parameter in parameters:
        problem = name_problem(parameter.name, member=False)
        if problem is not None:
            if parameter.required:
                return _INVALID_NAME, f"its parameter {parameter.name!r} has no default, and {problem[1]}"
            continue
        if choices.get(parameter.name) == []:
            if parameter.required:
                return None
            continue
        usable.append(parameter)
    return OfferedFunction(fields=fields, parameters=usable,
                           choices={p.name: choices[p.name] for p in usable if p.name in choices})


def exposed_functions(
    dataset: SlayerDataset, *, datasource: str, left_out: set[tuple[str, str]], data_source_type: str | None,
) -> tuple[dict[str, OfferedFunction], list[SkippedName]]:
    """Each function under ``aggregate`` with the exposed fields it takes and its parameters, built-ins by name, then
    the dataset's own; and each function left out for a parameter GraphQL cannot name or an expression the engine
    cannot read on the datasource's dialect."""
    by_function: dict[str, list[str]] = {}
    for field, aggregations in offered_aggregations(dataset).items():
        if ("field", field) in left_out:
            continue
        for aggregation in aggregations:
            if ("aggregation", aggregation) not in left_out:
                by_function.setdefault(aggregation, []).append(field)
    custom = custom_aggregations(dataset)
    order = [*sorted(n for n in by_function if n not in custom), *(n for n in custom if n in by_function)]
    offered: dict[str, OfferedFunction] = {}
    skipped: list[SkippedName] = []
    for function in order:
        found = _caller_parameters(dataset, function=function, fields=by_function[function], left_out=left_out,
                                   data_source_type=data_source_type)
        if isinstance(found, OfferedFunction):
            offered[function] = found
        elif found is not None:
            skipped.append(SkippedName(datasource=datasource, dataset=dataset.name, member=function,
                                       kind="aggregation", reason=found[0], detail=found[1]))
    return offered, skipped


def parameter_collisions(
    dataset: SlayerDataset, *, datasource: str, functions: dict[str, OfferedFunction],
) -> list[SkippedName]:
    """Each exposed field that has the name of a parameter of a function taking it, once, with those functions: the
    parameter keeps the name in the function's ``where`` and ``orderBy`` inputs."""
    by_field: dict[str, list[str]] = {}
    for function, offered in functions.items():
        parameters = {p.name for p in offered.parameters}
        for field in offered.fields:
            if field in parameters:
                by_field.setdefault(field, []).append(function)
    return [SkippedName(
        datasource=datasource, dataset=dataset.name, member=field, kind="field", reason="collision",
        detail=f"the parameter {field!r} of {', '.join(found)} has the name, so the where and orderBy inputs of "
               f"{'that function leave' if len(found) == 1 else 'those functions leave'} the field out; it stays "
               "selectable",
        functions=tuple(found)) for field, found in by_field.items()]


def time_fields(dataset: SlayerDataset, *, left_out: set[tuple[str, str]]) -> list[str]:
    """The exposed fields that are time objects: a date or a timestamp with the time role."""
    return [f.name for f in dataset.fields
            if not f.hidden and f.axis_candidate and ("field", f.name) not in left_out]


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
            refused[original] = _RESERVED_NAME, f"the GraphQL API uses the name {name!r} itself"
        elif not valid_graphql_name(name):
            refused[original] = _INVALID_NAME, f"its GraphQL name {name!r} starts with '__'"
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


def nameable_variable(name: str) -> bool:
    """Whether a GraphQL client can give the query variable ``name``: a GraphQL name that GraphQL does not keep."""
    return valid_graphql_name(name)


def _variable_problem(dataset: SlayerDataset) -> tuple[SkipReason, str] | None:
    """Why a GraphQL query cannot run on ``dataset``: a query variable with no default that a GraphQL client cannot
    name and that its SQL, a filter or a field reads (a saved metric's is a member skip)."""
    surfaces = dataset.model_copy(update={"metrics": []})
    required = [name for name in extract_dataset_variables(surfaces, fields=False).required
                if not nameable_variable(name)]
    if not required:
        return None
    return _NEEDS_A_VARIABLE, (f"its query needs the variable {', '.join(sorted(required))}, which a GraphQL client "
                               "cannot name")


def metrics_needing_variables(dataset: SlayerDataset) -> list[tuple[str, list[str]]]:
    """Each named saved metric, in model order, with the variables it needs that the dataset gives no default and
    that a GraphQL client cannot name."""
    defaults = set(dataset.query_variables or {})
    out: list[tuple[str, list[str]]] = []
    for metric in dataset.metrics:
        needed = sorted(v for v in set(variable_names(metric.text)) - defaults if not nameable_variable(v))
        if needed and metric.name is not None:
            out.append((metric.name, needed))
    return out


def fields_needing_variables(
    universe: Mapping[str, SlayerDataset], *, data_source_type: str | None,
) -> dict[str, dict[str, list[str]]]:
    """By dataset, each field whose SQL or filter as a ``data_source_type`` datasource runs it, or the definition of a
    field it reads on any dataset of the ``universe``, needs a variable that field's dataset gives no default and a
    GraphQL client cannot name, with those variables."""
    reachable, dialect = dict(universe), running_dialect(data_source_type)
    needed: dict[tuple[str, str], set[str]] = {}
    reads: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for host in universe.values():
        for field in (running_field(f, ds_type=data_source_type) for f in host.fields):
            key = (host.name, field.name)
            bare = {name for text in (field.definition_sql, field.filter, *field.native_texts) if text
                    for name in extract_variable_refs(text)[0]}
            needed[key] = {v for v in bare - set(host.query_variables or {}) if not nameable_variable(v)}
            reads[key] = set(definition_reads(field=field, host=host, reachable=reachable, dialect=dialect)) - {key}
    changed = True
    while changed:
        changed = False
        for key, read in reads.items():
            grown = needed[key].union(*(needed.get(r, set()) for r in read))
            changed = changed or grown != needed[key]
            needed[key] = grown
    out: dict[str, dict[str, list[str]]] = {}
    for (owner, name), found in needed.items():
        if found:
            out.setdefault(owner, {})[name] = sorted(found)
    return out


def _queryable(
    datasets: list[SlayerDataset], *, datasource: str, skipped: list[SkippedName], rules: MemberRules,
) -> list[SlayerDataset]:
    """The non-hidden datasets a GraphQL query can run on; one with a reserved variable, or with a variable that has
    no default and that a GraphQL client cannot name, is left out."""
    out: list[SlayerDataset] = []
    for dataset in datasets:
        if dataset.hidden:
            continue
        problem = rules.variable_problem(dataset)
        if problem is None:
            out.append(dataset)
        else:
            skipped.append(SkippedName(datasource=datasource, dataset=dataset.name, kind="dataset",
                                       reason=problem[0], detail=problem[1]))
    return out


class Decided(BaseModel):
    """What the rules that read one dataset's members decide: members left out, functions and time fields."""

    unexposed: list[SkippedName]
    functions: dict[str, OfferedFunction]
    times: list[str]
    unaddressable: list[SkippedName]

    @property
    def left_out(self) -> set[tuple[str, str]]:
        return {(s.kind, s.member) for s in self.unexposed if s.member is not None and not s.functions}


class MemberRules:
    """The per-dataset decisions, kept by the content of the dataset and of its relationship neighbours."""

    def __init__(self) -> None:
        self._kept: dict[tuple[str, ...], Decided] = {}
        self._used: set[tuple[str, ...]] = set()
        self._contents: dict[int, tuple[SlayerDataset, str]] = {}
        self._variables: dict[str, tuple[SkipReason, str] | None] = {}
        self._variables_used: set[str] = set()

    def _content(self, dataset: SlayerDataset) -> str:
        found = self._contents.get(id(dataset))
        if found is None or found[0] is not dataset:
            found = self._contents[id(dataset)] = (dataset, dataset.model_dump_json())
        return found[1]

    def variable_problem(self, dataset: SlayerDataset) -> tuple[SkipReason, str] | None:
        """Why a GraphQL query cannot run on ``dataset`` for its variables, decided again only when it changed."""
        content = self._content(dataset)
        if content not in self._variables:
            self._variables[content] = _variable_problem(dataset)
        self._variables_used.add(content)
        return self._variables[content]

    def decided_all(
        self, *, datasource: str, data_source_type: str | None, in_play: dict[str, SlayerDataset],
        universe: dict[str, SlayerDataset],
    ) -> dict[str, Decided]:
        """The decisions for each dataset ``in_play``, by name, among every dataset of the ``universe``, on the
        dialect of ``data_source_type``."""
        index = _neighbour_index(universe)
        needing = fields_needing_variables(universe, data_source_type=data_source_type)
        return {name: self.decided(dataset, datasource=datasource, data_source_type=data_source_type,
                                   in_play=in_play, universe=universe, neighbours=index[name],
                                   needing=needing.get(name, {}))
                for name, dataset in in_play.items()}

    def decided(
        self, dataset: SlayerDataset, *, datasource: str, data_source_type: str | None,
        in_play: dict[str, SlayerDataset], universe: dict[str, SlayerDataset], neighbours: set[str],
        needing: dict[str, list[str]],
    ) -> Decided:
        """The decisions for ``dataset`` among the datasets ``in_play`` and every dataset of the ``universe``,
        decided again only when its content, a neighbour's, which neighbours are in play, the fields ``needing`` a
        variable GraphQL cannot name, or the datasource type changed."""
        exposed = sorted(n for n in neighbours if n in in_play)
        key = (datasource, data_source_type or "", self._content(dataset),
               *sorted(self._content(universe[n]) for n in neighbours), "|", *exposed, "|", repr(sorted(needing.items())))
        found = self._kept.get(key)
        if found is None:
            local = {n: universe[n] for n in neighbours} | {dataset.name: dataset}
            shown = {*exposed, dataset.name}
            unexposed = unexposed_members(dataset, datasource=datasource, universe=local, exposed=shown,
                                          needing=needing)
            left_out = {(s.kind, s.member) for s in unexposed if s.member is not None}
            functions, dropped = exposed_functions(dataset, datasource=datasource, left_out=left_out,
                                                   data_source_type=data_source_type)
            unexposed = [*unexposed, *dropped,
                         *parameter_collisions(dataset, datasource=datasource, functions=functions)]
            found = self._kept[key] = Decided(
                unexposed=unexposed, functions=functions,
                times=time_fields(dataset, left_out=left_out),
                unaddressable=_unaddressable(local, datasource=datasource, of=dataset.name, exposed=shown))
        self._used.add(key)
        return found

    def prune(self) -> None:
        """Forget every decision not used since the last prune."""
        self._kept = {k: v for k, v in self._kept.items() if k in self._used}
        self._variables = {k: v for k, v in self._variables.items() if k in self._variables_used}
        self._used, self._variables_used = set(), set()
        self._contents = {}


def _neighbour_index(universe: dict[str, SlayerDataset]) -> dict[str, set[str]]:
    """Each dataset with those it has a relationship to or from, and the time spine."""
    index: dict[str, set[str]] = {name: set() for name in universe}
    for name, dataset in universe.items():
        for relationship in dataset.relationships:
            if relationship.to in universe and relationship.to != name:
                index[name].add(relationship.to)
                index[relationship.to].add(name)
    if TIME_SPINE_DATASET in universe:
        for name in universe:
            if name != TIME_SPINE_DATASET:
                index[name].add(TIME_SPINE_DATASET)
        index[TIME_SPINE_DATASET] = set(universe) - {TIME_SPINE_DATASET}
    return index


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
    names: _Round, *, by_datasource: dict[str, list[SlayerDataset]], stored: dict[str, list[SlayerDataset]],
    rules: MemberRules, types: Mapping[str, str | None],
) -> dict[_Key, SkippedName]:
    """Each dataset whose type names are invalid, or meet a fixed type, a namespace type or another dataset's."""
    fixed = {namespace_type_name(n): f"the namespace type of {ds!r}" for ds, n in names.namespaces.items()}
    fixed.update(dict.fromkeys(FIXED_TYPE_NAMES, "a type of the GraphQL API itself"))
    owned: dict[_Key, list[str]] = {}
    for datasource, datasets in names.datasets.items():
        in_play = {d.name: d for d in by_datasource[datasource] if d.name in datasets}
        decided = rules.decided_all(datasource=datasource, data_source_type=types.get(datasource), in_play=in_play,
                                    universe={d.name: d for d in stored[datasource]})
        for dataset_name, field in datasets.items():
            owned[(datasource, dataset_name)] = dataset_type_names(
                stem=f"{names.namespaces[datasource]}_{field}", functions=decided[dataset_name].functions,
                times=decided[dataset_name].times)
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
    # Every other type name is the stem and names the member rule already passed, so the stem decides validity.
    if not valid_graphql_name(type_names[0]):
        return _INVALID_NAME, f"its type name {type_names[0]!r} is not a valid GraphQL name"
    for name in type_names:
        if name in fixed:
            return _COINCIDING_TYPE_NAMES, f"its type name {name!r} is {fixed[name]}"
        rivals = sorted(f"{ds}.{ds_name}" for ds, ds_name in owners[name] if (ds, ds_name) != key)
        if rivals:
            return _COINCIDING_TYPE_NAMES, f"its type name {name!r} is also one of {', '.join(map(repr, rivals))}"
    return None


def _add_datasets(out: GraphQLNames, *, datasource: str, datasets: dict[str, str], decided: dict[str, Decided]) -> None:
    """``out`` gains the adjusted names of ``datasource``'s exposed ``datasets`` and their skipped members; an
    unaddressable pair is listed once from each end."""
    pairs: dict[frozenset[str], SkippedName] = {}
    for dataset_name, field in datasets.items():
        if field != dataset_name:
            out.adjusted.append(AdjustedName(datasource=datasource, dataset=dataset_name, original=dataset_name,
                                             name=field))
        out.skipped.extend(decided[dataset_name].unexposed)
        out.functions.setdefault(datasource, {})[dataset_name] = decided[dataset_name].functions
        for skip in decided[dataset_name].unaddressable:
            pairs.setdefault(frozenset((skip.dataset or "", skip.member or "")), skip)
    for skip in pairs.values():
        out.skipped.extend((skip, skip.model_copy(update={"dataset": skip.member, "member": skip.dataset})))


def graphql_names(
    datasets_by_datasource: dict[str, list[SlayerDataset]], *, data_source_types: Mapping[str, str | None] | None = None,
    rules: MemberRules | None = None,
) -> GraphQLNames:
    """The GraphQL names of the stored models; only datasources and datasets that expose something claim a name.
    A dataset left out for its type names stays out of the next pass, until no more are left out. Aggregations are
    read on the dialect of each datasource's type in ``data_source_types``, an unknown one as the engine reads it.
    ``rules`` keeps the per-dataset decisions between calls."""
    rules = MemberRules() if rules is None else rules
    types: Mapping[str, str | None] = data_source_types or {}
    skipped: list[SkippedName] = []
    by_datasource = {ds: _queryable(datasets, datasource=ds, skipped=skipped, rules=rules)
                     for ds, datasets in sorted(datasets_by_datasource.items())}
    type_skips: dict[_Key, SkippedName] = {}
    while True:
        names = _round(by_datasource, excluded=set(type_skips))
        found = _type_skips(names, by_datasource=by_datasource, stored=datasets_by_datasource, rules=rules,
                            types=types)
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
        _add_datasets(out, datasource=datasource, datasets=datasets, decided=rules.decided_all(
            datasource=datasource, data_source_type=types.get(datasource), in_play=in_play,
            universe={d.name: d for d in datasets_by_datasource[datasource]}))
    out.skipped.sort(key=lambda s: (s.datasource, s.dataset or "", s.kind, s.member or ""))
    return out


def _unaddressable(
    datasets_by_name: dict[str, SlayerDataset], *, datasource: str, of: str, exposed: Collection[str],
) -> list[SkippedName]:
    """Each pair of ``exposed`` datasets with ``of`` joined by relationships the engine cannot address by a token,
    once, from its first end."""
    out: list[SkippedName] = []
    for pair in unaddressable_pairs(datasets_by_name=datasets_by_name):
        if of in (pair.source_dataset, pair.to) and {pair.source_dataset, pair.to} <= set(exposed):
            detail = f"the relationships between {pair.source_dataset!r} and {pair.to!r} have no token of their " \
                     f"own; {_NAME_ADVICE}"
            out.append(SkippedName(datasource=datasource, dataset=pair.source_dataset, member=pair.to,
                                   kind="relationship", reason="unaddressable relationship", detail=detail))
    return out


def graphql_name_warnings(
    *, before: dict[str, list[SlayerDataset]], after: dict[str, list[SlayerDataset]], saved: SlayerDataset,
    data_source_types: Mapping[str, str | None] | None = None, rules: MemberRules | None = None,
) -> list[GraphQLNameWarning]:
    """The save warnings of ``saved``: every name left out in it, and every name in another dataset that the save
    leaves out, and its saved metrics whose query needs a variable GraphQL cannot pass. A skip a datasource's name or
    configuration causes is no dataset's to warn about, nor a field that stays in the API."""
    rules = MemberRules() if rules is None else rules
    was = {_identity(s) for s in graphql_names(before, data_source_types=data_source_types, rules=rules).skipped}
    found = (_skip_warning(skip, saved=saved, was=was)
             for skip in graphql_names(after, data_source_types=data_source_types, rules=rules).skipped)
    warned = [w for w in found if w is not None]
    metric_warning = _metric_variable_warning(saved)
    return warned if metric_warning is None else [*warned, metric_warning]


def _skip_warning(
    skip: SkippedName, *, saved: SlayerDataset, was: Collection[tuple[object, ...]],
) -> GraphQLNameWarning | None:
    """The warning the save of ``saved`` gives for ``skip``: its own or a new one, of a dataset's member, or of a
    dataset skipped for a collision; a field that needs a variable gets none, a metric one from
    ``_metric_variable_warning``."""
    kind, dataset = skip.kind, skip.dataset
    if dataset is None or skip.functions or kind in ("datasource", "semantic_model", "granularity"):
        return None
    if (skip.datasource, dataset) != (saved.data_source, saved.name) and _identity(skip) in was:
        return None
    if kind == "dataset" and skip.reason not in ("collision", _COINCIDING_TYPE_NAMES):
        return None
    if kind in ("metric", "field") and skip.reason == _NEEDS_A_VARIABLE:
        return None
    return GraphQLNameWarning(data_source=skip.datasource, dataset=dataset, member=skip.member, member_kind=kind,
                              reason=skip.reason, detail=skip.detail)


def _metric_variable_warning(saved: SlayerDataset) -> GraphQLNameWarning | None:
    """One warning naming every saved metric of ``saved`` that needs a variable GraphQL cannot pass."""
    needing = metrics_needing_variables(saved)
    if not needing or saved.hidden:
        return None
    variables = sorted({v for _name, needed in needing for v in needed})
    named = "" if len(needing) == 1 else f" of the saved metrics {', '.join(n for n, _ in needing)}"
    return GraphQLNameWarning(
        data_source=saved.data_source, dataset=saved.name, member=needing[0][0], member_kind="metric",
        reason=_NEEDS_A_VARIABLE,
        detail=f"the GraphQL API cannot pass the variable{'s' if len(variables) > 1 else ''} "
               f"{', '.join(variables)}{named}: it is no GraphQL name a client can give, and the dataset sets no "
               f"default, so it leaves {'the metric' if len(needing) == 1 else 'those metrics'} out")


class NameWarnings:
    """The save-warning provider of the GraphQL names; keeps the per-dataset decisions between saves."""

    def __init__(self) -> None:
        self._rules = MemberRules()
        self._lock = threading.Lock()

    def __call__(
        self, *, before: dict[str, list[SlayerDataset]], after: dict[str, list[SlayerDataset]], saved: SlayerDataset,
        data_source_types: Mapping[str, str | None],
    ) -> Sequence[SlayerWarning]:
        with self._lock:
            try:
                return graphql_name_warnings(before=before, after=after, saved=saved,
                                             data_source_types=data_source_types, rules=self._rules)
            finally:
                self._rules.prune()


def register_name_warnings(engine: SlayerQueryEngine) -> None:
    """Make every dataset save through ``engine`` warn about the names the GraphQL API cannot expose."""
    engine.save_warning_providers.append(NameWarnings())


def _identity(skip: SkippedName) -> tuple[str, str | None, str | None, str, str, tuple[str, ...]]:
    """A skip without its detail, which names rivals that a save can add to."""
    return skip.datasource, skip.dataset, skip.member, skip.kind, skip.reason, skip.functions
