"""The dataset model behind the GraphQL schema: each exposed dataset's members, functions and relationships."""

from __future__ import annotations

import logging
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping
from typing import Any

from graphql import GraphQLSchema
from pydantic import BaseModel, ConfigDict, Field

from slayer.core.aggregation_eligibility import AggregationParameter
from slayer.core.granularity import CustomGranularity
from slayer.core.query import extract_dataset_variables, extract_variable_refs, mode_a_texts
from slayer.core.syntax import variable_names
from slayer.graphql.names import (
    hop_token,
    TIME_VALUE_FIELD,
    AdjustedName,
    GraphQLNames,
    OfferedFunction,
    SkippedName,
    graphql_hops,
    hop_field_name,
    nameable_variable,
)
from slayer.core.models import SlayerDataset
from slayer.core.relationship_walker import OrientedRelationship, provably_to_one
from slayer.graphql.members import (
    COUNT,
    Member,
    ReturnedType,
    ReturnedTypes,
    dimensions,
    function_description,
    functions,
    parameter_description,
    row_count,
    saved_metrics,
)

logger = logging.getLogger(__name__)
COMBINATORS = frozenset({"and", "or", "not"})
AGGREGATE = "aggregate"
ANSWERS_PER_SCHEMA = 32
# Answers a dataset root field during execution, which runs no query.
Resolver = Callable[..., Any]


class Call(BaseModel):
    """One call of a function under ``aggregate``: the function and its arguments in name order."""

    model_config = ConfigDict(frozen=True)

    function: str
    arguments: tuple[tuple[str, float | str], ...] = ()

    @classmethod
    def of(cls, function: str, *, arguments: Mapping[str, Any]) -> Call:
        """The call of ``function`` with ``arguments``: a null argument is no argument, a number is a float."""
        given = tuple((name, float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else value)
                      for name, value in sorted(arguments.items()) if value is not None)
        return cls(function=function, arguments=given)

    def __hash__(self) -> int:
        return hash((self.function, self.arguments))


# A path of schema field names; the segment below ``aggregate``, other than ``count``, is a ``Call``.
SchemaPath = tuple[str | Call, ...]


def function_input(
    value: Mapping[str, Any], *, parameters: list[AggregationParameter],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """A function's ``where`` or ``orderBy`` input split into its parameter keys and its field keys; a key with the
    name of a parameter is the parameter."""
    names = {p.name for p in parameters}
    return ({k: v for k, v in value.items() if k in names}, {k: v for k, v in value.items() if k not in names})


class Variable(BaseModel):
    """A query variable of one dataset as a GraphQL client gives it: whether every query on the dataset needs it
    (its SQL, a filter or a field reads it with no default), its default, whether its SQL, a filter or a field reads
    it, and the saved metrics that read it."""

    name: str
    required: bool
    default: Any = None
    in_sql: bool = False
    metrics: list[str] = Field(default_factory=list)


class RootVariable(BaseModel):
    """A field of a root field's variables input: the datasets that read the variable, the root dataset first, those
    among them that give it no default, and of those the ones only whose saved metrics read it, with those metrics."""

    name: str
    required: bool
    default: Any = None
    datasets: list[str]
    undefaulted: list[str] = Field(default_factory=list)
    metrics: dict[str, list[str]] = Field(default_factory=dict)


def dataset_variables(dataset: SlayerDataset) -> dict[str, Variable]:
    """The query variables of ``dataset`` a GraphQL client can name, declared ones first, then by name; one only its
    fields or saved metrics use is required by no query that does not read them."""
    referenced = extract_dataset_variables(dataset)
    surfaces = dataset.model_copy(update={"metrics": []})
    required = extract_dataset_variables(surfaces, fields=False).required
    in_sql = extract_dataset_variables(surfaces)
    read_by_sql = {*in_sql.required, *in_sql.optional}
    metrics: dict[str, list[str]] = {}
    for metric in dataset.metrics:
        for name in dict.fromkeys(variable_names(metric.text)):
            if metric.name is not None:
                metrics.setdefault(name, []).append(metric.name)
    names = dict.fromkeys([*dataset.query_variables, *sorted({*referenced.required, *referenced.optional})])
    return {name: Variable(name=name, required=name in required, default=dataset.query_variables.get(name),
                           in_sql=name in read_by_sql, metrics=metrics.get(name, []))
            for name in names if nameable_variable(name)}


class Hop(BaseModel):
    """A relationship field: the token a query reads it by, the dataset it leads to, and whether it is to-one."""

    token: str
    target: str
    to_one: bool
    description: str | None = None


class DatasetSpec(BaseModel):
    """The fields of one dataset's types, by GraphQL field name."""

    name: str
    description: str | None = None
    members: dict[str, Member] = Field(default_factory=dict)
    functions: dict[str, dict[str, Member]] = Field(default_factory=dict)
    function_descriptions: dict[str, str | None] = Field(default_factory=dict)
    # Each function's parameters a caller sets, in argument order.
    parameters: dict[str, list[AggregationParameter]] = Field(default_factory=dict)
    # The values of each field enum the parameters use, by parameter kind.
    parameter_fields: dict[str, list[str]] = Field(default_factory=dict)
    # Each function's fields that its ``where`` and ``orderBy`` inputs leave out for a parameter of their name.
    shadowed: dict[str, set[str]] = Field(default_factory=dict)
    variables: dict[str, Variable] = Field(default_factory=dict)
    #: Every query variable the dataset declares or reads, a GraphQL client can name it or not.
    query_variables: set[str] = Field(default_factory=set)
    parameter_descriptions: dict[str, dict[str, str]] = Field(default_factory=dict)
    hops: dict[str, Hop] = Field(default_factory=dict)
    count: Member = Field(default_factory=row_count)

    def aggregation(self, path: SchemaPath) -> Member | None:
        """The metric a path below ``aggregate`` names: ``(count,)`` or ``(Call, field)``."""
        if path == (COUNT,):
            return self.count
        if len(path) == 2 and isinstance(path[0], Call) and isinstance(path[1], str):
            return self.functions.get(path[0].function, {}).get(path[1])
        return None


class Resolved(BaseModel):
    """A member a schema path names: the relationship tokens that lead to it, and its granularity, if any."""

    member: Member
    tokens: tuple[str, ...]
    grain: str | None = None
    # For a field under a function: the call, the field, the function's parameters, and the GraphQL path of the
    # function, which names an argument in an error.
    call: Call | None = None
    field: str | None = None
    parameters: list[AggregationParameter] = Field(default_factory=list)
    site: str = ""


def _resolved_member(member: Member, *, rest: SchemaPath, tokens: tuple[str, ...]) -> Resolved | None:
    """``member`` read through the fields ``rest`` below it: none, or a time member's value or granularity."""
    if not member.is_time:
        return None if rest else Resolved(member=member, tokens=tokens)
    if len(rest) == 1 and isinstance(grain := rest[0], str) and (
            grain == TIME_VALUE_FIELD or member.grain(grain) is not None):
        return Resolved(member=member, tokens=tokens, grain=None if grain == TIME_VALUE_FIELD else grain)
    return None


class DatasetEntry(BaseModel):
    """A dataset root field: its schema path, datasource, dataset, and the datasets its relationships reach."""

    namespace: str
    field: str
    datasource: str
    dataset: str
    datasets: dict[str, DatasetSpec]

    @property
    def path(self) -> str:
        """The root field's schema path, such as ``demo.orders``."""
        return f"{self.namespace}.{self.field}"

    @property
    def root(self) -> DatasetSpec:
        return self.datasets[self.dataset]

    def variables(self) -> list[RootVariable]:
        """The fields of the root field's variables input: each variable of the root dataset, then each variable
        that the SQL, a filter, a field or a saved metric of a dataset reached through relationship fields reads; one
        name is one field. A field is required only when every query on the root dataset needs its variable."""
        found: dict[str, RootVariable] = {}
        for spec in self._reached():
            own = spec.name == self.dataset
            for variable in spec.variables.values():
                if not own and not variable.in_sql and not variable.metrics:
                    continue
                field = found.setdefault(variable.name, RootVariable(
                    name=variable.name, required=own and variable.required, default=variable.default, datasets=[]))
                field.datasets.append(spec.name)
                if variable.default is None:
                    field.undefaulted.append(spec.name)
                    if not variable.in_sql:
                        field.metrics[spec.name] = variable.metrics
        return list(found.values())

    def _reached(self) -> list[DatasetSpec]:
        """The root dataset, then each dataset its relationship fields reach, breadth first."""
        seen, reached = {self.dataset}, [self.root]
        for spec in reached:  # grows while it is read
            for hop in spec.hops.values():
                if hop.target not in seen and hop.target in self.datasets:
                    seen.add(hop.target)
                    reached.append(self.datasets[hop.target])
        return reached

    def spec_at(self, fields: tuple[str, ...]) -> DatasetSpec:
        """The dataset the relationship ``fields`` lead to from the root."""
        spec = self.root
        for field in fields:
            spec = self.datasets[spec.hops[field].target]
        return spec

    def resolve(self, path: SchemaPath) -> Resolved | None:
        """The member ``path`` names from the root dataset, or ``None``; a dimension below a to-many hop is not one."""
        spec, to_many, i = self.root, False, 0
        tokens: tuple[str, ...] = ()
        while i < len(path) - 1 and isinstance(segment := path[i], str) and segment in spec.hops:
            hop = spec.hops[segment]
            to_many = to_many or not hop.to_one
            tokens = (*tokens, hop.token)
            spec, i = self.datasets[hop.target], i + 1
        rest = path[i + 1:]
        if i < len(path) and path[i] == AGGREGATE:
            aggregation = spec.aggregation(rest)
            if aggregation is None:
                return None
            match rest:
                case (Call() as call, str() as field):
                    return Resolved(member=aggregation, tokens=tokens, call=call, field=field,
                                    parameters=spec.parameters.get(call.function, []))
                case _:
                    return Resolved(member=aggregation, tokens=tokens)
        segment = path[i] if i < len(path) else None
        member = spec.members.get(segment) if isinstance(segment, str) else None
        if member is None or (to_many and member.kind == "dimension"):
            return None
        return _resolved_member(member, rest=rest, tokens=tokens)


class SchemaMeta(BaseModel):
    """The hash of the printed schema, and the names the schema adjusted or left out."""

    schema_hash: str = Field(default="", serialization_alias="schemaHash")
    adjusted: list[AdjustedName] = Field(default_factory=list)
    skipped: list[SkippedName] = Field(default_factory=list)


class AnswerCache:
    """The encoded answers of one schema's introspection operations by document and operation name; the least
    recently used is dropped past ``size`` answers or the byte maximum a ``put`` gives, and none larger is kept."""

    def __init__(self, *, size: int = ANSWERS_PER_SCHEMA) -> None:
        self._size = size
        self._answers: OrderedDict[tuple[str, str | None], bytes] = OrderedDict()
        self._bytes = 0
        self._lock = threading.Lock()

    def get(self, key: tuple[str, str | None]) -> bytes | None:
        with self._lock:
            found = self._answers.get(key)
            if found is not None:
                self._answers.move_to_end(key)
            return found

    def put(self, key: tuple[str, str | None], answer: bytes, *, max_bytes: int) -> None:
        with self._lock:
            if len(answer) > max_bytes:
                return
            self._bytes -= len(self._answers.pop(key, b""))
            self._answers[key] = answer
            self._bytes += len(answer)
            while len(self._answers) > self._size or self._bytes > max_bytes:
                _key, dropped = self._answers.popitem(last=False)
                self._bytes -= len(dropped)


class BuiltSchema(BaseModel):
    """A generated schema, its ``_meta``, the entry of each dataset root field by namespace and field name, and the
    answers of its introspection operations."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    graphql_schema: GraphQLSchema
    meta: SchemaMeta
    entries: dict[str, dict[str, DatasetEntry]] = Field(default_factory=dict)
    answers: AnswerCache = Field(default_factory=AnswerCache)


def _relationship_description(edge: OrientedRelationship, *, datasets: dict[str, SlayerDataset]) -> str | None:
    """The description of the declared relationship ``edge`` views, when exactly one declaration matches it."""
    owner = datasets.get(edge.declaring_dataset)
    if owner is None:
        return None
    ends = {edge.to, edge.source_dataset}
    found = [r for r in owner.relationships if r.name == edge.name and r.to in ends]
    return found[0].description if len(found) == 1 else None


def _parameters(spec: DatasetSpec, *, dataset: SlayerDataset, offered: dict[str, OfferedFunction]) -> None:
    """``spec`` gains each function's parameters, their descriptions and the field enums they use."""
    for function, found in offered.items():
        if not found.parameters:
            continue
        spec.parameters[function] = found.parameters
        spec.parameter_descriptions[function] = {
            p.name: parameter_description(dataset, function=function, parameter=p) for p in found.parameters}
        for parameter in found.parameters:
            if parameter.kind != "number":
                spec.parameter_fields[parameter.kind] = found.choices[parameter.name]


def _spec(
    dataset: SlayerDataset, *, left_out: set[tuple[str, str]], offered: dict[str, OfferedFunction],
    shadowed: dict[str, set[str]], datasets: dict[str, SlayerDataset], universe: dict[str, SlayerDataset],
    returned: dict[str, ReturnedType], granularities: list[CustomGranularity], defined: list[CustomGranularity],
) -> DatasetSpec:
    """The dataset's members, functions under ``aggregate`` and relationships, less what GraphQL leaves out."""
    read = extract_dataset_variables(dataset)
    # Every dialect entry's variables, not only the one ``read`` takes: a slot name minted against these meets none.
    written = {v for _, text in mode_a_texts(dataset) for refs in extract_variable_refs(text) for v in refs}
    spec = DatasetSpec(name=dataset.name, description=dataset.description, variables=dataset_variables(dataset),
                       query_variables={*dataset.query_variables, *read.required, *read.optional, *written})
    for kind, members in (("field", dimensions(dataset, granularities=granularities, defined=defined)),
                          ("metric", saved_metrics(dataset, returned=returned))):
        spec.members.update({m.name: m for m in members if (kind, m.name) not in left_out})
    for function, members in functions(dataset, offered=offered, returned=returned).items():
        spec.functions[function] = {m.name: m for m in members}
        spec.function_descriptions[function] = function_description(dataset, function=function)
    _parameters(spec, dataset=dataset, offered=offered)
    spec.shadowed = {fn: fields for fn, fields in shadowed.items() if fn in spec.functions}
    for edge in graphql_hops(dataset, universe=universe, exposed=datasets):
        token = hop_token(edge)
        if ("relationship", token) not in left_out:
            to_one = provably_to_one(edge=edge, target_dataset=datasets[edge.to])
            spec.hops[hop_field_name(edge)] = Hop(token=token, target=edge.to, to_one=to_one,
                                                  description=_relationship_description(edge, datasets=datasets))
    return spec


def dataset_specs(
    datasets: list[SlayerDataset], *, datasource: str, names: GraphQLNames, returned: ReturnedTypes,
    granularities: list[CustomGranularity], defined: list[CustomGranularity], meta: SchemaMeta,
) -> dict[str, DatasetSpec]:
    """The spec of each exposed dataset of one datasource by its GraphQL name, its time fields offering
    ``granularities`` and reading stamps from the ``defined`` ones; one that fails to build is left out."""
    fields = names.datasets[datasource]
    universe = {d.name: d for d in datasets}
    by_name = {name: d for name, d in universe.items() if name in fields}
    specs: dict[str, DatasetSpec] = {}
    for name, dataset in by_name.items():
        try:
            specs[fields[name]] = _spec(dataset, left_out=names.left_out(datasource=datasource, dataset=name),
                                        offered=names.offered(datasource=datasource, dataset=name),
                                        shadowed=names.shadowed(datasource=datasource, dataset=name),
                                        datasets=by_name, universe=universe,
                                        returned=returned.get(datasource, {}).get(name, {}),
                                        granularities=granularities, defined=defined)
        except Exception:
            logger.warning("GraphQL schema: dataset %r of %r failed to build", name, datasource, exc_info=True)
            meta.skipped.append(SkippedName(datasource=datasource, dataset=name, kind="dataset",
                                            reason="failed to build"))
    return specs
