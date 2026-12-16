"""The graphql-core types of the GraphQL schema, built from the dataset catalog."""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Callable
from typing import Any, Literal

from graphql import (
    GraphQLArgument,
    GraphQLBoolean,
    GraphQLEnumType,
    GraphQLError,
    GraphQLEnumValue,
    GraphQLField,
    GraphQLInputField,
    GraphQLInputObjectType,
    GraphQLList,
    GraphQLNonNull,
    GraphQLObjectType,
    GraphQLScalarType,
    GraphQLSchema,
    GraphQLString,
    print_schema,
    validate_schema,
)
from pydantic import BaseModel, ConfigDict

from slayer.core.aggregation_eligibility import AggregationParameter
from slayer.core.enums import DataType
from slayer.core.format import encode_json
from slayer.core.granularity import CustomGranularity, bucket_type
from slayer.core.models import SlayerDataset
from slayer.graphql.names import (
    META_FIELD,
    TIME_VALUE_FIELD,
    GraphQLNames,
    SkippedName,
    dataset_type_names,
    exposed_granularities,
    namespace_type_name,
)
from slayer.graphql.catalog import (
    AGGREGATE,
    BuiltSchema,
    DatasetEntry,
    DatasetSpec,
    Resolver,
    RootVariable,
    SchemaMeta,
    call_segment,
    dataset_specs,
)
from slayer.graphql.members import COUNT, Member, ReturnedTypes
from slayer.graphql.scalars import SCALARS

logger = logging.getLogger(__name__)
_TYPE_NAME = re.compile(r"[_A-Za-z]\w*", re.ASCII)
_SCALAR_BY_TYPE: dict[DataType, GraphQLScalarType] = {
    DataType.STRING: GraphQLString,
    DataType.INTEGER: SCALARS["Long"],
    DataType.DECIMAL: SCALARS["Decimal"],
    DataType.FLOAT: SCALARS["Float"],
    DataType.BOOLEAN: GraphQLBoolean,
    DataType.DATE: SCALARS["Date"],
    DataType.TIME: SCALARS["LocalTime"],
    DataType.DATETIME: SCALARS["DateTime"],
    DataType.DATETIME_TZ: SCALARS["DateTimeTz"],
}
_SORT = GraphQLEnumType("SortDirection", {
    "ASC": GraphQLEnumValue("asc", description="Smallest first."),
    "DESC": GraphQLEnumValue("desc", description="Largest first."),
}, description="The direction of one sort key.")
_OPERATORS = {
    "eq": "Equal to the value.",
    "ne": "Not equal to the value.",
    "gt": "Greater than the value.",
    "gte": "Greater than or equal to the value.",
    "lt": "Less than the value.",
    "lte": "Less than or equal to the value.",
    "in": "Equal to one of the values.",
    "notIn": "Equal to none of the values.",
    "isNull": "true: the value is null; false: it is not.",
    "like": "Matches the SQL LIKE pattern: % is any text, _ is one character.",
    "notLike": "Does not match the SQL LIKE pattern.",
    "ilike": "Matches the SQL LIKE pattern, ignoring case.",
}
_ORDERED = ("eq", "ne", "gt", "gte", "lt", "lte")
_PATTERNS = ("like", "notLike", "ilike")
_DESCRIPTIONS = {
    "where": "Keeps rows whose members pass every condition; a condition on a metric or under aggregate keeps "
             "aggregated rows, and every value is bound as a literal.",
    "orderBy": "Sort keys, first one first; each entry names one member with ASC or DESC.",
    "variables": "The values of the query variables, by name; a variable left out takes its default.",
    "limit": "The most objects to return.",
    "offset": "The number of objects to skip before the first one returned.",
    "timeZone": "An IANA time zone such as America/New_York. Time buckets, comparisons, relative operands such as "
                "\"today\" and returned timestamps use its wall clock; without it, timestamps are read as stored.",
    "and": "Every condition in the list holds.",
    "or": "At least one condition in the list holds.",
    "not": "The condition does not hold.",
    AGGREGATE: "Ad hoc aggregation of the dataset's fields at this level: count, and one field per function.",
    COUNT: "The number of rows.",
    TIME_VALUE_FIELD: "The value as stored.",
    META_FIELD: "The names the schema adjusted or skipped, and why.",
}
Kind = Literal["output", "where", "order"]
_KINDS: tuple[Kind, ...] = ("output", "where", "order")
_SUFFIX: dict[Kind, str] = {"output": "", "where": "Where", "order": "Order"}


def scalar_of(member: Member) -> GraphQLScalarType:
    """The scalar a member's values have; a list's elements'."""
    data_type = member.element_type if member.is_list else member.data_type
    if data_type is None:
        return SCALARS["Value"]
    return _SCALAR_BY_TYPE.get(data_type, SCALARS["Value"])


def _output(member: Member) -> GraphQLScalarType | GraphQLList:
    return GraphQLList(scalar_of(member)) if member.is_list else scalar_of(member)


def _comparable(fields: dict[str, Member]) -> bool:
    """Whether a function's fields can be filtered and ordered: a list has no comparison or order."""
    return not any(m.is_list for m in fields.values())


def _present(kind: Kind, of: Any) -> Any:
    """``of`` as the type of an object that every row has: non-null in the output, optional in an input."""
    return GraphQLNonNull(of) if kind == "output" else of


def _field(kind: Kind, *, of: Any, description: str | None) -> GraphQLField | GraphQLInputField:
    """A field of an output type, or of a ``where`` or ``orderBy`` input."""
    return GraphQLField(of, description=description) if kind == "output" else GraphQLInputField(
        of, description=description)


def _type(kind: Kind, *, name: str, fields: Any, description: str | None = None) -> Any:
    """An output object type, or a ``where`` or ``orderBy`` input type."""
    if kind == "output":
        return GraphQLObjectType(name, fields, description=description)
    return GraphQLInputObjectType(name, fields, description=description)


class _Types:
    """The shared filter inputs, one per scalar."""

    def __init__(self) -> None:
        self.filters: dict[str, GraphQLInputObjectType] = {}

    def filter(self, scalar: GraphQLScalarType) -> GraphQLInputObjectType:
        """The filter of one ``scalar`` value: equality and null tests, order comparisons and lists but on
        ``Boolean``, and patterns on text and on values of unknown type."""
        found = self.filters.get(scalar.name)
        if found is None:
            fields: dict[str, GraphQLInputField] = {}
            for op in _ORDERED if scalar is not GraphQLBoolean else ("eq", "ne"):
                fields[op] = GraphQLInputField(scalar, description=_OPERATORS[op])
            if scalar is not GraphQLBoolean:
                fields["in"] = GraphQLInputField(GraphQLList(scalar), description=_OPERATORS["in"])
                fields["notIn"] = GraphQLInputField(GraphQLList(scalar), description=_OPERATORS["notIn"])
            fields["isNull"] = GraphQLInputField(GraphQLBoolean, description=_OPERATORS["isNull"])
            if scalar is GraphQLString or scalar is SCALARS["Value"]:
                fields.update({op: GraphQLInputField(GraphQLString, description=_OPERATORS[op]) for op in _PATTERNS})
            found = GraphQLInputObjectType(f"{scalar.name}Filter", fields,
                                           description=f"Conditions on one {scalar.name} value; all must hold.")
            self.filters[scalar.name] = found
        return found

    def list_filter(self, scalar: GraphQLScalarType) -> GraphQLInputObjectType:
        """The filter of a list of ``scalar``: equal or not to a whole list, or null."""
        name = f"{scalar.name}ListFilter"
        found = self.filters.get(name)
        if found is None:
            found = GraphQLInputObjectType(name, {
                "eq": GraphQLInputField(GraphQLList(scalar), description=_OPERATORS["eq"]),
                "ne": GraphQLInputField(GraphQLList(scalar), description=_OPERATORS["ne"]),
                "isNull": GraphQLInputField(GraphQLBoolean, description=_OPERATORS["isNull"]),
            }, description=f"Conditions on one list of {scalar.name} values; all must hold.")
            self.filters[name] = found
        return found

    def leaf(self, member: Member, *, kind: Kind) -> Any:
        """The type of a member's field: its output, its filter, or a sort direction."""
        if kind == "output":
            return _output(member)
        if kind == "where":
            return self.list_filter(scalar_of(member)) if member.is_list else self.filter(scalar_of(member))
        return _SORT


class _TimeTypes(BaseModel):
    """The output, ``where`` and ``orderBy`` types of one time dimension."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    output: GraphQLObjectType
    where: GraphQLInputObjectType
    order: GraphQLInputObjectType

    def of(self, kind: Kind) -> GraphQLObjectType | GraphQLInputObjectType:
        return {"output": self.output, "where": self.where, "order": self.order}[kind]


class _DatasetTypes:
    """The object, aggregate, ``where`` and ``orderBy`` types of one dataset; fields resolve lazily across datasets."""

    def __init__(self, spec: DatasetSpec, *, stem: str, types: _Types, all_types: dict[str, _DatasetTypes]) -> None:
        self.spec = spec
        self._all = all_types
        self._types = types
        self.stem = stem
        self._enums: dict[str, GraphQLEnumType] = {}
        self.time = {name: self._time_types(name, member=member)
                     for name, member in spec.members.items() if member.is_time}
        self.functions = {kind: self._function_type(kind) for kind in _KINDS}
        self.own: dict[tuple[Kind, bool], Any] = {
            (kind, aggregate): self._own_type(kind, aggregate=aggregate)
            for kind in _KINDS for aggregate in (False, True)
        }

    def _own_type(self, kind: Kind, *, aggregate: bool) -> Any:
        """The dataset's own type of ``kind``: the plain one, or the one reached through a to-many hop."""
        tail = ("Aggregate" if aggregate else "") + _SUFFIX[kind]
        name = f"{self.stem}_{tail}" if tail else self.stem
        return _type(kind, name=name, fields=lambda: self._fields(kind, aggregate=aggregate),
                     description=self.spec.description if kind == "output" else None)

    def _time_types(self, name: str, *, member: Member) -> _TimeTypes:
        """The output, ``where`` and ``orderBy`` types of one time dimension: its value and each granularity."""
        # A bucket has the engine's bucket type: POST /query returns a truncated instant with no offset.
        source = member.data_type or DataType.DATETIME  # a time dimension always has its data type
        typed = {TIME_VALUE_FIELD: member, **{str(g): member.model_copy(update={"data_type": bucket_type(source, g)})
                                              for g in member.grains}}
        about = {g: _DESCRIPTIONS[TIME_VALUE_FIELD] if g == TIME_VALUE_FIELD else f"The value truncated to its {g}."
                 for g in typed}
        types = {kind: _type(kind, name=f"{self.stem}_Time{_SUFFIX[kind]}_{name}", fields={
            g: _field(kind, of=self._types.leaf(m, kind=kind), description=about[g]) for g, m in typed.items()})
            for kind in _KINDS}
        return _TimeTypes(output=types["output"], where=types["where"], order=types["order"])

    def _field_enum(self, kind: str) -> GraphQLEnumType:
        """The enum of the fields a field parameter takes, made on first use: every exposed field, or the numeric
        ones."""
        found = self._enums.get(kind)
        if found is None:
            numeric = kind == "numeric_field"
            members = self.spec.members
            found = self._enums[kind] = GraphQLEnumType(
                f"{self.stem}_{'NumericField' if numeric else 'Field'}",
                {f: GraphQLEnumValue(f, description=members[f].description if f in members else None)
                 for f in self.spec.parameter_fields[kind]},
                description=("A numeric field of the dataset, as the value of an aggregation parameter." if numeric
                             else "A field of the dataset, as the value of an aggregation parameter."))
        return found

    def _parameter_type(self, parameter: AggregationParameter) -> Any:
        """The type of a parameter as an argument or an input key: a ``Float`` or a field enum, non-null when the
        dataset gives no default."""
        of = SCALARS["Float"] if parameter.kind == "number" else self._field_enum(parameter.kind)
        return GraphQLNonNull(of) if parameter.required else of

    def _function_field(self, kind: Kind, *, fn: str, of: Any) -> Any:
        """The field of one function under ``aggregate``; in the output it takes the function's parameters as
        arguments and answers the object of the call those arguments name."""
        description = self.spec.function_descriptions.get(fn)
        parameters = self.spec.parameters.get(fn, [])
        if kind != "output" or not parameters:
            return _field(kind, of=_present(kind, of), description=description)
        about = self.spec.parameter_descriptions[fn]
        args = {p.name: GraphQLArgument(self._parameter_type(p), description=about[p.name]) for p in parameters}

        def resolve_call(source: Any, _info: Any, **arguments: Any) -> Any:
            return source.get(call_segment(fn, arguments=arguments))

        return GraphQLField(GraphQLNonNull(of), args=args, resolve=resolve_call, description=description)

    def _function_type(self, kind: Kind) -> Any:
        """The type of the ``aggregate`` container: the row count, then one field per function. In ``where`` and
        ``orderBy`` a function's input has a key per parameter beside its field keys, less the fields of a
        parameter's name."""
        spec, leaf = self.spec, self._types.leaf
        fields = {COUNT: _field(kind, of=leaf(spec.count, kind=kind), description=_DESCRIPTIONS[COUNT])}
        for fn, members in spec.functions.items():
            if kind != "output" and not _comparable(members):
                continue
            inner: dict[str, Any] = {}
            if kind != "output":
                about = spec.parameter_descriptions.get(fn, {})
                inner = {p.name: GraphQLInputField(self._parameter_type(p), description=about[p.name])
                         for p in spec.parameters.get(fn, [])}
            hidden = spec.shadowed.get(fn, set()) if kind != "output" else set()
            inner.update({f: _field(kind, of=leaf(m, kind=kind), description=m.description)
                          for f, m in members.items() if f not in hidden})
            of = _type(kind, name=f"{self.stem}_Aggregate{_SUFFIX[kind]}_{fn}", fields=inner)
            fields[fn] = self._function_field(kind, fn=fn, of=of)
        return _type(kind, name=f"{self.stem}_AggregateFunctions{_SUFFIX[kind]}", fields=fields,
                     description=_DESCRIPTIONS[AGGREGATE])

    def _fields(self, kind: Kind, *, aggregate: bool) -> dict[str, Any]:
        """The fields of the dataset's own type: members, ``aggregate``, relationships, and in ``where`` combinators."""
        fields: dict[str, Any] = {}
        for name, member in self.spec.members.items():
            if (aggregate and member.kind != "metric") or (kind == "order" and member.is_list):
                continue
            of = _present(kind, self.time[name].of(kind)) if name in self.time else self._types.leaf(member, kind=kind)
            fields[name] = _field(kind, of=of, description=member.description)
        fields[AGGREGATE] = _field(kind, of=_present(kind, self.functions[kind]), description=_DESCRIPTIONS[AGGREGATE])
        for name, hop in self.spec.hops.items():
            target = self._all[hop.target].own[(kind, aggregate or not hop.to_one)]
            fields[name] = _field(kind, of=_present(kind, target), description=hop.description)
        if kind == "where":
            own: GraphQLInputObjectType = self.own[(kind, aggregate)]
            fields["and"] = GraphQLInputField(GraphQLList(GraphQLNonNull(own)), description=_DESCRIPTIONS["and"])
            fields["or"] = GraphQLInputField(GraphQLList(GraphQLNonNull(own)), description=_DESCRIPTIONS["or"])
            fields["not"] = GraphQLInputField(own, description=_DESCRIPTIONS["not"])
        return fields


def _variable_description(variable: RootVariable, *, root: str) -> str:
    """The description of one field of a variables input: the datasets that read the variable when the root dataset
    is not the only one, its default, and what needs a value: a dataset, or the saved metrics that alone read it."""
    others = [d for d in variable.datasets if d != root]
    readers = f" of {', '.join(variable.datasets)}" if others else ""
    about = f"The query variable {variable.name}{readers}."
    if variable.default is not None:
        about += f" Without a value, the default applies: {encode_json(variable.default)}."
    if variable.required:
        about += " The dataset sets no default, so a value is required."
    needing = [d for d in variable.undefaulted if d != root and d not in variable.metrics]
    if needing:
        about += (f" {', '.join(needing)} {'sets' if len(needing) == 1 else 'set'} no default, so a query that reads "
                  f"{'it' if len(needing) == 1 else 'one of them'} needs the value.")
    return about + "".join(_metrics_needing(dataset, metrics=metrics, root=root)
                           for dataset, metrics in variable.metrics.items())


def _metrics_needing(dataset: str, *, metrics: list[str], root: str) -> str:
    """The sentence naming the saved ``metrics`` of ``dataset`` that alone read a variable it gives no default."""
    named = f"the saved metric{'s' if len(metrics) > 1 else ''} {', '.join(metrics)}"
    if dataset == root:
        return f" The dataset sets no default, so a query that reads {named} needs the value."
    return f" {dataset} sets no default, so a query that reads {named} of {dataset} needs the value."


def _variables_argument(entry: DatasetEntry, *, stem: str) -> GraphQLArgument | None:
    """The ``variables`` argument of a dataset root field, or ``None`` when its input has no field: one ``Value``
    field per variable, non-null where every query on the root dataset needs it, which makes the argument non-null."""
    variables = entry.variables()
    if not variables:
        return None
    value = SCALARS["Value"]
    fields = {v.name: GraphQLInputField(GraphQLNonNull(value) if v.required else value,
                                        description=_variable_description(v, root=entry.dataset))
              for v in variables}
    of = GraphQLInputObjectType(f"{stem}_Variables", fields,
                                description="The values of the query variables a root field passes to its query.")
    required = any(v.required for v in variables)
    return GraphQLArgument(GraphQLNonNull(of) if required else of, description=_DESCRIPTIONS["variables"])


def _root_field(entry: DatasetEntry, *, types: _DatasetTypes, resolve: Resolver) -> GraphQLField:
    args: dict[str, GraphQLArgument] = {
        "where": GraphQLArgument(types.own[("where", False)], description=_DESCRIPTIONS["where"]),
        "orderBy": GraphQLArgument(GraphQLList(GraphQLNonNull(types.own[("order", False)])),
                                   description=_DESCRIPTIONS["orderBy"]),
        "limit": GraphQLArgument(SCALARS["Int"], description=_DESCRIPTIONS["limit"]),
        "offset": GraphQLArgument(SCALARS["Int"], description=_DESCRIPTIONS["offset"]),
        "timeZone": GraphQLArgument(GraphQLString, description=_DESCRIPTIONS["timeZone"]),
    }
    variables = _variables_argument(entry, stem=types.stem)
    if variables is not None:
        args["variables"] = variables

    def resolve_dataset(_root: Any, info: Any, **kwargs: Any) -> Any:
        return resolve(entry, info=info, arguments=kwargs)

    return GraphQLField(GraphQLList(GraphQLNonNull(types.own[("output", False)])), args=args,
                        resolve=resolve_dataset, description=entry.root.description)


def _meta_type() -> GraphQLObjectType:
    adjusted = GraphQLObjectType("_MetaAdjusted", {
        "datasource": GraphQLField(GraphQLNonNull(GraphQLString), description="The datasource's name in the model."),
        "dataset": GraphQLField(GraphQLString, description="The dataset's name in the model; null for a datasource."),
        "original": GraphQLField(GraphQLNonNull(GraphQLString), description="The adjusted name in the model."),
        "name": GraphQLField(GraphQLNonNull(GraphQLString), description="The name in this schema."),
    }, description="A datasource or dataset name changed into a valid GraphQL name.")
    skipped = GraphQLObjectType("_MetaSkipped", {
        "datasource": GraphQLField(GraphQLNonNull(GraphQLString), description="The datasource."),
        "dataset": GraphQLField(GraphQLString, description=(
            "The dataset; null for a datasource, a semantic model or a model-scoped metric.")),
        "member": GraphQLField(GraphQLString, description=(
            "The member, or the semantic model; null for a dataset or a datasource.")),
        "kind": GraphQLField(GraphQLNonNull(GraphQLString), description=(
            "What is left out: datasource, dataset, semantic_model, field, metric, relationship, aggregation or "
            "granularity.")),
        "reason": GraphQLField(GraphQLNonNull(GraphQLString), description=(
            "Why: invalid name, reserved name, collision, coinciding type names, needs a variable, not a simple "
            "path, unaddressable relationship, failed to load or failed to build.")),
        "detail": GraphQLField(GraphQLString, description=(
            "The rival of a collision or coincidence, advice, or the semantic model that failed to load; null when "
            "the reason says it all.")),
    }, description="A name this schema leaves out; REST and SLayer SQL still reach it.")
    return GraphQLObjectType("_Meta", {
        "schemaHash": GraphQLField(GraphQLNonNull(GraphQLString), description=(
            "The lowercase hexadecimal SHA-256 of the printed schema; it changes when the schema changes.")),
        "adjusted": GraphQLField(GraphQLNonNull(GraphQLList(GraphQLNonNull(adjusted))),
                                 description="Names changed into valid GraphQL names."),
        "skipped": GraphQLField(GraphQLNonNull(GraphQLList(GraphQLNonNull(skipped))),
                                description="Names left out, with the reason."),
    }, description=_DESCRIPTIONS[META_FIELD])


def _forced(built: _DatasetTypes) -> None:
    """Resolve the lazy fields of ``built``'s own types, so a failure belongs to its dataset."""
    for own in built.own.values():
        _ = own.fields


def _failed_step(
    specs: dict[str, DatasetSpec], *, build: Callable[[str, DatasetSpec], None], datasource: str,
) -> list[str]:
    """The root field names of the datasets in ``specs`` whose ``build`` raised, each logged."""
    failed: list[str] = []
    for field, spec in specs.items():
        try:
            build(field, spec)
        except Exception:
            logger.warning("GraphQL schema: dataset %r of %r failed to build", spec.name, datasource, exc_info=True)
            failed.append(field)
    return failed


def _attempt(
    specs: dict[str, DatasetSpec], *, datasource: str, namespace: str, types: _Types,
) -> tuple[dict[str, _DatasetTypes], list[str]]:
    """The types of each dataset in ``specs``, and the root field names of those that failed to build."""
    by_dataset = {spec.name for spec in specs.values()}
    for spec in specs.values():
        spec.hops = {token: hop for token, hop in spec.hops.items() if hop.target in by_dataset}
    all_types: dict[str, _DatasetTypes] = {}

    def construct(field: str, spec: DatasetSpec) -> None:
        all_types[spec.name] = _DatasetTypes(spec, stem=f"{namespace}_{field}", types=types, all_types=all_types)

    failed = _failed_step(specs, build=construct, datasource=datasource) or _failed_step(
        specs, build=lambda _, spec: _forced(all_types[spec.name]), datasource=datasource)
    return all_types, failed


def _dataset_types(
    specs: dict[str, DatasetSpec], *, datasource: str, namespace: str, types: _Types, meta: SchemaMeta,
) -> dict[str, _DatasetTypes]:
    """The types of each dataset in ``specs``; one whose types fail to build is left out of ``specs``, logged and
    listed, and the rest built again without it."""
    while True:
        all_types, failed = _attempt(specs, datasource=datasource, namespace=namespace, types=types)
        if not failed:
            return all_types
        for field in failed:
            meta.skipped.append(SkippedName(datasource=datasource, dataset=specs.pop(field).name, kind="dataset",
                                            reason="failed to build"))


def _namespace(
    specs: dict[str, DatasetSpec], *, datasource: str, namespace: str, types: _Types, resolve: Resolver,
    meta: SchemaMeta,
) -> tuple[dict[str, GraphQLField], dict[str, DatasetEntry]]:
    """The dataset root fields of one datasource and the entry of each."""
    all_types = _dataset_types(specs, datasource=datasource, namespace=namespace, types=types, meta=meta)
    by_dataset = {spec.name: spec for spec in specs.values()}
    fields: dict[str, GraphQLField] = {}
    entries: dict[str, DatasetEntry] = {}
    for field, spec in specs.items():
        entries[field] = DatasetEntry(namespace=namespace, field=field, datasource=datasource, dataset=spec.name,
                                      datasets=by_dataset)
        fields[field] = _root_field(entries[field], types=all_types[spec.name], resolve=resolve)
    return fields, entries


class _Assembled(BaseModel):
    """A schema before validation, its entries and the dataset each type name belongs to."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    graphql_schema: GraphQLSchema
    entries: dict[str, dict[str, DatasetEntry]]
    owners: dict[str, tuple[str, str]]


def _assemble(
    *, datasets_by_datasource: dict[str, list[SlayerDataset]], names: GraphQLNames, returned: ReturnedTypes,
    granularities: dict[str, list[CustomGranularity]], resolve: Resolver, meta: SchemaMeta,
    excluded: set[tuple[str, str]],
) -> _Assembled:
    types = _Types()
    root_fields: dict[str, GraphQLField] = {}
    entries: dict[str, dict[str, DatasetEntry]] = {}
    owners: dict[str, tuple[str, str]] = {}
    for datasource, namespace in names.namespaces.items():
        defined = granularities.get(datasource, [])
        offered, left_out = exposed_granularities(defined, datasource=datasource)
        meta.skipped.extend(left_out)
        specs = {field: spec for field, spec in dataset_specs(
            datasets_by_datasource[datasource], datasource=datasource, names=names, returned=returned,
            granularities=offered, defined=defined, meta=meta).items() if (datasource, spec.name) not in excluded}
        for field, spec in specs.items():
            owners.update(dict.fromkeys(dataset_type_names(
                stem=f"{namespace}_{field}", functions=spec.functions,
                times=[n for n, m in spec.members.items() if m.is_time]), (datasource, spec.name)))
        dataset_fields, ns_entries = _namespace(specs, datasource=datasource, namespace=namespace, types=types,
                                                resolve=resolve, meta=meta)
        if not dataset_fields:
            continue
        entries[namespace] = ns_entries
        root_fields[namespace] = GraphQLField(
            GraphQLNonNull(GraphQLObjectType(namespace_type_name(namespace), dataset_fields)),
            resolve=lambda *_args: {})
    root_fields[META_FIELD] = GraphQLField(GraphQLNonNull(_meta_type()),
                                           resolve=lambda *_args: meta.model_dump(by_alias=True),
                                           description=_DESCRIPTIONS[META_FIELD])
    return _Assembled(graphql_schema=GraphQLSchema(query=GraphQLObjectType("Query", root_fields)), entries=entries,
                      owners=owners)


def _at_fault(errors: list[GraphQLError], *, owners: dict[str, tuple[str, str]]) -> set[tuple[str, str]] | None:
    """The datasets whose type names the validation ``errors`` name; ``None`` when an error names none."""
    found: set[tuple[str, str]] = set()
    for error in errors:
        named = {owners[t] for t in _TYPE_NAME.findall(error.message) if t in owners}
        if not named:
            return None
        found |= named
    return found


def build_schema(
    *, datasets_by_datasource: dict[str, list[SlayerDataset]], names: GraphQLNames, returned: ReturnedTypes,
    granularities: dict[str, list[CustomGranularity]], failed: list[SkippedName], resolve: Resolver,
) -> BuiltSchema:
    """The schema of the stored models in ``datasets_by_datasource``, exposed under ``names`` with each metric typed
    as ``returned`` says and each time field offering its datasource's ``granularities``; ``failed`` lists the
    documents that did not load, and ``resolve`` runs a dataset root field. When GraphQL's schema validation fails,
    the datasets whose types it names are left out and the schema built once more."""
    excluded: set[tuple[str, str]] = set()
    while True:
        meta = SchemaMeta(adjusted=names.adjusted, skipped=[*failed, *names.skipped])
        meta.skipped.extend(SkippedName(datasource=ds, dataset=name, kind="dataset", reason="failed to build")
                            for ds, name in sorted(excluded))
        assembled = _assemble(datasets_by_datasource=datasets_by_datasource, names=names, returned=returned,
                              granularities=granularities, resolve=resolve, meta=meta, excluded=excluded)
        errors = validate_schema(assembled.graphql_schema)
        if not errors:
            break
        at_fault = None if excluded else _at_fault(list(errors), owners=assembled.owners)
        if not at_fault:
            raise TypeError("\n\n".join(error.message for error in errors))
        for ds, name in sorted(at_fault):
            logger.warning("GraphQL schema: dataset %r of %r failed to build: its types fail GraphQL's schema "
                           "validation", name, ds)
        excluded = at_fault
    schema, entries = assembled.graphql_schema, assembled.entries
    built = {(e.datasource, e.dataset) for fields in entries.values() for e in fields.values()}
    meta.adjusted = [a for a in names.adjusted
                     if (a.datasource, a.dataset) in built or (a.dataset is None and a.datasource in
                                                               {ds for ds, _dataset in built})]
    meta.schema_hash = hashlib.sha256(print_schema(schema).encode()).hexdigest()
    return BuiltSchema(graphql_schema=schema, meta=meta, entries=entries)
