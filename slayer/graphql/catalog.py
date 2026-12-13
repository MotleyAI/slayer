"""The dataset model behind the GraphQL schema: each exposed dataset's members, functions and relationships."""

from __future__ import annotations

import logging
import threading
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from graphql import GraphQLSchema
from pydantic import BaseModel, ConfigDict, Field

from slayer.core.granularity import CustomGranularity
from slayer.graphql.names import (
    TIME_VALUE_FIELD,
    AdjustedName,
    GraphQLNames,
    SkippedName,
    graphql_hops,
    hop_field_name,
)
from slayer.core.models import SlayerDataset
from slayer.core.relationship_walker import OrientedRelationship, canonical_token, provably_to_one
from slayer.graphql.members import (
    COUNT,
    Member,
    ReturnedType,
    ReturnedTypes,
    dimensions,
    function_description,
    functions,
    row_count,
    saved_metrics,
)

logger = logging.getLogger(__name__)
COMBINATORS = frozenset({"and", "or", "not"})
AGGREGATE = "aggregate"
ANSWERS_PER_SCHEMA = 32
# Answers a dataset root field during execution, which runs no query.
Resolver = Callable[..., Any]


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
    hops: dict[str, Hop] = Field(default_factory=dict)
    count: Member = Field(default_factory=row_count)

    def aggregation(self, path: tuple[str, ...]) -> Member | None:
        """The metric a path below ``aggregate`` names: ``(count,)`` or ``(function, field)``."""
        if path == (COUNT,):
            return self.count
        if len(path) == 2:
            return self.functions.get(path[0], {}).get(path[1])
        return None


class Resolved(BaseModel):
    """A member a schema path names: the relationship tokens that lead to it, and its granularity, if any."""

    member: Member
    tokens: tuple[str, ...]
    grain: str | None = None


def _resolved_member(member: Member, *, rest: tuple[str, ...], tokens: tuple[str, ...]) -> Resolved | None:
    """``member`` read through the fields ``rest`` below it: none, or a time member's value or granularity."""
    if not member.is_time:
        return None if rest else Resolved(member=member, tokens=tokens)
    if len(rest) == 1 and (rest[0] == TIME_VALUE_FIELD or member.grain(rest[0]) is not None):
        return Resolved(member=member, tokens=tokens, grain=None if rest[0] == TIME_VALUE_FIELD else rest[0])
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

    def spec_at(self, fields: tuple[str, ...]) -> DatasetSpec:
        """The dataset the relationship ``fields`` lead to from the root."""
        spec = self.root
        for field in fields:
            spec = self.datasets[spec.hops[field].target]
        return spec

    def resolve(self, path: tuple[str, ...]) -> Resolved | None:
        """The member ``path`` names from the root dataset, or ``None``; a dimension below a to-many hop is not one."""
        spec, to_many, i = self.root, False, 0
        tokens: tuple[str, ...] = ()
        while i < len(path) - 1 and path[i] in spec.hops:
            hop = spec.hops[path[i]]
            to_many = to_many or not hop.to_one
            tokens = (*tokens, hop.token)
            spec, i = self.datasets[hop.target], i + 1
        rest = path[i + 1:]
        if i < len(path) and path[i] == AGGREGATE:
            aggregation = spec.aggregation(rest)
            return None if aggregation is None else Resolved(member=aggregation, tokens=tokens)
        member = spec.members.get(path[i]) if i < len(path) else None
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


def _spec(
    dataset: SlayerDataset, *, left_out: set[tuple[str, str]], datasets: dict[str, SlayerDataset],
    universe: dict[str, SlayerDataset],
    returned: dict[str, ReturnedType], granularities: list[CustomGranularity], defined: list[CustomGranularity],
) -> DatasetSpec:
    """The dataset's members, functions under ``aggregate`` and relationships, less what GraphQL leaves out."""
    spec = DatasetSpec(name=dataset.name, description=dataset.description)
    for kind, members in (("field", dimensions(dataset, granularities=granularities, defined=defined)),
                          ("metric", saved_metrics(dataset, returned=returned))):
        spec.members.update({m.name: m for m in members if (kind, m.name) not in left_out})
    for function, members in functions(dataset, left_out=left_out, returned=returned).items():
        spec.functions[function] = {m.name: m for m in members}
        spec.function_descriptions[function] = function_description(dataset, function=function)
    for edge in graphql_hops(dataset, universe=universe, exposed=datasets):
        token = canonical_token(edge)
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
                                        datasets=by_name, universe=universe,
                                        returned=returned.get(datasource, {}).get(name, {}),
                                        granularities=granularities, defined=defined)
        except Exception:
            logger.warning("GraphQL schema: dataset %r of %r failed to build", name, datasource, exc_info=True)
            meta.skipped.append(SkippedName(datasource=datasource, dataset=name, kind="dataset",
                                            reason="failed to build"))
    return specs
