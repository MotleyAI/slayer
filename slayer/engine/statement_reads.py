"""The persisted elements a rendered statement reads (engine P10 closure)."""

from __future__ import annotations

from collections.abc import Iterable, Iterator

from pydantic import BaseModel, Field

from sqlglot.errors import SqlglotError

from slayer.core.errors import AmbiguousRelationshipPathError, CircularRelationshipPathError, SlayerError
from slayer.core.names import match_name
from slayer.core.relationship_condition import condition_reading
from slayer.core.relationship_walker import (
    OrientedRelationship, aggregation_owner, follow, resolved_terminal, with_list_children,
)
from datetime import time

from slayer.core.enums import DataType
from slayer.core.keys import (
    KeyPath,
    AggregateKey, CastKey, FieldKey, FieldSqlKey, LiteralKey, ScalarCallKey, StarKey, ValueKey, walk_value_keys,
)
from slayer.core.models import SlayerDataset, aggregation_definition
from slayer.engine.field_dependency import definition_reads
from slayer.engine.key_metadata import bundle_dialect
from slayer.ir.planned import PlannedQuery, plan_value_keys_by_root
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import SqlDialect
from slayer.sql.render.clock import clock_reads
from slayer.sql.render.parse import parse_expression

#: ``(declaring dataset, target dataset, edge name, key pairs)``.
RelationshipRead = tuple[str, str, str | None, frozenset[tuple[str, str]]]


class StatementReads(BaseModel):
    """Per-dataset ``(dataset, name)`` reads; ``fields`` is closed over derived definitions and crossed relationship keys."""

    fields: set[tuple[str, str]] = Field(default_factory=set)
    relationships: set[RelationshipRead] = Field(default_factory=set)
    metrics: set[tuple[str, str]] = Field(default_factory=set)
    aggregations: set[tuple[str, str]] = Field(default_factory=set)
    #: The clock functions the read fields' and crossed relationships' stored definitions call.
    clock: set[str] = Field(default_factory=set)


def statement_reads(
    *, plans: list[PlannedQuery], bundle: ResolvedSourceBundle, metrics: Iterable[tuple[str, str]] = (),
) -> StatementReads:
    """The reads of the emitted ``plans`` (each against its own stage bundle, else ``bundle``)."""
    reads = StatementReads(metrics=set(metrics))
    for plan in plans:
        own = plan.stage_bundle or bundle
        root = own.population
        if root is None:
            continue
        datasets = with_list_children({**own.datasets_by_name, root.name: root})
        # Closed in the plan's own universe: a stored dataset and another stage's inline namesake never mix.
        local = StatementReads()
        for root_name, root_key in plan_value_keys_by_root(plan):
            key_root = datasets.get(root_name, root) if root_name else root
            for key in walk_value_keys(root_key):
                _add_key(local, key=key, root=key_root, datasets=datasets)
        dialect = bundle_dialect(own)
        _close_fields(local, datasets=datasets, dialect=dialect)
        local.clock |= _definition_clock(local, datasets=datasets, dialect=dialect)
        reads.fields |= local.fields
        reads.relationships |= local.relationships
        reads.aggregations |= local.aggregations
        reads.clock |= local.clock
    return reads


def _time_of_day_key(key: ValueKey) -> str | None:
    if isinstance(key, LiteralKey) and isinstance(key.value, time):
        return f"TIME '{key.value.isoformat()}'"
    if isinstance(key, ScalarCallKey) and key.name == "current_time":
        return "current_time()"
    if isinstance(key, CastKey) and DataType.TIME in (key.data_type, key.temporal_source):
        return f"CAST(… AS {key.type_text})"
    return None


def time_of_day_construct(*, plans: list[PlannedQuery], bundle: ResolvedSourceBundle) -> str | None:
    """The first construct of ``plans`` that computes or reads a time of day, named for an error; ``None``: none does."""
    keys = (key for plan in plans for _, root_key in plan_value_keys_by_root(plan) for key in walk_value_keys(root_key))
    construct = next((found for found in map(_time_of_day_key, keys) if found is not None), None)
    if construct is None and "current_time" in statement_reads(plans=plans, bundle=bundle).clock:
        return "current_time()"
    return construct if construct is not None else _time_field_read(plans=plans, bundle=bundle)


def _time_field_read(*, plans: list[PlannedQuery], bundle: ResolvedSourceBundle) -> str | None:
    """Each plan's reads, against that plan's own universe."""
    for plan in plans:
        datasets = _universe(plan.stage_bundle or bundle)
        for dataset_name, field_name in sorted(statement_reads(plans=[plan], bundle=bundle).fields):
            host = datasets.get(dataset_name)
            field = host.get_field(field_name, exact=True) if host is not None else None
            if field is not None and field.datatype is DataType.TIME:
                return f"The Time field {dataset_name}.{field_name}"
    return None


def _universe(bundle: ResolvedSourceBundle) -> dict[str, SlayerDataset]:
    root = bundle.population
    return dict(bundle.datasets_by_name) if root is None else {**bundle.datasets_by_name, root.name: root}


def _add_key(reads: StatementReads, *, key: ValueKey, root: SlayerDataset, datasets: dict[str, SlayerDataset]) -> None:
    if isinstance(key, (FieldKey, FieldSqlKey, StarKey)):
        _add_path(reads, path=key.path, root=root, datasets=datasets)
        terminal = resolved_terminal(root=root, path=key.path, datasets_by_name=datasets)
        if terminal is not None and not isinstance(key, StarKey):
            reads.fields.add((terminal.name, key.field_name if isinstance(key, FieldSqlKey) else key.leaf))
    elif isinstance(key, AggregateKey):
        owner = aggregation_owner(root=root, source=key.source, datasets_by_name=datasets)
        definition = aggregation_definition(owner=owner, agg=key.agg) if owner is not None else None
        if owner is not None and definition is not None:
            reads.aggregations.add((owner.name, definition.name))


def _add_path(reads: StatementReads, *, path: KeyPath, root: SlayerDataset, datasets: dict[str, SlayerDataset]) -> None:
    """Every relationship ``path`` crosses, and its key fields on both sides."""
    try:
        chain = follow(root=root, path=path, datasets_by_name=datasets) or []
    except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
        chain = []
    for edge in chain:
        forward = edge.source_dataset == edge.declaring_dataset
        pairs = [(s, t) if forward else (t, s) for s, t in edge.column_pairs]
        target = edge.to if forward else edge.source_dataset
        reads.relationships.add((edge.declaring_dataset, target, edge.name, frozenset(pairs)))
        reads.fields.update((edge.declaring_dataset, s) for s, _ in pairs)
        reads.fields.update((target, t) for _, t in pairs)
        reads.fields.update(_condition_fields(edge, target=target, datasets=datasets))
        reading = condition_reading(condition=edge.condition, declaring=edge.declaring_dataset,
                                    qualifier=edge.name or target)
        reads.clock |= reading.clock if reading is not None else frozenset()


def _condition_fields(edge: OrientedRelationship, *, target: str,
                      datasets: dict[str, SlayerDataset]) -> Iterator[tuple[str, str]]:
    """The fields ``edge``'s condition reads, as ``(dataset, field)``."""
    reading = condition_reading(condition=edge.condition, declaring=edge.declaring_dataset,
                                qualifier=edge.name or target)
    for ref in reading.refs if reading is not None else ():
        owner = datasets.get(edge.declaring_dataset if ref.side == "source" else target)
        if owner is not None:
            name = match_name(name=ref.field, declared=[f.name for f in owner.fields], quoted=False)
            yield owner.name, name or ref.field


def _close_fields(reads: StatementReads, *, datasets: dict[str, SlayerDataset], dialect: SqlDialect) -> None:
    """Add every field a read derived field's definition reads, transitively."""
    pending = list(reads.fields)
    while pending:
        dataset_name, field_name = pending.pop()
        host = datasets.get(dataset_name)
        field = host.get_field(field_name, exact=True) if host is not None else None
        if host is None or field is None:
            continue
        for read in definition_reads(field=field, host=host, reachable=datasets, dialect=dialect):
            if read not in reads.fields:
                reads.fields.add(read)
                pending.append(read)


def _sql_clock(text: str | None, *, dialect: SqlDialect) -> frozenset[str]:
    if text is None:
        return frozenset()
    try:
        return clock_reads(parse_expression(sql=text, target_dialect=dialect))
    except (SqlglotError, SlayerError):  # unparsable SQL fails the statement itself
        return frozenset()


def _definition_clock(reads: StatementReads, *, datasets: dict[str, SlayerDataset], dialect: SqlDialect) -> set[str]:
    """The clock functions the read fields' native SQL and the crossed relationships' conditions call."""
    out: set[str] = set()
    for dataset_name, field_name in reads.fields:
        host = datasets.get(dataset_name)
        field = host.get_field(field_name, exact=True) if host is not None else None
        if field is not None and field.resolved:
            out |= _sql_clock(field.definition_sql, dialect=dialect) | _sql_clock(field.filter, dialect=dialect)
    for declaring, target, name, _ in reads.relationships:
        host = datasets.get(declaring)
        for relationship in host.relationships if host is not None else ():
            same = relationship.name == name and (name is not None or relationship.to == target)
            if same and relationship.native_condition is not None:
                out |= _sql_clock(relationship.native_condition, dialect=dialect)
    return out
