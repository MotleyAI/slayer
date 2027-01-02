"""A relationship's condition bound by the one binder, typed by its key, and resolved to the datasource's own SQL
(semantics 3.5): the declaring dataset's fields read bare, the target's qualified by the relationship's token, and
``as_of()`` as a marker the SQL layer replaces with the instant the path carries."""

from __future__ import annotations

from typing import Callable, Iterator, Mapping, Optional, Sequence

from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.core.errors import RelationshipConditionError, SlayerError
from slayer.core.field_expression import portable_text, running_form
from slayer.core.keys import (
    AS_OF, PREDICATE_COMPARISON_OPS, ArithmeticKey, AsOfKey, FieldKey, FieldSqlKey, ValueKey, substitute_value_keys,
    value_type, walk_value_keys,
)
from slayer.core.models import DatasetRelationship, SlayerDataset, relationship_label
from slayer.core.names import match_name
from slayer.core.range_keys import range_key_text
from slayer.core.refs import key_display
from slayer.core.relationship_condition import condition_binding, relationship_problem
from slayer.core.relationship_walker import dataset_field_element, dataset_field_type, edge_interval, unobserved
from slayer.core.scope import DatasetScope
from slayer.core.statement_memo import memoised
from slayer.core.syntax import parse_expr
from slayer.engine.binding import bind_expr
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import dialect_for_ds_type, ossie_token
from slayer.sql.render.row_expr import render_row_expression

__all__ = ["bound_condition", "check_relationship_conditions", "resolved_conditions"]

FieldType = Callable[[ValueKey], Optional[DataType]]


def _universe(declaring: SlayerDataset, peers: Sequence[SlayerDataset]) -> dict[str, SlayerDataset]:
    return {declaring.name: declaring, **{p.name: p for p in peers if p.name != declaring.name}}


def bound_condition(
    *, text: str, declaring: SlayerDataset, peers: Sequence[SlayerDataset], ds_type: Optional[str],
) -> ValueKey:
    """Portable condition ``text`` of a relationship of ``declaring``, bound in ``declaring``'s scope among ``peers``,
    ``as_of()`` typed as the value it is compared with."""
    universe = _universe(declaring, peers)
    bundle = ResolvedSourceBundle(dialect=dialect_for_ds_type(ds_type).sqlglot_name, datasource_type=ds_type,
                                  population=declaring, referenced_datasets=list(universe.values()))
    with condition_binding(), unobserved():
        key = bind_expr(parse_expr(text), scope=DatasetScope(population=declaring), bundle=bundle).value_key
        return _typed_instant(key, field_type=dataset_field_type(dataset=declaring, datasets_by_name=universe))


def _bound_instant(
    *, condition: ValueKey, relationship: DatasetRelationship, declaring: SlayerDataset,
    universe: Mapping[str, SlayerDataset], target: Optional[SlayerDataset], ds_type: Optional[str],
) -> Optional[tuple[ValueKey, ...]]:
    """An interval hop's instant, each value bound as bound ``condition`` reads it."""
    interval = edge_interval(edge=relationship, target_dataset=target) if target is not None else None
    if interval is None:
        return None
    bundle = ResolvedSourceBundle(dialect=dialect_for_ds_type(ds_type).sqlglot_name, datasource_type=ds_type,
                                  population=declaring, referenced_datasets=list(universe.values()))
    typed: dict[ValueKey, ValueKey] = {AsOfKey(index=k.index): k for k in walk_value_keys(condition)
                                       if isinstance(k, AsOfKey)}
    scope = DatasetScope(population=declaring)
    return tuple(substitute_value_keys(bind_expr(value, scope=scope, bundle=bundle).value_key, typed)
                 for value in interval.instant)


def _comparisons(key: ValueKey) -> Iterator[tuple[ValueKey, ValueKey]]:
    """Each comparison's two operands, both ways round."""
    for node in walk_value_keys(key):
        if isinstance(node, ArithmeticKey) and node.op in PREDICATE_COMPARISON_OPS and len(node.operands) == 2:
            yield node.operands[0], node.operands[1]
            yield node.operands[1], node.operands[0]


def _reads_as_of(key: ValueKey) -> bool:
    return any(isinstance(k, AsOfKey) for k in walk_value_keys(key))


def _typed_instant(key: ValueKey, *, field_type: FieldType) -> ValueKey:
    """``key`` with each ``as_of(n)`` typed as the first value it alone is compared with."""
    typed: dict[ValueKey, ValueKey] = {}
    for side, other in _comparisons(key):
        read = {k for k in walk_value_keys(side) if isinstance(k, AsOfKey)}
        if len(read) != 1 or _reads_as_of(other):
            continue
        (as_of,) = read
        datatype = value_type(other, field_type=field_type)
        if datatype is not None and as_of not in typed:
            typed[as_of] = AsOfKey(datatype=datatype, index=as_of.index)
    return substitute_value_keys(key, typed) if typed else key


def _column(ref: ValueKey) -> Expression:
    """A bound condition's leaf as native SQL: a declaring field bare, a target field under the hop's token."""
    if isinstance(ref, AsOfKey):
        return exp.Anonymous(this=AS_OF.upper(), expressions=[exp.Literal.number(ref.index)])
    if isinstance(ref, (FieldKey, FieldSqlKey)):
        leaf = ref.leaf if isinstance(ref, FieldKey) else ref.field_name
        table = exp.to_identifier(str(ref.path[0]), quoted=True) if ref.path else None
        return exp.column(exp.to_identifier(leaf, quoted=True), table=table)
    raise RelationshipConditionError(summary=f"a condition reads {type(ref).__name__}, which a join cannot read")


def _native(key: ValueKey, *, universe: Mapping[str, SlayerDataset], declaring: SlayerDataset,
            ds_type: Optional[str]) -> str:
    dialect = dialect_for_ds_type(ds_type)
    rendered = render_row_expression(
        key=key, dialect=dialect, resolve_field=_column,
        field_type=dataset_field_type(dataset=declaring, datasets_by_name=dict(universe)),
        field_element=dataset_field_element(dataset=declaring, datasets_by_name=dict(universe)))
    return rendered.sql(dialect=dialect.sqlglot_name)


def _family(datatype: DataType) -> str:
    if datatype.is_numeric:
        return "number"
    if datatype.is_temporal:
        return "instant"
    return str(datatype)


def _reads_target(key: ValueKey) -> bool:
    return any(isinstance(k, (FieldKey, FieldSqlKey)) and k.path for k in walk_value_keys(key))


def _problem(key: ValueKey, *, target: Optional[SlayerDataset], field_type: FieldType) -> Optional[str]:
    """Why bound condition ``key`` cannot hold: not boolean, or an instant compared with a range-key bound of
    another kind."""
    datatype = value_type(key, field_type=field_type)
    if datatype is not None and datatype is not DataType.BOOLEAN:
        return f"condition is not boolean (it is {datatype})"
    bounds = [(n, e) for e in (target.range_keys if target is not None else [])
              for n in (*e.start_fields, *e.end_fields)]
    for side, other in _comparisons(key):
        if not isinstance(side, (FieldKey, FieldSqlKey)) or not side.path or _reads_target(other):
            continue
        leaf = side.leaf if isinstance(side, FieldKey) else side.field_name
        entry = next((e for n, e in bounds if match_name(name=leaf, declared=[n], quoted=False)), None)
        bound, instant = field_type(side), value_type(other, field_type=field_type)
        if entry is not None and bound is not None and instant is not None and _family(bound) != _family(instant):
            assert target is not None
            return (f"condition compares {key_display(other)!r} ({instant}) with {leaf!r} ({bound}) of "
                    f"{target.name!r}'s {range_key_text(entry)}, which cannot be compared")
    return None


def _resolved(relationship: DatasetRelationship, *, declaring: SlayerDataset, peers: Sequence[SlayerDataset],
              ds_type: Optional[str]) -> DatasetRelationship:
    """``relationship`` carrying its condition (and an interval hop's instant) as the datasource's SQL, or the error
    refusing it to its readers; a dialect entry runs as written, its instant read from the portable form."""
    if relationship.condition is None:
        return relationship
    label = relationship_label(to=relationship.to, name=relationship.name)
    try:
        form = running_form(owner=f"{label.capitalize()}'s condition", expression=relationship.condition,
                            dialect=ossie_token(ds_type))
    except SlayerError as exc:
        return relationship.with_native_condition(None, error=exc)
    text = portable_text(relationship.condition)
    if text is None:
        return relationship.with_native_condition(form.text)
    universe = _universe(declaring, peers)
    target = declaring if relationship.to == declaring.name else universe.get(relationship.to)
    try:
        key = bound_condition(text=text, declaring=declaring, peers=peers, ds_type=ds_type)
    except SlayerError as exc:
        return relationship.with_native_condition(None, error=RelationshipConditionError(
            summary=f"dataset {declaring.name!r}: {label}'s condition does not bind: {_first_line(exc)}"))
    with condition_binding(), unobserved():
        field_type = dataset_field_type(dataset=declaring, datasets_by_name=universe)
        problem = _problem(key, target=target, field_type=field_type)
        if problem is not None:
            return relationship.with_native_condition(None, error=RelationshipConditionError(
                summary=f"dataset {declaring.name!r}: {label} {problem}"))
        instant = _bound_instant(condition=key, relationship=relationship, declaring=declaring, universe=universe,
                                 target=target, ds_type=ds_type)
        native = form.text if form.native else _native(key, universe=universe, declaring=declaring, ds_type=ds_type)
        return relationship.with_native_condition(native, instant=None if instant is None else tuple(
            _native(value, universe=universe, declaring=declaring, ds_type=ds_type) for value in instant))


def _first_line(exc: BaseException) -> str:
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


#: A resolution's outcome: the native condition, the native instant, and the error refusing it.
_Resolution = tuple[Optional[str], Optional[tuple[str, ...]], Optional[Exception]]


def _content(dataset: SlayerDataset) -> str:
    return memoised(("condition_content", id(dataset)), holds=(dataset,), build=dataset.model_dump_json)


def _resolution(relationship: DatasetRelationship, *, declaring: SlayerDataset, target: SlayerDataset,
                ds_type: Optional[str]) -> _Resolution:
    """``relationship``'s condition resolved against ``target``, once per statement for the same datasets' content."""
    key = ("condition_resolution", ds_type, relationship.model_dump_json(), _content(declaring), _content(target))

    def build() -> _Resolution:
        out = _resolved(relationship, declaring=declaring, peers=[target], ds_type=ds_type)
        return out.native_condition, out.native_instant, out.condition_error

    return memoised(key, holds=(), build=build)


def _pending(relationship: DatasetRelationship, *, declaring: SlayerDataset,
             datasets: Mapping[str, SlayerDataset]) -> Optional[SlayerDataset]:
    """The target of ``relationship`` to resolve its condition against: ``None`` when it has none to resolve, is
    resolved, or either end is still a stored query-backed definition."""
    if relationship.condition is None or relationship.native_condition is not None \
            or relationship.condition_error is not None or declaring.source_queries:
        return None
    target = declaring if relationship.to == declaring.name else datasets.get(relationship.to)
    return None if target is None or target.source_queries else target


def resolved_conditions(bundle: ResolvedSourceBundle) -> ResolvedSourceBundle:
    """``bundle`` with each conditioned relationship of its datasets resolved against its target as ``bundle`` reads
    it (engine 3)."""
    datasets = bundle.datasets_by_name
    done: dict[str, SlayerDataset] = {}
    for dataset in (bundle.population, *bundle.referenced_datasets):
        if dataset is None or dataset.name in done:
            continue
        relationships, changed = list(dataset.relationships), False
        for i, relationship in enumerate(relationships):
            target = _pending(relationship, declaring=dataset, datasets=datasets)
            if target is not None:
                text, instant, error = _resolution(relationship, declaring=dataset, target=target,
                                                   ds_type=bundle.datasource_type)
                relationships[i] = relationship.with_native_condition(text, instant=instant, error=error)
                changed = True
        if changed:
            done[dataset.name] = dataset.model_copy(update={"relationships": relationships})
    if not done:
        return bundle
    population = bundle.population
    return bundle.model_copy(update={
        "population": None if population is None else done.get(population.name, population),
        "referenced_datasets": [done.get(d.name, d) for d in bundle.referenced_datasets]})


def check_relationship_conditions(
    dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset], ds_type: Optional[str],
) -> None:
    """Refuse a relationship of ``dataset`` whose condition fails its checks: what it reads, and, with its target in
    ``peers``, that it binds, is boolean, and compares its instant with values of the instant's own kind."""
    for relationship in dataset.relationships:
        if relationship.condition is None:
            continue
        target = dataset if relationship.to == dataset.name else peers.get(relationship.to)
        label = relationship_label(to=relationship.to, name=relationship.name)
        problem = relationship_problem(relationship=relationship, dataset=dataset, target=target)
        if problem is not None:
            raise RelationshipConditionError(summary=f"dataset {dataset.name!r}: {label} {problem}")
        if target is None:
            continue
        resolved = _resolved(relationship, declaring=dataset, peers=list(peers.values()), ds_type=ds_type)
        if resolved.condition_error is not None:
            raise resolved.condition_error
