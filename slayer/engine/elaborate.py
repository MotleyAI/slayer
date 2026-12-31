"""The one elaboration pass: bound query → typing environment (D2, D8).

``elaborate_query`` types a user-authored stage (binding is its sub-phase, so a
raw query and a ``prebound=`` entry produce the same environment);
``elaborate_synthesized`` types a compiler-synthesized producer. The environment
builder and THE checker live in ``elaborate_env``.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Tuple

from slayer.core.relationship_walker import unobserved
from slayer.core.keys import AggregateKey, TransformKey, ValueKey, split_top_level_and, walk_value_keys
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.refs import key_display
from slayer.core.scope import DatasetScope, StageSchema, root_spelling
from slayer.engine.bind_inputs import bind_query_inputs, check_bound_inputs
from slayer.engine.field_dependency import check_dataset_filters
from slayer.engine.key_metadata import bundle_dialect
from slayer.engine.elaborate_env import (
    build_environment,
    check_combined_partition_keys,
    check_raw_row_determined,
    check_row_expression_home,
    check_unrelated_filter_sides,
    check_unrelated_row_read,
    home_dataset,
    position_typing_context,
    type_and_split_filters,
)
from slayer.engine.population.home import (
    population_crossing, reads_a_linkage, resolve_aggregate_homes, row_expression_home,
)
from slayer.engine.cardinality.relationship_safety import crossing_local_root_predicate, query_grain_witness
from slayer.engine.dataset_reads import datasets_read_closure
from slayer.engine.window_columns import database_windows
from slayer.engine.cardinality.unrelated import ProductSides
from slayer.core.errors import QueryPart, located
from slayer.ir.elaborated import ConjunctTyping, ElaboratedProducer, ElaboratedQuery, ElaboratedStage
from slayer.ir.planned import MaskTyping
from slayer.ir.prebound import (
    PreboundQuery,
    StrictQueryCarrier,
    partition_declared_metrics,
)
from slayer.ir.source_bundle import ResolvedSourceBundle, resolve_scope
from slayer.ir.terms import AggregateHomes


def elaborate_query(
    *,
    query: SlayerQuery,
    bundle: ResolvedSourceBundle,
    stage_schemas: Optional[Dict[str, StageSchema]] = None,
    prebound: Optional[PreboundQuery] = None,
) -> ElaboratedStage:
    """Elaborate one user-authored query stage; ``prebound=`` skips the parse/bind
    sub-phase. Splits host-rooted filter strings into per-conjunct masks."""
    stage_schemas = stage_schemas or {}
    if prebound is None:
        prebound = bind_query_inputs(query=query, bundle=bundle, scope=resolve_scope(bundle=bundle))
    prebound = database_windows(prebound, bundle=bundle)
    scope = resolve_scope(bundle=bundle)
    if scope.population is not None:
        datasets = bundle.datasets_by_name
        # A filter cycle may close through a query-backed dataset's stages, spliced or still in flight.
        stored = {n: m for n, m in bundle.query_backed.items() if m.data_source == scope.population.data_source}
        with unobserved():
            for dataset in datasets_read_closure(query, host=scope.population, datasets=list(datasets.values())):
                check_dataset_filters(dataset=dataset, reachable={**datasets, **stored}, dialect=bundle_dialect(bundle))
    sides = ProductSides(host=scope.population, bundle=bundle) if scope.population is not None else None
    prebound, filter_typings, homes = _typed_filters(prebound, bundle=bundle, scope=scope, sides=sides)
    if sides is not None:
        _check_product_hops(prebound, filter_typings=filter_typings, sides=sides,
                            product_anchor=bundle.row_supply is not None and bundle.row_supply.product)
    if scope.population is not None:
        _check_population_entries(prebound, query=query, scope=scope, population=scope.population, bundle=bundle)
    check_combined_partition_keys(
        prebound, filter_typings=filter_typings, witness=query_grain_witness(scope=scope, bundle=bundle),
        order_texts=[o.raw_expression or o.field for o in query.order or []],
    )
    return ElaboratedStage(query=query, **_environment_fields(
        prebound, filter_typings=filter_typings, bundle=bundle, scope=scope,
        stage_schemas=stage_schemas, homes=homes,
    ))


def _typed_filters(
    prebound: PreboundQuery, *, bundle: ResolvedSourceBundle, scope: DatasetScope, sides: Optional[ProductSides],
) -> Tuple[PreboundQuery, List[ConjunctTyping], AggregateHomes]:
    """``prebound`` with its filters typed and split, and the homes of the aggregates it then reads."""
    homes = resolve_homes(prebound, bundle=bundle, scope=scope)
    crossing = crossing_local_root_predicate(scope=scope, bundle=bundle, homes=homes)
    typed, filter_typings = type_and_split_filters(
        prebound,
        witness=query_grain_witness(scope=scope, bundle=bundle),
        crossing_root=crossing if sides is None or not sides.tokens else (
            lambda k: crossing(k) or bool(sides.crossed(k))
        ),
        homes=homes,
        unrelated_read=None if sides is None else (lambda cj: next(sides.row_level_reads(cj), None)),
    )
    # Grounding an ungrained attached constituent rebuilds it; splitting alone never does.
    if any(ct.constituents for ct in filter_typings):
        homes = resolve_homes(typed, bundle=bundle, scope=scope)
    return typed, filter_typings, homes


def bind_inferred_stage(
    *, query: SlayerQuery, bundle: ResolvedSourceBundle,
) -> Tuple[PreboundQuery, PreboundQuery, AggregateHomes]:
    """An inferred stage bound once under its host, unchecked, each reference the host routes ambiguously deferred: the
    bound query ``elaborate_query`` takes, it with its database windows, and the homes of the aggregates it reads."""
    scope = resolve_scope(bundle=bundle)
    prebound = bind_query_inputs(query=query, bundle=bundle, scope=scope, checks=False, defer_routes=True)
    windowed = database_windows(prebound, bundle=bundle)
    return prebound, windowed, resolve_homes(windowed, bundle=bundle, scope=scope)


def bind_stage(*, query: SlayerQuery, bundle: ResolvedSourceBundle) -> PreboundQuery:
    """``query`` bound against its stage's ``bundle``, unchecked."""
    return bind_query_inputs(query=query, bundle=bundle, scope=resolve_scope(bundle=bundle), checks=False)


def check_inferred_stage(prebound: PreboundQuery, *, bundle: ResolvedSourceBundle) -> None:
    """The binder's checks of an inferred stage bound by ``bind_inferred_stage``, at the bundle it is emitted from."""
    check_bound_inputs(prebound, bundle=bundle, scope=resolve_scope(bundle=bundle))


def _check_product_hops(
    prebound: PreboundQuery, *, filter_typings: Sequence[ConjunctTyping], sides: ProductSides,
    product_anchor: bool = False,
) -> None:
    """Only aggregates, one-sided field filters and a product anchor's dimensions read across a product hop
    (semantics Axiom 3.1)."""
    if not sides.tokens:
        return
    population = sides.host
    roots: List[Tuple[ValueKey, str, Optional[QueryPart]]] = [
        (dm.bound.value_key, f"{'dimension' if dm.is_dimension else 'metric'} {dm.public_name!r}", dm.origin)
        for i, dm in enumerate(prebound.declared_metrics)
        if not (product_anchor and i < prebound.n_dims + prebound.n_time_dimensions)
    ]
    if not product_anchor:
        roots += [(k, f"dimension {key_display(k)!r}", None) for k in prebound.unshown_dimensions]
    dims = set(prebound.grain_keys)
    roots += [(sp.bound.value_key, "order", None) for sp in prebound.order_specs
              if not (product_anchor and sp.bound.value_key in dims)]
    for bf, typing in zip(prebound.bound_filters, filter_typings, strict=True):
        if typing.typing == MaskTyping.FIELD:
            for cj in split_top_level_and(bf.value_key):
                check_unrelated_filter_sides(
                    conjunct=cj, datasets=sides.mixed_sides(cj), population=population.spelling,
                )
        else:
            roots.append((bf.value_key, "filter", None))
    for root, location, origin in roots:
        reference, dataset = next(sides.row_level_reads(root), (None, ""))
        with located(origin):
            check_unrelated_row_read(reference=reference, dataset=dataset, population=population, location=location)


def _check_row_expression_homes(prebound: PreboundQuery, *, host: SlayerDataset, bundle: ResolvedSourceBundle) -> None:
    """Every dimension, time dimension and row-level order key has a home (semantics Axiom 2.2)."""
    dim_dms, td_dms, _ = partition_declared_metrics(
        declared_metrics=prebound.declared_metrics,
        n_dims=prebound.n_dims, n_time_dimensions=prebound.n_time_dimensions,
    )
    dim_keys, td_keys = prebound.dimension_keys, prebound.time_dimension_keys
    positions: List[Tuple[ValueKey, str]] = [
        *((dm.bound.value_key, f"dimension {dm.public_name!r}") for dm in dim_dms),
        *((k, f"dimension {key_display(k)!r}") for k in prebound.unshown_dimensions),
        *((dm.bound.value_key, f"time dimension {dm.public_name!r}") for dm in td_dms),
    ]
    grain = {*dim_keys, *td_keys}
    positions += [
        (sp.bound.value_key, f"order key {key_display(sp.bound.value_key)}") for sp in prebound.order_specs
        if sp.bound.value_key not in grain
        and not any(isinstance(k, (AggregateKey, TransformKey)) for k in walk_value_keys(sp.bound.value_key))
    ]
    for key, location in positions:
        home = row_expression_home(key=key, host_dataset=host, bundle=bundle, dim_keys=dim_keys, td_keys=td_keys,
                                   active_bucket=prebound.main_time_key)
        if home.path is None and reads_a_linkage(key=key, host_dataset=host, bundle=bundle, dim_keys=dim_keys,
                                                 td_keys=td_keys, active_bucket=prebound.main_time_key):
            continue
        check_row_expression_home(location=location, home=home)


def _check_population_entries(
    prebound: PreboundQuery, *, query: SlayerQuery, scope: DatasetScope, population: SlayerDataset,
    bundle: ResolvedSourceBundle,
) -> None:
    """Every entry has a home (Axiom 2.2) and, in raw rows, the population determines it (Axiom 12.5)."""
    _check_row_expression_homes(prebound, host=population, bundle=bundle)
    if not query.distinct_dimension_values:
        _check_raw_rows_determined(prebound, scope=scope, population=population, bundle=bundle)


def _check_raw_rows_determined(
    prebound: PreboundQuery, *, scope: DatasetScope, population: SlayerDataset, bundle: ResolvedSourceBundle,
) -> None:
    """Raw rows: the population determines every dimension, time dimension and row-level order key (Axiom 12.5)."""
    dim_dms, td_dms, _ = partition_declared_metrics(
        declared_metrics=prebound.declared_metrics,
        n_dims=prebound.n_dims, n_time_dimensions=prebound.n_time_dimensions,
    )
    # A joined relation's name is minted: no message shows it.
    spelling = "the joined relation" if population.joined_aliases else root_spelling(scope) or population.name
    entries: List[Tuple[str, str, ValueKey]] = [
        *(("dimension", dm.public_name or key_display(dm.bound.value_key), dm.bound.value_key) for dm in dim_dms),
        *(("time dimension", dm.public_name or key_display(dm.bound.value_key), dm.bound.value_key) for dm in td_dms),
    ]
    grain = {k for _, _, k in entries}
    entries += [
        ("order key", key_display(sp.bound.value_key), sp.bound.value_key) for sp in prebound.order_specs
        if sp.bound.value_key not in grain
        and not any(isinstance(k, (AggregateKey, TransformKey)) for k in walk_value_keys(sp.bound.value_key))
    ]
    for kind, name, key in entries:
        check_raw_row_determined(
            kind=kind, name=name, population=spelling,
            crossing=population_crossing(source=key, population=population, bundle=bundle),
        )


def elaborate_synthesized(
    prebound: PreboundQuery,
    *,
    bundle: ResolvedSourceBundle,
    scope: DatasetScope,
    stage_schemas: Dict[str, StageSchema],
    source_dataset: Optional[str] = None,
) -> ElaboratedProducer:
    """Elaborate a compiler-synthesized producer, typing its filters unsplit."""
    prebound, filter_typings = type_and_split_filters(
        prebound, witness=query_grain_witness(scope=scope, bundle=bundle), split=False)
    return ElaboratedProducer(
        query=StrictQueryCarrier(population=source_dataset, prebound=prebound),
        **_environment_fields(
            prebound, filter_typings=filter_typings, bundle=bundle, scope=scope,
            stage_schemas=stage_schemas,
        ),
    )


def resolve_homes(
    prebound: PreboundQuery, *, bundle: ResolvedSourceBundle, scope: DatasetScope,
) -> AggregateHomes:
    """The home of every aggregate ``prebound`` reads."""
    return resolve_aggregate_homes(
        roots=[
            *(dm.bound.value_key for dm in prebound.declared_metrics),
            *(bf.value_key for bf in prebound.bound_filters),
            *(spec.bound.value_key for spec in prebound.order_specs),
        ],
        host_dataset=scope.population,
        datasets_by_name=bundle.datasets_by_name, bundle=bundle,
        dim_keys=prebound.dimension_keys,
        td_keys=prebound.time_dimension_keys,
        active_bucket=prebound.main_time_key,
    )


def _environment_fields(
    prebound: PreboundQuery,
    *,
    filter_typings,
    bundle: ResolvedSourceBundle,
    scope: DatasetScope,
    stage_schemas: Dict[str, StageSchema],
    homes: Optional[AggregateHomes] = None,
) -> Dict[str, Any]:
    dim_keys, row_agg_set = position_typing_context(prebound)
    dataset = scope.population
    homes = homes if homes is not None else resolve_homes(prebound, bundle=bundle, scope=scope)
    env = build_environment(
        prebound=prebound,
        home=home_dataset(dataset=dataset),
        dim_keys=dim_keys,
        row_agg_set=row_agg_set,
        filter_typings=filter_typings,
        homes=homes,
        witness=query_grain_witness(scope=scope, bundle=bundle),
    )
    return {
        **{name: getattr(env, name) for name in ElaboratedQuery.model_fields},
        "scope": scope,
        "bundle": bundle,
        "stage_schemas": dict(stage_schemas),
        "prebound": prebound,
        "filter_typings": tuple(filter_typings),
        "homes": homes,
    }
