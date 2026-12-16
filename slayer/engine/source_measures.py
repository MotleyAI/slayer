"""Measure-relation sources in a planned statement: the catalogs it needs and Ossie rule 9 over what it reads (spec:
compatibility/measure-relation-sources)."""

from __future__ import annotations

from collections.abc import Sequence

from slayer.core.errors import MeasureReadError
from slayer.core.models import SlayerDataset, read_by_reader
from slayer.core.source_measures import MeasureRelation
from slayer.engine.field_dependency import field_reads_measure, filter_reads_measure
from slayer.engine.key_metadata import bundle_dialect
from slayer.engine.statement_reads import statement_reads
from slayer.ir.planned import PlannedQuery
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import SqlDialect
from slayer.sql.ossie_source import measure_relation_of

__all__ = ["check_measure_reads", "read_measure_relations"]


def _read_datasets(plan: PlannedQuery, *, bundle: ResolvedSourceBundle) -> dict[str, tuple[SlayerDataset, set[str]]]:
    """Each dataset ``plan`` reads, with the fields it reads of it: a field read, or its population's filters."""
    own = plan.stage_bundle or bundle
    universe = dict(own.datasets_by_name)
    if own.population is not None:
        universe[own.population.name] = own.population
    out: dict[str, tuple[SlayerDataset, set[str]]] = {}
    for name, field in statement_reads(plans=[plan], bundle=bundle).fields:
        if name in universe:
            out.setdefault(name, (universe[name], set()))[1].add(field)
    root = own.population
    if root is not None and root.filters:
        out.setdefault(root.name, (root, set()))
    return out


def read_measure_relations(
    plans: Sequence[PlannedQuery], *, bundle: ResolvedSourceBundle, dialect: SqlDialect,
) -> dict[str, MeasureRelation]:
    """The measure relation of each dataset ``plans`` read whose source is one, by dataset name."""
    out: dict[str, MeasureRelation] = {}
    for plan in plans:
        for name, (dataset, _) in _read_datasets(plan, bundle=bundle).items():
            found = measure_relation_of(dataset, dialect=dialect)
            if isinstance(found, MeasureRelation):
                out[name] = found
    return out


def _check_dataset_reads(
    dataset: SlayerDataset, *, fields: set[str], measured: set[str], dialect: SqlDialect,
) -> None:
    """Refuse a read field of ``dataset``, or one of its filters, reading one of its ``measured`` columns."""
    for field_name in sorted(fields):
        field = dataset.get_field(field_name, exact=True)
        found = field_reads_measure(field, host=dataset, measures=measured, dialect=dialect) if field is not None else None
        if found is not None:
            entity = (f"A metric of {dataset.spelling!r} reading source.{found}"
                      if read_by_reader(field_name) is not None else f"Field {dataset.spelling}.{field_name}")
            raise MeasureReadError(entity=entity, measure=found)
    for text in dataset.filters or []:
        found = filter_reads_measure(text, host=dataset, measures=measured, dialect=dialect)
        if found is not None:
            raise MeasureReadError(entity=f"Filter {text!r} of {dataset.spelling!r}", measure=found)


def check_measure_reads(plans: Sequence[PlannedQuery], *, bundle: ResolvedSourceBundle) -> None:
    """Refuse ``plans`` reading a source measure outside ``AGG``: a field read, or the dataset filters of a read
    measure-relation dataset (``MeasureReadError``)."""
    for plan in plans:
        own = plan.stage_bundle or bundle
        for name, (dataset, fields) in sorted(_read_datasets(plan, bundle=bundle).items()):
            catalog = own.measure_columns.get(name) or bundle.measure_columns.get(name)
            measured = {c.name for c in catalog or () if c.is_measure}
            if measured:
                _check_dataset_reads(dataset, fields=fields, measured=measured, dialect=bundle_dialect(bundle))
