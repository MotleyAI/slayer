"""Convert a parsed DbtProject into SLayer datasets.

Orchestrates the full pipeline: entity resolution, dimension/measure
conversion, measure consolidation (one ``DatasetField`` per unique expr +
one ``DatasetMetric`` per dbt measure), and folding of metric definitions
(simple-with-filter / derived / ratio / cumulative) into ``DatasetMetric``
entries on the source semantic model.

The converter never emits ``SlayerQuery`` definitions: every dbt artefact
that produces a query-shaped result is expressed as a named expression on a
dataset. Constructs that cannot be expressed exactly (conversion metrics,
windowed / grain-to-date cumulatives, semi-additive measures, …) are *failed
cleanly*: routed to the structured ``ConversionResult`` report with a precise
reason + workaround, and the raw construct is stashed into the owning entity's
``meta`` so the dropped semantics are retained, never silently lost.
"""

import logging
import re
from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any, Literal, TypeVar

from slayer.core.enums import DataType, NUMERIC_DATATYPES
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.names import name_taken, quoted_name
from slayer.core.range_keys import RangeKey
from slayer.core.vocabulary import query_source
from slayer.core.models import (
    DatasetField,
    DatasetRelationship,
    DatasetMetric,
    SlayerDataset,
    is_base_field_sql,
    physical_column_sql,
)
from slayer.core.names import IDENTIFIER_RE as _IDENTIFIER_RE
from slayer.core.refs import functional_agg_text
from slayer.core.syntax import AggCall, Ref, parse_expr
from slayer.dbt.entities import EntityRegistry
from slayer.dbt.filters import _DIMENSION_RE, convert_dbt_filter
from slayer.dbt.models import (
    DbtConfig,
    DbtConversionTypeParams,
    DbtDimension,
    DbtEntity,
    DbtMeasure,
    DbtMeasureAggParams,
    DbtMetric,
    DbtMetricInput,
    DbtMetricTimeWindow,
    DbtMetricTypeParams,
    DbtProject,
    DbtRegularModel,
    DbtSemanticModel,
)
from slayer.dbt.relations import RelationNames
from slayer.dbt.sql_resolver import JINJA_RE, referenced_models, resolve_refs, strip_config
from slayer.live_schema.ingestion import introspect_table_to_dataset
from slayer.live_schema.schema_scope import requested_schema_ref
from slayer.importers.aggregates import dialect_refusal
from slayer.importers.column_types import (
    LiveSource,
    Typed,
    LiveDatasource,
    contradiction_note,
    contradicts,
    declared_type,
    implied_type,
    list_refusal,
    offline_note,
    refused_over_list,
    untyped_message,
)
from slayer.importers.metrics import metric_problems
from slayer.importers.physical import (
    UndecidableIdentifierCaseError,
    finished_field,
    finished_fields,
    physical_identifier,
    raw_name,
    unreadable_fields,
)
from slayer.database.client import SqlClient
# The conversion-report types are shared with the OSI importer. They
# live in the neutral ``slayer.ingest_report`` module and are re-exported here so
# existing ``from slayer.dbt.converter import ConversionResult`` imports keep
# working against the same class objects.
from slayer.ingest_report import ConversionResult, ConversionWarning
from slayer.sql.dialects import SqlDialect, dialect_for_ds_type
from slayer.sql.naming import as_sql_dialect
from slayer.sql.ossie_source import ossie_source
from slayer.sql.render.parse import fold_source_identifiers, stored_identifier

logger = logging.getLogger(__name__)

_Member = TypeVar("_Member", DbtDimension, DbtMeasure, DbtEntity)

# Map dbt aggregation names to SLayer aggregation names
_AGG_MAP: dict[str, str] = {
    "sum": "sum",
    "average": "avg",
    "avg": "avg",
    "count": "count",
    "count_distinct": "count_distinct",
    # SLayer-added dialect-aware approximate-distinct. Not in
    # MetricFlow's AggregationType enum — mapped defensively for non-canonical
    # / legacy inputs (e.g. dbt-to-cube's countDistinctApprox).
    "count_distinct_approx": "count_distinct_approx",
    "min": "min",
    "max": "max",
    "median": "median",
    "percentile": "percentile",
    "sum_boolean": "sum",
}

_FLOAT_FORMAT = NumberFormat(type=NumberFormatType.FLOAT)

# Standard SLayer time granularities accepted in offset_window shifts. Custom /
# non-standard granularities (e.g. "fortnight") are routed to a clean-fail.
_STANDARD_GRAINS: frozenset = frozenset({
    "second", "minute", "hour", "day", "week", "month", "quarter", "year",
})

# Dialects with no GROUP-BY percentile / median aggregate. A percentile/median
# metric imports fine but fails at query time on these, so the converter emits
# an info-level caveat when ``target_dialect`` is one of them.

# Shared workaround text for an unreachable cross-model filter (used by the
# simple / ratio / derived push-down paths).
_RELATIONSHIP_REACHABILITY_SUGGESTION = "Add the required relationship, or filter on a local dimension."


class DbtConversionError(Exception):
    """Raised when a dbt project cannot be converted to SLayer shape.

    The message includes the offending semantic-model name and the
    colliding identifiers so the user can fix the dbt definitions.
    """


def _map_agg(dbt_agg: str) -> str:
    """Map a dbt aggregation name to a SLayer aggregation name."""
    mapped = _AGG_MAP.get(dbt_agg.lower())
    if mapped is None:
        logger.warning("Unknown dbt aggregation '%s', passing through as-is", dbt_agg)
        return dbt_agg.lower()
    return mapped


def _percentile_agg(params: DbtMeasureAggParams) -> str:
    """dbt's percentile flags as the aggregation; a discrete one is exact even when approximate is asked."""
    if params.use_discrete_percentile:
        return "percentile_disc"
    return "percentile_approx" if params.use_approximate_percentile else "percentile"


def _is_simple_identifier(s: str) -> bool:
    """A bare SQL column reference (no operators, calls, or dots)."""
    return bool(_IDENTIFIER_RE.match(s))


def _entity_column(expr: str) -> str | None:
    """The physical column a bare or double-quoted entity ``expr`` names, else ``None``."""
    return physical_column_sql(sql=expr, name=expr) if is_base_field_sql(expr) else None


def _validity_window(sm: DbtSemanticModel) -> tuple[str, str] | None:
    """``(start, end)`` dimension names of ``sm``'s validity window, else ``None``."""
    def flagged(flag: str) -> str | None:
        return next((d.name for d in sm.dimensions
                     if (params := d.validity_params or (d.type_params.validity_params if d.type_params else None))
                     and getattr(params, flag)), None)

    start, end = flagged("is_start"), flagged("is_end")
    return (start, end) if start is not None and end is not None else None


def _missing(names: Iterable[str], *, cols: list[DatasetField]) -> str | None:
    """The first of ``names`` no field of ``cols`` holds."""
    held = {c.name for c in cols}
    return next((n for n in names if n not in held), None)


def _key_field(*, expr: str, cols: list[DatasetField]) -> DatasetField | None:
    """The unfiltered base field reading the column entity ``expr`` names (a same-named one first)."""
    phys = _entity_column(expr)
    owners = [c for c in cols if c.is_base and c.filter is None and c.physical_name == phys]
    return next((c for c in owners if c.name == phys), owners[0] if owners else None)


def _new_key_field(*, expr: str, cols: list[DatasetField], taken: set, hidden: bool) -> DatasetField | None:
    """A new field reading entity ``expr``'s column, named after it when free, else hidden ``<column>_raw``;
    ``None`` when ``expr`` is not one column."""
    phys = _entity_column(expr)
    if phys is None:
        return None
    names = [*taken, *(c.name for c in cols)]
    if not name_taken(phys, names):
        return DatasetField(name=phys, datatype=DataType.FLOAT, hidden=hidden)
    return DatasetField(name=raw_name(phys, taken=names), expression=expr.strip(), datatype=DataType.FLOAT,
                        hidden=True)


def _aggregated_field(expression: str) -> tuple[str, str] | None:
    """``(field, aggregation)`` of a single-aggregation expression over one field."""
    try:
        parsed = parse_expr(expression)
    except ValueError:
        return None
    if isinstance(parsed, AggCall) and isinstance(parsed.source, Ref):
        return parsed.source.name, parsed.agg.lower()
    return None


def _meta_of(config: DbtConfig | None) -> dict[str, Any] | None:
    """Extract ``config.meta`` (or ``None``)."""
    if config is not None and config.meta:
        return dict(config.meta)
    return None


def _convert_dimension(dim: DbtDimension) -> DatasetField:
    """Convert a dbt dimension to a SLayer field."""
    if dim.type == "time":
        data_type = DataType.DATETIME
    else:
        data_type = DataType.STRING

    sql = dim.expr if dim.expr and dim.expr != dim.name else None

    return DatasetField(
        name=dim.name,
        expression=sql,
        datatype=data_type,
        description=dim.description,
        label=dim.label,
        meta=_meta_of(dim.config),
    )


def _alloc_field_name(base: str, *, taken: set[str]) -> str:
    """``base`` suffixed with ``_col`` until free of ``taken``, then claimed."""
    name = base
    while name_taken(name, taken):
        name = f"{name}_col"
    taken.add(name)
    return name


def _declare_primary_entity(*, sm: DbtSemanticModel, primary_entity: str, cols: list[DatasetField]) -> str | None:
    """The field reading ``sm``'s primary entity, a primary-key member, adding one when the name is free."""
    pe_expr = next((e.expr or e.name for e in sm.entities if e.name == primary_entity), primary_entity)
    pk = _key_field(expr=pe_expr, cols=cols)
    if pk is None and (pk := _new_key_field(expr=pe_expr, cols=cols, taken=set(), hidden=False)) is not None:
        cols.append(pk)
    return pk.name if pk is not None else None


class DbtToSlayerConverter:
    """Convert a DbtProject into SLayer datasets."""

    def __init__(
        self,
        project: DbtProject,
        data_source: str,
        *,
        include_hidden_datasets: bool = False,
        target_dialect: str | None = None,
        offline_reason: str | None = None,
    ) -> None:
        self.project = project
        self.data_source = data_source
        self.include_hidden_datasets = include_hidden_datasets
        # Regular-model tables read by ``collect_metadata``: the dataset, or why it could not be read.
        self._introspected: dict[str, SlayerDataset | str] | None = None
        # When set to a dialect that lacks percentile/median
        # (mysql / tsql), the converter emits info caveats for those metrics.
        self.target_dialect = target_dialect
        self._live = LiveDatasource(offline_reason=offline_reason, data_source=data_source,
                                    db_type=target_dialect, dialect=None)
        # {dbt model: {column: declared data_type}}
        self._declared: dict[str, dict[str, str]] = {
            rm.name: {c.name: c.data_type for c in rm.columns if c.data_type} for rm in project.regular_models
        }
        self._offline_noted: set[str] = set()
        self.entity_registry = EntityRegistry()
        self._warnings: list[ConversionWarning] = []
        self._unconverted: list[ConversionWarning] = []
        # {model_name: SlayerDataset} for metric resolution
        self._datasets_by_name: dict[str, SlayerDataset] = {}
        # {model_name: DbtSemanticModel} for looking up entities
        self._dbt_models_by_name: dict[str, DbtSemanticModel] = {}
        # Filtered-field dedup: {(dataset, column_expr, normalized_filter): col_name}
        self._filtered_fields: dict[tuple[str, str, str | None], str] = {}
        #: A validity relationship's (source, target) → the target's window bounds.
        self._validity_windows: dict[tuple[str, str], tuple[str, str]] = {}
        # {regular_model_name: raw_code} — used to inline SQL into semantic
        # models whose underlying dbt model is a query rather than a table.
        self._regular_models_sql: dict[str, str] = {
            rm.name: rm.raw_code
            for rm in project.regular_models
            if rm.raw_code
        }
        self._use_dialect(dialect_for_ds_type(target_dialect) if target_dialect else None)
        # {semantic model: (sql_table, sql)}, read once the project's SQL is folded.
        self._sources: dict[str, tuple[str | None, str | None]] = {}
        self._folded = False
        self._undecidable: list[str] = []

    def _use_dialect(self, dialect: SqlDialect | None) -> None:
        """Read the project with ``dialect``'s identifier rules and its dbt adapter's quoting policy."""
        self._sql_dialect = dialect
        self._dialect = self._live.dialect = dialect.sqlglot_name if dialect is not None else None
        self._token = self._dialect.upper() if self._dialect is not None else None
        # Reports of reading the project's SQL and relation names, which happens once.
        self._fold_warnings: list[ConversionWarning] = []
        self._relations = RelationNames(project=self.project, dialect=dialect, warn=self._fold_warnings.append)

    async def collect_metadata(self, *, client: SqlClient) -> None:
        """Read the hidden regular models' tables and every source and probe conversion asks for through
        ``client`` (in its datasource's dialect when none was given); ``convert`` then needs no database."""
        if self._sql_dialect is None and not self._folded:
            self._use_dialect(dialect_for_ds_type(client.datasource.type))
        introspected: dict[str, SlayerDataset | str] = {}
        for rm in self.project.regular_models if self.include_hidden_datasets else []:
            table_name = rm.alias or rm.name
            schema = self._relations.live_name("schema", rm.schema_name) if rm.schema_name else None
            try:
                introspected[rm.name] = await introspect_table_to_dataset(
                    client=client, table_name=self._relations.live_name("identifier", table_name),
                    ref=requested_schema_ref(schema), data_source=self.data_source,
                    dataset_name=rm.name,
                )
            except Exception as exc:  # noqa: BLE001 — one table's failure becomes a conversion warning
                introspected[rm.name] = (
                    f"Skipped hidden import of dbt model '{rm.name}' "
                    f"(table '{table_name}'): {type(exc).__name__}: {exc}"
                )
        self._introspected = introspected
        await self._live.collect(client=client, convert=self._convert)

    def convert(self) -> ConversionResult:
        """Full conversion pipeline (pure: the database is read by ``collect_metadata``)."""
        return self._convert()

    def _reset(self) -> None:
        """Clear one conversion's state, so ``collect_metadata`` can re-run it."""
        self._offline_noted = set()
        self.entity_registry = EntityRegistry()
        self._warnings = []
        self._unconverted = []
        self._datasets_by_name = {}
        self._dbt_models_by_name = {}
        self._filtered_fields = {}
        self._validity_windows = {}

    def _convert(self) -> ConversionResult:
        self._reset()
        self._fold_project()
        self._warnings.extend(self._fold_warnings)
        if self._undecidable:
            raise UndecidableIdentifierCaseError(self._undecidable)
        self.entity_registry.build(self.project.semantic_models)

        for sm in self.project.semantic_models:
            self._dbt_models_by_name[sm.name] = sm

        datasets: list[SlayerDataset] = []
        for sm in self.project.semantic_models:
            dataset = self._convert_semantic_model(sm)
            datasets.append(dataset)
            self._datasets_by_name[dataset.name] = dataset
        self._resolve_target_keys()

        for metric in self.project.metrics:
            self._convert_metric(metric)

        self._prune_dangling_metrics()

        if self.include_hidden_datasets and self.project.regular_models:
            wrapped = {sm.model or sm.name for sm in self.project.semantic_models}
            datasets.extend(self._convert_regular_models(existing_names={m.name for m in datasets} | wrapped))

        return ConversionResult(
            datasets=datasets,
            unconverted_metrics=self._unconverted,
            warnings=self._warnings,
        )

    def _fold_project(self) -> None:
        """Read the project's physical SQL and relation names with the datasource's identifier folding, once.

        A construct whose SQL cannot be read is dropped with a report; without a dialect, identifiers whose meaning
        depends on one refuse the import."""
        if self._folded:
            return
        self._folded = True
        undecidable: list[str] = []

        def fold(text: str) -> str | None:
            found = fold_source_identifiers(text, dialect=self._sql_dialect, masks=(JINJA_RE,))
            undecidable.extend(found.undecidable)
            return None if found.unreadable else found.text

        unreadable_sql = self._fold_regular_sql(fold, only=self._inlined_models())
        for rm in self.project.regular_models:
            if rm.config_quoting:
                self._fold_warnings.append(ConversionWarning(
                    dataset_name=rm.name, category="quoting", severity="info",
                    message=f"Model {rm.name!r} sets config(quoting=…), which is not applied; its relations follow "
                            f"the project's quoting policy."))
        semantic_models: list[DbtSemanticModel] = []
        for sm in self.project.semantic_models:
            ref_name = sm.model or sm.name
            source = ({ref_name} | referenced_models(self._regular_models_sql[ref_name], self._regular_models_sql)
                      if ref_name in self._regular_models_sql else set())
            if bad := sorted(source & unreadable_sql):
                self._fold_warnings.append(ConversionWarning(
                    dataset_name=sm.name, category="sql_inline", severity="dropped",
                    message=f"Semantic model {sm.name!r} dropped: the SQL of {bad} does not parse, so its "
                            f"identifiers could not be read with the source's meaning."))
                continue
            semantic_models.append(self._folded_members(sm, fold=fold, undecidable=undecidable))
        self.project = self.project.model_copy(update={"semantic_models": semantic_models})
        self._sources = {sm.name: self._model_source(sm) for sm in semantic_models}
        self._undecidable = [*undecidable, *self._relations.undecidable]

    def _inlined_models(self) -> set[str]:
        """The regular models whose SQL a semantic model inlines, transitively."""
        used: set[str] = set()
        for sm in self.project.semantic_models:
            ref_name = sm.model or sm.name
            if ref_name in self._regular_models_sql:
                used |= {ref_name} | referenced_models(self._regular_models_sql[ref_name], self._regular_models_sql)
        return used

    def _fold_regular_sql(self, fold: Callable[[str], str | None], *, only: set[str]) -> set[str]:
        """Fold each of the ``only`` regular models' SQL in place, config blocks stripped; those that do not parse."""
        unreadable: set[str] = set()
        for name, raw in self._regular_models_sql.items():
            if name not in only:
                continue
            folded = fold(strip_config(raw))
            if folded is None:
                unreadable.add(name)
            else:
                self._regular_models_sql[name] = folded
        return unreadable

    def _named_member(self, member: _Member, *, undecidable: list[str]) -> _Member:
        """A member without an ``expr``, reading the physical column its name folds to."""
        if not any(c.isupper() for c in member.name):
            return member
        if self._sql_dialect is None:
            undecidable.append(member.name)
            return member
        folded_name = self._folded_name(member.name)
        return member.model_copy(update={"expr": folded_name}) if folded_name != member.name else member

    def _folded_name(self, name: str) -> str:
        """``name`` as the datasource reads it unquoted."""
        if self._sql_dialect is None or self._sql_dialect.identifier_folding == "none":
            return name
        return stored_identifier(name, dialect=self._sql_dialect)

    def _folded_members(self, sm: DbtSemanticModel, *, fold: Callable[[str], str | None],
                        undecidable: list[str]) -> DbtSemanticModel:
        """``sm`` with each member's ``expr`` folded (a missing one: its folded name); unreadable members dropped."""
        def kept(kind: str, members: list[_Member]) -> list[_Member]:
            out = []
            for member in members:
                if member.expr is None:
                    out.append(self._named_member(member, undecidable=undecidable))
                    continue
                folded = fold(member.expr)
                if folded is None:
                    self._fold_warnings.append(ConversionWarning(
                        dataset_name=sm.name, category="expression", severity="dropped",
                        message=f"{kind} {member.name!r} on {sm.name!r} dropped: its SQL {member.expr!r} does not "
                                f"parse, so its identifiers could not be read with the source's meaning."))
                    continue
                out.append(member.model_copy(update={"expr": folded}))
            return out

        return sm.model_copy(update={
            "dimensions": kept("Dimension", sm.dimensions), "measures": kept("Measure", sm.measures),
            "entities": kept("Entity", sm.entities)})

    def _prune_dangling_metrics(self) -> None:
        """Drop+report any ``DatasetMetric`` whose expression references a name that
        does not resolve on its dataset (robust validation pass).

        A derived / ratio metric whose input metric was itself clean-failed
        (measure-less, time-spine gap-fill, unreachable filter, filtered-leaf
        clean-fail, or a transitively-dropped dependency) leaves a bare expression
        reference to a metric that was never materialized. Rather than predict
        every such case inline at conversion time, this final pass validates the
        emitted expressions against the actual dataset and removes the ones that
        can't resolve — running to a fixpoint so a metric depending on a
        just-dropped one is dropped too.
        """
        for dataset in self._datasets_by_name.values():
            self._prune_dataset_metrics(dataset)

    def _prune_dataset_metrics(self, dataset: SlayerDataset) -> None:
        problems = metric_problems(dataset, datasets_by_name=self._datasets_by_name, dialect=self._sql_dialect)
        for m, problem in zip(dataset.metrics, problems):
            if problem is not None:
                self._unconverted.append(ConversionWarning(
                    dataset_name=dataset.name,
                    metric_name=m.name,
                    category="dangling_reference",
                    severity="dropped",
                    message=(
                        f"Metric '{m.name}' references a name that does not resolve "
                        f"on dataset '{dataset.name}' and was dropped: {problem}"
                    ),
                    suggestion="Ensure every referenced metric/measure converts successfully.",
                ))
        dataset.metrics = [m for m, problem in zip(dataset.metrics, problems) if problem is None]

    def _convert_regular_models(self, existing_names: set) -> list[SlayerDataset]:
        """Convert orphan dbt models (not wrapped by semantic_models) to hidden SLayer datasets."""
        if self._introspected is None:
            self._warnings.append(ConversionWarning(
                category="hidden_models",
                severity="info",
                message=(
                    "include_hidden_models=True but no table metadata was collected "
                    "(collect_metadata); skipping regular-model import."
                ),
            ))
            return []

        results: list[SlayerDataset] = []
        for rm in self.project.regular_models:
            if rm.name in existing_names:
                continue
            converted = self._convert_regular_model(rm=rm)
            if converted is not None:
                results.append(converted)
                existing_names.add(converted.name)
        return results

    def _convert_regular_model(self, rm: DbtRegularModel) -> SlayerDataset | None:
        """Wrap a regular dbt model's introspected table as a hidden SlayerDataset."""
        assert self._introspected is not None
        introspected = self._introspected.get(rm.name)
        if not isinstance(introspected, SlayerDataset):
            if introspected is not None:
                self._warnings.append(ConversionWarning(
                    dataset_name=rm.name, category="hidden_models", severity="info", message=introspected,
                ))
            return None

        dataset = introspected.model_copy(deep=True)
        dataset.hidden = True
        if rm.description:
            dataset.description = rm.description

        # Curated dbt descriptions win over freshly introspected DB comments;
        # DB comments fill only the gaps (creation-time overlay,
        # no persisted user edits exist yet).
        col_descriptions = {c.name: c.description for c in rm.columns if c.description}
        if col_descriptions:
            for c in dataset.fields:
                desc = col_descriptions.get(c.name)
                if desc:
                    c.description = desc

        return dataset

    def _convert_semantic_model(self, sm: DbtSemanticModel) -> SlayerDataset:
        """Convert a single dbt semantic model to a SlayerDataset.

        Hard-fails (DbtConversionError) when the same name appears as both a
        dimension and a measure on this semantic model — ambiguous, since v2
        SLayer fields and metrics share a namespace per dataset.
        """
        # Q-G: hard-fail on dim/measure name collisions before doing any work.
        measure_names = [m.name for m in sm.measures]
        collisions = sorted(d.name for d in sm.dimensions if name_taken(d.name, measure_names))
        if collisions:
            raise DbtConversionError(
                f"Semantic model '{sm.name}': dimension and measure share name(s) "
                f"{collisions}. SLayer fields and metrics occupy a single "
                f"namespace per dataset — rename one side in the dbt project."
            )

        sql_table, sql_source = self._sources[sm.name]
        default_time_dim = sm.defaults.agg_time_dimension if sm.defaults else None

        # Accumulate dataset-level meta (config.meta + label + any
        # clean-fail raw stashes added during measure conversion).
        model_meta: dict[str, Any] = dict(_meta_of(sm.config) or {})
        if sm.label:
            model_meta.setdefault("label", sm.label)

        live = self._live_source(sql_table=sql_table, sql=sql_source)
        cols = self._drop_unreadable(sm, [_convert_dimension(d) for d in sm.dimensions], live=live)
        key_members: set[str | None] = set()
        for entity in sm.entities:
            if entity.type in ("primary", "unique"):
                key_members.add(self._declare_primary_key(sm_name=sm.name, entity=entity, cols=cols))
        if sm.primary_entity:
            key_members.add(_declare_primary_entity(sm=sm, primary_entity=sm.primary_entity, cols=cols))

        measure_cols, metrics = self._convert_measures(
            dbt_measures=sm.measures,
            sm_name=sm.name,
            existing_field_names={c.name for c in cols},
            dataset_meta=model_meta,
        )
        cols.extend(measure_cols)
        cols, metrics = self._settle_fields(sm=sm, cols=cols, metrics=metrics, live=live)

        relationships = self._declare_relationship_keys(
            sm_name=sm.name, cols=cols, metric_names={m.name for m in metrics},
            relationships=self.entity_registry.resolve_relationships_for_model(sm),
            unkeyable=[
                e.expr for e in sm.entities
                if e.type == "foreign" and e.expr and not is_base_field_sql(e.expr)
            ],
        )
        names = {m.name for m in metrics}
        range_keys = self._validity_range_keys(sm=sm, cols=cols, metric_names=names)
        relationships += self._validity_relationships(sm=sm, cols=cols, metric_names=names)
        if sql_table is not None:
            dataset_source = ossie_source(sql_table, dialect=self._sql_dialect)
        else:
            dataset_source = query_source(sql_source) if sql_source is not None else None

        return SlayerDataset(
            name=sm.name,
            source=dataset_source,
            primary_key=[c.name for c in cols if c.name in key_members],
            data_source=self.data_source,
            description=sm.description,
            default_time_dimension=default_time_dim or None,
            fields=finished_fields(cols, dataset=sm.name, token=self._token, dialect=self._dialect),
            metrics=metrics,
            relationships=relationships,
            range_keys=range_keys,
            meta=model_meta or None,
        )

    def _validity_range_keys(self, *, sm: DbtSemanticModel, cols: list[DatasetField],
                             metric_names: set) -> list[RangeKey]:
        """A validity window's range key: its natural entity's field, the start and the end, end exclusive."""
        window = _validity_window(sm)
        if window is None:
            return []
        natural = next((e for e in sm.entities if e.type == "natural"), None)
        key = self._declare_key(key=natural.expr or natural.name, cols=cols, metric_names=metric_names) \
            if natural is not None else None
        if key is None:
            self._warnings.append(ConversionWarning(
                dataset_name=sm.name, category="validity", severity="dropped",
                message=f"Semantic model {sm.name!r}: its validity window ({window[0]!r}, {window[1]!r}) was not "
                        f"imported: it has no natural entity naming one column, so no key the window is per.",
                suggestion="Declare the versioned key as a natural entity."))
            return []
        if missing := _missing(window, cols=cols):
            self._warnings.append(ConversionWarning(
                dataset_name=sm.name, category="validity", severity="dropped",
                message=f"Semantic model {sm.name!r}: its validity window ({window[0]!r}, {window[1]!r}) was not "
                        f"imported: its dimension {missing!r} was dropped."))
            return []
        return [RangeKey(key=[key], start=window[0], end=window[1])]

    def _validity_relationships(self, *, sm: DbtSemanticModel, cols: list[DatasetField],
                                metric_names: set) -> list[DatasetRelationship]:
        """Each foreign entity of ``sm`` naming another model's natural entity with a validity window, as a
        relationship joining the version valid at ``sm``'s aggregation time dimension."""
        found = (self._validity_relationship(sm=sm, entity=entity, target=target, cols=cols, metric_names=metric_names)
                 for entity in sm.entities if entity.type == "foreign" for target in self.project.semantic_models)
        return [r for r in found if r is not None]

    def _validity_relationship(self, *, sm: DbtSemanticModel, entity: DbtEntity, target: DbtSemanticModel,
                               cols: list[DatasetField], metric_names: set) -> DatasetRelationship | None:
        """``sm``'s relationship joining ``target``'s version valid at ``sm``'s aggregation time dimension, through
        foreign ``entity``; ``None`` when ``target`` is not versioned on it or the relationship cannot be built."""
        window = _validity_window(target)
        natural = next((e for e in target.entities if e.type == "natural" and e.name == entity.name), None)
        if target.name == sm.name or window is None or natural is None:
            return None
        instant = self._aggregation_time(sm, entity=entity.name)
        key = self._declare_key(key=entity.expr or entity.name, cols=cols, metric_names=metric_names)
        if instant is None or key is None:
            return None
        if _missing([instant], cols=cols):
            self._warn_dropped_version(sm_name=sm.name, entity=entity.name, dropped=instant)
            return None
        self._validity_windows[(sm.name, target.name)] = window
        start, end = (f"{quoted_name(target.name)}.{quoted_name(w)}" for w in window)
        at = quoted_name(instant)
        return DatasetRelationship(
            to=target.name, from_columns=[key], to_columns=[natural.expr or natural.name],
            condition=f"{at} >= {start} and ({end} is null or {at} < {end})")

    def _aggregation_time(self, sm: DbtSemanticModel, *, entity: str) -> str | None:
        """The one aggregation time dimension of ``sm``'s measures (its default when none declares one); ``None``,
        reported, when there is none or there are several."""
        default = sm.defaults.agg_time_dimension if sm.defaults else None
        found = sorted({m.agg_time_dimension or default for m in sm.measures} if sm.measures else {default}, key=str)
        if len(found) == 1 and found[0] is not None:
            return found[0]
        reason = ("declares no aggregation time dimension" if found in ([None], []) else
                  f"aggregates on several aggregation time dimensions ({', '.join(str(f) for f in found)})")
        self._warnings.append(ConversionWarning(
            dataset_name=sm.name, category="validity", severity="dropped",
            message=f"Semantic model {sm.name!r}: its relationship to the versions of entity {entity!r} was not "
                    f"imported: it {reason}, so no one instant picks the version.",
            suggestion="Give the model's measures one aggregation time dimension."))
        return None

    def _live_source(self, *, sql_table: str | None, sql: str | None) -> LiveSource | None:
        """The semantic model's live schema; ``None`` (noted once per reason) when the database is not reachable."""
        live = self._live.source(sql_table=sql_table, sql=sql)
        if isinstance(live, LiveSource):
            return live
        if live not in self._offline_noted:
            self._offline_noted.add(live)
            self._warnings.append(ConversionWarning(category="typing", severity="info", message=offline_note(live)))
        return None

    def _settle_fields(
        self, *, sm: DbtSemanticModel, cols: list[DatasetField], metrics: list[DatasetMetric], live: LiveSource | None,
    ) -> tuple[list[DatasetField], list[DatasetMetric]]:
        """Drop fields reading an ambiguous physical column, type the rest, and drop metrics SLayer cannot read."""
        cols = self._drop_unreadable(sm, cols, live=live)
        dbt_aggs = {m.name: m.agg.lower() for m in sm.measures}
        sources = {m.name or "": src for m in metrics if (src := _aggregated_field(m.text)) is not None}
        aggs_of: dict[str, list[str]] = defaultdict(list)
        for name, (col_name, agg) in sources.items():
            # dbt's own aggregation types its input: ``sum_boolean`` a boolean, ``percentile`` a number.
            dbt_agg = dbt_aggs.get(name)
            aggs_of[col_name].append(dbt_agg if dbt_agg in ("sum_boolean", "percentile") else agg)
        dims = {d.name for d in sm.dimensions}
        untyped = {c.name for c in cols if not self._type_field(
            sm=sm, col=c, live=live, aggs=aggs_of.get(c.name, []), dimension=c.name in dims)}
        kept: list[DatasetMetric] = []
        for m in metrics:
            name = m.name or ""
            col_name, agg = sources.get(name, (None, ""))
            col = next((c for c in cols if c.name == col_name), None)
            if col is not None and col.datatype is DataType.ARRAY and refused_over_list(agg):
                problem = list_refusal(name, agg=agg, field=col.name)
            elif col_name in untyped and implied_type(agg) is None:
                problem = untyped_message(name, agg=agg, field=col_name)
            else:
                kept.append(m)
                continue
            self._unconverted.append(ConversionWarning(
                dataset_name=sm.name, metric_name=m.name, category="typing", severity="dropped", message=problem))
        used = {sources[m.name][0] for m in kept if m.name in sources}
        return [c for c in cols if c.name not in untyped or c.name in used], kept

    def _drop_unreadable(self, sm: DbtSemanticModel, cols: list[DatasetField], *,
                         live: LiveSource | None) -> list[DatasetField]:
        """``cols`` without those whose SQL does not parse or reads an ambiguous physical column."""
        dropped = unreadable_fields(cols, dialect=self._dialect, live=live.names if live is not None else ())
        for name, problem in dropped.items():
            self._warnings.append(ConversionWarning(
                dataset_name=sm.name, category="unreadable_column", severity="dropped",
                message=f"Field {name!r} on '{sm.name}' dropped: {problem}."))
        return [c for c in cols if c.name not in dropped]

    def _type_field(self, *, sm: DbtSemanticModel, col: DatasetField, live: LiveSource | None, aggs: list[str],
                     dimension: bool) -> bool:
        """Type ``col`` from the database, then its declared ``data_type``, then its aggregations; ``False`` if none."""
        physical = col.physical_name if col.is_base else None
        if "sum_boolean" in aggs:
            return True  # our own CASE WHEN … THEN 1 ELSE 0 END
        found: Typed | None = None
        if live is not None:
            found = (live.field(physical_identifier(col, dialect=self._dialect)) if physical is not None
                     else live.probe(col.running_sql(as_sql_dialect(self._dialect))))
        declared = self._declared_type(sm=sm, physical=physical)
        if found is not None and declared is not None and contradicts(declared, found):
            self._warnings.append(ConversionWarning(
                dataset_name=sm.name, category="typing", severity="info",
                message=contradiction_note(col.name, declared=declared, live=found)))
        found = found or declared or next((t for a in aggs if (t := implied_type(a)) is not None and
                                           t[0] is not DataType.STRING), None) or next(
            (t for a in aggs if (t := implied_type(a)) is not None), None)
        if found is None:
            return dimension or not aggs
        col.assign(datatype=found[0], element_type=found[1])
        if col.datatype not in NUMERIC_DATATYPES:
            col.format = None
        return True

    def _declared_type(self, *, sm: DbtSemanticModel, physical: str | None) -> Typed | None:
        if physical is None:
            return None
        declared = self._declared.get(sm.model or sm.name, {})
        raw = declared.get(physical) or next((t for c, t in declared.items() if self._folded_name(c) == physical), None)
        if raw is None:
            return None
        found = declared_type(raw, dialect=self._dialect)
        if found is None:
            self._warnings.append(ConversionWarning(
                dataset_name=sm.name, category="typing", severity="info",
                message=f"Column {physical!r} declares data_type {raw!r}, which has no SLayer type; ignoring it."))
        return found

    def _model_source(self, sm: DbtSemanticModel) -> tuple[str | None, str | None]:
        """``(sql_table, sql)``: a regular dbt model's refs inlined as SQL, else the physical table."""
        ref_name = sm.model or sm.name
        if ref_name not in self._regular_models_sql:
            return self._relations.ref(ref_name), None
        resolved, warnings = resolve_refs(self._regular_models_sql[ref_name], self._regular_models_sql,
                                          relation=self._relations.ref, source_relation=self._relations.source)
        self._fold_warnings.extend(
            ConversionWarning(dataset_name=sm.name, category="sql_inline", severity="info", message=message)
            for message in warnings
        )
        return None, resolved

    def _declare_relationship_keys(
        self, *, sm_name: str, cols: list[DatasetField], metric_names: set,
        relationships: list[DatasetRelationship], unkeyable: list[str],
    ) -> list[DatasetRelationship]:
        """Keep relationships whose source keys are base fields, synthesising a hidden one for an uncovered foreign entity."""
        for expr in unkeyable:
            self._warnings.append(ConversionWarning(
                dataset_name=sm_name, category="join", severity="dropped",
                message=f"Foreign entity expr {expr!r} is not a single column identifier; its relationship is skipped.",
                suggestion="Expose the key as a column and name that column in the entity expr.",
            ))
        kept: list[DatasetRelationship] = []
        for relationship in relationships:
            srcs = [self._declare_key(key=src, cols=cols, metric_names=metric_names)
                    for src, _ in relationship.column_pairs]
            bad = next((src for (src, _), name in zip(relationship.column_pairs, srcs) if name is None), None)
            if bad is None:
                kept.append(relationship.model_copy(update={"from_columns": srcs}))
                continue
            self._warn_dropped_relationship(dataset_name=sm_name, target=relationship.to, key=bad)
        return kept

    def _resolve_target_keys(self) -> None:
        """Rewrite each relationship's physical target key to the target field's name, dropping unresolvable ones
        and validity relationships whose target lost a window bound."""
        for dataset in self._datasets_by_name.values():
            kept: list[DatasetRelationship] = []
            for relationship in dataset.relationships:
                target = self._datasets_by_name[relationship.to]
                window = self._validity_windows.get((dataset.name, target.name))
                if relationship.condition is not None and window is not None and (
                        missing := _missing(window, cols=target.fields)):
                    self._warn_dropped_version(sm_name=dataset.name, entity=target.name, dropped=missing)
                    continue
                tgts = [col.name if (col := _key_field(expr=tgt, cols=target.fields)) else None
                        for _, tgt in relationship.column_pairs]
                bad = next((tgt for (_, tgt), name in zip(relationship.column_pairs, tgts) if name is None), None)
                if bad is None:
                    kept.append(relationship.model_copy(update={"to_columns": tgts}))
                    continue
                self._warn_dropped_relationship(dataset_name=dataset.name, target=target.name, key=bad)
            dataset.relationships = kept

    def _warn_dropped_version(self, *, sm_name: str, entity: str, dropped: str) -> None:
        self._warnings.append(ConversionWarning(
            dataset_name=sm_name, category="validity", severity="dropped",
            message=f"Semantic model {sm_name!r}: its relationship to the versions of {entity!r} was not imported: "
                    f"the dimension {dropped!r} it reads was dropped."))

    def _warn_dropped_relationship(self, *, dataset_name: str, target: str, key: str) -> None:
        self._warnings.append(ConversionWarning(
            dataset_name=dataset_name, category="join", severity="dropped",
            message=(f"Relationship to '{target}' skipped: key {key!r} is not read by a base "
                     f"field of its dataset."),
        ))

    def _declare_primary_key(self, *, sm_name: str, entity, cols: list[DatasetField]) -> str | None:
        """The field reading the entity's physical column, a primary-key member, adding one when the name is free."""
        expr = entity.expr or entity.name
        col = _key_field(expr=expr, cols=cols)
        if col is None:
            col = _new_key_field(expr=expr, cols=cols, taken=set(), hidden=False)
            if col is None:
                self._warnings.append(ConversionWarning(
                    dataset_name=sm_name, category="join", severity="dropped",
                    message=(f"Entity '{entity.name}' expr {expr!r} is not a column "
                             f"identifier; no primary key declared."),
                ))
                return None
            cols.append(col)
        # Keep what the field already has.
        if col.description is None:
            col.description = entity.description
        if col.label is None:
            col.label = entity.label
        entity_meta = self._entity_meta(entity)
        if entity_meta:
            col.meta = {**entity_meta, **(col.meta or {})}
        return col.name

    @staticmethod
    def _declare_key(*, key: str, cols: list[DatasetField], metric_names: set) -> str | None:
        """The name of the field reading physical ``key``, adding a hidden one when none does."""
        col = _key_field(expr=key, cols=cols)
        if col is None and (col := _new_key_field(expr=key, cols=cols, taken=metric_names, hidden=True)) is not None:
            cols.append(col)
        return col.name if col is not None else None

    @staticmethod
    def _entity_meta(entity) -> dict[str, Any] | None:
        """Build a PK-field meta blob from an entity's config.meta + role."""
        meta = _meta_of(getattr(entity, "config", None)) or {}
        role = getattr(entity, "role", None)
        if role:
            meta.setdefault("role", role)
        return meta or None

    # ── Measure conversion ────────────────────────────────────────────

    def _convert_measures(
        self,
        dbt_measures: list[DbtMeasure],
        *,
        sm_name: str,
        existing_field_names: set,
        dataset_meta: dict[str, Any],
    ) -> tuple[list[DatasetField], list[DatasetMetric]]:
        """Convert dbt measures into a (fields, metrics) pair.

        Each unique measure expression yields a single ``DatasetField``; each dbt
        measure yields one ``DatasetMetric`` whose expression is ``<agg>(<col>)``.
        Special handling:

        * ``sum_boolean`` → a dedicated ``CASE WHEN (<expr>) THEN 1 ELSE 0 END``
          ``INT`` field aggregated with ``sum`` (cross-DB safe; null bool → 0).
        * ``percentile`` → ``percentile(<col>, p=<value>)``; clean-fails when the
          value is absent or discrete/approximate flags are set.
        * ``non_additive_dimension`` (semi-additive) → clean-fail.
        """
        fields: list[DatasetField] = []
        metrics: list[DatasetMetric] = []
        taken = set(existing_field_names) | {m.name for m in dbt_measures}

        groups: dict[str, list[DbtMeasure]] = defaultdict(list)
        for m in dbt_measures:
            if m.non_additive_dimension is not None:
                self._fail_semi_additive(m, sm_name=sm_name, dataset_meta=dataset_meta)
            elif m.agg.lower() == "sum_boolean":
                col_name = _alloc_field_name(f"{m.name}_col", taken=taken)
                fields.append(DatasetField(
                    name=col_name,
                    expression=f"CASE WHEN ({m.expr or m.name}) THEN 1 ELSE 0 END",
                    datatype=DataType.INTEGER,
                    meta=_meta_of(m.config),
                ))
                self._emit_dataset_metric(
                    metrics, m, functional_agg_text(source=col_name, suffix="sum"), sm_name)
            else:
                groups[m.expr or m.name].append(m)

        for expr_key, group in groups.items():
            col_name = _alloc_field_name(
                expr_key if _is_simple_identifier(expr_key) else f"{group[0].name}_col", taken=taken,
            )
            fields.append(DatasetField(
                name=col_name,
                expression=expr_key if expr_key != col_name else None,
                datatype=DataType.FLOAT,
                format=_FLOAT_FORMAT,
            ))
            self._emit_group_metrics(group, col_name=col_name, sm_name=sm_name, dataset_meta=dataset_meta,
                                      metrics=metrics)

        return fields, metrics

    def _emit_group_metrics(
        self, group: list[DbtMeasure], *, col_name: str, sm_name: str, dataset_meta: dict[str, Any],
        metrics: list[DatasetMetric],
    ) -> None:
        for m in group:
            expression = self._measure_expression(m, col_name, sm_name, dataset_meta)
            if expression is not None:
                self._emit_dataset_metric(metrics, m, expression, sm_name)

    def _fail_semi_additive(self, m: DbtMeasure, *, sm_name: str, dataset_meta: dict[str, Any]) -> None:
        assert m.non_additive_dimension is not None
        self._fail_measure(
            m, sm_name, dataset_meta,
            category="non_additive_dimension", severity="dropped",
            message=(
                f"Measure '{m.name}' uses a non_additive_dimension "
                f"(semi-additive aggregation), which is not exactly expressible."
            ),
            suggestion=(
                "Express as last(balance, <time_col>) / first(...) "
                "or a multi-stage query."
            ),
            raw={"non_additive_dimension": m.non_additive_dimension.model_dump()},
        )

    def _measure_expression(
        self, m: DbtMeasure, col_name: str, sm_name: str, dataset_meta: dict[str, Any]
    ) -> str | None:
        """Build the ``<agg>(<col>)`` expression for a dbt measure, or ``None`` if
        it clean-fails (a percentile without a value)."""
        mapped = _map_agg(m.agg)
        suffix = mapped
        if mapped == "percentile":
            ap = m.agg_params
            if ap is None or ap.percentile is None:
                self._fail_measure(
                    m, sm_name, dataset_meta,
                    category="percentile", severity="dropped",
                    message=f"Measure '{m.name}' is a percentile aggregation with no percentile value.",
                    suggestion="Set agg_params.percentile (continuous, in [0, 1]).",
                    raw={"agg": m.agg, "agg_params": ap.model_dump() if ap else None},
                )
                return None
            mapped = _percentile_agg(ap)
            suffix = f"{mapped}(p={ap.percentile})"
        if (refusal := dialect_refusal(mapped, dialect=self._sql_dialect)) is not None:
            self._fail_measure(m, sm_name, dataset_meta, category="percentile", severity="dropped",
                               message=f"Measure '{m.name}' dropped: {refusal}", raw={"agg": m.agg})
            return None
        return functional_agg_text(source=col_name, suffix=suffix)

    def _emit_dataset_metric(
        self, metrics: list[DatasetMetric], m: DbtMeasure, expression: str, sm_name: str
    ) -> None:
        """Append a ``DatasetMetric`` for a dbt measure, routing validation failures to the report."""
        try:
            metrics.append(DatasetMetric(
                name=m.name,
                expression=expression,
                label=m.label,
                description=m.description,
                meta=_meta_of(m.config),
            ))
        except ValueError as exc:
            self._unconverted.append(ConversionWarning(
                dataset_name=sm_name,
                metric_name=m.name,
                category="measure",
                severity="unconverted",
                message=(
                    f"dbt measure '{m.name}' could not be converted to a "
                    f"DatasetMetric: {exc}"
                ),
            ))

    # ── Clean-fail helpers ─────────────────────────────────────────────

    def _fail_measure(
        self,
        m: DbtMeasure,
        sm_name: str,
        dataset_meta: dict[str, Any],
        *,
        category: str,
        severity: Literal["unconverted", "dropped", "info"],
        message: str,
        suggestion: str | None = None,
        raw: dict[str, Any] | None = None,
    ) -> None:
        """Route a measure-level clean-fail to the report + stash raw into meta."""
        self._unconverted.append(ConversionWarning(
            dataset_name=sm_name,
            metric_name=m.name,
            category=category,
            severity=severity,
            message=message,
            suggestion=suggestion,
        ))
        if raw is not None:
            self._stash_meta(dataset_meta, m.name, category, raw)

    def _fail_metric(
        self,
        metric: DbtMetric,
        *,
        category: str,
        severity: Literal["unconverted", "dropped", "info"],
        message: str,
        suggestion: str | None = None,
        raw: dict[str, Any] | None = None,
        dataset_name: str | None = None,
    ) -> None:
        """Route a metric-level clean-fail to the report + best-effort meta stash."""
        self._unconverted.append(ConversionWarning(
            dataset_name=dataset_name,
            metric_name=metric.name,
            category=category,
            severity=severity,
            message=message,
            suggestion=suggestion,
        ))
        if raw is not None:
            src = self._find_metric_source_model(metric)
            slayer_dataset = self._datasets_by_name.get(src) if src else None
            if slayer_dataset is not None:
                if slayer_dataset.meta is None:
                    slayer_dataset.meta = {}
                self._stash_meta(slayer_dataset.meta, metric.name, category, raw)

    @staticmethod
    def _stash_meta(meta_dict: dict[str, Any], name: str, category: str, raw: Any) -> None:
        """Append a raw dropped construct to ``meta['dbt_unconverted']``."""
        bucket = meta_dict.setdefault("dbt_unconverted", [])
        bucket.append({"name": name, "category": category, "raw": raw})

    # ── Metric conversion ─────────────────────────────────────────────

    def _convert_metric(self, metric: DbtMetric) -> None:
        """Route a dbt metric to the appropriate handler.

        All handlers fold their output into a ``DatasetMetric`` on the source
        semantic model (or route to the report on failure). No ``SlayerQuery``
        is produced.
        """
        metric_type = metric.type.lower()

        if metric_type == "simple":
            self._convert_simple_metric(metric)
        elif metric_type == "derived":
            self._convert_derived_metric(metric)
        elif metric_type == "ratio":
            self._convert_ratio_metric(metric)
        elif metric_type == "cumulative":
            self._convert_cumulative_metric(metric)
        elif metric_type == "conversion":
            self._fail_metric(
                metric,
                category="conversion_metric",
                severity="dropped",
                message=f"Conversion metric '{metric.name}' (funnel) is not supported in SLayer.",
                suggestion="Express the funnel as a multi-stage query.",
                raw={
                    "type": metric.type,
                    # Stash the parsed funnel details (base/conversion measure,
                    # entity, calculation, window) so nothing is silently lost,
                    # consistent with the other clean-fail branches.
                    "conversion_type_params": (
                        metric.type_params.conversion_type_params.model_dump()
                        if metric.type_params
                        and metric.type_params.conversion_type_params
                        else None
                    ),
                },
            )
        else:
            self._fail_metric(
                metric,
                category="unknown_metric_type",
                severity="unconverted",
                message=f"Unknown metric type '{metric.type}' for metric '{metric.name}'.",
            )

    def _add_dataset_metric(
        self,
        *,
        slayer_dataset: SlayerDataset,
        metric: DbtMetric,
        expression: str,
    ) -> None:
        """Append a ``DatasetMetric`` to ``slayer_dataset``.

        Routes validation failures to ``unconverted_metrics``; skips with a
        warning if the name collides with a field or metric on the dataset.
        """
        if self._metric_name_collides(metric.name, slayer_dataset):
            return
        try:
            slayer_dataset.metrics.append(DatasetMetric(
                name=metric.name,
                expression=expression,
                label=metric.label,
                description=metric.description,
                meta=_meta_of(metric.config),
            ))
        except ValueError as exc:
            self._unconverted.append(ConversionWarning(
                dataset_name=slayer_dataset.name,
                metric_name=metric.name,
                category="metric",
                severity="unconverted",
                message=(
                    f"Metric '{metric.name}' could not be converted to a "
                    f"DatasetMetric: {exc}"
                ),
            ))

    def _metric_name_collides(self, name: str, slayer_dataset: SlayerDataset) -> bool:
        """Whether ``name`` collides with a field/metric on ``slayer_dataset``.
        Emits a collision warning when it does."""
        existing_names = {c.name for c in slayer_dataset.fields}
        existing_names.update(m.name for m in slayer_dataset.metrics if m.name is not None)
        if name_taken(name, existing_names):
            self._warnings.append(ConversionWarning(
                dataset_name=slayer_dataset.name,
                metric_name=name,
                category="collision",
                severity="info",
                message=(
                    f"Metric '{name}' collides with an existing field or "
                    f"metric on dataset '{slayer_dataset.name}'. Skipped."
                ),
            ))
            return True
        return False

    def _simple_metric_unsupported(
        self, metric: DbtMetric, tp: DbtMetricTypeParams | None
    ) -> bool:
        """Route the unsupported simple-metric shape (measure-less aggregation via
        ``metric_aggregation_params``) to the report; return ``True`` when it fired."""
        if tp is None:
            return False
        if tp.metric_aggregation_params is not None:
            self._fail_metric(
                metric,
                category="measure_less_metric",
                severity="dropped",
                message=(
                    f"Simple metric '{metric.name}' uses metric_aggregation_params "
                    f"(a measure-less aggregation), an unsupported shape."
                ),
                suggestion="Define an explicit measure on the semantic model.",
                raw={"metric_aggregation_params": tp.metric_aggregation_params.model_dump()},
            )
            return True
        return False

    def _note_time_spine(self, metric: DbtMetric) -> None:
        """``join_to_timespine`` has no metric-level form: gap filling is querying the spine."""
        self._warnings.append(ConversionWarning(
            metric_name=metric.name,
            category="timespine_gap_fill",
            severity="info",
            message=(
                f"Metric '{metric.name}' joins the time spine in dbt; in SLayer group it by "
                f"time_spine.timestamp (with a date_range) to get every bucket, empty ones included."
            ),
        ))

    def _fill_of(self, metric_name: str) -> int | None:
        """A simple metric's ``fill_nulls_with`` value."""
        mtc = next((m for m in self.project.metrics if m.name == metric_name), None)
        mref = mtc.type_params.measure if mtc is not None and mtc.type_params is not None else None
        return mref.fill_nulls_with if mref is not None else None

    @staticmethod
    def _with_fill(expression: str, fill: int | None) -> str:
        return expression if fill is None else f"coalesce({expression}, {fill})"

    def _convert_simple_metric(self, metric: DbtMetric) -> None:
        """A simple metric is a (filtered) re-aggregation of a single measure.

        Without a filter (or fill): nothing to do — the underlying measure is already
        addressable as a DatasetMetric. With a filter: push it down into a leaf
        DatasetField carrying the CASE-WHEN ``filter`` and reference it from a
        DatasetMetric.
        """
        tp = metric.type_params
        measure_name = self._simple_metric_measure_name(metric, tp)
        if measure_name is None:
            return
        mref = tp.measure if tp else None
        fill = mref.fill_nulls_with if mref else None
        spine = mref is not None and mref.join_to_timespine
        if spine:
            self._note_time_spine(metric)
        raw_filter = self._combine_filters(metric.filter, mref.filter if mref else None)
        if raw_filter:
            self._convert_filtered_simple_metric(metric, metric_name=measure_name, raw_filter=raw_filter, fill=fill)
        elif fill is not None or spine:
            self._add_unfiltered_metric(metric, metric_name=measure_name, fill=fill)

    def _simple_metric_measure_name(self, metric: DbtMetric, tp: DbtMetricTypeParams | None) -> str | None:
        """The measure a simple metric re-aggregates; ``None`` after reporting an unsupported shape."""
        if self._simple_metric_unsupported(metric, tp):
            return None
        measure_name = tp.measure_name if tp else None
        if not measure_name:
            self._fail_metric(
                metric,
                category="simple_metric",
                severity="unconverted",
                message=f"Simple metric '{metric.name}' has no measure reference.",
            )
            return None
        return measure_name

    def _convert_filtered_simple_metric(
        self, metric: DbtMetric, *, metric_name: str, raw_filter: str, fill: int | None,
    ) -> None:
        source_sm = self._find_measure_model(metric_name)
        if source_sm is None:
            self._fail_metric(
                metric,
                category="simple_metric",
                severity="unconverted",
                message=f"Cannot find measure '{metric_name}' in any semantic model.",
            )
            return

        ok, reason = self._filter_reachable(raw_filter, source_sm)
        if not ok:
            self._fail_metric(
                metric,
                category="cross_model_filter",
                severity="dropped",
                message=f"Metric '{metric.name}': {reason}.",
                suggestion=_RELATIONSHIP_REACHABILITY_SUGGESTION,
            )
            return

        dbt_measure = next((m for m in source_sm.measures if m.name == metric_name), None)
        slayer_dataset = self._datasets_by_name.get(source_sm.name)
        if dbt_measure is None or slayer_dataset is None or self._metric_name_collides(metric.name, slayer_dataset):
            return

        leaf_ref = self._filtered_leaf_ref(
            metric=metric,
            slayer_dataset=slayer_dataset,
            source_sm=source_sm,
            dbt_measure=dbt_measure,
            raw_filter=raw_filter,
        )
        if leaf_ref is None:
            return  # clean-failed (e.g. filtered percentile without a value)
        self._add_dataset_metric(slayer_dataset=slayer_dataset, metric=metric, expression=self._with_fill(leaf_ref, fill))

    def _add_unfiltered_metric(self, metric: DbtMetric, *, metric_name: str, fill: int | None) -> None:
        """A simple metric materialized under its own name: its measure's aggregate, filled."""
        source_sm = self._find_measure_model(metric_name)
        slayer_dataset = self._datasets_by_name.get(source_sm.name) if source_sm is not None else None
        base = next(
            (m.text for m in slayer_dataset.metrics if m.name == metric_name), None,
        ) if slayer_dataset is not None else None
        if slayer_dataset is None or base is None:
            self._fail_metric(
                metric, category="simple_metric", severity="unconverted",
                message=f"Cannot find measure '{metric_name}' in any semantic model.",
            )
            return
        self._add_dataset_metric(slayer_dataset=slayer_dataset, metric=metric, expression=self._with_fill(base, fill))

    def _convert_derived_metric(self, metric: DbtMetric) -> None:
        """A derived metric expresses an expression over other metrics/measures.

        Input references are substituted in the ``expr``; an ``offset_window``
        on a single-aggregate input is lowered to a ``time_shift`` call.
        Inexpressible shapes (offset_to_grain, offset on a
        multi-aggregate input, custom granularity, metric-level filter on a
        derived expr) clean-fail.
        """
        tp = metric.type_params
        if not tp:
            return

        expr = tp.expr
        if not expr:
            self._fail_metric(
                metric, category="derived_metric", severity="unconverted",
                message=f"Derived metric '{metric.name}' has no expr.",
            )
            return

        if metric.filter:
            self._fail_metric(
                metric, category="filter_pushdown", severity="dropped",
                message=(
                    f"Derived metric '{metric.name}' has a metric-level filter; "
                    f"leaf push-down across a derived expression is not supported."
                ),
                suggestion="Push the filter into the input metrics instead.",
            )
            return

        expression, clean_failed = self._substitute_derived_inputs(metric, tp, expr)
        if clean_failed:
            return

        source_model_name = self._find_metric_source_model(metric)
        if source_model_name is None:
            self._fail_metric(
                metric, category="derived_metric", severity="unconverted",
                message=f"Could not determine source model for derived metric '{metric.name}'.",
            )
            return

        slayer_dataset = self._datasets_by_name.get(source_model_name)
        if slayer_dataset is None:
            self._fail_metric(
                metric, category="derived_metric", severity="unconverted",
                message=(
                    f"Source model '{source_model_name}' for derived metric "
                    f"'{metric.name}' was not converted."
                ),
            )
            return

        self._add_dataset_metric(slayer_dataset=slayer_dataset, metric=metric, expression=expression)

    def _substitute_derived_inputs(
        self, metric: DbtMetric, tp: DbtMetricTypeParams, expr: str
    ) -> tuple[str, bool]:
        """Substitute each derived input ref in ``expr`` with its resolved form.

        Returns ``(expression, clean_failed)``; ``clean_failed=True`` means an
        input routed a report entry and the metric should be abandoned.
        """
        expression = expr
        for m_input in tp.metrics or []:
            ref_name = m_input.alias or m_input.name
            replacement, clean_failed = self._derived_input_replacement(metric, m_input)
            if clean_failed:
                return expression, True
            if replacement and replacement != ref_name:
                expression = re.sub(
                    rf"\b{re.escape(ref_name)}\b",
                    replacement.replace("\\", r"\\"),
                    expression,
                )
        return expression, False

    def _offset_window_ref(self, metric: DbtMetric, m_input: DbtMetricInput) -> str | None:
        """Lower an ``offset_window`` input to ``time_shift(<input>, -N, '<gran>')``.

        Only when the input resolves to a single aggregate (measure / simple
        metric) and the granularity is standard; otherwise clean-fail.
        """
        window = DbtMetricTimeWindow.parse(m_input.offset_window)
        if window is None:
            self._fail_metric(
                metric, category="offset_window", severity="dropped",
                message=(
                    f"Derived metric '{metric.name}': could not parse offset_window "
                    f"'{m_input.offset_window}'."
                ),
            )
            return None

        gran = window.granularity.lower()
        if gran not in _STANDARD_GRAINS:
            self._fail_metric(
                metric, category="custom_granularity", severity="dropped",
                message=(
                    f"Derived metric '{metric.name}': offset_window uses non-standard "
                    f"granularity '{window.granularity}'."
                ),
                suggestion="Use a standard granularity (day/week/month/quarter/year).",
            )
            return None

        leaf = self._resolve_input_to_leaf(m_input.name)
        if leaf is None:
            self._fail_metric(
                metric, category="offset_window", severity="dropped",
                message=(
                    f"Derived metric '{metric.name}': offset_window on input "
                    f"'{m_input.name}', which is not a single aggregate "
                    f"(measure / simple metric); not exactly expressible."
                ),
                suggestion="Offset only single-aggregate inputs.",
            )
            return None

        resolved_input = self._resolve_metric_to_name(m_input.name)
        if not resolved_input:
            _, dbt_measure = leaf
            resolved_input = dbt_measure.name
        return f"time_shift({resolved_input}, {-window.count}, '{gran}')"

    def _derived_input_replacement(
        self, metric: DbtMetric, m_input: DbtMetricInput
    ) -> tuple[str | None, bool]:
        """Resolve one derived-metric input to its expression replacement.

        Returns ``(replacement, clean_failed)``. ``clean_failed=True`` means a
        report entry was emitted and the whole metric should be abandoned;
        ``replacement is None`` with ``clean_failed=False`` means no
        substitution is needed (the input ref already matches its name).
        Handles ``offset_to_grain`` (clean-fail), ``offset_window`` →
        ``time_shift``, per-input ``filter`` → leaf push-down, and the
        unsupported offset+filter combination (clean-fail).
        """
        ref_name = m_input.alias or m_input.name
        if m_input.offset_to_grain is not None:
            self._fail_metric(
                metric, category="offset_to_grain", severity="dropped",
                message=(
                    f"Derived metric '{metric.name}': input '{ref_name}' uses "
                    f"offset_to_grain; SLayer has no truncate-to-grain shift."
                ),
                suggestion="Use cumsum(...) and put the grain dimension in the query.",
            )
            return None, True

        has_offset = m_input.offset_window is not None
        has_filter = bool(m_input.filter)
        if has_offset and has_filter:
            self._fail_metric(
                metric, category="filter_pushdown", severity="dropped",
                message=(
                    f"Derived metric '{metric.name}': input '{ref_name}' combines "
                    f"offset_window with a per-input filter; not exactly expressible."
                ),
                suggestion="Split the offset and the filter into separate inputs.",
            )
            return None, True
        if has_offset:
            rep = self._offset_window_ref(metric, m_input)
            return rep, rep is None
        if has_filter:
            rep = self._derived_filtered_input_ref(metric, m_input)
            return rep, rep is None
        # A plain reference to an input metric that was itself clean-failed (and
        # so never materialized) leaves a dangling bare name in the expression; the
        # post-conversion _prune_dangling_metrics pass catches and reports it.
        return self._resolve_metric_to_name(m_input.name), False

    def _derived_filtered_input_ref(
        self, metric: DbtMetric, m_input: DbtMetricInput
    ) -> str | None:
        """Push a derived input's per-input filter into its single-aggregate
        leaf, returning the filtered aggregate ref (or ``None`` on clean-fail).
        """
        leaf = self._resolve_input_to_leaf_filtered(m_input.name)
        if leaf is None:
            self._fail_metric(
                metric, category="filter_pushdown", severity="dropped",
                message=(
                    f"Derived metric '{metric.name}': input '{m_input.name}' carries a "
                    f"filter but is not a single aggregate; not exactly expressible."
                ),
                suggestion="Filter a simple-aggregate input, or use a multi-stage dataset.",
            )
            return None
        return self._pushed_input_ref(
            metric, input_name=m_input.name, raw_filter=m_input.filter or "", leaf=leaf, kind="Derived",
        )

    def _pushed_input_ref(
        self, metric: DbtMetric, *, input_name: str, raw_filter: str,
        leaf: tuple[DbtSemanticModel, DbtMeasure, str | None],
        kind: str, slayer_dataset: SlayerDataset | None = None,
    ) -> str | None:
        """A filtered input pushed into its leaf, filled like the input metric; ``None`` on clean-fail."""
        source_sm, dbt_measure, chain_filter = leaf
        # Intersect with any filter the referenced simple metric already carries,
        # so the referenced metric's filter isn't lost.
        combined = self._combine_filters(chain_filter, raw_filter) or raw_filter
        ok, reason = self._filter_reachable(combined, source_sm)
        if not ok:
            self._fail_metric(
                metric, category="cross_model_filter", severity="dropped",
                message=f"{kind} metric '{metric.name}': {reason}.",
                suggestion=_RELATIONSHIP_REACHABILITY_SUGGESTION,
            )
            return None
        target = slayer_dataset or self._datasets_by_name.get(source_sm.name)
        if target is None:
            return None
        ref = self._filtered_leaf_ref(
            metric=metric,
            slayer_dataset=target,
            source_sm=source_sm,
            dbt_measure=dbt_measure,
            raw_filter=combined,
        )
        return None if ref is None else self._with_fill(ref, self._fill_of(input_name))

    def _convert_ratio_metric(self, metric: DbtMetric) -> None:
        """A ratio metric is numerator / denominator over two measures/metrics.

        The denominator is NULL-guarded (``nullif(den, 0)``). Metric-level and
        per-input filters push down independently into each leaf.
        """
        tp = metric.type_params
        if not tp:
            return

        num = tp.numerator
        den = tp.denominator
        if not num or not den:
            self._fail_metric(
                metric, category="ratio_metric", severity="unconverted",
                message=f"Ratio metric '{metric.name}' missing numerator or denominator.",
            )
            return

        source_model_name = self._find_metric_source_model(metric)
        if source_model_name is None:
            self._fail_metric(
                metric, category="ratio_metric", severity="unconverted",
                message=f"Could not determine source model for ratio metric '{metric.name}'.",
            )
            return

        slayer_dataset = self._datasets_by_name.get(source_model_name)
        if slayer_dataset is None:
            self._fail_metric(
                metric, category="ratio_metric", severity="unconverted",
                message=(
                    f"Source model '{source_model_name}' for ratio metric "
                    f"'{metric.name}' was not converted."
                ),
            )
            return

        num_ref = self._ratio_side_ref(metric, num, slayer_dataset)
        if num_ref is None:
            return
        den_ref = self._ratio_side_ref(metric, den, slayer_dataset)
        if den_ref is None:
            return

        self._add_dataset_metric(
            slayer_dataset=slayer_dataset,
            metric=metric,
            expression=f"{num_ref} / nullif({den_ref}, 0)",
        )

    def _ratio_side_ref(
        self, metric: DbtMetric, side: DbtMetricInput, slayer_dataset: SlayerDataset
    ) -> str | None:
        """Resolve one ratio side to an expression reference, pushing down the
        combined (metric-level + per-input) filter into a leaf when present."""
        raw_filter = self._combine_filters(metric.filter, side.filter)
        if not raw_filter:
            # A ratio side referencing a clean-failed (non-materialized) metric
            # leaves a dangling expression name that _prune_dangling_metrics drops.
            return self._resolve_metric_to_name(side.name) or side.name

        leaf = self._resolve_input_to_leaf_filtered(side.name)
        if leaf is None:
            self._fail_metric(
                metric, category="filter_pushdown", severity="dropped",
                message=(
                    f"Ratio metric '{metric.name}': input '{side.name}' is a "
                    f"ratio/derived (multi-aggregate) metric carrying a filter; "
                    f"filtering after metric calculation is not exactly expressible."
                ),
                suggestion="Restructure as a multi-stage source_queries dataset.",
            )
            return None

        return self._pushed_input_ref(
            metric, input_name=side.name, raw_filter=raw_filter, leaf=leaf, kind="Ratio",
            slayer_dataset=slayer_dataset,
        )

    def _convert_cumulative_metric(self, metric: DbtMetric) -> None:
        """A cumulative metric is a running total of one underlying measure.

        Only the *unbounded* form (``period_agg=first``, no window, no
        grain_to_date) maps to ``cumsum(metric)``. Windowed / grain-to-date /
        non-default-period-agg variants are query-grain-dependent and clean-fail.
        """
        tp = metric.type_params
        if not tp:
            self._fail_metric(
                metric, category="cumulative_metric", severity="unconverted",
                message=f"Cumulative metric '{metric.name}' has no type_params.",
            )
            return

        ctp = tp.cumulative_type_params
        window = tp.window or (ctp.window if ctp else None)
        grain_to_date = tp.grain_to_date or (ctp.grain_to_date if ctp else None)
        period_agg = ctp.period_agg if ctp else None
        measure_name = tp.measure_name or (ctp.measure if ctp else None)

        if self._cumulative_clean_fail(
            metric, window=window, grain_to_date=grain_to_date, period_agg=period_agg
        ):
            return

        if not measure_name:
            self._fail_metric(
                metric, category="cumulative_metric", severity="unconverted",
                message=f"Cumulative metric '{metric.name}' has no measure reference.",
            )
            return

        measure_ref = self._resolve_measure_to_name(measure_name)
        if not measure_ref:
            self._fail_metric(
                metric, category="cumulative_metric", severity="unconverted",
                message=(
                    f"Cumulative metric '{metric.name}' references unknown measure "
                    f"'{measure_name}'."
                ),
            )
            return

        slayer_dataset = self._cumulative_source_dataset(metric, measure_name)
        if slayer_dataset is None:
            return

        self._add_dataset_metric(
            slayer_dataset=slayer_dataset,
            metric=metric,
            expression=f"cumsum({measure_ref})",
        )

    def _cumulative_source_dataset(
        self, metric: DbtMetric, metric_name: str
    ) -> SlayerDataset | None:
        """Resolve the SlayerDataset a cumulative metric folds into, routing the
        not-found / not-converted cases to the report (returns ``None``)."""
        source_model_name = self._find_metric_source_model(metric)
        if source_model_name is None:
            # measure lives on exactly one model — fall back to that.
            sm = self._find_measure_model(metric_name)
            source_model_name = sm.name if sm else None
        if source_model_name is None:
            self._fail_metric(
                metric, category="cumulative_metric", severity="unconverted",
                message=f"Could not determine source model for cumulative metric '{metric.name}'.",
            )
            return None
        slayer_dataset = self._datasets_by_name.get(source_model_name)
        if slayer_dataset is None:
            self._fail_metric(
                metric, category="cumulative_metric", severity="unconverted",
                message=(
                    f"Source model '{source_model_name}' for cumulative metric "
                    f"'{metric.name}' was not converted."
                ),
            )
            return None
        return slayer_dataset

    def _cumulative_clean_fail(
        self,
        metric: DbtMetric,
        *,
        window: DbtMetricTimeWindow | None,
        grain_to_date: str | None,
        period_agg: str | None,
    ) -> bool:
        """Route the query-grain-dependent cumulative variants to the report.

        Returns ``True`` (and emits a report entry) for a rolling window,
        grain-to-date reset, or non-default ``period_agg``; ``False`` when the
        cumulative is the unbounded form SLayer maps to ``cumsum(metric)``.
        """
        if window is not None:
            self._fail_metric(
                metric, category="windowed_cumulative", severity="dropped",
                message=(
                    f"Cumulative metric '{metric.name}' has a rolling window; a windowed "
                    f"running total with period re-aggregation is not exactly expressible."
                ),
                suggestion="Use cumsum(metric) for an unbounded running total.",
                raw={"window": window.model_dump()},
            )
            return True
        if grain_to_date is not None:
            self._fail_metric(
                metric, category="grain_to_date_cumulative", severity="dropped",
                message=(
                    f"Cumulative metric '{metric.name}' uses grain_to_date; reset-at-grain "
                    f"can't bake into a saved metric (it is query-grain-dependent)."
                ),
                suggestion="Use cumsum(metric) and put the grain dimension in the query.",
                raw={"grain_to_date": grain_to_date},
            )
            return True
        if period_agg is not None and period_agg.lower() != "first":
            self._fail_metric(
                metric, category="period_agg", severity="dropped",
                message=(
                    f"Cumulative metric '{metric.name}' uses period_agg='{period_agg}'; "
                    f"only the default (first) running total is exactly expressible."
                ),
                suggestion="Use the default period_agg (first) for cumsum(metric).",
                raw={"period_agg": period_agg},
            )
            return True
        return False

    # ── Filter push-down helpers ───────────────────────────────────────

    @staticmethod
    def _combine_filters(a: str | None, b: str | None) -> str | None:
        """AND-join two raw dbt-Jinja filter strings (each parenthesised)."""
        parts = [p for p in (a, b) if p]
        if not parts:
            return None
        if len(parts) == 1:
            return parts[0]
        return " AND ".join(f"({p})" for p in parts)

    def _convert_filter(self, raw: str, source_sm: DbtSemanticModel) -> str:
        """Convert a raw dbt-Jinja filter to a SLayer filter string."""
        model_entities = {e.name: e.type for e in source_sm.entities}
        sm_by_name = {sm.name: sm for sm in self.project.semantic_models}
        return convert_dbt_filter(
            filter_str=raw,
            population_name=source_sm.name,
            entity_registry=self.entity_registry,
            dataset_entity_names=model_entities,
            all_semantic_models=sm_by_name,
        )

    def _filter_reachable(
        self, raw: str, source_sm: DbtSemanticModel
    ) -> tuple[bool, str | None]:
        """Whether every ``Dimension('entity__dim')`` in ``raw`` resolves to a
        filter SLayer can actually emit from ``source_sm``.

        ``convert_dbt_filter`` lowers ``Dimension('entity__dim')`` to a
        **one-hop** ``<entity_owner_model>.<dim>`` reference, which only
        resolves when that model is **directly** joined to the source model —
        i.e. the entity is declared on the source model itself. A multi-hop
        filter (e.g. ``orders → customers → regions``) would need the full
        ``customers__regions.dim`` relationship path, which the dbt filter converter
        cannot produce, so it is clean-failed rather than emitted as a broken
        one-hop path. (Full multi-hop cross-model filter support is tracked
        separately.)

        A foreign entity declared on the source but with **no joinable owner
        model** is also clean-failed: ``convert_dbt_filter`` would fall back to
        a bare ``dim`` name that doesn't exist on the source table. (Whether a
        reachable model actually has the column isn't verified here — undeclared
        dimensions are legitimately bare table columns, and column existence is
        a query-time schema-drift concern, consistent with the rest of the
        converter.)
        """
        entity_types = {e.name: e.type for e in source_sm.entities}
        for mm in _DIMENSION_RE.finditer(raw):
            ok, reason = self._entity_filter_reachable(
                mm.group(1), mm.group(2), source_sm, entity_types
            )
            if not ok:
                return False, reason
        return True, None

    def _entity_filter_reachable(
        self,
        entity_name: str,
        dim_name: str,
        source_sm: DbtSemanticModel,
        entity_types: dict[str, str],
    ) -> tuple[bool, str | None]:
        """Reachability decision for a single ``entity__dim`` filter token."""
        if entity_name == source_sm.name:
            return True, None  # the source table's own column
        etype = entity_types.get(entity_name)
        if etype in ("primary", "unique") or entity_name == source_sm.primary_entity:
            return True, None  # local primary/unique → bare dim on the source table
        if etype == "foreign":
            owners = sorted({
                m for m, _expr in self.entity_registry._primaries.get(entity_name, [])
                if m != source_sm.name
            })
            if not owners:
                return False, (
                    f"filter dimension '{entity_name}__{dim_name}' references entity "
                    f"'{entity_name}', which has no joinable owner model"
                )
            if len(owners) > 1:
                # ``convert_dbt_filter`` qualifies the filter to a single owner
                # (the lexicographically first), so a multi-owner entity would
                # be lowered to a possibly-wrong model. Clean-fail rather than
                # emit an ambiguously-qualified filter.
                return False, (
                    f"filter dimension '{entity_name}__{dim_name}' references entity "
                    f"'{entity_name}', which is owned by multiple models {owners}; "
                    f"the filter cannot be unambiguously qualified to one relationship"
                )
            return True, None  # one-hop relationship → <owner>.<dim>
        return False, (
            f"filter dimension '{entity_name}__{dim_name}' is not reachable from "
            f"dataset '{source_sm.name}' via a direct relationship (multi-hop cross-dataset "
            f"filters are not exactly expressible)"
        )

    def _filtered_leaf_ref(
        self,
        *,
        metric: DbtMetric,
        slayer_dataset: SlayerDataset,
        source_sm: DbtSemanticModel,
        dbt_measure: DbtMeasure,
        raw_filter: str,
    ) -> str | None:
        """Get-or-create the filtered leaf DatasetField for ``(dataset, expr, filter)``
        and return the aggregate expression over it (or ``None`` on a
        clean-fail that has already been routed to the report).

        Dedup key is ``(dataset, column_expr, normalized_filter)`` — the
        aggregation lives on the expression, so multiple aggregations over the
        same filtered field share one DatasetField. Special measure forms are
        preserved exactly: ``sum_boolean`` builds the CASE-WHEN INT field and
        aggregates with ``sum``; ``percentile`` keeps its ``p=`` argument
        (and clean-fails on a missing value / discrete / approximate flags).
        """
        base = slayer_dataset.get_metric(dbt_measure.name)
        if base is None:
            self._fail_metric(metric, category="typing", severity="dropped",
                              message=f"Filtered metric '{metric.name}' wraps measure '{dbt_measure.name}', "
                                      f"which was dropped.")
            return None
        leaf = self._filtered_leaf_spec(metric, dbt_measure)
        if leaf is None:
            return None  # clean-failed inside _filtered_leaf_spec
        column_expr, col_type, col_format, agg_call = leaf
        source = _aggregated_field(base.text)
        typed = slayer_dataset.get_field(source[0]) if source is not None and col_type is not DataType.INTEGER else None
        element_type = typed.element_type if typed is not None else None
        col_type = typed.datatype if typed is not None else col_type

        slayer_filter = self._convert_filter(raw_filter, source_sm)
        key = (slayer_dataset.name, column_expr, slayer_filter)
        col_name = self._filtered_fields.get(key)
        if col_name is None:
            col_name = self._alloc_field_name(slayer_dataset, f"{dbt_measure.name}_filtered")
            slayer_dataset.fields.append(finished_field(DatasetField(
                name=col_name,
                expression=column_expr,
                datatype=col_type,
                element_type=element_type,
                format=col_format if col_type in NUMERIC_DATATYPES else None,
                filter=slayer_filter,
            ), token=self._token))
            self._filtered_fields[key] = col_name
        return functional_agg_text(source=col_name, suffix=agg_call)

    def _filtered_leaf_spec(
        self, metric: DbtMetric, dbt_measure: DbtMeasure
    ) -> tuple[str, DataType, NumberFormat | None, str] | None:
        """Compute ``(column_expr, type, format, agg_call)`` for a filtered
        leaf, preserving special measure semantics; ``None`` on clean-fail."""
        if dbt_measure.non_additive_dimension is not None:
            # A semi-additive measure can't be lowered to a plain filtered
            # aggregate — that would drop the non-additive semantics. This is the
            # choke point for both the simple-metric-filter path and the
            # derived/ratio push-down path.
            self._fail_metric(
                metric, category="non_additive_dimension", severity="dropped",
                message=(
                    f"Filtered metric '{metric.name}' wraps a non-additive "
                    f"(semi-additive) measure '{dbt_measure.name}', which is not "
                    f"exactly expressible as a filtered aggregate."
                ),
                suggestion=(
                    "Express as last(balance, <time_col>) / first(...) or a "
                    "multi-stage query."
                ),
                raw={"non_additive_dimension": dbt_measure.non_additive_dimension.model_dump()},
            )
            return None
        agg = dbt_measure.agg.lower()
        if agg == "sum_boolean":
            expr = dbt_measure.expr or dbt_measure.name
            return f"CASE WHEN ({expr}) THEN 1 ELSE 0 END", DataType.INTEGER, None, "sum"

        column_expr = (
            dbt_measure.expr
            if (dbt_measure.expr and dbt_measure.expr != dbt_measure.name)
            else dbt_measure.name
        )
        mapped = _map_agg(dbt_measure.agg)
        if mapped == "percentile":
            ap = dbt_measure.agg_params
            if ap is None or ap.percentile is None:
                self._fail_metric(
                    metric, category="percentile", severity="dropped",
                    message=(
                        f"Filtered metric '{metric.name}' wraps a percentile measure "
                        f"with no percentile value."
                    ),
                    suggestion="Set agg_params.percentile (in [0, 1]).",
                )
                return None
            return column_expr, DataType.FLOAT, _FLOAT_FORMAT, f"{_percentile_agg(ap)}(p={ap.percentile})"
        return column_expr, DataType.FLOAT, _FLOAT_FORMAT, mapped

    @staticmethod
    def _alloc_field_name(slayer_dataset: SlayerDataset, base: str) -> str:
        used = {c.name for c in slayer_dataset.fields}
        used |= {m.name for m in slayer_dataset.metrics if m.name}
        name = base
        while name_taken(name, used):
            name = f"{name}_col"
        return name

    # ── Resolution helpers ────────────────────────────────────────────

    def _find_measure_model(self, metric_name: str) -> DbtSemanticModel | None:
        """Find which dbt semantic model contains a given measure."""
        for sm in self.project.semantic_models:
            for m in sm.measures:
                if m.name == metric_name:
                    return sm
        return None

    def _resolve_input_to_leaf(
        self, name: str
    ) -> tuple[DbtSemanticModel, DbtMeasure] | None:
        """Resolve a ratio/derived input to its single-aggregate leaf measure,
        or ``None`` when it's a multi-aggregate (ratio/derived/cumulative) metric."""
        res = self._resolve_input_to_leaf_filtered(name)
        return (res[0], res[1]) if res else None

    def _resolve_input_to_leaf_filtered(
        self, name: str
    ) -> tuple[DbtSemanticModel, DbtMeasure, str | None] | None:
        """Like :meth:`_resolve_input_to_leaf`, but also accumulates the raw
        filter(s) encountered along the resolution chain.

        When an input names a *filtered* simple metric (its own ``filter`` or a
        ``measure.filter``), that filter must be intersected with any additional
        per-input / metric-level filter during push-down — otherwise the
        referenced metric's filter is silently dropped, widening results.
        Returns ``(source_model, leaf_measure, accumulated_raw_filter)`` or
        ``None`` for a multi-aggregate input.
        """
        sm = self._find_measure_model(name)
        if sm is not None:
            dbt_measure = next((m for m in sm.measures if m.name == name), None)
            if dbt_measure is not None:
                return sm, dbt_measure, None
        metric = next((m for m in self.project.metrics if m.name == name), None)
        if metric is None:
            return None
        tp = metric.type_params
        if (metric.type or "").lower() == "simple" and tp and tp.measure_name:
            return self._resolve_simple_metric_leaf(metric)
        return None  # ratio / derived / cumulative / conversion → multi-aggregate

    def _resolve_simple_metric_leaf(
        self, mtc: DbtMetric
    ) -> tuple[DbtSemanticModel, DbtMeasure, str | None] | None:
        """Resolve a *simple* metric input to its filtered leaf, accumulating
        the metric's own filter. A measure-less shape returns ``None`` so the
        push-down clean-fails rather than resurrecting it as a plain aggregate."""
        tp = mtc.type_params
        if tp is None or tp.measure_name is None or tp.metric_aggregation_params is not None:
            return None
        mref = tp.measure
        inner = self._resolve_input_to_leaf_filtered(tp.measure_name)
        if inner is None:
            return None
        inner_sm, inner_measure, inner_filter = inner
        own_filter = self._combine_filters(mtc.filter, mref.filter if mref else None)
        return inner_sm, inner_measure, self._combine_filters(own_filter, inner_filter)

    def _find_metric_source_model(self, metric: DbtMetric) -> str | None:
        """Determine the source model for a metric.

        Walks ``measure``, ``metrics``, ``numerator``/``denominator``, and the
        nested cumulative measure, and returns the unique source model name —
        or ``None`` when inputs span multiple models.
        """
        if metric.type_params is None:
            return None
        sources = self._collect_metric_sources_from_params(metric.type_params)
        return next(iter(sources)) if len(sources) == 1 else None

    def _collect_metric_sources(self, metric_name: str, _seen: set | None = None) -> set:
        """Collect every distinct semantic-model name a metric ultimately resolves to."""
        seen = _seen if _seen is not None else set()
        if metric_name in seen:
            return set()
        seen = seen | {metric_name}

        for m in self.project.metrics:
            if m.name != metric_name:
                continue
            if m.type_params is None:
                return set()
            return self._collect_metric_sources_from_params(m.type_params, seen=seen)

        sm = self._find_measure_model(metric_name)
        return {sm.name} if sm else set()

    def _collect_metric_sources_from_params(
        self, type_params: DbtMetricTypeParams, *, seen: set | None = None
    ) -> set:
        """Shared shape-walker used by both entry points above."""
        sources: set = set()
        self._add_measure_source(sources, type_params.measure_name)
        ctp = type_params.cumulative_type_params
        if ctp:
            self._add_measure_source(sources, ctp.measure)
        self._add_conversion_sources(sources, type_params.conversion_type_params, seen)
        for m_input in type_params.metrics or ():
            sources |= self._collect_metric_sources(m_input.name, _seen=seen)
        for side in (type_params.numerator, type_params.denominator):
            if side is not None:
                sources |= self._collect_metric_sources(side.name, _seen=seen)
        return sources

    def _add_measure_source(self, sources: set, metric_name: str | None) -> None:
        """Resolve a measure name to its owning model and add it to ``sources``."""
        if not metric_name:
            return
        sm = self._find_measure_model(metric_name)
        if sm:
            sources.add(sm.name)

    def _add_conversion_sources(
        self, sources: set, conv: DbtConversionTypeParams | None, seen: set | None
    ) -> None:
        """Add the source models of a conversion (funnel) metric's base/conversion
        measures and metric refs."""
        if conv is None:
            return
        for meas in (conv.base_measure, conv.conversion_measure):
            if meas:
                self._add_measure_source(sources, meas.name)
        for metric_ref in (conv.base_metric, conv.conversion_metric):
            if metric_ref:
                sources |= self._collect_metric_sources(metric_ref, _seen=seen)

    def _resolve_metric_to_name(self, metric_name: str) -> str | None:
        """Resolve a metric name to an expression reference (bare DatasetMetric name).

        For a *plain unfiltered* simple metric — which the converter does not
        materialize — resolves to the backing dbt measure name instead. Falls
        back to ``_resolve_measure_to_name`` when ``metric_name`` is a measure.
        """
        for m in self.project.metrics:
            if m.name != metric_name:
                continue
            tp = m.type_params
            if m.type and m.type.lower() == "simple" and self._simple_metric_is_plain(m) and tp and tp.measure_name:
                return self._resolve_measure_to_name(tp.measure_name)
            return metric_name
        return self._resolve_measure_to_name(metric_name)

    @staticmethod
    def _simple_metric_is_plain(m: DbtMetric) -> bool:
        """Whether a simple metric is a *plain* re-aggregation that the
        converter does NOT materialize as its own ``DatasetMetric`` (so a
        reference collapses to the backing measure).

        It is plain only when it carries no filter at all — neither
        ``metric.filter`` NOR ``type_params.measure.filter`` — and no
        ``join_to_timespine`` / ``fill_nulls_with``. Any of those materializes a
        DatasetMetric under the metric's own name, so the reference must stay the
        metric name, not the unfiltered base measure.
        """
        tp = m.type_params
        if tp is None or not tp.measure_name or m.filter:
            return False
        mref = tp.measure
        if mref and (mref.filter or mref.join_to_timespine or mref.fill_nulls_with is not None):
            return False
        return True

    def _resolve_measure_to_name(self, metric_name: str) -> str | None:
        """Resolve a dbt measure name to an expression reference (bare name)."""
        sm = self._find_measure_model(metric_name)
        if sm is None:
            return None
        slayer_dataset = self._datasets_by_name.get(sm.name)
        if slayer_dataset is None:
            return None
        for m in slayer_dataset.metrics:
            if m.name == metric_name:
                return metric_name
        return None
