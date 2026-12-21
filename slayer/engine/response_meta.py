"""Response metadata (``attributes`` + ``expected_columns``) from the typed plan.

Engine-import-free, so ``query_engine`` re-exports without a cycle.
"""

from __future__ import annotations

import decimal
import json
from datetime import date, datetime, time, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, Field as PydanticField, ModelWrapValidatorHandler, model_validator
from sqlglot.expressions.core import Expr
from sqlglot.expressions.query import Query
from typing_extensions import deprecated

from slayer.core.enums import AggregationValueClass, DataType, classify_aggregation
from slayer.core.errors import TimeOfDayValueError
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.relationship_walker import dataset_field_type, resolved_terminal
from slayer.core.keys import (
    KeyPath,
    AggregateKey,
    CastKey,
    FieldKey,
    FieldSqlKey,
    Phase,
    StarKey,
    TimeTruncKey,
    aggregation_source_type,
)
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.refs import EXPRESSION_SOURCE_KINDS
from slayer.core.time_points import parse_time_of_day
from slayer.core.vocabulary import RESPONSE_ATTRIBUTE_KEYS, attribute_used, renamed_input
from slayer.ir.planned import PlannedQuery, ProjectionColumn, ValueSlot
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import SqlDialect
from slayer.sql.render.row_expr import returned_type
from slayer.sql.naming import expression_source_leaf, slot_result_key


class FieldMetadata(BaseModel):
    label: Optional[str] = None
    format: Optional[NumberFormat] = None


class ResultColumn(BaseModel):
    """A strict Ossie Layer 3 result column: its name, reference in the model's spelling, SQL result binding name,
    label and format."""

    name: str
    expression: str
    sql_name: str
    label: Optional[str] = None
    format: Optional[NumberFormat] = None


class ResponseAttributes(BaseModel):
    dimensions: Dict[str, FieldMetadata] = PydanticField(default_factory=dict)
    metrics: Dict[str, FieldMetadata] = PydanticField(default_factory=dict)

    @model_validator(mode="wrap")
    @classmethod
    def _old_spellings(cls, data: Any, handler: ModelWrapValidatorHandler[ResponseAttributes]) -> ResponseAttributes:
        return renamed_input(data, handler, RESPONSE_ATTRIBUTE_KEYS, stored=False)

    def get(self, column: str) -> Optional[FieldMetadata]:
        return self.dimensions.get(column) or self.metrics.get(column)

    @property
    @deprecated("measures is deprecated; use metrics", category=None)
    def measures(self) -> Dict[str, FieldMetadata]:
        attribute_used(self, old="measures", new="metrics")
        return self.metrics

    @measures.setter
    @deprecated("measures is deprecated; use metrics", category=None)
    def measures(self, value: Dict[str, FieldMetadata]) -> None:
        attribute_used(self, old="measures", new="metrics")
        self.metrics = value


def _infer_aggregated_format(
    dataset: SlayerDataset,
    metric_name: str,
    aggregation: str,
    source_type: Optional[DataType] = None,
) -> Optional[NumberFormat]:
    """Display NumberFormat for an aggregated metric; ``source_type`` defaults to the field's type."""
    source_col = dataset.get_field(metric_name)
    source_type = source_type or (source_col.datatype if source_col is not None else None)
    cls = classify_aggregation(metric_name=metric_name, aggregation=aggregation, source_type=source_type)
    if cls is AggregationValueClass.COUNT:
        return NumberFormat(type=NumberFormatType.INTEGER)
    if cls is AggregationValueClass.FLOAT_PLAIN:
        return NumberFormat(type=NumberFormatType.FLOAT)
    if source_col and source_col.format:
        return source_col.format
    if cls is AggregationValueClass.FLOAT_SOURCE_UNITS:
        boolean_share = source_type is DataType.BOOLEAN and aggregation == "avg"
        return NumberFormat(type=NumberFormatType.PERCENT if boolean_share else NumberFormatType.FLOAT)
    return None


def _projected_columns(*, root_planned: PlannedQuery) -> List[Tuple[ValueSlot, ProjectionColumn, str]]:
    """``(slot, column, result key)`` per public column, in projection order."""
    slots_by_id = {
        s.id: s
        for s in (
            list(root_planned.row_slots)
            + list(root_planned.aggregate_slots)
            + list(root_planned.combined_expression_slots)
        )
    }
    out: List[Tuple[ValueSlot, ProjectionColumn, str]] = []
    for column in root_planned.columns:
        slot = slots_by_id.get(column.slot_id)
        if slot is None or slot.hidden:
            continue
        out.append((slot, column, slot_result_key(
            slot=slot, alias=column.alias, source_relation=root_planned.source_relation,
        )))
    return out


def result_column_types(*, root_planned: PlannedQuery) -> Dict[str, DataType]:
    """Each result key with its planned type."""
    return {rk: slot.type for slot, _column, rk in _projected_columns(root_planned=root_planned)}


def returned_column_types(
    *, root_planned: PlannedQuery, dialect: SqlDialect,
) -> Dict[str, Tuple[DataType, Optional[DataType]]]:
    """Each result key with the type of the value the query returns (its projection cast's), and a list's element
    type."""
    return {rk: (returned_type(slot, dialect=dialect), slot.element_type)
            for slot, _column, rk in _projected_columns(root_planned=root_planned)}


def time_of_day_columns(*, root_planned: PlannedQuery) -> List[str]:
    """The result keys whose planned type is a time of day, or a list of them."""
    return [rk for slot, _column, rk in _projected_columns(root_planned=root_planned)
            if slot.type is DataType.TIME or (slot.type is DataType.ARRAY and slot.element_type is DataType.TIME)]


def list_columns(*, root_planned: PlannedQuery) -> Dict[str, Optional[DataType]]:
    """The result keys planned as a list, with its element type."""
    return {rk: slot.element_type for slot, _column, rk in _projected_columns(root_planned=root_planned)
            if slot.type is DataType.ARRAY}


_ISO_ELEMENTS = {DataType.DATE: date.fromisoformat, DataType.DATETIME: datetime.fromisoformat}


def list_cells(rows: List[Dict[str, Any]], *, columns: Dict[str, Optional[DataType]]) -> List[Dict[str, Any]]:
    """``rows`` with every list cell a database returned as JSON text read as its list (Redshift's ``SUPER``): a
    DATE / TIMESTAMP element arrives as its ISO text, a DECIMAL one as an exact number."""
    if not columns:
        return rows

    def read(value: Any, element: Optional[DataType]) -> Any:
        if not isinstance(value, str):
            return value
        items = json.loads(value, parse_float=decimal.Decimal if element is DataType.DECIMAL else float)
        parse = _ISO_ELEMENTS.get(element) if element is not None else None
        return [parse(v) if parse is not None and isinstance(v, str) else v for v in items]

    return [{**row, **{c: read(row[c], e) for c, e in columns.items() if c in row}} for row in rows]


def time_of_day_cells(rows: List[Dict[str, Any]], *, columns: Sequence[str]) -> List[Dict[str, Any]]:
    """``rows`` with every cell of ``columns`` read as a time of day, whatever form the driver returned it in."""
    if not columns:
        return rows
    return [{**row, **{c: _time_of_day(row[c], column=c) for c in columns if c in row}} for row in rows]


_DAY = timedelta(days=1)


def _duration_text(value: timedelta) -> str:
    sign, span = ("-", -value) if value < timedelta(0) else ("", value)
    minutes, seconds = divmod(span.seconds, 60)
    hours, minutes = divmod(minutes, 60)
    fraction = f".{span.microseconds:06d}" if span.microseconds else ""
    return f"{sign}{span.days * 24 + hours:02d}:{minutes:02d}:{seconds:02d}{fraction}"


def _time_of_day(value: Any, *, column: str) -> Any:
    if value is None or isinstance(value, time):
        return value
    if isinstance(value, (list, tuple)):
        return [_time_of_day(v, column=column) for v in value]
    if isinstance(value, timedelta):
        if timedelta(0) <= value < _DAY:
            return (datetime.min + value).time()
        raise TimeOfDayValueError(column=column, value=_duration_text(value))
    moment = parse_time_of_day(value) if isinstance(value, str) else None
    if moment is None:
        raise TimeOfDayValueError(column=column, value=str(value))
    return moment


def projection_result_keys(*, root_planned: PlannedQuery) -> List[str]:
    """Canonical result keys of the projection, in order; plan-derived, so independent of identifier fitting."""
    return [rk for _slot, _column, rk in _projected_columns(root_planned=root_planned)]


def _dataset_for_path(
    *, bundle: ResolvedSourceBundle, path: KeyPath
) -> Optional[SlayerDataset]:
    """The dataset a bound (possibly composed) relationship ``path`` lands on; the host source dataset
    for an empty or unresolvable path."""
    current = bundle.population
    if not path or current is None:
        return current
    return resolved_terminal(root=current, path=path, datasets_by_name=bundle.datasets_by_name) or current


def _field_for_row_slot(
    *, slot: ValueSlot, bundle: ResolvedSourceBundle
) -> Optional[DatasetField]:
    """The source ``DatasetField`` backing a ROW slot, for label / format lookup."""
    key = slot.key
    if isinstance(key, TimeTruncKey):
        key = key.source
    if isinstance(key, FieldKey):
        dataset = _dataset_for_path(bundle=bundle, path=key.path)
        leaf = key.leaf
    elif isinstance(key, FieldSqlKey):
        dataset = bundle.get_referenced_dataset(key.dataset) or bundle.population
        leaf = key.field_name
    else:
        return None
    if dataset is None:
        return None
    return dataset.get_field(leaf)


def _owning_dataset_for_agg_source(*, src, bundle: ResolvedSourceBundle):
    """The dataset that owns an aggregate's source field."""
    if isinstance(src, FieldSqlKey):
        return bundle.get_referenced_dataset(src.dataset) or bundle.population
    return _dataset_for_path(bundle=bundle, path=getattr(src, "path", ()))


def _metric_format(
    *, slot: ValueSlot, bundle: ResolvedSourceBundle
) -> Optional[NumberFormat]:
    """Number format for a metric slot; non-aggregate slots default to FLOAT."""
    key = slot.key
    if isinstance(key, CastKey) and key.declared:
        key = key.source
    if isinstance(key, AggregateKey):
        src = key.source
        if isinstance(src, StarKey):
            metric_name: Optional[str] = "*"
        elif isinstance(src, EXPRESSION_SOURCE_KINDS):
            # An expression source classifies by its aggregation's
            # value class alone (the derived leaf is never a real field, so
            # PRESERVING inherits nothing — plain numeric by default).
            metric_name = expression_source_leaf(src)
        else:
            metric_name = getattr(src, "leaf", None) or getattr(
                src, "field_name", None
            )
        dataset = _owning_dataset_for_agg_source(src=src, bundle=bundle)
        if metric_name is None or dataset is None:
            return NumberFormat(type=NumberFormatType.FLOAT)
        root = bundle.population
        field_type = dataset_field_type(dataset=root, datasets_by_name=bundle.datasets_by_name) if root else None
        return _infer_aggregated_format(
            dataset=dataset, metric_name=metric_name, aggregation=key.agg,
            source_type=aggregation_source_type(src, field_type=field_type) if field_type else None,
        )
    return NumberFormat(type=NumberFormatType.FLOAT)


def build_response_metadata(  # NOSONAR(S3776) — one per-column classification loop (dimension vs metric, TimeTruncKey, format lookup); splitting it scatters the shared public_keys state.
    *,
    root_planned: PlannedQuery,
    bundle: ResolvedSourceBundle,
    statement: Expr,
) -> Tuple[ResponseAttributes, List[str]]:
    """Build ``(attributes, expected_columns)``; only keys in ``statement``'s projection surface.

    The statement's outer names are canonical: fitting and mangling happen at its render.
    """
    assert isinstance(statement, Query)  # a generated statement is always a query
    columns = _projected_columns(root_planned=root_planned)
    expected_columns = list(statement.named_selects)
    public_keys = set(expected_columns)

    dim_meta: Dict[str, FieldMetadata] = {}
    metric_meta: Dict[str, FieldMetadata] = {}

    # A combined regroup attach substitutes each consumed aggregate for a
    # reserved-leaf placeholder; map it back so its label/format resolve.
    placeholder_original: Dict[Any, Any] = {
        sub.placeholder: sub.original_key
        for attach in root_planned.regroup_attach_plans
        if attach.attach_phase == "combined"
        for sub in attach.substitutions
    }

    for slot, column, rk in columns:
        if rk not in public_keys:
            continue
        # A combined regroup attach is a ROW-phase placeholder but is a metric.
        original = placeholder_original.get(slot.key)
        is_combined_placeholder = original is not None
        if slot.phase == Phase.ROW and not is_combined_placeholder:
            if isinstance(slot.key, TimeTruncKey):
                # Time dimensions carry a label only.
                if column.label:
                    dim_meta[rk] = FieldMetadata(label=column.label)
                continue
            col = _field_for_row_slot(slot=slot, bundle=bundle)
            fmt = col.format if col else None
            if column.label or fmt:
                dim_meta[rk] = FieldMetadata(label=column.label, format=fmt)
        else:
            metric_slot = (
                slot.model_copy(update={"key": original})
                if is_combined_placeholder else slot
            )
            fmt = _metric_format(slot=metric_slot, bundle=bundle)
            if column.label or fmt:
                metric_meta[rk] = FieldMetadata(label=column.label, format=fmt)

    return ResponseAttributes(dimensions=dim_meta, metrics=metric_meta), expected_columns
