"""Which aggregations a dataset's fields allow: the engine's per-field gates, and each aggregation's parameters."""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import (
    BUILTIN_AGGREGATION_PARAM_ORDER,
    BUILTIN_AGGREGATIONS,
    DEFAULT_AGGREGATIONS_BY_TYPE,
    NUMERIC_DATATYPES,
    NUMERIC_ONLY_AGGREGATIONS,
    PRIMARY_KEY_AGGREGATIONS,
    DataType,
)
from slayer.core.models import (
    VALUE_PLACEHOLDER,
    WINDOW_PARAM,
    SlayerDataset,
    aggregation_definition,
    builtin_semantics,
    is_identifier,
    rendered_expression,
)

# The per-field ``count`` is not offered where ``count`` is the row count.
_ROW_COUNT = "count"
# first and last need a time dimension, which a dataset without a default one does not resolve.
_TIME_DEPENDENT = frozenset({"first", "last"})
# A range read (sample profiling) takes these past a field's allowed list.
_RANGE_AGGREGATIONS = frozenset({"min", "max"})
# A built-in's parameter of this name is a number; every other built-in parameter is a numeric field.
_NUMBER_PARAMETERS = frozenset({"p"})
_PLACEHOLDER = re.compile(r"(?<!\{)\{([A-Za-z_]\w*)\}(?!\})")
ParameterKind = Literal["number", "numeric_field", "field"]


class AggregationParameter(BaseModel):
    """One parameter of an aggregation as a caller sets it: a number, or a field of the dataset; ``default`` is the
    text the dataset gives it, and a parameter without one is required."""

    model_config = ConfigDict(frozen=True)

    name: str
    kind: ParameterKind
    required: bool
    default: str | None = None


class FieldGate(BaseModel):
    """What the gates read of one field: its sole-primary-key role, its allowed list and its data type."""

    model_config = ConfigDict(frozen=True)

    identifier: bool
    allowed: frozenset[str] | None
    datatype: DataType | None


class AggregationEligibility(BaseModel):
    """A dataset's per-field aggregation gates, read once from its fields."""

    model_config = ConfigDict(frozen=True)

    fields: dict[str, FieldGate]
    custom: frozenset[str]

    @classmethod
    def of(cls, dataset: SlayerDataset) -> AggregationEligibility:
        """The gates of ``dataset``'s fields."""
        return cls(
            fields={f.name: FieldGate(
                identifier=is_identifier(field=f, fields=dataset.fields),
                allowed=None if f.allowed_aggregations is None else frozenset(f.allowed_aggregations),
                datatype=f.datatype,
            ) for f in dataset.fields},
            custom=frozenset(custom_aggregations(dataset)),
        )

    def refusal(self, *, field: str, agg: str, range_read: bool = False) -> str | None:
        """Why the gates refuse ``agg`` on ``field``, else ``None``; ``range_read`` lets ``min`` / ``max`` past an
        allowed list."""
        gate = self.fields[field]
        if gate.identifier:
            if agg in PRIMARY_KEY_AGGREGATIONS:
                return None
            return f"primary-key field {field!r} restricted to {sorted(PRIMARY_KEY_AGGREGATIONS)}; got {agg!r}."
        if gate.allowed is not None:
            if agg in gate.allowed or (range_read and agg in _RANGE_AGGREGATIONS):
                return None
            return f"field {field!r} restricts allowed_aggregations to {sorted(gate.allowed)}; got {agg!r}."
        # Fields of a type still unknown, and the dataset's own aggregations of a field that is not a list, pass the
        # type gate; a built-in the dataset only sets parameters of does not.
        if gate.datatype is None:
            return None
        allowed = DEFAULT_AGGREGATIONS_BY_TYPE.get(gate.datatype, frozenset())
        if agg in allowed or (agg in self.custom and gate.datatype is not DataType.ARRAY):
            return None
        remedy = (
            f" For numbers stored as text, convert them: {agg}(TRY_CAST({field} AS DOUBLE))."
            if gate.datatype is DataType.STRING and agg in NUMERIC_ONLY_AGGREGATIONS else ""
        )
        if gate.datatype is DataType.ARRAY:
            remedy = f" {field!r} is a list; aggregate its elements: {agg}({field}.value)."
        return (f"aggregation {agg!r} is not applicable to {gate.datatype} field {field!r}; "
                f"default aggregations are {sorted(allowed)}.{remedy}")


def custom_aggregations(dataset: SlayerDataset) -> list[str]:
    """The dataset's own aggregations whose name is no built-in's, compared without case, in dataset order."""
    return [a.name for a in dataset.aggregations if a.name.lower() not in BUILTIN_AGGREGATIONS]


def aggregation_parameters(dataset: SlayerDataset, *, agg: str) -> list[AggregationParameter]:
    """The parameters of ``agg`` on ``dataset``, in a fixed order: a built-in's own order, else the declared
    parameters and then the other placeholders of the expression as they first appear. ``value`` and ``window`` are
    never parameters."""
    definition = aggregation_definition(owner=dataset, agg=agg)
    defaults = {p.name: p.sql for p in definition.params} if definition is not None else {}
    if agg in BUILTIN_AGGREGATIONS and builtin_semantics(definition):
        return [AggregationParameter(name=name, kind="number" if name in _NUMBER_PARAMETERS else "numeric_field",
                                     required=name not in defaults, default=defaults.get(name))
                for name in BUILTIN_AGGREGATION_PARAM_ORDER.get(agg, ())]
    expression = rendered_expression(agg=agg, definition=definition) or ""
    names = dict.fromkeys([*defaults, *(m.group(1) for m in _PLACEHOLDER.finditer(expression))])
    fields = {f.name for f in dataset.fields}
    out: list[AggregationParameter] = []
    for name in names:
        if name in (VALUE_PLACEHOLDER, WINDOW_PARAM):
            continue
        default = defaults.get(name)
        named = (default or "").strip().removeprefix(f"{dataset.name}.")
        out.append(AggregationParameter(name=name, kind="field" if named in fields else "number",
                                        required=default is None, default=default))
    return out


def parameter_fields(dataset: SlayerDataset, *, kind: ParameterKind) -> list[str]:
    """The non-hidden fields a field parameter of ``kind`` takes, in dataset order: every one, or for a numeric
    field those of a numeric type or of no type."""
    if kind == "number":
        return []
    return [f.name for f in dataset.fields
            if not f.hidden and (kind == "field" or f.datatype is None or f.datatype in NUMERIC_DATATYPES)]


def _has_its_fields(agg: str, *, dataset: SlayerDataset) -> bool:
    """Whether each required field parameter of ``agg`` has a field to take."""
    return all(parameter_fields(dataset, kind=p.kind)
               for p in aggregation_parameters(dataset, agg=agg) if p.required and p.kind != "number")


def offered_aggregations(dataset: SlayerDataset) -> dict[str, list[str]]:
    """The aggregations each non-hidden field allows, by field: built-ins by name, then the dataset's own in dataset
    order; never the per-field ``count``, nor one with a required field parameter that no field can be."""
    eligibility = AggregationEligibility.of(dataset)
    builtins = sorted(
        agg for agg in BUILTIN_AGGREGATIONS - {_ROW_COUNT}
        if dataset.default_time_dimension or agg not in _TIME_DEPENDENT
    )
    candidates = [agg for agg in (*builtins, *custom_aggregations(dataset)) if _has_its_fields(agg, dataset=dataset)]
    return {
        f.name: [agg for agg in candidates if eligibility.refusal(field=f.name, agg=agg) is None]
        for f in dataset.fields if not f.hidden
    }
