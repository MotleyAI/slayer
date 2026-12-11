"""Which aggregations a dataset's fields allow: the engine's per-field gates, and the set that runs with no argument."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import (
    BUILTIN_AGGREGATION_PARAM_ORDER,
    BUILTIN_AGGREGATIONS,
    DEFAULT_AGGREGATIONS_BY_TYPE,
    NUMERIC_ONLY_AGGREGATIONS,
    PRIMARY_KEY_AGGREGATIONS,
    DataType,
)
from slayer.core.models import SlayerDataset, aggregation_definition, builtin_semantics, is_identifier

# The per-field ``count`` is not offered where ``count`` is the row count.
_ROW_COUNT = "count"
# first and last need a time dimension, which a dataset without a default one does not resolve.
_TIME_DEPENDENT = frozenset({"first", "last"})
# A range read (sample profiling) takes these past a field's allowed list.
_RANGE_AGGREGATIONS = frozenset({"min", "max"})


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
            custom=frozenset(a.name for a in dataset.aggregations if not builtin_semantics(a)),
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


def _runs_without_arguments(agg: str, *, dataset: SlayerDataset) -> bool:
    """Whether the built-in ``agg`` runs with no argument from the caller: it needs none, or the dataset sets each."""
    required = BUILTIN_AGGREGATION_PARAM_ORDER.get(agg)
    if not required:
        return True
    definition = aggregation_definition(owner=dataset, agg=agg)
    if definition is None:
        return False
    return not builtin_semantics(definition) or set(required) <= {p.name for p in definition.params}


def offered_aggregations(dataset: SlayerDataset) -> dict[str, list[str]]:
    """The aggregations each non-hidden field runs with no argument from the caller, by field: built-ins by name,
    then the dataset's own in dataset order; never the per-field ``count``."""
    eligibility = AggregationEligibility.of(dataset)
    builtins = sorted(
        agg for agg in BUILTIN_AGGREGATIONS - {_ROW_COUNT}
        if _runs_without_arguments(agg, dataset=dataset)
        and (dataset.default_time_dimension or agg not in _TIME_DEPENDENT)
    )
    candidates = [*builtins, *custom_aggregations(dataset)]
    return {
        f.name: [agg for agg in candidates if eligibility.refusal(field=f.name, agg=agg) is None]
        for f in dataset.fields if not f.hidden
    }
