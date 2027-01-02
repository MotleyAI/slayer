"""Public error types raised by the SLayer core/engine/storage layers — kept in
``slayer.core`` so callers catch them without importing engine/storage internals."""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Generator
from enum import Enum
from typing import TYPE_CHECKING, Any, List, Literal, Self, Sequence, Tuple

from pydantic import BaseModel
from typing_extensions import deprecated

from slayer.core import value_codec  # a module reference: value_codec imports this module
from slayer.core.enums import StrEnum, TimeGranularity

if TYPE_CHECKING:
    from slayer.core.relationship_walker import OrientedRelationship  # noqa: F401
    from slayer.core.warnings import AssociatedWarningPayload, BroadcastGrainWarningPayload, ReadAsWarning
    from slayer.live_schema.schema_drift import ToDeleteEntry


class SlayerError(ValueError):
    """Base for SLayer-specific errors — catch to isolate intentional failures from
    driver/IO errors. A ``ValueError`` subclass so every intentional
    slayer failure is caught by ``except ValueError`` / REST-400 call sites and by
    tests that pin a mode/typing refusal as a ``ValueError`` — the per-error
    ``(SlayerError, ValueError)`` classes remain valid (redundant but harmless)."""

    #: A statement refusal's one reading: the rewrite its fix states first.
    reading: "ReadAsWarning | None" = None

    def carrying(self, reading: "ReadAsWarning") -> Self:
        """This refusal carrying ``reading``."""
        self.reading = reading
        return self


class AmbiguousDatasetError(SlayerError):
    """A bare dataset name resolves to ≥2 datasources with no priority winner; the surface-neutral message lets each surface append its own remediation."""

    def __init__(self, name: str, candidates: list[str]) -> None:
        self.name = name
        self.candidates = list(candidates)
        super().__init__(
            f"Dataset '{name}' exists in multiple datasources: "
            f"{sorted(self.candidates)}. Specify a data_source or set a "
            f"datasource priority to disambiguate."
        )


class AmbiguousRelationshipPathError(SlayerError):
    """A hop between two datasets is spanned by two or more edges and no edge
    name disambiguates it, so traversal fails closed in both directions rather
    than silently picking the first stored edge. ``candidates`` holds the
    competing oriented edges; the message names each edge's declaring dataset,
    name (if any), key pairs, and cardinality, plus the remediation.
    ``source_dataset``/``target_dataset`` are identities; the message spells them by ``source_spelling``/
    ``target_spelling``. ``lost_name``: the hop is spelled by a name the source's inherited edges carried and none
    kept."""

    def __init__(
        self,
        *,
        source_dataset: str,
        target_dataset: str,
        candidates: "Sequence[OrientedRelationship]",
        token: str | None = None,
        context: str | None = None,
        source_spelling: str | None = None,
        target_spelling: str | None = None,
        lost_name: str | None = None,
    ) -> None:
        self.source_dataset = source_dataset
        self.target_dataset = target_dataset
        self.candidates = list(candidates)
        self.token = token
        self.source_spelling = source_spelling or source_dataset
        self.target_spelling = target_spelling or target_dataset
        self.lost_name = lost_name
        prefix = f"{context}: " if context else ""
        if lost_name is not None:
            lines = [
                f"{prefix}Ambiguous relationship hop {self.source_spelling!r} → {lost_name!r}: "
                f"{len(self.candidates)} edges {self.source_spelling!r} inherits carry the name {lost_name!r} "
                f"and none keeps it."
            ]
        else:
            lines = [
                f"{prefix}Ambiguous relationship hop {self.source_spelling!r} → {self.target_spelling!r}: "
                f"{len(self.candidates)} edges connect these datasets and no edge "
                f"name resolves it."
            ]
        for c in self.candidates:
            pairs = ", ".join(f"{a}={b}" for a, b in c.column_pairs)
            if lost_name is not None:
                lines.append(f"  - to {c.target_spelling or c.to!r}: pairs [{pairs}], cardinality {c.cardinality}")
                continue
            named = f" name={c.name!r}" if c.name else ""
            lines.append(
                f"  - declared on {_declaring_spelling(c)!r}{named}: "
                f"pairs [{pairs}], cardinality {c.cardinality}"
            )
        lines.append(
            "Spell the hop by its target dataset." if lost_name is not None else
            "Give one edge a `name` and use it as the path segment to "
            "disambiguate."
        )
        super().__init__("\n".join(lines))


def _declaring_spelling(edge: "OrientedRelationship") -> str:
    """``edge``'s declaring dataset as its query spells it."""
    if edge.declaring_dataset == edge.source_dataset:
        return edge.source_spelling or edge.declaring_dataset
    if edge.declaring_dataset == edge.to:
        return edge.target_spelling or edge.declaring_dataset
    return edge.declaring_dataset


class QueryExtensionError(SlayerError):
    """A query extension that cannot apply: a relationship conflicting with the relationship graph, or an INNER relationship the population cannot reach."""


class EntityResolutionError(SlayerError):
    """An entity ref can't resolve to canonical ``<datasource>.<dataset>[.<leaf>]`` form; distinct from ``AmbiguousDatasetError`` (the dataset leg of bare-name resolution)."""


class AmbiguousEntityError(EntityResolutionError):
    """A bare name names members of several datasets."""


class UntoldKindError(SlayerError):
    """``inspect`` cannot tell which kind of entity its reference names."""


class MemoryLinkError(SlayerError):
    """A memory text's link does not resolve, resolves ambiguously, or names an unknown anchor."""

    def __init__(self, link: str, reason: str) -> None:
        self.link = link
        super().__init__(f"memory link '{link}': {reason}")


class DocumentIndexError(SlayerError):
    """A dataset's document index names a field the dataset lacks, or has no id to use."""

    def __init__(self, dataset: str, reason: str) -> None:
        self.dataset = dataset
        super().__init__(f"dataset '{dataset}' document index: {reason}")


class DatasetNotFoundError(SlayerError):
    """A query names a dataset that does not exist in storage; ``context`` names where it was named."""

    def __init__(self, name: str, *, context: str | None = None) -> None:
        self.name = name
        super().__init__(f"{context}: dataset '{name}' not found" if context else f"Dataset '{name}' not found")


class SemanticModelNotFoundError(SlayerError):
    """A semantic model does not exist in its datasource."""

    def __init__(self, name: str, *, data_source: str) -> None:
        self.name = name
        self.data_source = data_source
        super().__init__(f"Semantic model {name!r} not found in datasource {data_source!r}")


class MemoryNotFoundError(SlayerError):
    """A memory id does not exist in storage."""

    def __init__(self, memory_id: str) -> None:
        self.memory_id = str(memory_id)
        super().__init__(f"No memory with id '{self.memory_id}'.")


class SchemaDriftError(SlayerError):
    """A query failed and schema drift in the datasets it read explains it; carries the drifted datasets, their
    ``to_delete`` entries, the report-only ``findings``, a ``summary`` without the cause, and the DBAPI cause (as
    ``__cause__``)."""

    def __init__(
        self,
        datasets: list[str],
        to_delete: "Sequence[ToDeleteEntry]",
        original: BaseException,
        findings: list[Any] | None = None,
    ) -> None:
        self.datasets = list(datasets)
        self.to_delete = list(to_delete)
        self.findings = list(findings or [])
        notes = "".join(f" {getattr(f, 'summary', f)}" for f in self.findings)
        self.summary = (
            f"Schema drift detected on datasets {sorted(self.datasets)}. "
            f"Run validate_datasets to inspect the {len(self.to_delete)} "
            f"pending delete(s).{notes}"
        )
        super().__init__(f"{self.summary} Original error: {original}")
        self.__cause__ = original


class FieldSqlStatementError(SlayerError):
    """A field's native SQL is a statement, or several, not one expression."""

    def __init__(self, *, field: str, sql: str) -> None:
        self.field = field
        super().__init__(
            f"Field {field!r}: its SQL must be one SQL expression, not a statement or several ({sql!r}); a "
            f"parenthesised scalar subquery is an expression."
        )


class FieldExpressionError(SlayerError):
    """A field's or metric's ``expression`` has no form it can run, or two entries for one dialect."""

    def __init__(self, *, owner: str, reason: str, suggestion: str | None = None) -> None:
        self.owner = owner
        super().__init__(f"{owner}: {reason}" + (f" {suggestion}" if suggestion else ""))


class DatasetFieldCycleError(SlayerError, ValueError):
    """A derived ``DatasetField.sql`` chain contains a cycle; carries it as ordered ``(dataset, field)`` tuples."""

    def __init__(self, cycle: list[tuple[str, str]]) -> None:
        self.cycle: list[tuple[str, str]] = list(cycle)
        chain = " → ".join(f"{m}.{c}" for m, c in self.cycle)
        super().__init__(f"Circular field reference detected: {chain}")


class DatasetFilterCycleError(SlayerError, ValueError):
    """A dataset's filters read its own dataset; carries the ordered dataset ``cycle``."""

    def __init__(self, cycle: Sequence[str], *, windowed: str | None = None) -> None:
        self.cycle: list[str] = list(cycle)
        self.windowed = windowed
        through = (f" The windowed column {windowed!r} reads every row of {self.cycle[-1]!r}." if windowed is not None
                   else "")
        super().__init__(
            f"Circular dataset filters: {' → '.join(self.cycle)}. A dataset's filters read the "
            f"filtered rows of every dataset they reach through a relationship, so these datasets' filtered rows depend on "
            f"themselves; drop the filter that closes the cycle.{through}"
        )


class DerivedFieldFanningError(SlayerError, ValueError):
    """A derived ``DatasetField.sql``/``DatasetField.filter`` reference provably crosses a fanning hop from its declaring dataset — a set per row, not a field; carries ``field``/``dataset``/``hop``/``reference``."""

    def __init__(self, *, field: str, dataset: str, hop: str, reference: str) -> None:
        self.field = field
        self.dataset = dataset
        self.hop = hop
        self.reference = reference
        super().__init__(
            f"Derived field {field!r} on dataset {dataset!r} references {reference!r}, "
            f"crossing a fanning relationship hop to {hop!r}: it is a set per row, not a "
            f"field of {dataset!r}. Aggregate the target field (<aggregation>({reference})) "
            f"or filter by it; if the hop is really to-one, declare its cardinality "
            f"(many_to_one/one_to_one) or a covering unique key."
        )


class CircularRelationshipPathError(SlayerError, ValueError):
    """A relationship path revisits a dataset already on it (``a → b → a``) — a definite
    malformation, like ambiguity, which the shared walker raises. ``None`` from the
    walker now means only an unknown/unloaded hop. Carries the ``reference`` (full
    user spelling), ``root_model``, the ``revisited`` dataset, the revisiting ``hop``
    token and the ``via`` dataset it leaves; an optional declaring ``field``."""

    def __init__(
        self, *, reference: str, root_dataset: str, revisited: str,
        hop: str, via: str, field: str | None = None,
    ) -> None:
        self.reference = reference
        self.root_dataset = root_dataset
        self.revisited = revisited
        self.hop = hop
        self.via = via
        self.field = field
        super().__init__(self._message())

    def _message(self) -> str:
        msg = (
            f"Circular relationship path detected resolving {self.reference!r} from "
            f"{self.root_dataset!r}: hop {self.hop!r} revisits dataset {self.revisited!r}."
        )
        if self.field is not None:
            msg += f" (in the definition of field {self.field!r})"
        return msg


class DerivedFieldCircularError(CircularRelationshipPathError):
    """A derived ``DatasetField.sql``/``DatasetField.filter`` whose path revisits a dataset on it —
    not a function of its declaring dataset's row; ``dataset`` aliases ``root_model``."""

    def __init__(
        self, *, field: str, reference: str, root_dataset: str,
        revisited: str, hop: str, via: str,
    ) -> None:
        super().__init__(
            reference=reference, root_dataset=root_dataset, revisited=revisited,
            hop=hop, via=via, field=field,
        )

    @property
    def dataset(self) -> str:
        return self.root_dataset

    def _message(self) -> str:
        return (
            f"Derived field {self.field!r} on dataset {self.dataset!r} references "
            f"{self.reference!r}, which revisits dataset {self.revisited!r} (hop "
            f"{self.hop!r} from {self.via!r}): a relationship path never revisits a dataset on "
            f"it, so this is not a field of {self.dataset!r}. Reference the field on "
            f"{self.revisited!r} directly if you mean this row's value, or declare the "
            f"aggregate on {self.via!r}, which reaches {self.revisited!r} forward."
        )


class DerivedFieldAmbiguousError(AmbiguousRelationshipPathError):
    """A derived ``DatasetField.sql``/``DatasetField.filter`` reference crossing a hop that two or more edges span."""

    def __init__(
        self, *, field: str, dataset: str, reference: str, error: AmbiguousRelationshipPathError,
    ) -> None:
        self.field = field
        self.dataset = dataset
        self.reference = reference
        super().__init__(
            source_dataset=error.source_dataset, target_dataset=error.target_dataset,
            candidates=error.candidates, token=error.token,
            context=f"Derived field {field!r} on dataset {dataset!r} references {reference!r}",
            source_spelling=error.source_spelling, target_spelling=error.target_spelling, lost_name=error.lost_name,
        )


class MissingDriverError(SlayerError, ImportError):
    """A datasource's driver module or SQLAlchemy dialect plugin is not installed; ``hint`` says what to install."""

    def __init__(
        self, *, datasource_name: str, ds_type: str | None, missing: str, hint: str, detail: str,
        install_extra: str | None = None,
    ) -> None:
        self.datasource_name = datasource_name
        self.ds_type = ds_type
        self.missing = missing
        self.hint = hint
        self.detail = detail
        #: The SLayer extra installing the missing driver, when one does.
        self.install_extra = install_extra
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=(
                f"Datasource {datasource_name!r} (type {ds_type!r}) needs {missing!r}, "
                f"which could not be loaded: {detail}"
            ),
            suggestion=hint,
        ))
        self.name = missing


class UnresolvedEnvironmentVariableError(SlayerError):
    """A datasource reads ``${…}`` environment variables that are unset."""

    def __init__(self, *, datasource_name: str, variables: Sequence[str]) -> None:
        self.datasource_name = datasource_name
        self.variables = list(variables)
        super().__init__(f"Datasource {datasource_name!r}: unresolved environment variable(s): "
                         f"{', '.join(self.variables)}")


class ResolvedDatasourceSaveError(SlayerError):
    """A datasource whose ``${…}`` references were resolved is saved; saving it would store their values."""

    def __init__(self, *, datasource_name: str) -> None:
        self.datasource_name = datasource_name
        super().__init__(f"Datasource {datasource_name!r} has its environment references resolved and cannot be "
                         f"saved; save the stored datasource (storage.get_datasource) instead")


class DatasourceFieldError(SlayerError):
    """A datasource's connection fields cannot connect it; names its fields, never their values."""

    def __init__(self, *, datasource_name: str, ds_type: str | None, fields: Sequence[str], reason: str) -> None:
        self.datasource_name = datasource_name
        self.ds_type = ds_type
        self.fields = list(fields)
        self.reason = reason
        kind = "no type" if ds_type is None else f"type {ds_type!r}"
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Datasource {datasource_name!r} ({kind}): {reason}",
            extras=[("fields", ", ".join(self.fields))],
        ))


class UnsupportedDriverError(SlayerError):
    """A datasource's URL names a driver SLayer cannot serve the type through; ``hint`` names one it can."""

    def __init__(self, *, datasource_name: str, ds_type: str | None, driver: str, reason: str, hint: str) -> None:
        self.datasource_name = datasource_name
        self.ds_type = ds_type
        self.driver = driver
        self.hint = hint
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Datasource {datasource_name!r} (type {ds_type!r}) cannot use driver {driver!r}: {reason}",
            suggestion=hint,
        ))


class ReadOnlyConnectionError(SlayerError):
    """A datasource's connection settings would stop SLayer connecting to it read-only."""

    def __init__(self, *, datasource_name: str, reason: str, hint: str) -> None:
        self.datasource_name = datasource_name
        self.hint = hint
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Datasource {datasource_name!r} cannot be connected to read-only: {reason}",
            suggestion=hint,
        ))


class ReadOnlyStorageError(Exception):
    """A write to a store opened read-only; not a ``ValueError``, so no validation handler reports it."""

    def __init__(self, store: str) -> None:
        self.store = store
        super().__init__(f"The store {store} is opened read-only (--read-only-storage); it refuses every write.")


class ReadOnlyOpenError(SlayerError):
    """A store that cannot be opened read-only: absent, or needing an open-time upgrade."""

    def __init__(self, *, store: str, reason: str) -> None:
        self.store = store
        super().__init__(f"Cannot open the store {store} read-only: {reason}.")


def upgrade_needed(*, store: str, what: str) -> ReadOnlyOpenError:
    """The refusal of a store needing an open-time upgrade."""
    return ReadOnlyOpenError(store=store, reason=f"{what}; run `slayer storage upgrade` on it first")


class ExplainUnsupportedError(SlayerError):
    """An EXPLAIN its dialect, or the client serving it, cannot run."""


class UnreadableResultValueError(SlayerError):
    """A result cell the database sent in a form SLayer cannot read as the value it stands for."""


class DatasetSqlValidationError(SlayerError, ValueError):
    """Raw-``sql`` dataset source rejected by its reachable datasource at save time.

    ``ValueError`` subclass so REST 400 / ``except ValueError`` callers catch it;
    names the datasource *type* only, never ``repr(ds)`` (no secret leak)."""

    def __init__(
        self,
        *,
        dataset_name: str,
        data_source: str,
        ds_type: str | None,
        reason: str,
    ) -> None:
        self.dataset_name = dataset_name
        self.data_source = data_source
        self.ds_type = ds_type
        self.reason = reason
        super().__init__(
            f"Dataset {dataset_name!r} has invalid SQL for datasource "
            f"{data_source!r} (type {ds_type!r}): {reason}"
        )


# Stage-5 errors below build their message via ``_format_error_message`` for a
# stable ``str()``: ``ClassName: summary`` first line (grep/snapshot-stable),
# then optional ``at`` / ``scope`` / ``suggestion`` rows. Those subclassing
# ``ValueError`` do so for back-compat with ``except ValueError`` call sites.


def _format_error_message(
    *,
    cls_name: str,
    summary: str,
    location: str | None = None,
    scope: str | None = None,
    suggestion: str | None = None,
    extras: List[Tuple[str, str]] | None = None,
) -> str:
    """Build the stable stage-5 error message; ``extras`` adds bespoke key/value rows."""
    lines = [f"{cls_name}: {summary}"]
    if location:
        lines.append(f"  at {location}")
    if scope:
        lines.append(f"  scope: {scope}")
    for k, v in (extras or []):
        lines.append(f"  {k}: {v}")
    if suggestion:
        lines.append(f"  suggestion: {suggestion}")
    return "\n".join(lines)


class RemedyKind(StrEnum):
    """A fix a refusal names, one per wording; each language renders it in its own terms."""

    TIME_AXIS = "time_axis"
    ONE_TIME_AXIS = "one_time_axis"
    TIME_BUCKET = "time_bucket"
    PARTITION_FIELD = "partition_field"
    PARTITION_KEY = "partition_key"
    PARTITION_BUCKET = "partition_bucket"
    EVERY_VALUE = "every_value"
    SPLIT_OR_GROUP = "split_or_group"
    GROUP_OR_AGGREGATE = "group_or_aggregate"
    WRAP_IN_AGGREGATE = "wrap_in_aggregate"
    REACHED_FIELDS = "reached_fields"
    RAW_ROWS_NO_METRICS = "raw_rows_no_metrics"
    RAW_ROWS_NO_REFERENCE = "raw_rows_no_reference"
    RAW_ROWS_FINER = "raw_rows_finer"
    RAW_ROWS_DATASET = "raw_rows_dataset"
    RAW_ROWS_LIST = "raw_rows_list"
    SPINE_USE = "spine_use"
    SPINE_BUCKET = "spine_bucket"
    SPINE_FILTER = "spine_filter"
    SPINE_EXTEND = "spine_extend"
    METRIC_CONDITION = "metric_condition"
    TRANSFORM_LEAF = "transform_leaf"
    NON_CELL_KEYS = "non_cell_keys"
    LIST_AGGREGATE = "list_aggregate"
    LIST_ORDERED_COMPARISON = "list_ordered_comparison"
    LIST_MEMBERSHIP = "list_membership"
    LIST_ELEMENT_COMPARISON = "list_element_comparison"
    LIST_IN = "list_in"
    LIST_ARGUMENT = "list_argument"
    LIST_ORDER_KEY = "list_order_key"
    METRIC_AS_DIMENSION = "metric_as_dimension"
    METRIC_IN_DIMENSION = "metric_in_dimension"
    METRIC_ALIAS_IN_DIMENSION = "metric_alias_in_dimension"


class RemedyReference(BaseModel):
    """A name a fix gives: its ``native`` spelling, and the native ``entry`` it names where another language spells
    that entry otherwise; a ``field`` the refused entry reads, which another language spells as written there."""

    native: str
    entry: QueryPart | None = None
    field: bool = False


class Remedy(BaseModel):
    """A fix of ``kind``, over the ``references`` it names."""

    kind: RemedyKind
    references: List[RemedyReference] = []

    @property
    def names(self) -> List[str]:
        """Each reference's spelling."""
        return [r.native for r in self.references]

    def reference(self, index: int, default: str) -> str:
        return self.references[index].native if index < len(self.references) else default

    def spelled(self, spell: Callable[[RemedyReference], str]) -> Remedy:
        """This remedy with each reference spelled by ``spell``."""
        return self.model_copy(update={"references": [r.model_copy(update={"native": spell(r)})
                                                      for r in self.references]})


def _remedy_list(references: Sequence[str]) -> str:
    return ", ".join(references) or "(none)"


def _remedy_subject(remedy: Remedy) -> str:
    return remedy.reference(0, "the field")


_RAW_ROWS_FINER = ("Name the finer dataset as `population`, declare the hop's cardinality or a covering unique key, or "
                   "set distinct_dimension_values=True (the default).")

_PARTITIONED = "sum(orders.amount, partition_by=orders.city)"

#: Each remedy as a native query object's advice: today's text, byte for byte.
_NATIVE_REMEDIES: dict[RemedyKind, Callable[[Remedy], str]] = {
    RemedyKind.TIME_AXIS: lambda r: ("Add a single time_dimensions entry, or set main_time_dimension to select among "
                                     "multiple time dimensions."),
    RemedyKind.ONE_TIME_AXIS: lambda r: "Add a single time_dimensions entry.",
    RemedyKind.TIME_BUCKET: lambda r: (f"Group by the time bucket {_remedy_subject(r)}: an extraction is an integer, never a "
                                       f"time axis."),
    RemedyKind.PARTITION_FIELD: lambda r: (f"Add it to dimensions/time_dimensions, or choose one of: "
                                           f"{_remedy_list(r.names[1:])}."),
    RemedyKind.PARTITION_KEY: lambda r: (f"Add it to dimensions/time_dimensions (as a computed dimension), or choose "
                                         f"one of: {_remedy_list(r.names[1:])}."),
    RemedyKind.PARTITION_BUCKET: lambda r: f"Add it to time_dimensions, or choose one of: {_remedy_list(r.names[1:])}.",
    RemedyKind.EVERY_VALUE: lambda r: ("To list every value as a query row, write the dimension as fill(k) or "
                                       "fill(k, V), or name a population."),
    RemedyKind.SPLIT_OR_GROUP: lambda r: ("Split the top-level AND conjuncts so each resolves in one typing, or add the "
                                          "row-level reference to the query dimensions."),
    RemedyKind.GROUP_OR_AGGREGATE: lambda r: "Add the row-level reference to the query dimensions, or aggregate it.",
    RemedyKind.WRAP_IN_AGGREGATE: lambda r: (f"Wrap it in an aggregation (e.g., 'sum({_remedy_subject(r)})', "
                                             f"'avg({_remedy_subject(r)})'), or add it to the query dimensions. For COUNT(*), "
                                             f"use 'count(<dataset>.*)'."),
    RemedyKind.REACHED_FIELDS: lambda r: ("Read only fields the population reaches beside the aggregate, or split the "
                                          "top-level AND conjuncts so each resolves in one typing."),
    RemedyKind.RAW_ROWS_NO_METRICS: lambda r: ("Either remove the metrics (and any other metric references) or set "
                                               "distinct_dimension_values=True (the default) to keep the "
                                               "auto-aggregating behaviour."),
    RemedyKind.RAW_ROWS_NO_REFERENCE: lambda r: ("Either remove the metric reference, or set "
                                                 "distinct_dimension_values=True (the default) to keep the "
                                                 "auto-aggregating behaviour."),
    RemedyKind.RAW_ROWS_DATASET: lambda r: ("Name the fields to list, or set distinct_dimension_values=True (the "
                                            "default) to group."),
    RemedyKind.RAW_ROWS_FINER: lambda r: _RAW_ROWS_FINER,
    RemedyKind.RAW_ROWS_LIST: lambda r: _RAW_ROWS_FINER,
    RemedyKind.SPINE_USE: lambda r: ("Use time_spine.timestamp only as a time dimension with a granularity "
                                     "(time_dimensions=[{dimension: time_spine.timestamp, granularity: month, "
                                     "date_range: [...]}]) or inside a date_range / bound filter; for other date logic "
                                     "use the fact's own time field."),
    RemedyKind.SPINE_BUCKET: lambda r: ("Bucket time_spine.timestamp itself (time_dimensions=[{dimension: "
                                        "time_spine.timestamp, granularity: month, date_range: [...]}]) and compute "
                                        "other date logic from the fact's own field."),
    RemedyKind.SPINE_FILTER: lambda r: ("Filter the fact's own time field instead, or add it as a time dimension "
                                        "(time_dimensions) on that field."),
    RemedyKind.SPINE_EXTEND: lambda r: ("Bucket its timestamp in time_dimensions; add fields or relationships to the "
                                        "datasets instead."),
    RemedyKind.METRIC_CONDITION: lambda r: "Use query-level filters for metric conditions.",
    RemedyKind.TRANSFORM_LEAF: lambda r: (f"Aggregate the leaf — e.g. {r.reference(0, 'op')}(sum("
                                          f"{r.reference(1, '<field>')})) — project '{r.reference(1, '<field>')}' as a "
                                          f"query dimension, or compute it in an earlier stage of a multi-stage "
                                          f"`source_queries` dataset."),
    RemedyKind.NON_CELL_KEYS: lambda r: f"Or: {_remedy_subject(r)}.",
    RemedyKind.LIST_AGGREGATE: lambda r: (f"Aggregate its elements: {r.reference(index=1, default='op')}("
                                          f"{_remedy_subject(r)}.value)."),
    RemedyKind.LIST_ORDERED_COMPARISON: lambda r: (f"Compare whole lists with = or <>, or its elements through "
                                                   f"{_remedy_subject(r)}.value."),
    RemedyKind.LIST_MEMBERSHIP: lambda r: (f"Test membership with {r.reference(index=1, default='contains')}("
                                           f"{_remedy_subject(r)}, "
                                           f"x), compare it with another list, or compare its elements through "
                                           f"{_remedy_subject(r)}.value."),
    RemedyKind.LIST_ELEMENT_COMPARISON: lambda r: f"Compare its elements through {_remedy_subject(r)}.value.",
    RemedyKind.LIST_IN: lambda r: (f"Use contains_any({_remedy_subject(r)}, [...]), compare whole lists with "
                                   f"{_remedy_subject(r)} IN ([...], [...]), or filter {_remedy_subject(r)}.value IN "
                                   f"(...)."),
    RemedyKind.LIST_ARGUMENT: lambda r: f"Read its elements through {_remedy_subject(r)}.value, or use contains / length.",
    RemedyKind.LIST_ORDER_KEY: lambda r: "Order by a scalar field, or by length(...) of the list.",
    RemedyKind.METRIC_AS_DIMENSION: lambda r: ("List it under metrics instead; or, to group by its value, write its "
                                               f"aggregate out with partition_by=, e.g. {_PARTITIONED}."),
    RemedyKind.METRIC_IN_DIMENSION: lambda r: f"Write its aggregate out with partition_by=, e.g. {_PARTITIONED}.",
    RemedyKind.METRIC_ALIAS_IN_DIMENSION: lambda r: ("Add partition_by= to its aggregate under metrics, or write the "
                                                     "aggregate out in the dimension with partition_by=."),
}


def list_remedy(*, kind: RemedyKind, field: str, op: str | None = None) -> Remedy:
    """A list refusal's fix over the list ``field`` (its display) and the refused ``op``."""
    references = [RemedyReference(native=field, field=True)]
    return Remedy(kind=kind, references=[*references, RemedyReference(native=op)] if op is not None else references)


def remedies_text(remedies: Sequence[Remedy], render: Callable[[Remedy], str]) -> str:
    """``remedies`` rendered by ``render``, one sentence after another."""
    return " ".join(render(r) for r in remedies)


def native_remedy(remedy: Remedy) -> str:
    """``remedy`` as a native query object's advice."""
    return _NATIVE_REMEDIES[remedy.kind](remedy)


class PartKind(StrEnum):
    """A part of a native query object a refusal is placed at: an entry list, or a call inside an entry."""

    DIMENSIONS = "dimensions"
    TIME_DIMENSIONS = "time_dimensions"
    METRICS = "metrics"
    FILTERS = "filters"
    ORDER = "order"
    TRANSFORM = "transform"
    AGGREGATION = "aggregation"

    @property
    def label(self) -> str:
        return _PART_LABELS[self]

    @classmethod
    def of_label(cls, label: str) -> "PartKind":
        return next(k for k, v in _PART_LABELS.items() if v == label)


_PART_LABELS = {PartKind.DIMENSIONS: "dimension", PartKind.TIME_DIMENSIONS: "time dimension",
                PartKind.METRICS: "metric", PartKind.FILTERS: "filter", PartKind.ORDER: "order item",
                PartKind.TRANSFORM: "transform", PartKind.AGGREGATION: "aggregation"}
#: The parts a statement writes an entry of.
ENTRY_KINDS = frozenset({PartKind.DIMENSIONS, PartKind.TIME_DIMENSIONS, PartKind.METRICS, PartKind.FILTERS,
                         PartKind.ORDER})


class QueryPart(BaseModel):
    """A place in a native query: its ``kind``, the ``name`` it shows (an entry's public name, a filter's text, a
    call's operator), the ``stage`` holding it (``None`` for the final query) and its ``index`` in its entry list."""

    kind: PartKind
    name: str | int | None = None
    stage: str | None = None
    index: int | None = None

    @classmethod
    def labelled(cls, label: str, name: str | None) -> "QueryPart":
        """The part a native location ``<label> <name>`` names."""
        return cls(kind=PartKind.of_label(label), name=name)

    def native(self) -> str:
        """The part as a native query object's location."""
        return self.kind.label if self.name is None else f"{self.kind.label} {self.name!r}"


class QueryTypeError(SlayerError):
    """Base of the checker's query type errors; only its concrete families are raised. A typed ``part`` and
    ``remedies`` are rendered as its ``location`` and ``suggestion``; ``entry`` is the native query entry holding the
    refused part, when known."""

    def __init__(
        self,
        *,
        summary: str,
        location: str | None = None,
        scope: str | None = None,
        suggestion: str | None = None,
        extras: List[Tuple[str, str]] | None = None,
        remedies: Sequence[Remedy] | None = None,
        part: QueryPart | None = None,
    ) -> None:
        if type(self) is QueryTypeError:
            raise TypeError("QueryTypeError is abstract; raise a concrete family class.")
        self.remedies = list(remedies or [])
        self.part = part
        self.entry = part if part is not None and part.kind in ENTRY_KINDS else None
        self.summary = summary
        self.location = part.native() if location is None and part is not None else location
        self.scope = scope
        self.suggestion = remedies_text(self.remedies, native_remedy) if suggestion is None and self.remedies \
            else suggestion
        self.extras = list(extras or [])
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=summary, location=self.location,
            scope=scope, suggestion=self.suggestion, extras=extras,
        ))

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)

    def reworded(self, fn: Callable[[str], str]) -> Self:
        """This error with ``fn`` applied to its message and text attributes."""
        args = tuple(fn(a) if isinstance(a, str) else a for a in self.args)
        exc = type(self).__new__(type(self))
        Exception.__init__(exc, *args)
        exc.__dict__.update({k: fn(v) if isinstance(v, str) else v for k, v in self.__dict__.items()})
        return exc

    def restated(self, *, location: str | None, suggestion: str | None, summary: str | None = None) -> Self:
        """This error with its place and fix (and ``summary``, when given) given another wording; its class and parts
        kept."""
        exc = type(self).__new__(type(self))
        state = getattr(self, "__dict__", {})
        summary = self.summary if summary is None else summary
        message = _format_error_message(cls_name=type(self).__name__, summary=summary, location=location,
                                        scope=self.scope, suggestion=suggestion, extras=state.get("extras"))
        Exception.__init__(exc, message)
        exc.__dict__.update({**state, "location": location, "suggestion": suggestion, "summary": summary})
        exc.__notes__ = list(getattr(self, "__notes__", []))
        return exc

    def located(self, entry: QueryPart) -> None:
        """Note ``entry``, the native entry holding the refused part, unless an entry with an index is noted."""
        held = getattr(self, "entry", None)
        if held is None or (held.index is None and held.kind == entry.kind):
            self.entry = entry if held is None else held.model_copy(update={"index": entry.index})

    def staged(self, stage: str | None) -> None:
        """Note the stage of the native query holding the refused entry."""
        held = getattr(self, "entry", None)
        if held is not None and held.stage is None:
            self.entry = held.model_copy(update={"stage": stage})


@contextlib.contextmanager
def staged_refusals(stage: str | None) -> Generator[None]:
    """Within the block, a ``QueryTypeError`` raised notes ``stage`` as the native query holding its entry."""
    try:
        yield
    except QueryTypeError as error:
        error.staged(stage)
        raise


@contextlib.contextmanager
def located(entry: QueryPart | None) -> Generator[None]:
    """Within the block, a ``QueryTypeError`` raised notes ``entry`` as the native entry holding its part."""
    try:
        yield
    except QueryTypeError as error:
        if entry is not None:
            error.located(entry)
        raise


class OssieErrorCode(StrEnum):
    """Ossie Layer 3's error codes (``wide_table_semantics.md`` §8), in precedence order, then the JSON result
    binding's."""

    E_INVALID_QUERY = "E_INVALID_QUERY"
    E_DEFERRED_MULTIPLE_FILTERS = "E_DEFERRED_MULTIPLE_FILTERS"
    E_EMPTY_AGGREGATION_QUERY = "E_EMPTY_AGGREGATION_QUERY"
    E_NAME_NOT_FOUND = "E_NAME_NOT_FOUND"
    E_METRIC_IN_DIMENSIONS = "E_METRIC_IN_DIMENSIONS"
    E_FIELD_IN_METRICS = "E_FIELD_IN_METRICS"
    E_AGGREGATE_IN_WHERE = "E_AGGREGATE_IN_WHERE"
    E_WINDOW_IN_WHERE = "E_WINDOW_IN_WHERE"
    E_CROSS_DATASET_FILTER = "E_CROSS_DATASET_FILTER"
    E_UNAGGREGATED_FINER_GRAIN_REFERENCE = "E_UNAGGREGATED_FINER_GRAIN_REFERENCE"
    E_DEFERRED_WINDOWED_METRIC = "E_DEFERRED_WINDOWED_METRIC"
    E_AMBIGUOUS_MEASURE_GRAIN = "E_AMBIGUOUS_MEASURE_GRAIN"
    E_NO_PATH = "E_NO_PATH"
    E_PARTIAL_DIMENSION_REACHABILITY = "E_PARTIAL_DIMENSION_REACHABILITY"
    E_NO_ANCHOR = "E_NO_ANCHOR"
    E_UNSUPPORTED_FILTER_PATH = "E_UNSUPPORTED_FILTER_PATH"
    E_AMBIGUOUS_PATH = "E_AMBIGUOUS_PATH"
    E_UNSUPPORTED_QUERY = "E_UNSUPPORTED_QUERY"
    #: The JSON result binding's error, raised only after every §8 row.
    E_NAME_COLLISION = "E_NAME_COLLISION"


class OssieQueryError(SlayerError):
    """A query the strict Ossie Layer 3 binding refuses, with its §8 code and what fails to reach what."""

    def __init__(
        self,
        code: OssieErrorCode | str,
        summary: str,
        *,
        dimension: str | None = None,
        filter: str | None = None,  # noqa: A002 — Ossie's name for the query part
        metric: str | None = None,
        anchor: str | None = None,
        suggestion: str | None = None,
    ) -> None:
        self.code = OssieErrorCode(code)
        self.summary = summary
        self.dimension = dimension
        self.filter = filter
        self.metric = metric
        self.anchor = anchor
        self.suggestion = suggestion
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"{self.code}: {summary}", suggestion=suggestion,
        ))

    def detail(self) -> dict[str, str | None]:
        """The error as a JSON-ready mapping (REST's ``detail``)."""
        return {"code": str(self.code), "message": str(self), "summary": self.summary, "dimension": self.dimension,
                "filter": self.filter, "metric": self.metric, "anchor": self.anchor, "suggestion": self.suggestion}

    @classmethod
    def from_detail(cls, detail: dict[str, Any]) -> "OssieQueryError":
        return cls(detail["code"], detail.get("summary") or "", dimension=detail.get("dimension"),
                   filter=detail.get("filter"), metric=detail.get("metric"), anchor=detail.get("anchor"),
                   suggestion=detail.get("suggestion"))

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class UnknownConformanceError(SlayerError):
    """A conformance the door does not take; ``statement`` marks a SLayer SQL door, which notes that Layer 3 is no
    SQL."""

    def __init__(self, value: Any, *, statement: bool = False) -> None:
        self.value = value
        self.statement = statement
        layer3 = statement and str(value).strip().lower() == "ossie-l3"
        note = (" Ossie Layer 3 has no SQL query representation: the REST API, MCP, the Python client and the CLI "
                "take it as a native query under conformance 'ossie'.") if layer3 else ""
        super().__init__(f"Unknown conformance {value!r}: use 'slayer' (the default) or 'ossie'.{note}")

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class ResultBindingError(SlayerError):
    """A result binding the run does not take: one other than ``json`` and ``sql``, or one under ``slayer``."""

    def __init__(self, value: Any, *, misplaced: bool = False) -> None:
        self.value = value
        self.misplaced = misplaced
        if misplaced:
            message = (f"result_binding {value!r} applies only under conformance 'ossie'; drop it, or run the "
                       "query with conformance 'ossie'.")
        else:
            message = f"Unknown result binding {value!r}: use 'json' (the default) or 'sql'."
        super().__init__(message)

    def __reduce__(self):
        return _rebuild_result_binding_error, (self.value, self.misplaced)


def _rebuild_result_binding_error(value: Any, misplaced: bool) -> ResultBindingError:
    return ResultBindingError(value, misplaced=misplaced)


def _rebuild_query_type_error(cls: "type[SlayerError]", args: tuple, state: dict) -> SlayerError:
    """Unpickle without re-running the keyword-only constructor."""
    exc = cls.__new__(cls)
    Exception.__init__(exc, *args)
    exc.__dict__.update(state)
    return exc


class TimeAxisError(QueryTypeError):
    """A time-ordered or windowed computation lacks a usable time axis."""


class TimeDimensionFieldError(TimeAxisError):
    """A time dimension's field is non-temporal, or re-buckets to a non-nesting granularity."""


class WindowDurationError(QueryTypeError):
    """A malformed ``window=`` duration."""


class NonCellKey(BaseModel):
    """A unique key a grain covers that is not a cell key: ``unproven`` are its members without non-null evidence."""

    dataset: str
    members: List[str]
    unproven: List[str]


def non_cell_keys_text(keys: Sequence[NonCellKey]) -> str:
    """Why the grain covering ``keys`` does not pin their datasets, and how to give it the evidence; ``""`` for none."""
    if not keys:
        return ""
    named = "; ".join(f"{k.dataset} unique key [{', '.join(k.members)}] (no non-null evidence for "
                      f"{', '.join(k.unproven)})" for k in keys)
    return (f"the grain covers a unique key that is not a cell key, so a NULL member's cell can hold several rows: "
            f"{named}. Declare not_null on those fields, or re-ingest to record the database's NOT NULL")


class _NonCellKeyRefusal(QueryTypeError):
    """A refusal naming the unique keys its grain covers that are not cell keys (``non_cell_keys``)."""

    def __init__(
        self,
        *,
        summary: str,
        location: str | None = None,
        scope: str | None = None,
        suggestion: str | None = None,
        extras: List[Tuple[str, str]] | None = None,
        non_cell_keys: Sequence[NonCellKey] = (),
        remedies: Sequence[Remedy] | None = None,
        part: QueryPart | None = None,
    ) -> None:
        self.non_cell_keys = list(non_cell_keys)
        explained = non_cell_keys_text(self.non_cell_keys)
        if explained and remedies:
            remedies = [*remedies, Remedy(kind=RemedyKind.NON_CELL_KEYS, references=[RemedyReference(native=explained)])]
        elif explained:
            suggestion = f"{suggestion} Or: {explained}." if suggestion else f"{explained}."
        super().__init__(summary=summary, location=location, scope=scope, suggestion=suggestion, extras=extras,
                         remedies=remedies, part=part)


class PartitionKeyError(_NonCellKeyRefusal):
    """A ``partition_by=`` key that does not resolve or is not attributable."""


class PartitionKeyWithoutPrimaryKeyError(QueryTypeError):
    """A dataset named as a ``partition_by=`` key or a dimension whose rows have no row identity."""


class UnsafeRelationshipInputError(QueryTypeError):
    """An aggregate input read across an unproven or fanning relationship hop."""


class UnanalyzableDependencyError(QueryTypeError):
    """A dependency whose definition cannot be analysed for relationship hops."""


class TransformInputError(QueryTypeError):
    """A transform operand the transform cannot consume."""


class TransformArgumentError(QueryTypeError):
    """A missing, unknown or malformed transform argument."""


class ComputedDimensionError(QueryTypeError):
    """A malformed computed (expression) dimension."""


class AssociationError(_NonCellKeyRefusal):
    """Distinct-entity association that cannot be applied, or that ``to_many_handling: "error"`` forbids."""


class RepeatedRowsError(QueryTypeError):
    """A duplicate-sensitive aggregation over rows a join may have repeated, which ``to_many_handling: "error"``
    forbids; ``repeated`` is the warning it stands in for."""

    repeated: Any = None


class ParameterGrainError(QueryTypeError):
    """An aggregation parameter not determined by its operand grain."""


class ReaggregationError(_NonCellKeyRefusal):
    """A re-aggregation the outer aggregation cannot express."""


class NameCollisionError(QueryTypeError):
    """Two names in one query that collide."""


class DimensionTypeError(QueryTypeError):
    """A field whose type cannot be grouped on."""


class DatasetFilterError(QueryTypeError):
    """A dataset filter referencing something only a query filter may."""


class PositionTypingError(QueryTypeError):
    """A filter conjunct / order target is valid as neither field nor metric."""


class WindowFunctionError(QueryTypeError):
    """A window function SLayer cannot evaluate: a function Ossie does not window, a row-level window naming no
    dataset, a key off a measure-level window's operand grain, or a construct the database cannot run."""


class DateOperandTypeError(QueryTypeError):
    """A date function operand that is not DATE/TIMESTAMP, or a ``date_add`` count that is not numeric."""


class TimeLiteralError(QueryTypeError):
    """A string compared with a temporal operand that is not a time point, or a sub-day point against a DATE operand."""


class DistinctDimensionValuesError(QueryTypeError):
    """``distinct_dimension_values=False`` (raw rows) conflicts with an aggregation, an empty projection, or a
    dimension the population does not determine."""


class NoResultColumnError(QueryTypeError):
    """An outermost query whose result would hold no column: only dataset dimensions, no metric."""


class UnknownGranularityError(QueryTypeError):
    """A granularity name that is neither built-in nor defined on the query's datasource."""


class TimeSpineError(QueryTypeError):
    """A query shape the time spine cannot take: no lower bound, spine rows counted, the spine field
    outside a bucketed time dimension or a bound, or a stored dataset shadowing ``time_spine``."""


class UnrelatedDatasetError(QueryTypeError):
    """A row-level read of a dataset no relationship path reaches, outside an aggregation or a one-sided filter."""


class CastTypeError(QueryTypeError):
    """A CAST target type the query's dialect cannot express."""


class AggregationFilterError(QueryTypeError):
    """A ``FILTER (WHERE …)`` condition that is not a row-level predicate of its aggregation."""


class ScalarArgumentError(QueryTypeError):
    """A scalar function argument outside its contract: a pattern, path, flag or index the library does not
    take, or a literal outside the function's domain."""


class ScalarOperandTypeError(QueryTypeError):
    """A scalar function or operator over an operand of a type it does not read (a number function over TEXT,
    a JSON read of a non-JSON value, a TEXT literal that is not a number beside a number)."""


class ListTypeError(QueryTypeError):
    """A list where a scalar is required (or the reverse), a malformed list literal, or a list construct on a
    database without native lists."""


class ServerVersionError(QueryTypeError):
    """A function the connected server's version does not provide."""


class UnsupportedServerFunctionError(QueryTypeError):
    """A library function the connected database cannot yet run with its portable meaning."""


def list_databases_text(names: Sequence[str]) -> str:
    """``a database with list fields (A, B or C)``; without names, the phrase alone."""
    phrase = "a database with list fields"
    if not names:
        return phrase
    listed = names[0] if len(names) == 1 else f"{', '.join(names[:-1])} or {names[-1]}"
    return f"{phrase} ({listed})"


class ArrayAggUnsupportedError(UnsupportedServerFunctionError):
    """``ARRAY_AGG`` on a database whose lists cannot hold its value (a NULL element, a NULL list)."""

    def __init__(
        self, *, database: str, argument: str | None = None, native_lists: bool = True,
        list_databases: Sequence[str] = (),
    ) -> None:
        self.database, self.native_lists, self.list_databases = database, native_lists, tuple(list_databases)
        value = argument or "x"
        suggestion = (f"collect({value}) is the list aggregate that runs on {database}: its distinct non-NULL values, "
                      f"sorted.") if native_lists else (
            f"{database} has no native lists, so collect({value}) does not run there either; run it on "
            f"{list_databases_text(self.list_databases)}.")
        super().__init__(
            summary=f"ARRAY_AGG is not supported on {database}: it cannot hold SQL's ARRAY_AGG value (NULL elements, "
                    f"NULL over no rows).",
            suggestion=suggestion,
        )

    def with_argument(self, argument: str | None) -> "ArrayAggUnsupportedError":
        """This refusal offering ``collect`` over ``argument``."""
        return ArrayAggUnsupportedError(database=self.database, argument=argument, native_lists=self.native_lists,
                                        list_databases=self.list_databases)


class ArrayAggOrderError(SlayerError):
    """A DISTINCT ``ARRAY_AGG`` ordered by a key other than its argument."""

    def __init__(self, *, expression: str) -> None:
        self.expression = expression
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{expression}: a DISTINCT ARRAY_AGG orders only by its argument.",
            suggestion="Write ARRAY_AGG(DISTINCT x ORDER BY x), or drop DISTINCT to order by another key.",
        ))


class TimeOfDayValueError(SlayerError):
    """A result cell of a time-of-day column holding a value that is no time of day."""

    def __init__(self, *, column: str, value: str) -> None:
        self.column = column
        self.value = value
        super().__init__(
            f"{type(self).__name__}: column {column!r} is a time of day (Time), but the database returned "
            f"{value!r}, which is not one (00:00:00 to 23:59:59.999999). Fix the stored value, or type the field "
            f"String."
        )


class ResultCellError(SlayerError):
    """A result cell the driver returned as text that does not read as its column's type."""

    def __init__(self, *, column: str, value: str, type_name: str, database: str) -> None:
        self.column = column
        self.value = value
        super().__init__(
            f"{type(self).__name__}: column {column!r} is {type_name} on {database}, but the driver returned "
            f"{value!r}, which does not read as one."
        )


class WireDecimalRangeError(SlayerError):
    """A ``Decimal`` result cell too wide for a wire's fixed decimal type, or not finite (``integer_digits`` None)."""

    def __init__(self, *, column: str, value: str, wire: str, integer_digits: int | None) -> None:
        self.column = column
        self.value = value
        reason = ("is not a finite number" if integer_digits is None
                  else f"has more than {integer_digits} integer digits")
        super().__init__(
            f"{type(self).__name__}: column {column!r} holds {value}, which {reason} and does not fit {wire}. "
            f"Read it over another surface, or cast it to text."
        )


class UnreachableDefinitionError(SlayerError, ValueError):
    """A stored ``DatasetField.sql`` / ``DatasetField.filter`` / dataset filter naming a dataset no relationship path reaches from its dataset."""

    def __init__(self, *, dataset: str, reference: str, unreached: str, definition: str | None = None) -> None:
        self.dataset = dataset
        self.reference = reference
        self.unreached = unreached
        self.definition = definition
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{definition or 'A definition'} on dataset {dataset!r} reads {reference!r}, but no relationship path "
            f"reaches {unreached!r} from {dataset!r}.",
            suggestion=f"Declare a relationship between them, or read {unreached!r} in a query through aggregates.",
        ))

    def labelled(self, definition: str) -> "UnreachableDefinitionError":
        """This error naming ``definition``, unless it already names one."""
        if self.definition is not None:
            return self
        return UnreachableDefinitionError(
            dataset=self.dataset, reference=self.reference, unreached=self.unreached, definition=definition,
        )

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class GranularityDefinitionError(SlayerError):
    """A datasource custom-granularity definition breaking a save-time rule."""

    def __init__(self, *, name: str, rule: str) -> None:
        self.name = name
        self.rule = rule
        super().__init__(f"Granularity {name!r}: {rule}.")


class TimeZoneError(SlayerError):
    """A time zone that cannot apply: unknown, misplaced, or not convertible on the backend."""

    def __init__(self, message: str, *, zone: str | None = None) -> None:
        self.zone = zone
        super().__init__(message)

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_time_zone_error, (str(self), self.zone)


def _rebuild_time_zone_error(message: str, zone: str | None) -> TimeZoneError:
    return TimeZoneError(message, zone=zone)


class ReservedDatasetNameError(SlayerError):
    """A user dataset named after a built-in dataset."""

    def __init__(self, *, name: str) -> None:
        self.name = name
        super().__init__(
            f"Dataset name {name!r} is reserved for the built-in time spine dataset 'time_spine' (dataset names match in "
            f"any case); choose another name."
        )


class UnrecognizedStrictValueError(SlayerError):
    """A query's deprecated ``strict`` flag holds a value that is neither true nor false."""

    def __init__(self, value: Any) -> None:
        self.value = value
        super().__init__(
            f"Unrecognized strict value {value!r}; strict is deprecated, use "
            f"to_many_handling='error' (one of associate|error) instead."
        )

    def __reduce__(self) -> tuple[type, tuple[Any]]:
        return type(self), (self.value,)


class SpellingConflictError(SlayerError):
    """One object spells a concept two ways: ``old`` (its ``spelling``) and ``new``."""

    def __init__(self, *, old: str, new: str, spelling: str = "pre-2.0 spelling") -> None:
        self.old = old
        self.new = new
        self.spelling = spelling
        super().__init__(f"Both `{new}` and its {spelling} `{old}` are given; keep only `{new}`.")

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_spelling_conflict, (self.old, self.new, self.spelling)


def _rebuild_spelling_conflict(old: str, new: str, spelling: str = "pre-2.0 spelling") -> SpellingConflictError:
    return SpellingConflictError(old=old, new=new, spelling=spelling)


class UnknownKeyError(SlayerError):
    """An input object carries ``key`` (at ``path``, in ``dataset`` when known), which SLayer does not read; ``keys``
    says what the object takes."""

    def __init__(self, *, key: str, path: str, dataset: str | None = None, keys: str | None = None) -> None:
        self.key = key
        self.path = path
        self.dataset = dataset
        self.keys = keys
        at = f" at {path!r}" if path != key else ""
        where = f" of dataset {dataset!r}" if dataset is not None else ""
        takes = f"; {keys}" if keys else ""
        super().__init__(f"Unknown key {key!r}{at}{where}{takes}.")

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_unknown_key, (self.key, self.path, self.dataset, self.keys)


def _rebuild_unknown_key(key: str, path: str, dataset: str | None, keys: str | None) -> UnknownKeyError:
    return UnknownKeyError(key=key, path=path, dataset=dataset, keys=keys)


class FieldTextError(SlayerError):
    """A query entry's ``field`` is an object where it takes a reference or expression as text."""

    def __init__(self, *, where: str, value: Any) -> None:
        self.where = where
        self.value = value
        super().__init__(f"The {where} `field` takes a reference or an expression as text, got {value!r}.")

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_field_text, (self.where, self.value)


def _rebuild_field_text(where: str, value: Any) -> FieldTextError:
    return FieldTextError(where=where, value=value)


class DefaultTimeDimensionTypeError(SlayerError):
    """A dataset's declared ``default_time_dimension`` names a field that is no axis candidate."""

    def __init__(self, *, dataset: str, field: str, field_type: str, reason: str | None = None) -> None:
        self.dataset = dataset
        self.field = field
        self.field_type = field_type
        self.reason = reason
        super().__init__(
            f"Dataset {dataset!r}: default_time_dimension {field!r} "
            + (reason or f"has type {field_type}; it must name a date or time field.")
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_default_time_dimension_error, (self.dataset, self.field, self.field_type, self.reason)


def _rebuild_default_time_dimension_error(dataset: str, field: str, field_type: str,
                                          reason: str | None) -> DefaultTimeDimensionTypeError:
    return DefaultTimeDimensionTypeError(dataset=dataset, field=field, field_type=field_type, reason=reason)


class AIContextError(SlayerError):
    """An entity's ``ai_context`` is neither a string nor ``{instructions, synonyms, examples}``."""

    def __init__(self, *, owner: str, detail: str) -> None:
        self.owner = owner
        self.detail = detail
        super().__init__(
            f"{owner}: ai_context must be a string or an object with instructions (a string), synonyms and examples "
            f"(lists of strings); {detail}"
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_ai_context_error, (self.owner, self.detail)


def _rebuild_ai_context_error(owner: str, detail: str) -> AIContextError:
    return AIContextError(owner=owner, detail=detail)


class EnforcedKeyError(SlayerError):
    """A dataset records an enforced key that is not one of its declared keys, or carries enforced keys over a
    source other than a table."""

    def __init__(self, *, dataset: str, key: List[str], reason: str) -> None:
        self.dataset = dataset
        self.key = list(key)
        super().__init__(f"Dataset {dataset!r}: enforced key {list(key)} {reason}.")


class EnforcedNotNullError(SlayerError):
    """A dataset's ``enforced_not_null`` entry that names no unique-key member's base column, is named twice, or sits
    on a source other than a table."""

    def __init__(self, *, dataset: str, field: str, reason: str) -> None:
        self.dataset = dataset
        self.field = field
        super().__init__(f"Dataset {dataset!r}: enforced_not_null entry {field!r} {reason}.")


class DuplicateMetricNameError(NameCollisionError):
    """Two metrics in one query declare the same explicit ``name``."""

    def __init__(self, name: str, occurrences: List[str]) -> None:
        self.name = name
        self.occurrences = list(occurrences)
        super().__init__(
            summary="The metric name is declared more than once.",
            part=QueryPart(kind=PartKind.METRICS, name=name),
            extras=[("occurrences", repr(self.occurrences))],
        )


class _RetiredCanonicalAliasShadowsFieldError(NameCollisionError):
    """Retired: nothing raises it; reached as ``CanonicalAliasShadowsFieldError`` and its 1.x name."""

    def __init__(self, expression: str, canonical: str, dataset: str) -> None:
        self.expression = expression
        self.canonical = canonical
        self.dataset = dataset
        super().__init__(
            summary=f"The canonical alias {canonical!r} shadows a source field on dataset {dataset!r}.",
            part=QueryPart(kind=PartKind.METRICS, name=expression),
        )


class UnknownReferenceError(SlayerError, ValueError):
    """A bare or dotted reference cannot be resolved in the current scope."""

    def __init__(
        self,
        name: str,
        scope_kind: str,
        scope_summary: str,
        suggestion: str | None = None,
    ) -> None:
        self.name = name
        self.scope_kind = scope_kind
        self.scope_summary = scope_summary
        self.suggestion = suggestion
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Cannot resolve reference {name!r}.",
            scope=f"{scope_kind}: {scope_summary}",
            suggestion=suggestion,
        ))


class UnknownMetricError(UnknownReferenceError):
    """A bare query name that is neither an alias of the query nor a metric."""


class UnqualifiedRowCountError(SlayerError, ValueError):
    """``count(*)`` in a query that names no population: a row count names its dataset."""

    def __init__(self, *, suggestion: str | None = None) -> None:
        self.suggestion = suggestion
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary="'count(*)' names no dataset in a query without a population.",
            suggestion=suggestion or "Write count(<dataset>.*), or name the query's population.",
        ))


class NoRowSourceError(SlayerError, ValueError):
    """A query without a population or dimensions whose entries read no dataset: it has no rows."""

    def __init__(self, *, metrics: list[str]) -> None:
        self.metrics = metrics
        named = f"metrics {', '.join(repr(m) for m in metrics)} read" if metrics else "query reads"
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"The {named} no dataset, so the query has no rows.",
            suggestion="Read a dataset's field in a metric, or name the query's population.",
        ))


class ConceptQueryReason(str, Enum):
    """Why a concept query cannot be read, why an ontology member is not evaluated or not readable, or why a rule is not
    checked."""

    UNKNOWN_ONTOLOGY = "unknown_ontology"
    AMBIGUOUS_ONTOLOGY = "ambiguous_ontology"
    NO_MAPPING = "no_mapping"
    UNKNOWN_CONCEPT = "unknown_concept"
    UNKNOWN_MEMBER = "unknown_member"
    ENTITY_VALUE = "entity_value"
    UNPARSEABLE = "unparseable"
    UNKNOWN_NAME = "unknown_name"
    TYPE_MISMATCH = "type_mismatch"
    DATASET_FIELD = "dataset_field"
    RECURSIVE = "recursive"
    NOT_FUNCTIONAL = "not_functional"
    OUTSIDE_SUBSET = "outside_subset"
    UNEVALUATED_DEPENDENCY = "unevaluated_dependency"
    NOT_MAPPED = "not_mapped"
    SEVERAL_DATASETS = "several_datasets"
    IDENTIFIER_MISMATCH = "identifier_mismatch"
    QUERY_FAILED = "query_failed"
    UNRESOLVED_MAPPING = "unresolved_mapping"


class ConceptQueryError(SlayerError):
    """A concept query that cannot be read: ``reason`` and what it concerns (``subject``, ``detail``)."""

    def __init__(self, *, reason: ConceptQueryReason, subject: str, detail: str | None = None,
                 candidates: Sequence[str] = ()) -> None:
        self.reason = reason
        self.subject = subject
        self.detail = detail
        self.candidates = list(candidates)
        summary = f"{subject} cannot be read in a concept query ({reason.value})" + (f": {detail}" if detail else "")
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=summary + ".",
            extras=[("candidates", ", ".join(self.candidates))] if self.candidates else None,
        ))


class RefinementConflictError(SlayerError):
    """A saved-query refinement gives an entry of the saved final stage a different value."""

    def __init__(self, *, field: str, key: str, saved: str, refined: str, suggestion: str) -> None:
        self.field = field
        self.key = key
        self.saved = saved
        self.refined = refined
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"The refinement redefines {field} entry {key!r} of the saved query.",
            extras=[("saved", saved), ("refinement", refined)],
            suggestion=suggestion,
        ))


class SetQueryRefinementError(SlayerError):
    """A refinement of a saved query whose final entry is a set query, which has no clauses to merge it into."""

    def __init__(self, *, dataset: str) -> None:
        self.dataset = dataset
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"The saved query {dataset!r} ends in a set query, which a refinement cannot extend.",
            suggestion="Run it with a query whose population is the saved query, and refine that query instead.",
        ))


class ModeASqlParseError(SlayerError, ValueError):
    """A free-SQL (Mode-A) fragment could not be parsed — now a loud failure (it used to fail soft, silently dropping joins); carries the fragment and its ``location``."""

    def __init__(
        self,
        fragment: str,
        location: str,
        reason: str | None = None,
    ) -> None:
        self.fragment = fragment
        self.location = location
        self.reason = reason
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Cannot parse SQL fragment {fragment!r}.",
            scope=location if reason is None else f"{location}: {reason}",
            suggestion=(
                "Mode-A surfaces take raw SQL for the target dialect. Check "
                "the fragment for balanced parentheses and quotes, and that "
                "any '{variable}' placeholders were supplied."
            ),
        ))


class NotReadOnlyQueryError(SlayerError):
    """SQL that must be a read-only query is not one."""

    def __init__(self, *, sql: str) -> None:
        self.sql = sql
        super().__init__(f"Not a read-only query: {sql!r}.")


class AmbiguousReferenceError(SlayerError, ValueError):
    """A reference matches multiple candidates in scope."""

    def __init__(self, name: str, candidates: List[str], suggestion: str | None = None) -> None:
        self.name = name
        self.candidates = sorted(candidates)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Reference {name!r} has multiple candidates.",
            extras=[("candidates", repr(self.candidates))],
            suggestion=suggestion,
        ))


class AmbiguousHopError(AmbiguousReferenceError):
    """A hop segment names an edge of its dataset and the target of a different edge of it (``other_edge``: that
    edge's name, ``None`` when it has none)."""

    def __init__(self, *, dataset: str, segment: str, edge: str, other_edge: str | None) -> None:
        self.dataset = dataset
        self.segment = segment
        super().__init__(
            name=f"{dataset}.{segment}",
            candidates=[f"edge {edge!r}",
                        f"edge {other_edge!r} (into {segment!r})" if other_edge else f"the edge into {segment!r}"],
            suggestion=f"spell the hop into {segment!r} by its edge name {other_edge!r}" if other_edge else None,
        )


class SelfRelationshipTraversalError(SlayerError, ValueError):
    """A reference spells a hop over a self-relationship."""

    def __init__(self, *, dataset: str, relationship: str) -> None:
        self.dataset = dataset
        self.relationship = relationship
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{dataset}.{relationship} is a self-relationship of {dataset!r}; "
                    f"self-relationships are not traversable.",
        ))


class AmbiguousAggregationError(SlayerError):
    """A call matches several of its dataset's aggregations case-insensitively and none exactly."""

    def __init__(self, *, dataset: str, call: str, candidates: List[str]) -> None:
        self.dataset = dataset
        self.call = call
        self.candidates = sorted(candidates)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Aggregation call {call!r} is ambiguous on dataset {dataset!r}: it matches "
            f"{', '.join(self.candidates)} case-insensitively.",
            suggestion="Spell the call exactly as one of them.",
        ))


class IllegalScopeReferenceError(SlayerError, ValueError):
    """A reference is syntactically rejected by the scope kind (``__`` in a Mode-B ``DatasetScope`` ref; a dotted ref against a flat ``StageSchema``)."""

    def __init__(self, name: str, scope_kind: str, reason: str) -> None:
        self.name = name
        self.scope_kind = scope_kind
        self.reason = reason
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Reference {name!r} is not legal in this scope.",
            scope=scope_kind,
            extras=[("reason", reason)],
        ))


class IllegalWindowInFilterError(SlayerError, ValueError):
    """A window refused in a filter; kept public, no longer raised now that Mode B reads windows everywhere."""

    def __init__(
        self,
        filter_expr: str,
        source: str,
        suggestion: str = "use a rank-family transform (e.g. `rank(<metric>, direction='desc') <= N`).",
    ) -> None:
        self.filter_expr = filter_expr
        self.source = source
        self.suggestion = suggestion
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary="Window expressions are not allowed in filters.",
            extras=[
                ("expr", repr(filter_expr)),
                ("source", source),
            ],
            suggestion=suggestion,
        ))


class AggregationNotAllowedError(SlayerError, ValueError):
    """An aggregation can't apply to a field: type-bucket (``sum`` on TEXT), primary-key, or ``allowed_aggregations`` whitelist violation."""

    def __init__(self, field: str, agg: str, reason: str) -> None:
        self.field = field
        self.agg = agg
        self.reason = reason
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Aggregation {agg!r} is not allowed on field {field!r}.",
            extras=[("reason", reason)],
        ))


class AggregationArgumentError(SlayerError, ValueError):
    """An aggregation argument, or declared parameter, that the rendered aggregation never reads."""


class UnanalyzableAggregationParameterError(SlayerError):
    """An aggregation parameter's SQL text does not parse, or holds an aggregate,
    window function or subquery, so it cannot bind to a value."""

    def __init__(
        self, *, dataset: str | None, aggregation: str, parameter: str, text: str, reason: str,
    ) -> None:
        self.dataset = dataset
        self.aggregation = aggregation
        self.parameter = parameter
        self.text = text
        where = f" on dataset '{dataset}'" if dataset else ""
        super().__init__(
            f"Aggregation '{aggregation}'{where}: parameter '{parameter}' = `{text}` "
            f"cannot be used ({reason}); a parameter must be a field, a literal, or a "
            f"row-level expression over fields."
        )


class UnknownFunctionError(SlayerError, ValueError):
    """A Mode-B function call is not in the ``SCALAR_FUNCTIONS`` allowlist, transform registry, or dataset aggregation set (REST maps it to 400)."""

    _DEFAULT_SUGGESTION = "move the call to a derived DatasetField.sql (Mode A)."

    def __init__(
        self,
        name: str,
        location: str | None,
        suggestion: str | None = None,
        summary: str | None = None,
    ) -> None:
        self.name = name
        self.location = location
        self.suggestion = suggestion or self._DEFAULT_SUGGESTION
        self._summary = summary
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=summary or f"Function {name!r} is not allowed in Mode B.",
            location=location,
            suggestion=self.suggestion,
        ))

    def placed(self, location: str) -> "UnknownFunctionError":
        """This error at ``location``."""
        return type(self)(name=self.name, location=location, suggestion=self.suggestion,
                          summary=getattr(self, "_summary", None))


class MetricRecursionLimitError(SlayerError, ValueError):
    """Named-metric expansion exceeded the depth limit (default 32; ``SLAYER_METRIC_EXPANSION_DEPTH``)."""

    def __init__(self, chain: List[str], limit: int = 32) -> None:
        self.chain = list(chain)
        self.limit = limit
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Named-metric expansion exceeded depth (limit={limit}).",
            extras=[("chain", " → ".join(self.chain))],
        ))


class MetricCycleError(SlayerError, ValueError):
    """Named-metric expansion encountered a cycle."""

    def __init__(self, chain: List[str]) -> None:
        self.chain = list(chain)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary="Cyclic reference in named-metric expansion.",
            extras=[("chain", " → ".join(self.chain))],
        ))


class VariableError(SlayerError):
    """A ``{name}`` placeholder whose name is invalid or whose variable is undefined (``variable``)."""

    def __init__(self, message: str, *, variable: str | None = None) -> None:
        super().__init__(message)
        self.variable = variable


class UnresolvedPlaceholderError(SlayerError):
    """A ``{name}`` placeholder reached binding unsubstituted."""

    def __init__(self, *, name: str, expression: str) -> None:
        self.name = name
        self.expression = expression
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{{{name}}} looks like a variable placeholder, but no value was substituted into it.",
            location=repr(expression),
            suggestion=f"supply {name!r} through `variables`; write `{{{{` / `}}}}` for literal braces.",
        ))


class BroadcastGrainWarning(UserWarning):
    """A cross-dataset aggregate's implicit grain lost a dimension (not attributable from its root) to broadcasting; result grain unchanged. Visibility warning, not an error."""

    def __init__(self, metric: str, reason: str, *, payload: BroadcastGrainWarningPayload | None = None) -> None:
        super().__init__(metric, reason)  # args mirror params so cls(*w.args) reconstructs across pytest-xdist
        self.metric = metric
        self.reason = reason
        self.payload = payload

    def __str__(self) -> str:
        return (
            f"Metric {self.metric!r} broadcast across an unattributable "
            f"dimension: {self.reason}"
        )


class AssociatedGrainWarning(UserWarning):
    """An aggregate resolved by distinct-entity association over unattributable dimension(s); cells' populations may overlap and are not additive. Visibility warning, not an error."""

    def __init__(self, metric: str, dimensions: str, *, payload: AssociatedWarningPayload | None = None) -> None:
        super().__init__(metric, dimensions)  # args mirror params so cls(*w.args) reconstructs across pytest-xdist
        self.metric = metric
        self.dimensions = dimensions
        self.payload = payload

    def __str__(self) -> str:
        return (
            f"Metric {self.metric!r} associated over unattributable dimension(s) "
            f"{self.dimensions}; cell populations may overlap and are not additive."
        )


class RenderContextMissingFacilityError(SlayerError, ValueError):
    """A ValueKey render needed a facility its render context lacked; fails closed rather than degrading quietly (silent fallbacks drifted the old renderer copies)."""

    def __init__(
        self,
        key_kind: str,
        facility: str,
        detail: str | None = None,
    ) -> None:
        self.key_kind = key_kind
        self.facility = facility
        self.detail = detail
        suffix = f" ({detail})" if detail else ""
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=(
                f"Rendering a {key_kind} requires the {facility!r} "
                f"render-context facility, which was not supplied{suffix}."
            ),
        ))


class IdCollisionError(SlayerError, ValueError):
    """YAML storage saving an entity whose id differs from an existing one only by case (they collide as filenames on case-insensitive filesystems)."""

    _LABELS = {
        "dataset": "Dataset name",
        "datasource": "Datasource name",
        "memory": "Memory id",
    }

    def __init__(
        self,
        *,
        kind: str,
        new_id: str,
        existing_id: str,
        data_source: str | None = None,
    ) -> None:
        self.kind = kind
        self.new_id = new_id
        self.existing_id = existing_id
        self.data_source = data_source
        label = self._LABELS.get(kind, "Id")
        scope = f" in datasource '{data_source}'" if data_source else ""
        super().__init__(
            f"{label} '{new_id}' conflicts with existing '{existing_id}'"
            f"{scope} (differs only by case). Rename or delete one."
        )


class IdentifierCollisionError(SlayerError, ValueError):
    """Two distinct SLayer-generated names collapse onto one identifier after dialect length-fitting — raised loudly rather than corrupting a result set."""

    def __init__(
        self,
        *,
        first: str,
        second: str,
        emitted: str,
        dialect: str,
        limit: int | None,
        namespace: str = "identifier",
    ) -> None:
        self.first = first
        self.second = second
        self.emitted = emitted
        self.dialect = dialect
        self.limit = limit
        self.namespace = namespace
        super().__init__(
            f"{namespace} collision on dialect '{dialect}' "
            f"(max_identifier_bytes={limit}): {first!r} and {second!r} both "
            f"emit as {emitted!r}. Rename one of the underlying datasets or "
            f"fields to break the tie."
        )


class IdentifierLengthError(SlayerError, ValueError):
    """An emitted identifier exceeds the dialect's byte limit after fitting.

    The always-on emission backstop: a non-exempt over-limit token means
    unaccounted provenance, so generation fails rather than hand the database a
    silently-truncatable name (sql principle 9)."""

    def __init__(
        self,
        *,
        tokens: Sequence[str],
        dialect: str,
        limit: int,
    ) -> None:
        self.tokens = sorted(tokens)
        self.dialect = dialect
        self.limit = limit
        joined = ", ".join(repr(t) for t in self.tokens)
        super().__init__(
            f"emitted identifier(s) exceed max_identifier_bytes={limit} on "
            f"dialect '{dialect}' and are neither fitted nor user-authored: "
            f"{joined}. This is a fitting gap — report it rather than let the "
            f"database truncate silently."
        )


class ForcedFilterError(SlayerError):
    """The session policy's ruleset can't be safely applied to a query; carries the offending ``table``/``column`` (either may be ``None``)."""

    def __init__(
        self,
        message: str,
        *,
        table: str | None = None,
        column: str | None = None,
    ) -> None:
        self.table = table
        self.column = column
        super().__init__(message)


class GranularityCallError(SlayerError, ValueError):
    """A time-bucket query entry is malformed or unresolvable: a ``date_trunc`` of the wrong shape, a granularity called like a function, a ``time_dimensions`` string that is not ``date_trunc('<unit>', expr)``, a same-field+granularity metadata conflict, or an order key with no matching projected time dimension."""

    @classmethod
    def wrong_shape(cls, entry: str) -> "GranularityCallError":
        """A time bucket written in any shape other than ``date_trunc('<unit>', expr)``."""
        return cls(
            f"Time bucket {entry!r} must be written date_trunc('<unit>', expr) with one expr, e.g. "
            f"date_trunc('month', created_at); units: {', '.join(g.value for g in TimeGranularity)} or a "
            f"datasource granularity."
        )

    @classmethod
    def no_call_form(cls, unit: str, *, operand: str) -> "GranularityCallError":
        """A granularity name called like a function."""
        return cls(f"{unit}(…) is not a function: write the time bucket as date_trunc('{unit}', {operand}).")


class ReservedFunctionNameError(SlayerError, ValueError):
    """A call of, or a new aggregation named, a reserved function name (``agg``, ``metric``)."""

    _PURPOSE = {"agg": "metric evaluation", "metric": "metric definition"}

    def __init__(self, *, name: str, where: str) -> None:
        self.name = name
        folded = name.casefold()
        super().__init__(
            f"{where}: {name!r} is reserved — {folded.upper()} (`{folded}` in any case) names "
            f"{self._PURPOSE.get(folded, 'an Ossie function')}, so it is never a function or an aggregation name. A "
            f"field or metric may still be named {folded}."
        )


class AggArgumentError(SlayerError, ValueError):
    """``AGG(…)`` whose argument is not one reference to a dataset metric."""

    def __init__(self, *, expression: str, reason: str | None = None) -> None:
        self.expression = expression
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{expression}: AGG takes a dataset metric{f' — {reason}' if reason else ''}.",
            suggestion="Write AGG(<dataset>.<metric>), e.g. AGG(orders.total_revenue).",
        ))


class SlayerSqlError(SlayerError):
    """A SLayer SQL statement refused before it runs."""

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class SlayerSqlSyntaxError(SlayerSqlError):
    """Text that is not one SLayer SQL statement; ``position`` is the offset where reading failed, ``relation_word`` the
    keyword written where a relation name stands."""

    def __init__(self, *, detail: str, position: int, relation_word: str | None = None,
                 suggestion: str | None = None) -> None:
        self.detail = detail
        self.position = position
        self.relation_word = relation_word
        self.suggestion = suggestion
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"not a SLayer SQL statement: {detail}",
            location=f"offset {position}", suggestion=suggestion,
        ))


class SlayerSqlParameterError(SlayerSqlError):
    """The values bound to a statement's positional placeholders do not fit them."""

    def __init__(self, *, reason: str) -> None:
        self.reason = reason
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=reason))


class SlayerSqlRelationError(SlayerSqlError):
    """A relation name that names no dataset, or several."""

    def __init__(self, *, name: str, candidates: Sequence[str], ambiguous: bool = False,
                 reason: str | None = None, suggestion: str | None = None) -> None:
        self.name = name
        self.candidates = list(candidates)
        #: The name fits datasets of several semantic models, rather than none.
        self.ambiguous = ambiguous
        #: The close match, as ``Did you mean '<name>'?``.
        self.suggestion = suggestion
        if reason is not None:
            summary = f"the relation {name!r}: {reason}"
        elif ambiguous:
            summary = f"the relation {name!r} names datasets of several semantic models"
        else:
            summary = f"no relation {name!r}"
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=summary,
            scope=", ".join(self.candidates) or None,
            suggestion=suggestion or (
                "Qualify the relation as <model>.<dataset>, or pass data_source." if ambiguous else None),
        ))


class SlayerSqlColumnError(SlayerSqlError):
    """A column name that names no column of its relation or several, or an ordinal outside the select list."""

    def __init__(self, *, name: str, candidates: Sequence[str], reason: str | None = None,
                 ambiguous: bool = False, suggestion: str | None = None) -> None:
        self.name = name
        self.candidates = list(candidates)
        #: The name fits several columns, rather than none.
        self.ambiguous = ambiguous
        #: The close match, as ``Did you mean '<name>'?``.
        self.suggestion = suggestion
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=reason or f"no column {name!r}",
            scope=", ".join(self.candidates) or None, suggestion=suggestion,
        ))


class _ConstructError(SlayerSqlError):
    """A refused construct of a statement, the clause it sits in, and how to write it instead."""

    def __init__(self, *, construct: str, clause: str, reason: str, hint: str | None = None) -> None:
        self.construct = construct
        self.clause = clause
        self.hint = hint or ""
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"{construct}: {reason}", location=clause, suggestion=hint,
        ))


class MeasureTypeError(_ConstructError):
    """A use of a measure, or of ``AGG``, with no meaning in any conformance."""


class OssieL2RefusalError(_ConstructError):
    """A statement only the ``slayer`` conformance accepts."""


class MisplacedConstructError(_ConstructError):
    """A construct written where a statement cannot read it, such as a ``FROM`` item called as a function."""


class SlayerSqlOptionError(SlayerSqlError):
    """A ``WITH (…)`` key its query, item or extension entry does not take, or a value of the wrong type."""

    def __init__(self, *, key: str, owner: str, reason: str) -> None:
        self.key = key
        self.owner = owner
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"{owner}: {key!r} {reason}",
        ))


class SlayerSqlValueError(SlayerSqlError):
    """A statement value the native query it converts to refuses: a name, a setting's value."""

    @classmethod
    def of(cls, error: Any) -> "SlayerSqlValueError":
        """From a pydantic ``ValidationError``: each refused value's place and reason."""
        reasons = "; ".join(f"{'.'.join(map(str, e['loc'])) or 'value'}: {e['msg']}" for e in error.errors())
        return cls(_format_error_message(cls_name=cls.__name__, summary=f"a value the query refuses — {reasons}"))


class UnsupportedSlayerSqlError(SlayerSqlError):
    """A statement form read but not run yet."""

    def __init__(self, *, construct: str, reason: str) -> None:
        self.construct = construct
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"{construct}: {reason} is not supported yet",
        ))


class UnstorableStatementError(SlayerSqlError):
    """A statement that runs but cannot be stored where it was given."""

    def __init__(self, *, reason: str) -> None:
        self.reason = reason
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=reason))


class StatementMismatchError(SlayerSqlError):
    """A dataset save whose ``source_statement`` does not stand for its ``source_queries``."""

    def __init__(self, *, dataset: str, reason: str) -> None:
        self.dataset = dataset
        self.reason = reason
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=f"dataset {dataset!r}: {reason}"))


class JoinedRelationError(SlayerError):
    """A joined population refused before any database is read; ``name`` is the join or alias it names."""

    def __init__(self, *, name: str, detail: str) -> None:
        self.name = name
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=f"join {name!r}: {detail}"))

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class UnsupportedJoinError(SlayerError):
    """A join construct ``database`` cannot run, emulated or not."""

    def __init__(self, *, construct: str, database: str) -> None:
        self.construct = construct
        self.database = database
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"{construct} cannot run on {database}",
        ))

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class QueryBackedMetricError(SlayerError):
    """A query-backed dataset's metric that cannot be evaluated over its final stage's rows."""

    def __init__(self, *, dataset: str, metric: str, reason: str, fields: Sequence[str]) -> None:
        self.dataset = dataset
        self.metric = metric
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"metric {metric!r} of query-backed dataset {dataset!r}: {reason}",
            scope=f"its final stage outputs {', '.join(fields)}",
            suggestion="Output what the metric reads from the final stage, or read only its outputs",
        ))


class SetOperationError(SlayerSqlError):
    """Set-operation inputs whose column counts or types do not match; ``position`` is the 1-based column, ``None``
    for a count mismatch."""

    def __init__(self, *, construct: str, position: int | None, reason: str) -> None:
        self.construct = construct
        self.position = position
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"{construct}: {reason}",
            location=f"column {position}" if position is not None else None,
        ))


class GroupingSetError(SlayerSqlError):
    """``GROUPING(…)`` over an argument that is not a grouping key."""

    def __init__(self, *, construct: str, reason: str) -> None:
        self.construct = construct
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=f"{construct}: {reason}"))


class SubqueryShapeError(SlayerSqlError):
    """A subquery that does not return the columns its position reads."""

    def __init__(self, *, construct: str, reason: str) -> None:
        self.construct = construct
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=f"{construct}: {reason}"))


class SubqueryCardinalityError(SlayerSqlError):
    """A scalar subquery returning more than one row for an outer row."""

    def __init__(self, *, construct: str) -> None:
        self.construct = construct
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"the scalar subquery {construct} returns more than one row for an outer row",
            suggestion="Aggregate its value, or add the conditions that make it unique",
        ))


def agg_in_field_text(subject: str) -> str:
    """Why ``subject``, a field, may not call ``AGG`` (the Ossie-document rule's wording)."""
    return (f"{subject} calls AGG in a field expression. This version allows AGG only in metrics, as "
            "AGG(dataset.metric) in a model-scoped metric and AGG(source.measure) in a dataset-scoped metric.")


class AggInFieldError(SlayerError, ValueError):
    """A field's Mode-B ``expression`` calls ``AGG``."""

    def __init__(self, *, field: str) -> None:
        self.field = field
        super().__init__(agg_in_field_text(f"Field {field!r}"))


class CaseCollisionError(SlayerError, ValueError):
    """A save would introduce names that differ only in case into one namespace."""

    def __init__(self, *, names: List[str], namespace: str) -> None:
        self.names = list(names)
        super().__init__(
            f"{' and '.join(repr(n) for n in names)} in {namespace} differ only in case; names match in any case, "
            f"so they would collide. Rename one of them."
        )


class CallArgumentError(SlayerError, ValueError):
    """A call's arguments in an order or repetition no signature reads."""


class ColonSpellingError(SlayerError, ValueError):
    """A removed colon spelling (``x:agg``, ``col:gran``); ``twin`` is its functional spelling."""

    def __init__(self, *, span: str, twin: str) -> None:
        self.span = span
        self.twin = twin
        super().__init__(f"The colon spelling {span!r} was removed in SLayer 2.0; write {twin} instead.")


class UnresolvableOrderFieldError(SlayerError, ValueError):
    """An ``order`` item references a field not bindable to the query's FROM scope (usually an unprojected joined field whose relationship was never resolved); rejected at compile time rather than emitting failing SQL."""

    def __init__(self, *, field: str, qualifier: str) -> None:
        self.field = field
        self.qualifier = qualifier
        super().__init__(
            f"ORDER BY field '{qualifier}.{field}' cannot be resolved: it is not a "
            f"projected field, a base field, or a field on a joined dataset that is in scope. "
            f"Project it (add to dimensions/metrics), reference it in a filter, or "
            f"order by a projected field instead."
        )


class UnresolvableDimensionRelationshipError(SlayerError, ValueError):
    """A dimension dotted path that is not a valid direct-relationship chain and can't be uniquely
    routed to its target. ``__str__`` is computed from the fields so a ``suggested_path`` set after construction shows."""

    def __init__(
        self,
        *,
        reference: str,
        root_dataset: str,
        reason: str | None = None,
        available_relationships: "list[str] | None" = None,
        suggested_path: str | None = None,
        blocked: bool = False,
    ) -> None:
        self.reference = reference
        self.root_dataset = root_dataset
        self.reason = reason
        self.available_relationships = available_relationships
        self.suggested_path = suggested_path
        #: A route exists but runs through edges no path token addresses (``reason`` names them).
        self.blocked = blocked
        super().__init__()

    def __str__(self) -> str:
        msg = (
            f"Cannot resolve dimension '{self.reference}': not a valid relationship path "
            f"from '{self.root_dataset}'."
        )
        if self.reason:
            msg += f" {self.reason}"
        if self.available_relationships is not None:
            msg += f" Available relationships from '{self.root_dataset}': {sorted(self.available_relationships)}."
        if self.suggested_path:
            msg += f" Did you mean '{self.suggested_path}'?"
        return msg


class PopulationErrorReason(str, Enum):
    """Why dimension-determined population inference failed closed."""

    TIE = "tie"
    NO_VIABLE_CANDIDATE = "no_viable_candidate"
    EMPTY_DETERMINATION = "empty_determination"
    AMBIGUOUS_PATH = "ambiguous_path"
    AMBIGUOUS_LINKAGE = "ambiguous_linkage"
    AMBIGUOUS_DATASOURCE = "ambiguous_datasource"
    NO_DATASOURCE = "no_datasource"


class PopulationInferenceError(SlayerError, ValueError):
    """A rootless query's population could not be uniquely inferred.

    Carries the ``reason`` kind plus the ``candidates`` / ``datasources`` that
    left it under-determined; ``str()`` is stable-prefixed for snapshots."""

    _SUMMARIES = {
        PopulationErrorReason.TIE: (
            "Several datasets determine every queried dimension and none is closest; "
            "name one explicitly as `population`."
        ),
        PopulationErrorReason.NO_VIABLE_CANDIDATE: (
            "No single dataset determines every queried dimension along "
            "provably to-one relationship paths; name a `population` explicitly."
        ),
        PopulationErrorReason.EMPTY_DETERMINATION: (
            "There is nothing to infer a population from: the query has no "
            "dimensions and no field-typed filters. Add a dimension or name a "
            "`population`."
        ),
        PopulationErrorReason.AMBIGUOUS_PATH: (
            "A queried dimension's relationship path is ambiguous from every otherwise "
            "viable population; name a `population` explicitly."
        ),
        PopulationErrorReason.AMBIGUOUS_LINKAGE: (
            "No single dataset determines the queried dimensions, and more than one join path links them; "
            "spell a dimension along the intended route."
        ),
        PopulationErrorReason.AMBIGUOUS_DATASOURCE: (
            "The referenced datasets exist together in more than one datasource; "
            "pass a `data_source` to disambiguate."
        ),
        PopulationErrorReason.NO_DATASOURCE: (
            "No single datasource holds every referenced dataset."
        ),
    }

    def __init__(
        self,
        reason: PopulationErrorReason,
        *,
        candidates: Sequence[str] | None = None,
        datasources: Sequence[str] | None = None,
        detail: str | None = None,
    ) -> None:
        self.reason = reason
        self.candidates = list(candidates or [])
        self.datasources = list(datasources or [])
        extras: List[Tuple[str, str]] = []
        if self.candidates:
            extras.append(("candidates", repr(sorted(self.candidates))))
        if self.datasources:
            extras.append(("datasources", repr(sorted(self.datasources))))
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=self._SUMMARIES[reason],
            scope=detail,
            extras=extras,
        ))


class MaterialisationStageError(SlayerError, ValueError):
    """A ``PlannedQuery`` violates the materialisation-stage invariant: a value is unstaged, or references a value staged later than itself (it would render before its inputs are materialised). Raised at plan time before any SQL is generated."""

    def __init__(self, summary: str) -> None:
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=summary,
        ))


class RelationshipKeyError(SlayerError, ValueError):
    """A relationship key that does not name a declared base field on its side."""

    def __init__(self, *, summary: str, suggestion: str | None = None) -> None:
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=summary, suggestion=suggestion,
        ))


_KEY_SUGGESTION = "list each member once, by the name of a field the dataset declares"


class DatasetKeyError(SlayerError, ValueError):
    """A dataset key (``key``: ``primary_key`` or ``unique_keys[i]``) that does not name its fields once each, or that a
    backing query does not determine; then what stops it: a ``member`` not shown unchanged, the join adding ``joined``
    (its ``condition`` as written) that may repeat rows of ``alias``, or the dataset, stage or alias ``keyless``; the
    earlier ``stage`` that loses it, if not the last."""

    def __init__(self, *, dataset: str, key: str, members: list[str], reason: str,
                 suggestion: str = _KEY_SUGGESTION,
                 member: str | None = None, alias: str | None = None, joined: str | None = None,
                 condition: str | None = None, keyless: str | None = None, stage: str | None = None) -> None:
        self.dataset = dataset
        self.key = key
        self.members = members
        self.reason = reason
        self.suggestion = suggestion
        self.member = member
        self.alias = alias
        self.joined = joined
        self.condition = condition
        self.keyless = keyless
        self.stage = stage
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"dataset {dataset!r}: key {key} {members!r} is refused: {reason}",
            suggestion=suggestion,
        ))

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_dataset_key_error, (self.dataset, self.key, self.members, self.reason, self.suggestion,
                                            {"member": self.member, "alias": self.alias, "joined": self.joined,
                                             "condition": self.condition, "keyless": self.keyless,
                                             "stage": self.stage})


class _SummaryError(SlayerError):
    """An error built from a summary and an optional suggestion."""

    def __init__(self, *, summary: str, suggestion: str | None = None) -> None:
        self.summary = summary
        self.suggestion = suggestion
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=summary, suggestion=suggestion))

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_summary_error, (type(self), self.summary, self.suggestion)


def _rebuild_summary_error(cls: type[_SummaryError], summary: str, suggestion: str | None) -> _SummaryError:
    return cls(summary=summary, suggestion=suggestion)


class RelationshipConditionError(_SummaryError):
    """A relationship's ``condition`` that is malformed, reads what it may not, or cannot run where it is read."""


class RangeKeyError(_SummaryError):
    """A dataset's range key naming what it may not."""


class MissingInstantError(_SummaryError):
    """A path crossing a relationship whose condition reads ``as_of()`` with no earlier interval hop binding one, or
    ``as_of(n)`` beyond the values of the instant it binds."""


def index_beyond_instant(*, relationship: str, index: int, values: int) -> MissingInstantError:
    """The refusal of ``relationship`` reading ``as_of(index)`` on a path whose instant has ``values`` values."""
    return MissingInstantError(
        summary=f"relationship {relationship!r} reads as_of({index}), but the instant its path carries has "
                f"{values} value(s); the index counts from 1",
        suggestion=f"read as_of(1) to as_of({values}), or reach the relationship through an interval hop whose "
                   f"instant has {index} values")


class AsOfOutsideConditionError(_SummaryError):
    """``as_of()`` written anywhere but a relationship's condition."""


def _rebuild_dataset_key_error(dataset: str, key: str, members: list[str], reason: str,
                               suggestion: str | None = None, cause: dict[str, str | None] | None = None,
                               ) -> DatasetKeyError:
    cause = cause or {}
    return DatasetKeyError(dataset=dataset, key=key, members=members, reason=reason,
                           suggestion=_KEY_SUGGESTION if suggestion is None else suggestion,
                           member=cause.get("member"), alias=cause.get("alias"), joined=cause.get("joined"),
                           condition=cause.get("condition"), keyless=cause.get("keyless"), stage=cause.get("stage"))


class GivenEntryError(SlayerError, ValueError):
    """A dataset given to a dataset surface whose ``SLAYER`` entry cannot be read as a document load reads it."""

    def __init__(self, *, dataset: str, reason: str) -> None:
        self.dataset = dataset
        self.reason = reason
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"dataset {dataset!r}: its SLAYER entry {reason}",
            suggestion="pass the entity as exported, or drop its SLAYER entry and give its settings as keys",
        ))

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild_given_entry_error, (self.dataset, self.reason)


def _rebuild_given_entry_error(dataset: str, reason: str) -> GivenEntryError:
    return GivenEntryError(dataset=dataset, reason=reason)


class LegacyDunderAliasError(SlayerError, ValueError):
    """A ``__``-delimited Mode-A relationship qualifier that is no longer accepted (``.`` is now the only chain separator) — the legacy split-alias spelling."""

    def __init__(self, *, alias: str, dotted: str, dataset: str) -> None:
        self.alias = alias
        self.dotted = dotted
        self.dataset = dataset
        super().__init__()

    def __str__(self) -> str:
        return (
            f"No joined dataset named '{self.alias}' on '{self.dataset}'. The "
            f"'__'-delimited split-alias form is no longer accepted; write the "
            f"relationship path with dots instead: '{self.dotted}'."
        )


class UnconvertibleStoredQueryError(SlayerError):
    """A stored query holding a removed form (extension fields, an inline dataset) that cannot be converted."""

    def __init__(self, construct: str) -> None:
        self.construct = construct
        super().__init__(
            f"Stored query cannot be converted: {construct}. Rewrite the per-query field as an expression where it "
            f"is used, or the inline dataset as a stored dataset, and save the document again."
        )


class UnqualifiableReferenceError(SlayerError):
    """A stored query's reference whose pre-2.0 reading has no qualified spelling with the same meaning."""

    def __init__(self, *, reference: str, reason: str) -> None:
        self.reference = reference
        self.reason = reason
        super().__init__(
            f"Stored query cannot be upgraded to qualified references: {reference!r} {reason}. Spell it as a "
            f"reference starting at a dataset and save the document again."
        )


class UndeterminedDatasourceError(SlayerError):
    """A stored memory being upgraded that neither its entities nor a single datasource pin to a datasource."""

    def __init__(self, *, population: str | None) -> None:
        self.population = population
        names = "no population" if population is None else f"the population {population!r}"
        super().__init__(
            f"Stored memory's datasource cannot be determined: it names {names}, and neither its entities nor a "
            f"single datasource name one. Add a population or entities naming its datasource and save it again."
        )


class DatasourceNotFoundError(SlayerError):
    """A named datasource holds no dataset in the store as the caller sees it."""

    def __init__(self, *, data_source: str) -> None:
        self.data_source = data_source
        super().__init__(f"datasource {data_source!r} holds no dataset in this store")


class StoredDocumentLoadError(SlayerError, ValueError):
    """One stored dataset, memory or ontology could not be loaded; the original failure is ``__cause__``. ``datasets``: what a
    ``semantic_model``'s document lists, empty when unreadable; ``holder``: a ``relationship``'s dataset."""

    def __init__(self, *, kind: str, name: str, data_source: str | None, cause: BaseException,
                 datasets: Sequence[str] = (), holder: str | None = None) -> None:
        self.kind = kind
        self.name = name
        self.data_source = data_source
        self.datasets = list(datasets)
        self.holder = holder
        self.cause_text = str(cause)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"{self.document}: {cause}",
        ))

    @property
    def document(self) -> str:
        """``<data_source>.<name>`` for a dataset, ``<kind>:<name>`` for a memory or an ontology."""
        return f"{self.data_source}.{self.name}" if self.data_source is not None else f"{self.kind}:{self.name}"

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class UnreadableDocumentError(SlayerError, ValueError):
    """Document text that does not read into data; ``name`` is the root ``name`` it declares, when found."""

    def __init__(self, *, reasons: Sequence[str], name: str | None = None) -> None:
        self.reasons = list(reasons)
        self.name = name
        super().__init__("; ".join(self.reasons))


class OssieDocumentInvalidError(SlayerError):
    """A semantic-model document that is not a valid Ossie ``0.3.0.dev0`` document; ``reasons`` lists every reason."""

    def __init__(self, *, name: str, reasons: Sequence[str]) -> None:
        self.name = name
        self.reasons = list(reasons)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Semantic model {name!r} is not a valid Ossie document:\n"
                    + "\n".join(f"  - {r}" for r in self.reasons),
        ))


class NamespaceCollisionError(SlayerError):
    """A name a datasource already uses: datasets and model-scoped metrics are unique per datasource, in any case."""

    def __init__(self, *, name: str, owner: str, existing: str, data_source: str) -> None:
        self.name = name
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{name!r} in {owner} collides with {existing} in datasource {data_source!r}; dataset and "
                    "model-scoped metric names are unique per datasource (case-insensitively).",
            suggestion="Rename one of them.",
        ))


class ModelResolutionError(SlayerError):
    """A split model document whose dataset documents do not resolve; ``files`` names every file involved."""

    def __init__(self, *, model: str, files: Sequence[str], reasons: Sequence[str]) -> None:
        self.model = model
        self.files = list(files)
        self.reasons = list(reasons)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Semantic model {model!r} does not resolve:\n" + "\n".join(f"  - {r}" for r in self.reasons),
        ))


class UnreferenceableNameError(SlayerError):
    """A save that adds a name SLayer cannot reference yet."""

    def __init__(self, *, kind: str, name: str, reason: str) -> None:
        self.kind = kind
        self.name = name
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"The {kind} name {name!r} {reason}; SLayer cannot reference it yet, so it cannot be authored.",
            suggestion="Choose a name of letters, digits and underscores.",
        ))


class SemanticModelsUnsupportedError(SlayerError):
    """A storage backend that does not implement the semantic-model hooks."""

    def __init__(self, *, backend: str) -> None:
        self.backend = backend
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Storage backend {backend} does not support semantic-model documents.",
            suggestion="Implement its semantic-model storage hooks, or use YAML or SQLite storage.",
        ))


class UnqualifiedModelMetricReferenceError(SlayerError, ValueError):
    """A model-scoped metric SLayer authors reads a field by a bare name."""

    def __init__(self, *, metric: str, reference: str) -> None:
        self.metric = metric
        self.reference = reference
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Model-scoped metric {metric!r} reads the bare name {reference!r}: a model-scoped metric has no "
                    "home dataset, so every field it reads must be qualified.",
            suggestion=f"Write it qualified, as '<dataset>.{reference}'.",
        ))


class ModelMetricReferenceError(SlayerError, ValueError):
    """A model-scoped metric SLayer authors breaks a reference rule."""

    def __init__(self, *, metric: str, reference: str, reason: str) -> None:
        self.metric = metric
        self.reference = reference
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Model-scoped metric {metric!r} cannot read {reference!r}: {reason}.",
            suggestion="Aggregate qualified fields of this semantic model's datasets, evaluate a dataset metric with "
                       "AGG(<dataset>.<metric>), or name another model-scoped metric.",
        ))


class ModelMetricNameError(SlayerError, ValueError):
    """A model-scoped metric SLayer authors takes a name it may not."""

    def __init__(self, *, name: str, reason: str) -> None:
        self.name = name
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"Model-scoped metric name {name!r} is refused: {reason}.",
            suggestion="Choose another name.",
        ))


class UnevaluableEntityError(SlayerError):
    """A document entity SLayer loads but cannot evaluate yet, read by a query."""

    def __init__(self, *, entity: str, reason: str) -> None:
        self.entity = entity
        self.reason = reason
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=f"{entity} {reason}."))


class DatasetSourceError(SlayerError, ValueError):
    """A dataset ``source`` string that is neither a name nor a query."""

    def __init__(self, *, source: str, dataset: str | None = None) -> None:
        self.source = source
        self.dataset = dataset
        owner = f"Dataset {dataset!r}: its source" if dataset else "The source"
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{owner} {source!r} is neither a table name nor a query.",
            suggestion=f"Write it as a query: SELECT * FROM {source}",
        ))

    def named(self, dataset: str) -> DatasetSourceError:
        """This error naming ``dataset``."""
        return DatasetSourceError(source=self.source, dataset=dataset)

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class MeasureCatalogError(SlayerError):
    """The engine's description of a measure relation could not be read."""

    def __init__(self, *, data_source: str, graph: str, cause: str) -> None:
        self.data_source = data_source
        self.graph = graph
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Datasource {data_source!r} could not describe the measures of graph {graph!r}: {cause}",
            suggestion="Check that the graph exists and the datasource can reach it.",
        ))

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


class MeasureReadError(SlayerError, ValueError):
    """A read of a source measure outside ``AGG`` (Ossie Metric Scoping rule 9)."""

    def __init__(self, *, entity: str, measure: str, construct: str | None = None) -> None:
        self.entity = entity
        self.measure = measure
        how = f"through {construct}" if construct else "outside AGG"
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{entity} reads the source measure {measure!r} {how}; a measure is read only as "
                    f"AGG(source.{measure}).",
            suggestion=f"Read it in a dataset metric as AGG(source.{measure}).",
        ))

    def __reduce__(self):
        return _rebuild_query_type_error, (type(self), self.args, self.__dict__)


def _listed(reasons: Sequence[str]) -> str:
    return "\n".join(f"  - {r}" for r in reasons)


class OntologiesUnsupportedError(SlayerError):
    """A storage backend that does not implement the ontology and mapping hooks."""

    def __init__(self, *, backend: str) -> None:
        self.backend = backend
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Storage backend {backend} does not support ontology documents.",
            suggestion="Implement its ontology storage hooks, or use YAML or SQLite storage.",
        ))


class OntologyDocumentInvalidError(SlayerError):
    """An ontology document refused when saved; ``reasons`` lists every problem."""

    def __init__(self, *, name: str, reasons: Sequence[str]) -> None:
        self.name = name
        self.reasons = list(reasons)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__, summary=f"Ontology {name!r} is refused:\n{_listed(self.reasons)}"))


class OntologyMappingInvalidError(SlayerError):
    """A mapping document refused when saved; ``reasons`` lists every problem."""

    def __init__(self, *, name: str, data_source: str, reasons: Sequence[str]) -> None:
        self.name = name
        self.data_source = data_source
        self.reasons = list(reasons)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Mapping {name!r} of datasource {data_source!r} is refused:\n{_listed(self.reasons)}"))


class BrokenDependent(BaseModel):
    """A stored mapping or model-scoped metric an explicit change would break, with its problems. A mapping's
    ``entries`` are the ``concept_mappings`` entries the problems sit in (``None`` for the document level); a metric's
    ``reads`` are the datasets and metrics it reads, transitively, case-folded."""

    kind: Literal["mapping", "metric", "composite"] = "mapping"
    data_source: str
    name: str
    problems: list[str]
    entries: list[int | None] = []
    semantic_model: str | None = None
    reads: list[str] = []

    @property
    def label(self) -> str:
        if self.kind == "metric":
            return f"model-scoped metric {self.name!r} of semantic model {self.semantic_model!r}"
        if self.kind == "composite":
            return f"composite dataset {self.name!r} of datasource {self.data_source!r}"
        return f"mapping {self.name!r} of datasource {self.data_source!r}"


class DatasetSourceModeError(SlayerError):
    """A dataset with none, or more than one, of ``source``, ``source_queries`` and ``composite``."""

    def __init__(self, *, dataset: str, given: Sequence[str]) -> None:
        self.dataset = dataset
        self.given = list(given)
        named = " and ".join(f"'{m}'" for m in given) if given else "none of 'source', 'source_queries' and 'composite'"
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Dataset '{dataset}' must have exactly one of source, source_queries and composite; got {named}."))


class CompositeDatasetInvalidError(SlayerError):
    """A composite dataset refused when saved; ``reasons`` lists every problem."""

    def __init__(self, *, dataset: str, reasons: Sequence[str]) -> None:
        self.dataset = dataset
        self.reasons = list(reasons)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Composite dataset '{dataset}' cannot be saved:\n{_listed(self.reasons)}"))


class CompositeBoundaryError(SlayerError):
    """A reference past a composite's boundary: ``segment`` is not reachable at ``place``, which reaches
    ``reachable``."""

    def __init__(self, *, composite: str, place: str, segment: str, reachable: Sequence[str]) -> None:
        self.composite = composite
        self.place = place
        self.segment = segment
        self.reachable = list(reachable)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"'{place}.{segment}': composite '{composite}' does not reach '{segment}' at '{place}'.",
            suggestion=f"Reachable at '{place}': {', '.join(self.reachable) or 'nothing'}."))


class UnresolvedCompositeError(SlayerError):
    """A read through composite ``composite``, left unresolved by a change that follows the database."""

    def __init__(self, *, composite: str, problems: Sequence[str]) -> None:
        self.composite = composite
        self.problems = list(problems)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Composite dataset '{composite}' is unresolved:\n{_listed(self.problems)}",
            suggestion="Save it again once its members are fixed."))


class StoredDependentBreakError(SlayerError):
    """An explicit change refused because it would break stored dependents; ``reasons`` names each and its problems."""

    def __init__(self, *, change: str, broken: Sequence[BrokenDependent], own: Sequence[str] = ()) -> None:
        self.change = change
        self.broken = list(broken)
        self.reasons = [f"{b.label}: {p}" for b in self.broken for p in b.problems] + list(own)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"{change} would break {len(self.broken)} stored dependent(s):\n{_listed(self.reasons)}",
            suggestion="Change or delete the dependent first.",
        ))


class HiddenContentConflictError(SlayerError):
    """A write conflicts with stored parts the caller cannot access; names only the caller's own document."""

    def __init__(self, *, kind: str, name: str) -> None:
        self.kind = kind
        self.name = name
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"The change to {kind} {name!r} conflicts with parts of it you cannot access.",
            suggestion="Ask a caller with full access to make this change.",
        ))


class AccessTagsEditError(SlayerError):
    """A caller without bypass tried to set or change a dataset's ``access_tags``."""

    def __init__(self, *, dataset: str) -> None:
        self.dataset = dataset
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Dataset {dataset!r}: only a caller with full access may set or change access_tags.",
        ))


class UnknownRelationshipTargetError(SlayerError):
    """A saved relationship names a dataset the caller cannot see."""

    def __init__(self, *, dataset: str, target: str) -> None:
        self.dataset = dataset
        self.target = target
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Dataset {dataset!r}: relationship target {target!r} is not a known dataset.",
        ))


class RelationshipTargetCaseError(SlayerError, ValueError):
    """A stored relationship target that reaches a dataset only by case. ``saving`` is the dataset whose save the
    peer's relationship blocks; without it, ``dataset``'s own relationship is refused."""

    def __init__(
        self, *, dataset: str, relationship: str | None, target: str, declared: str, saving: bool = False,
    ) -> None:
        self.dataset = dataset
        self.relationship = relationship
        self.target = target
        self.declared = declared
        edge = f"relationship {relationship!r}" if relationship else f"the unnamed relationship to {target!r}"
        if saving:
            summary = (f"Dataset {declared!r} differs only in case from the target {target!r} of {edge} on dataset "
                       f"{dataset!r}; a stored relationship target names its dataset exactly.")
            suggestion = f"Respell that relationship's target to {declared!r} first, then save {declared!r}."
        else:
            summary = (f"Dataset {dataset!r}: {edge} targets {target!r}, which matches dataset {declared!r} only by case; "
                       f"a stored relationship target names its dataset exactly.")
            suggestion = f"Write the target as {declared!r}."
        super().__init__(_format_error_message(cls_name=type(self).__name__, summary=summary, suggestion=suggestion))


class QueryBackedCycleError(SlayerError, ValueError):
    """A query-backed dataset that references itself, directly or transitively."""

    def __init__(self, *, path: Sequence[str]) -> None:
        self.path = list(path)
        super().__init__(_format_error_message(
            cls_name=type(self).__name__,
            summary=f"Query-backed datasets reference each other in a cycle: {' -> '.join(self.path)}.",
            suggestion="Break the cycle so no query-backed dataset reads itself.",
        ))

_RENAMED_CLASSES = {
    "AmbiguousJoinPathError": "AmbiguousRelationshipPathError",
    "AmbiguousModelError": "AmbiguousDatasetError",
    "CircularJoinPathError": "CircularRelationshipPathError",
    "ColumnCycleError": "DatasetFieldCycleError",
    "ColumnSqlStatementError": "FieldSqlStatementError",
    "DerivedColumnAmbiguousError": "DerivedFieldAmbiguousError",
    "DerivedColumnCircularError": "DerivedFieldCircularError",
    "DerivedColumnFanningError": "DerivedFieldFanningError",
    "DuplicateMeasureNameError": "DuplicateMetricNameError",
    "JoinKeyError": "RelationshipKeyError",
    "JoinTargetCaseError": "RelationshipTargetCaseError",
    "MeasureCycleError": "MetricCycleError",
    "MeasureRecursionLimitError": "MetricRecursionLimitError",
    "ModelFilterCycleError": "DatasetFilterCycleError",
    "ModelFilterError": "DatasetFilterError",
    "ModelNotFoundError": "DatasetNotFoundError",
    "ModelSqlValidationError": "DatasetSqlValidationError",
    "ReservedModelNameError": "ReservedDatasetNameError",
    "TimeDimensionColumnError": "TimeDimensionFieldError",
    "UnknownJoinTargetError": "UnknownRelationshipTargetError",
    "UnresolvableDimensionJoinError": "UnresolvableDimensionRelationshipError",
    "UnresolvableOrderColumnError": "UnresolvableOrderFieldError",
    "UnsafeJoinInputError": "UnsafeRelationshipInputError",
}

if TYPE_CHECKING:
    @deprecated("AmbiguousJoinPathError is deprecated; use AmbiguousRelationshipPathError", category=None)
    class AmbiguousJoinPathError(AmbiguousRelationshipPathError): ...

    @deprecated("AmbiguousModelError is deprecated; use AmbiguousDatasetError", category=None)
    class AmbiguousModelError(AmbiguousDatasetError): ...

    @deprecated("CanonicalAliasShadowsFieldError is retired and never raised", category=None)
    class CanonicalAliasShadowsFieldError(_RetiredCanonicalAliasShadowsFieldError): ...

    @deprecated("CanonicalAliasShadowsColumnError is retired and never raised", category=None)
    class CanonicalAliasShadowsColumnError(_RetiredCanonicalAliasShadowsFieldError): ...

    @deprecated("CircularJoinPathError is deprecated; use CircularRelationshipPathError", category=None)
    class CircularJoinPathError(CircularRelationshipPathError): ...

    @deprecated("ColumnCycleError is deprecated; use DatasetFieldCycleError", category=None)
    class ColumnCycleError(DatasetFieldCycleError): ...

    @deprecated("ColumnSqlStatementError is deprecated; use FieldSqlStatementError", category=None)
    class ColumnSqlStatementError(FieldSqlStatementError): ...

    @deprecated("DerivedColumnAmbiguousError is deprecated; use DerivedFieldAmbiguousError", category=None)
    class DerivedColumnAmbiguousError(DerivedFieldAmbiguousError): ...

    @deprecated("DerivedColumnCircularError is deprecated; use DerivedFieldCircularError", category=None)
    class DerivedColumnCircularError(DerivedFieldCircularError): ...

    @deprecated("DerivedColumnFanningError is deprecated; use DerivedFieldFanningError", category=None)
    class DerivedColumnFanningError(DerivedFieldFanningError): ...

    @deprecated("DuplicateMeasureNameError is deprecated; use DuplicateMetricNameError", category=None)
    class DuplicateMeasureNameError(DuplicateMetricNameError): ...

    @deprecated("JoinKeyError is deprecated; use RelationshipKeyError", category=None)
    class JoinKeyError(RelationshipKeyError): ...

    @deprecated("JoinTargetCaseError is deprecated; use RelationshipTargetCaseError", category=None)
    class JoinTargetCaseError(RelationshipTargetCaseError): ...

    @deprecated("MeasureCycleError is deprecated; use MetricCycleError", category=None)
    class MeasureCycleError(MetricCycleError): ...

    @deprecated("MeasureRecursionLimitError is deprecated; use MetricRecursionLimitError", category=None)
    class MeasureRecursionLimitError(MetricRecursionLimitError): ...

    @deprecated("ModelFilterCycleError is deprecated; use DatasetFilterCycleError", category=None)
    class ModelFilterCycleError(DatasetFilterCycleError): ...

    @deprecated("ModelFilterError is deprecated; use DatasetFilterError", category=None)
    class ModelFilterError(DatasetFilterError): ...

    @deprecated("ModelNotFoundError is deprecated; use DatasetNotFoundError", category=None)
    class ModelNotFoundError(DatasetNotFoundError): ...

    @deprecated("ModelSqlValidationError is deprecated; use DatasetSqlValidationError", category=None)
    class ModelSqlValidationError(DatasetSqlValidationError): ...

    @deprecated("ReservedModelNameError is deprecated; use ReservedDatasetNameError", category=None)
    class ReservedModelNameError(ReservedDatasetNameError): ...

    @deprecated("TimeDimensionColumnError is deprecated; use TimeDimensionFieldError", category=None)
    class TimeDimensionColumnError(TimeDimensionFieldError): ...

    @deprecated("UnknownJoinTargetError is deprecated; use UnknownRelationshipTargetError", category=None)
    class UnknownJoinTargetError(UnknownRelationshipTargetError): ...

    @deprecated(
        "UnresolvableDimensionJoinError is deprecated; use UnresolvableDimensionRelationshipError", category=None,
    )
    class UnresolvableDimensionJoinError(UnresolvableDimensionRelationshipError): ...

    @deprecated("UnresolvableOrderColumnError is deprecated; use UnresolvableOrderFieldError", category=None)
    class UnresolvableOrderColumnError(UnresolvableOrderFieldError): ...

    @deprecated("UnsafeJoinInputError is deprecated; use UnsafeRelationshipInputError", category=None)
    class UnsafeJoinInputError(UnsafeRelationshipInputError): ...


from slayer.core import deprecation, vocabulary  # noqa: E402  # ALLOW(import-not-top): circular — vocabulary imports errors


def encode_error(error: BaseException) -> dict[str, Any]:
    """REST's body for a SLayer error: its message, class name and public attributes, never its cause."""
    attributes = {k: value_codec.json_value(v) for k, v in vars(error).items()
                  if not k.startswith("_") and not isinstance(v, BaseException)}
    return {"detail": str(error), "error": type(error).__name__, "attributes": attributes}


def _error_classes(cls: type[SlayerError]) -> list[type[SlayerError]]:
    found = [cls]
    for sub in cls.__subclasses__():
        found += _error_classes(sub)
    return found


def decode_error(body: dict[str, Any]) -> SlayerError:
    """The SLayer error ``body`` names (``encode_error``'s form), without re-running its constructor; a
    ``SlayerError`` when SLayer has no class of that name."""
    name, detail = body.get("error"), str(body.get("detail", ""))
    cls = next((c for c in _error_classes(SlayerError) if isinstance(name, str) and c.__name__ == name
                and not name.startswith("_") and c.__module__.startswith("slayer.")), SlayerError)
    if cls is SlayerError:
        return SlayerError(detail)
    error = cls.__new__(cls)
    Exception.__init__(error, detail)
    attributes = body.get("attributes")
    if isinstance(attributes, dict):
        error.__dict__.update({k: v for k, v in attributes.items() if isinstance(k, str) and not k.startswith("_")})
    return error


_RETIRED_CLASSES = frozenset({"CanonicalAliasShadowsFieldError", "CanonicalAliasShadowsColumnError"})


def __getattr__(name: str) -> Any:
    if name in _RETIRED_CLASSES:
        deprecation.warn_deprecated(
            f"slayer.core.errors.{name} is retired and never raised; it is removed in SLayer 3.0.", removal="3.0")
        return _RetiredCanonicalAliasShadowsFieldError
    return vocabulary.renamed_name(name, namespace=globals(), renames=_RENAMED_CLASSES)
