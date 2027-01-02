"""Warning payload types on ``SlayerResponse.warnings`` — surfaced as Python warnings and as
structured payloads. Live in ``slayer.core`` so schemas reference them without engine code."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Annotated, Any, List, Literal, Optional, Union

from pydantic import BaseModel, Field, ModelWrapValidatorHandler, model_validator
from typing_extensions import deprecated

from slayer.core import vocabulary  # a module reference: vocabulary reaches this module through deprecation
from slayer.core.errors import NonCellKey, QueryPart, non_cell_keys_text

_caller_announces: ContextVar[bool] = ContextVar("slayer_caller_announces", default=False)


@contextmanager
def announced_by_caller() -> Generator[None, None, None]:
    """Inside the block the caller (a query response, a save) announces stored-document advisories, so loads do not."""
    token = _caller_announces.set(True)
    try:
        yield
    finally:
        _caller_announces.reset(token)


def caller_announces() -> bool:
    return _caller_announces.get()


def stage_label(*, name: Optional[str], index: int) -> str:
    """A native query's place in a warning: its stage name, else its index among the queries run."""
    return f"stage {name!r}" if name else f"stages[{index}]"


class SlayerWarning(BaseModel):
    """Base of the warning family on ``SlayerResponse.warnings``; every payload declares a ``kind`` discriminator so consumers switch on it, not on a field's presence."""

    kind: str

    @model_validator(mode="wrap")
    @classmethod
    def _old_spellings(cls, data: Any, handler: ModelWrapValidatorHandler[SlayerWarning]) -> SlayerWarning:
        table = vocabulary.WARNING_KEYS.get(cls.model_fields["kind"].default)
        if not table or not isinstance(data, dict):
            return handler(data)
        return vocabulary.renamed_input(data, handler, table, stored=False)

    def human_message(self) -> str:
        """One operator-readable line; subclasses override, the base is the honest last resort."""
        return f"{self.kind}: {self.model_dump(exclude={'kind'})}"


class NormalizationWarning(SlayerWarning):
    """One slack-normalization event — a rewrite or a report-only advisory (``rewritten=False``). ``rule_id`` names the rule; ``location`` points into the input."""

    kind: Literal["normalization"] = "normalization"
    rule_id: str
    original: str
    normalized: str
    location: str
    rule_doc_url: Optional[str] = None
    # Report-only rules: the message must not claim a
    # transform that never happened.
    rewritten: bool = True

    def human_message(self) -> str:
        if not self.rewritten:
            return (
                f"[{self.rule_id}] flagged {self.original}: {self.normalized} "
                f"(at {self.location})"
            )
        return (
            f"[{self.rule_id}] rewrote {self.original} → {self.normalized} "
            f"(at {self.location})"
        )


class BroadcastDimension(BaseModel):
    """One query dimension a metric could not attribute, with the broadcast reason."""

    dimension: str
    reason: str


#: Dice–slice disclosure on every requested broadcast.
DICE_SLICE_HINT = (
    "filtering on this dimension restricts the metric by association while "
    "slicing only repeats the value; omit to_many_handling (or set 'associate') "
    "to reconcile the two."
)


def broadcast_hint(*, call: str, partition_by: list[str]) -> str:
    """A broadcast warning's hint: the ``partition_by=`` giving ``call`` the same values, then ``DICE_SLICE_HINT``."""
    return (
        f"{call} with partition_by=[{', '.join(partition_by)}] returns the same values without a warning; "
        f"{DICE_SLICE_HINT}"
    )


class BroadcastGrainWarningPayload(SlayerWarning):
    """A cross-dataset aggregate whose implicit grain lost query dimensions to broadcasting; ``metric`` names the metric, ``dimensions`` lists each broadcast dimension and its reason."""

    kind: Literal["broadcast"] = "broadcast"
    metric: str
    location: str
    dimensions: list[BroadcastDimension]
    #: The dimensions the aggregate attributes: its ``partition_by=`` returning the same values without a warning.
    partition_by: list[str] = Field(default_factory=list)
    hint: str = DICE_SLICE_HINT

    def human_message(self) -> str:
        dims = ", ".join(f"{d.dimension} ({d.reason})" for d in self.dimensions)
        return (
            f"metric {self.metric!r} (at {self.location}) broadcast across "
            f"unattributable dimension(s): {dims} — {self.hint}"
        )

    @property
    @deprecated("measure is deprecated; use metric", category=None)
    def measure(self) -> str:
        vocabulary.attribute_used(self, old="measure", new="metric")
        return self.metric

    @measure.setter
    @deprecated("measure is deprecated; use metric", category=None)
    def measure(self, value: str) -> None:
        vocabulary.attribute_used(self, old="measure", new="metric")
        self.metric = value


class AssociatedWarningPayload(SlayerWarning):
    """An aggregate resolved by distinct-entity association over unattributable dimension(s); the cells' entity populations may overlap and are not additive across ``dimensions``."""

    kind: Literal["associated"] = "associated"
    metric: str
    location: str
    dimensions: list[str]
    #: The unique keys the grain covers that are not cell keys, so do not pin their datasets.
    non_cell_keys: list[NonCellKey] = Field(default_factory=list)

    def human_message(self) -> str:
        dims = ", ".join(self.dimensions)
        explained = non_cell_keys_text(self.non_cell_keys)
        return (
            f"metric {self.metric!r} (at {self.location}) associated over "
            f"unattributable dimension(s) {dims}; cell populations may overlap "
            f"and are not additive across them" + (f"; {explained}" if explained else "")
        )

    @property
    @deprecated("measure is deprecated; use metric", category=None)
    def measure(self) -> str:
        vocabulary.attribute_used(self, old="measure", new="metric")
        return self.metric

    @measure.setter
    @deprecated("measure is deprecated; use metric", category=None)
    def measure(self, value: str) -> None:
        vocabulary.attribute_used(self, old="measure", new="metric")
        self.metric = value


class UnrelatedDatasetWarningPayload(SlayerWarning):
    """Aggregates over ``dataset``, which no relationship path reaches from ``population``: each is computed over the dataset's own rows and repeated on every row."""

    kind: Literal["unrelated_dataset"] = "unrelated_dataset"
    dataset: str
    #: ``None`` in a query without dimensions, whose measure homes no relationship path connects.
    population: Optional[str] = None
    metrics: list[str]
    location: str

    def human_message(self) -> str:
        if self.population is None:
            return (
                f"{', '.join(repr(m) for m in self.metrics)} (at {self.location}) read {self.dataset!r}, which no "
                f"relationship path connects to the query's other measures: each is aggregated over its own rows"
            )
        return (
            f"{', '.join(repr(m) for m in self.metrics)} (at {self.location}) read {self.dataset!r}, which no "
            f"relationship path reaches from {self.population!r}: unrelated dataset, aggregated over its own rows and "
            f"repeated on every row"
        )

    @property
    @deprecated("measures is deprecated; use metrics", category=None)
    def measures(self) -> list[str]:
        vocabulary.attribute_used(self, old="measures", new="metrics")
        return self.metrics

    @measures.setter
    @deprecated("measures is deprecated; use metrics", category=None)
    def measures(self, value: list[str]) -> None:
        vocabulary.attribute_used(self, old="measures", new="metrics")
        self.metrics = value


class DegenerateReaggregationWarningPayload(SlayerWarning):
    """A second-order aggregation whose operand grain equals the outer grain, so it is the identity; ``operand_grain`` / ``outer_grain`` name the equal grains and ``hint`` the partition_by remedy."""

    kind: Literal["degenerate_reaggregation"] = "degenerate_reaggregation"
    metric: str
    location: str
    operand_grain: list[str]
    outer_grain: list[str]
    hint: str = (
        "add a finer partition_by= to the inner aggregate so the outer "
        "aggregation combines across distinct cells"
    )

    def human_message(self) -> str:
        og = ", ".join(self.operand_grain) or "<global>"
        return (
            f"metric {self.metric!r} (at {self.location}) is a degenerate "
            f"re-aggregation: the operand grain ({og}) equals the outer grain, "
            f"so it returns the operand unchanged — {self.hint}"
        )

    @property
    @deprecated("measure is deprecated; use metric", category=None)
    def measure(self) -> str:
        vocabulary.attribute_used(self, old="measure", new="metric")
        return self.metric

    @measure.setter
    @deprecated("measure is deprecated; use metric", category=None)
    def measure(self, value: str) -> None:
        vocabulary.attribute_used(self, old="measure", new="metric")
        self.metric = value


class SemiJoinPushedWarningPayload(SlayerWarning):
    """A ROW filter pushed as a semi-join (EXISTS): correctly applied, informational only — carried on the response, never a Python warning and never an error. ``metric`` names the affected aggregate, or is ``null`` when the query population itself is restricted."""

    kind: Literal["semi_join_pushed"] = "semi_join_pushed"
    metric: Optional[str] = None
    location: str
    filter_text: str
    #: What the filter restricts when no metric is named, as its sentence says it.
    restricted: str = Field(default="the population", exclude=True)

    def human_message(self) -> str:
        if self.metric is None:
            return (
                f"filter {self.filter_text!r} restricts {self.restricted} "
                f"(at {self.location}) by semi-join"
            )
        return (
            f"filter {self.filter_text!r} pushed into metric {self.metric!r} "
            f"(at {self.location}) by semi-join"
        )

    @property
    @deprecated("measure is deprecated; use metric", category=None)
    def measure(self) -> Optional[str]:
        vocabulary.attribute_used(self, old="measure", new="metric")
        return self.metric

    @measure.setter
    @deprecated("measure is deprecated; use metric", category=None)
    def measure(self, value: Optional[str]) -> None:
        vocabulary.attribute_used(self, old="measure", new="metric")
        self.metric = value


class ResponseTruncationWarning(SlayerWarning):
    """A response sliced to a row cap, with a ``hint`` on getting more rows; MCP and GraphQL emit it, the engine never does."""

    kind: Literal["truncated"] = "truncated"
    returned_rows: int
    hint: str
    #: The rows of the whole result, when every one was fetched.
    total_rows: Optional[int] = None
    #: The reply's size cap in characters, when the cut was for size.
    max_chars: Optional[int] = None

    def human_message(self) -> str:
        more = "more rows exist" if self.total_rows is None else f"more rows exist ({self.total_rows} in all)"
        size = "" if self.max_chars is None else f"; the reply is capped at {self.max_chars:,} characters"
        return f"showing first {self.returned_rows} rows — {more}{size}; {self.hint}"


class StatementTimeoutSkippedWarning(SlayerWarning):
    """A statement ran without the caller's statement timeout; ``reason`` says why."""

    kind: Literal["statement_timeout_skipped"] = "statement_timeout_skipped"
    datasource: str
    timeout_seconds: int
    reason: Literal["readonly_user", "timeout_rejected"]

    def human_message(self) -> str:
        head = f"datasource {self.datasource!r} ran without SLayer's {self.timeout_seconds}s statement timeout"
        if self.reason == "readonly_user":
            return (
                f"{head}: its ClickHouse user has readonly = 1 and may change no settings; "
                "the server profile's limit applies — grant readonly = 2 to enable the timeout"
            )
        return f"{head}: the database rejected the timeout statement"


class WholePeriodsNonNestingWarningPayload(SlayerWarning):
    """``whole_periods_only`` over time dimensions on one ``field`` whose ``granularities`` do not nest into each other."""

    kind: Literal["whole_periods_non_nesting"] = "whole_periods_non_nesting"
    field: str
    granularities: list[str]
    location: str
    hint: str = (
        "whole_periods_only snaps to the earlier bucket boundary, so edge buckets of "
        "one granularity may be partial"
    )

    def human_message(self) -> str:
        return (
            f"granularities {' and '.join(self.granularities)} on {self.field!r} "
            f"(at {self.location}) do not nest — {self.hint}"
        )

    @property
    @deprecated("column is deprecated; use field", category=None)
    def column(self) -> str:
        vocabulary.attribute_used(self, old="column", new="field")
        return self.field

    @column.setter
    @deprecated("column is deprecated; use field", category=None)
    def column(self, value: str) -> None:
        vocabulary.attribute_used(self, old="column", new="field")
        self.field = value


def _single_line(text: str) -> str:
    return text.replace("\r", "\\r").replace("\n", "\\n")


class ExtensionFieldInlinedWarning(SlayerWarning):
    """A stored query's extension field was inlined where it is used; its text now reads as Mode B."""

    kind: Literal["extension_field_inlined"] = "extension_field_inlined"
    document: str
    field: str

    def human_message(self) -> str:
        return _single_line(
            f"stored document {self.document!r}: extension field {self.field!r} was inlined where it is used; "
            f"its text is now read as a SLayer expression"
        )

    @property
    @deprecated("column is deprecated; use field", category=None)
    def column(self) -> str:
        vocabulary.attribute_used(self, old="column", new="field")
        return self.field

    @column.setter
    @deprecated("column is deprecated; use field", category=None)
    def column(self, value: str) -> None:
        vocabulary.attribute_used(self, old="column", new="field")
        self.field = value


class UnloadableDocumentWarning(SlayerWarning):
    """A stored dataset, semantic model or memory that could not be loaded was skipped; ``data_source`` is ``None`` for a
    memory."""

    kind: Literal["unloadable_document"] = "unloadable_document"
    document_kind: Literal["dataset", "semantic_model", "memory"]
    data_source: Optional[str] = None
    name: str
    cause: str

    def human_message(self) -> str:
        document = f"{self.data_source}.{self.name}" if self.data_source is not None else f"memory:{self.name}"
        kind = self.document_kind.replace("_", " ")
        return _single_line(f"skipped stored {kind} {document!r}, which cannot be loaded: {self.cause}")


class IgnoredStoredEntityWarning(SlayerWarning):
    """A stored dataset document ``name`` of ``data_source`` is kept as written but not read."""

    kind: Literal["ignored_stored_entity"] = "ignored_stored_entity"
    entity_kind: Literal["dataset_document"] = "dataset_document"
    data_source: str
    name: str
    reason: str

    def human_message(self) -> str:
        return _single_line(f"stored dataset document {self.name!r} of datasource {self.data_source!r} is ignored: "
                            f"{self.reason}")


class StoredUpgradeNeededWarning(SlayerWarning):
    """A stored document loaded in a form ``slayer storage upgrade`` would change; ``data_source`` is ``None`` for a
    memory or a datasource."""

    kind: Literal["stored_upgrade_needed"] = "stored_upgrade_needed"
    document_kind: Literal["dataset", "semantic_model", "ontology", "memory", "datasource"]
    data_source: Optional[str] = None
    name: str
    #: The version dropping this upgrade path, for a pre-2.0 form.
    removal: Optional[str] = None

    def human_message(self) -> str:
        document = f"{self.data_source}.{self.name}" if self.data_source is not None else self.name
        if self.removal is not None:
            return (f"stored {self.document_kind.replace('_', ' ')} {document!r} is in a pre-2.0 format, upgraded in "
                    f"memory on every load; this upgrade path is deprecated and removed in SLayer {self.removal}: "
                    f"run `slayer storage upgrade` to store it in the current format")
        return (f"stored {self.document_kind.replace('_', ' ')} {document!r} is in an older format, upgraded in memory "
                f"on every load; "
                f"run `slayer storage upgrade` to store it in the current format")


class NarrowedAccessWarning(SlayerWarning):
    """Dataset ``dataset`` reads tagged datasets (``narrowed_by``) whose tags do not cover its own, so some of its readers cannot see it."""

    kind: Literal["narrowed_access"] = "narrowed_access"
    data_source: str
    dataset: str
    narrowed_by: list[str]

    def human_message(self) -> str:
        return (
            f"narrowed access: dataset {self.data_source}.{self.dataset} reads {', '.join(self.narrowed_by)}, "
            f"whose access tags do not cover its own; callers lacking those tags cannot see it"
        )

    @property
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self) -> str:
        vocabulary.attribute_used(self, old="model", new="dataset")
        return self.dataset

    @model.setter
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self, value: str) -> None:
        vocabulary.attribute_used(self, old="model", new="dataset")
        self.dataset = value


class LibraryNameShadowWarning(SlayerWarning):
    """Dataset ``dataset``'s aggregation ``aggregation`` shadows the library function written ``function`` in its own dataset."""

    kind: Literal["library_name_shadow"] = "library_name_shadow"
    dataset: str
    aggregation: str
    function: str

    def human_message(self) -> str:
        return (
            f"dataset {self.dataset!r} defines the aggregation {self.aggregation!r}, so {self.function}(…) over its "
            f"fields is that aggregation, not the library function {self.function.lower()}()"
        )

    @property
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self) -> str:
        vocabulary.attribute_used(self, old="model", new="dataset")
        return self.dataset

    @model.setter
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self, value: str) -> None:
        vocabulary.attribute_used(self, old="model", new="dataset")
        self.dataset = value


class BrokenDependentWarning(SlayerWarning):
    """A re-ingest re-typed ``field`` to a list, and the stored definition ``name`` that planned before it fails
    after (``checked=False``: the check could not run, for ``reason``)."""

    kind: Literal["broken_dependent"] = "broken_dependent"
    dataset: str
    data_source: str
    dependent_kind: Literal["metric", "field", "filter", "saved_query"]
    name: str
    field: str
    checked: bool = True
    error_type: Optional[str] = None
    error: Optional[str] = None
    reason: Optional[str] = None

    def human_message(self) -> str:
        where = f"{self.dependent_kind} {self.data_source}.{self.dataset}.{self.name}"
        if not self.checked:
            return _single_line(f"{where} reads {self.field}, re-typed to a list, and could not be checked: "
                                f"{self.reason}")
        return _single_line(f"{where} breaks now that {self.field} is a list: {self.error}")

    @property
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self) -> str:
        vocabulary.attribute_used(self, old="model", new="dataset")
        return self.dataset

    @model.setter
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self, value: str) -> None:
        vocabulary.attribute_used(self, old="model", new="dataset")
        self.dataset = value

    @property
    @deprecated("column is deprecated; use field", category=None)
    def column(self) -> str:
        vocabulary.attribute_used(self, old="column", new="field")
        return self.field

    @column.setter
    @deprecated("column is deprecated; use field", category=None)
    def column(self, value: str) -> None:
        vocabulary.attribute_used(self, old="column", new="field")
        self.field = value


class WholeListWarning(SlayerWarning):
    """A query reads the whole list ``list`` as its element set: grouping by it (``operation="group"``) or counting
    its distinct element sets (``operation="count_distinct"``)."""

    kind: Literal["whole_list"] = "whole_list"
    operation: Literal["group", "count_distinct"]
    list: str
    #: The list's elements as the query's language reads them, when not ``<list>.value``.
    elements: Optional[str] = None
    #: The ``FROM`` item that reads ``elements``, where one does.
    elements_from: Optional[str] = None

    def human_message(self) -> str:
        elements = self.elements or f"{self.list}.value"
        after = f" after adding {self.elements_from} to FROM" if self.elements_from else ""
        if self.operation == "group":
            return (f"grouping by the list {self.list!r} reads each whole list as a set of its distinct elements; "
                    f"group by {elements}{after} for one row per element")
        return (f"count_distinct({self.list}) counts distinct whole lists, each read as a set of its distinct "
                f"elements; count_distinct({elements}){after} counts distinct elements")


class VariableInStringWarning(SlayerWarning):
    """A SLayer SQL statement's string literal spells ``{variable}``, a variable it runs with: the literal stays
    text."""

    kind: Literal["variable_in_string"] = "variable_in_string"
    variable: str
    #: Its unquoted spelling, the one a statement binds.
    placeholder: str

    def human_message(self) -> str:
        return (f"the string literal holding '{self.placeholder}' is text: a statement binds the variable "
                f"{self.variable!r} where it is written unquoted, as {self.placeholder}")


class UntypedFieldsWarning(SlayerWarning):
    """An offline compile read ``fields`` (``dataset.field``), which declare no datatype, as fields of unknown type."""

    kind: Literal["untyped_fields"] = "untyped_fields"
    fields: List[str]

    def human_message(self) -> str:
        return (f"{', '.join(self.fields)} declare no datatype and compiled as unknown types; a connected run may "
                f"type them and render different SQL")


class DeprecatedInputWarning(SlayerWarning):
    """The input form ``old`` was converted to ``new``; ``old`` stops being accepted in SLayer ``removal``."""

    kind: Literal["deprecated_input"] = "deprecated_input"
    old: str
    new: str
    removal: str

    def human_message(self) -> str:
        return f"{self.old} is deprecated and will be removed in SLayer {self.removal}; use {self.new} instead"


class ReadAsWarning(SlayerWarning):
    """A refused SLayer SQL fragment ``written`` run as ``read_as``, the one reading its refusal names."""

    kind: Literal["read_as"] = "read_as"
    written: str
    read_as: str

    def human_message(self) -> str:
        return f"{self.written} was read as {self.read_as}; a saved statement needs {self.read_as}"


class IgnoredArgumentWarning(SlayerWarning):
    """A call's ``argument`` that does not apply to it, ignored; ``reason`` says why."""

    kind: Literal["ignored_argument"] = "ignored_argument"
    argument: str
    reason: str

    def human_message(self) -> str:
        return f"the argument {self.argument!r} was ignored: {self.reason}"


class NameCollisionWarning(SlayerWarning):
    """Stored dataset ``dataset`` holds ``names`` in one ``namespace``, differing only in case; each resolves only when
    spelled exactly (or double-quoted)."""

    kind: Literal["name_collision"] = "name_collision"
    dataset: str
    namespace: str
    names: List[str]

    def human_message(self) -> str:
        return (f"dataset {self.dataset!r} declares {' and '.join(repr(n) for n in self.names)} in its {self.namespace}, "
                f"differing only in case; spell one exactly or double-quote it, and rename one to remove the "
                f"ambiguity")

    @property
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self) -> str:
        vocabulary.attribute_used(self, old="model", new="dataset")
        return self.dataset

    @model.setter
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self, value: str) -> None:
        vocabulary.attribute_used(self, old="model", new="dataset")
        self.dataset = value


class GraphQLNameWarning(SlayerWarning):
    """Dataset ``data_source``.``dataset``, or its ``member_kind`` ``member``, is left out of the GraphQL API for
    ``reason``; ``detail`` says what differs per case."""

    kind: Literal["graphql_name"] = "graphql_name"
    data_source: str
    dataset: str
    member: Optional[str] = None
    member_kind: Literal["dataset", "field", "metric", "relationship", "aggregation"]
    reason: str
    detail: Optional[str] = None

    def human_message(self) -> str:
        what = f"dataset {self.dataset!r}" if self.member is None else \
            f"dataset {self.dataset!r}: the {self.member_kind} {self.member!r}"
        because = self.reason if self.detail is None else f"{self.reason}: {self.detail}"
        return (f"{what} is left out of the GraphQL API ({because}); only the GraphQL API leaves it out, and every "
                f"other surface reads it as usual")


class BuiltinAggregationCaseWarning(SlayerWarning):
    """Dataset ``dataset``'s aggregation ``aggregation`` differs from the built-in ``builtin`` only in case, so every
    surface runs the built-in under that name."""

    kind: Literal["builtin_aggregation_case"] = "builtin_aggregation_case"
    dataset: str
    aggregation: str
    builtin: str

    def human_message(self) -> str:
        return (f"dataset {self.dataset!r}: the aggregation {self.aggregation!r} differs from the built-in "
                f"{self.builtin!r} only in case, so every surface runs the built-in {self.builtin!r} under that name, "
                f"never this definition; rename it to use it")


class RestatedKeyWarning(SlayerWarning):
    """Dataset ``dataset``'s unique key ``key`` names the same fields as its key ``restates``; both are kept."""

    kind: Literal["restated_key"] = "restated_key"
    dataset: str
    key: List[str]
    restates: List[str]

    def human_message(self) -> str:
        return (f"dataset {self.dataset!r}: the unique key ({', '.join(self.key)}) names the same fields as its key "
                f"({', '.join(self.restates)}); drop one")


class SpineRelationshipDroppedWarning(SlayerWarning):
    """A stored relationship of ``dataset`` into the built-in spine (``relationship``, its name or target) was dropped on load."""

    kind: Literal["spine_relationship_dropped"] = "spine_relationship_dropped"
    dataset: str
    relationship: str

    def human_message(self) -> str:
        return (f"dataset {self.dataset!r}: its relationship {self.relationship!r} into the built-in time_spine was dropped; the spine "
                f"reaches each dataset through its time axis, so a declared relationship to it is never needed")

    @property
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self) -> str:
        vocabulary.attribute_used(self, old="model", new="dataset")
        return self.dataset

    @model.setter
    @deprecated("model is deprecated; use dataset", category=None)
    def model(self, value: str) -> None:
        vocabulary.attribute_used(self, old="model", new="dataset")
        self.dataset = value

    @property
    @deprecated("join is deprecated; use relationship", category=None)
    def join(self) -> str:
        vocabulary.attribute_used(self, old="join", new="relationship")
        return self.relationship

    @join.setter
    @deprecated("join is deprecated; use relationship", category=None)
    def join(self, value: str) -> None:
        vocabulary.attribute_used(self, old="join", new="relationship")
        self.relationship = value


class UnknownStoredKeyWarning(SlayerWarning):
    """Stored dataset ``dataset`` carried keys SLayer does not read (``paths``), dropped on load."""

    kind: Literal["unknown_stored_key"] = "unknown_stored_key"
    dataset: str
    paths: List[str]

    def human_message(self) -> str:
        return (f"stored dataset {self.dataset!r} carried keys SLayer does not read, dropped on load: "
                f"{', '.join(self.paths)}; save the dataset to persist it without them")


class DeprecatedSpellingWarning(SlayerWarning):
    """A deprecated Mode-B ``spelling`` was read (``written``); ``canonical`` is its twin, removed in ``removal``."""

    kind: Literal["deprecated_spelling"] = "deprecated_spelling"
    spelling: str
    written: str
    canonical: str
    removal: str = "3.0"

    def human_message(self) -> str:
        removed = f"is deprecated and removed in SLayer {self.removal}"
        if self.spelling == "==":
            return f"The comparison `{self.written}` {removed}; write `{self.canonical}`."
        if self.spelling in ("is None", "is not None"):
            return f"`{self.written}` {removed}; write `{self.canonical}`."
        if self.spelling == "bare None":
            return f"A bare {self.written} {removed}; write `{self.canonical}`."
        if self.spelling == "list after IN":
            return f"A [ … ] list after IN {removed}; write a parenthesised list ( … )."
        if self.spelling == "method-call":
            return f"The method-call form `{self.written}` {removed}; write `{self.canonical}`."
        return f"The {self.spelling} spelling `{self.written}` {removed}; write `{self.canonical}`."


class DateOnlyMidnightWarning(SlayerWarning):
    """``comparison`` reads its date-only literal as midnight, where it once read the whole day; ``whole_day`` keeps the
    day, ``variables`` names the variables that bound the date there, if any."""

    kind: Literal["date_only_midnight"] = "date_only_midnight"
    comparison: str
    whole_day: str
    variables: List[str] = Field(default_factory=list)
    message: str
    removal: str = "3.0"

    def human_message(self) -> str:
        return self.message


class AbsentValueWarning(SlayerWarning):
    """A comparison at ``part`` (shown as ``location``) tests ``value``, absent from ``field``'s complete sample list;
    ``suggestion`` is the closest sample, ``negated`` marks a comparison excluding the value."""

    kind: Literal["absent_value"] = "absent_value"
    field: str
    value: str
    suggestion: Optional[str] = None
    negated: bool = False
    location: str
    part: Optional[QueryPart] = None
    message: str

    @classmethod
    def of(cls, *, field: str, value: str, suggestion: Optional[str], negated: bool, part: QueryPart,
           location: Optional[str] = None) -> AbsentValueWarning:
        where = part.native() if location is None else location
        return cls(field=field, value=value, suggestion=suggestion, negated=negated, location=where, part=part,
                   message=_absent_message(field=field, value=value, suggestion=suggestion, negated=negated,
                                           location=where))

    def at(self, location: str) -> AbsentValueWarning:
        """This warning placed at ``location``."""
        assert self.part is not None
        return AbsentValueWarning.of(field=self.field, value=self.value, suggestion=self.suggestion,
                                     negated=self.negated, part=self.part, location=location)

    def human_message(self) -> str:
        return self.message


def _absent_message(*, field: str, value: str, suggestion: Optional[str], negated: bool, location: str) -> str:
    then = (f"the condition excluding {value!r} (at {location}) excludes nothing" if negated
            else f"its comparison with {value!r} (at {location}) matches no row")
    hint = f"; did you mean {suggestion!r}?" if suggestion is not None else ""
    return _single_line(f"{field} has no value {value!r} as of its last sample, so {then}{hint}")


class ChangedReferenceWarning(SlayerWarning):
    """A dataset-first ``reference`` now reaches its anchor by ``path``, where it once read the population's direct
    relationship, which ``spelling`` still names."""

    kind: Literal["changed_reference"] = "changed_reference"
    reference: str
    path: str
    spelling: str
    message: str
    removal: str = "3.0"

    def human_message(self) -> str:
        return self.message


class ReturningReferenceWarning(SlayerWarning):
    """A query ``reference`` whose path crosses one relationship from ``from_dataset`` to ``to_dataset`` and straight
    back; ``spelling`` reads the ``from_dataset`` row it started from."""

    kind: Literal["returning_reference"] = "returning_reference"
    reference: str
    from_dataset: str
    to_dataset: str
    spelling: str
    message: str

    def human_message(self) -> str:
        return self.message


class ReadPathChangedWarning(SlayerWarning):
    """An aggregation's home reads ``reference`` along ``path`` through its source's dataset, where it once read it
    along ``former_path``."""

    kind: Literal["read_path_changed"] = "read_path_changed"
    reference: str
    path: str
    former_path: str
    message: str
    removal: str = "3.0"

    def human_message(self) -> str:
        return self.message


class RepeatedRowsWarning(SlayerWarning):
    """A duplicate-sensitive ``aggregation`` (at ``location``) over rows of alias ``alias`` that a join may have
    repeated: the join adding ``joined`` (its ``condition`` as written) may match one of its rows more than once;
    ``fix`` counts each row once."""

    kind: Literal["repeated_rows"] = "repeated_rows"
    aggregation: str
    location: str
    alias: str
    joined: str
    condition: str
    fix: str
    #: The native entry holding the aggregation, which a statement restates in its own terms.
    entry: Optional[QueryPart] = Field(default=None, exclude=True)

    def human_message(self) -> str:
        return repeated_rows_text(aggregation=self.aggregation, location=self.location, alias=self.alias,
                                  joined=self.joined, condition=self.condition, fix=self.fix)


def repeated_rows_text(*, aggregation: str, location: str, alias: str, joined: str, condition: str, fix: str) -> str:
    """The warning's sentence, which its refusal repeats."""
    return (f"{aggregation} ({location}) reads rows of alias {alias!r} that the join adding {joined!r} ({condition}) "
            f"may repeat, so it counts a row once per match. {fix}")


class TimeZoneUndeclaredWarning(SlayerWarning):
    """Under a query zone, ``dataset.field`` (reached by ``path``) has no source zone, so it is read as stored."""

    kind: Literal["time_zone_undeclared"] = "time_zone_undeclared"
    dataset: str
    field: str
    path: List[str] = Field(default_factory=list)
    time_zone: str

    def human_message(self) -> str:
        via = f" (via {'.'.join(self.path)})" if self.path else ""
        return (
            f"{self.dataset}.{self.field}{via} has no source time zone, so it is read as stored, not converted to "
            f"{self.time_zone}. Declare the field's time_zone (an IANA name, or 'civil' for zone-free time), or the "
            f"datasource's time_zone."
        )


class OntologyMismatchWarning(SlayerWarning):
    """Mapping ``mapping`` of ontology ``ontology`` disagrees with the semantic model of ``data_source``: an
    ``identifier`` against a dataset's keys, or a ``multiplicity`` against a relationship's cardinality."""

    kind: Literal["ontology_mismatch"] = "ontology_mismatch"
    check: Literal["identifier", "multiplicity"]
    data_source: str
    mapping: str
    ontology: str
    concept: Optional[str] = None
    dataset: Optional[str] = None
    fields: List[str] = Field(default_factory=list)
    relationship: Optional[str] = None
    suggestion: Optional[str] = None
    message: str

    def human_message(self) -> str:
        return _single_line(self.message)


class RuleNotEvaluatedWarning(SlayerWarning):
    """A ``derived_by`` ``entry`` of ``member`` (``Concept`` or ``Concept.relationship``) that SLayer does not evaluate,
    or a member a ``mapping`` leaves unreadable, with its ``reason``."""

    kind: Literal["not_evaluated"] = "not_evaluated"
    ontology: str
    member: str
    reason: str
    entry: Optional[str] = None
    detail: Optional[str] = None
    data_source: Optional[str] = None
    mapping: Optional[str] = None
    message: str

    def human_message(self) -> str:
        return _single_line(self.message)


# Discriminated union, not the bare base: a ``List[SlayerWarning]`` would validate
# down to the base type and drop subclass fields. Keyed on ``kind``, each round-trips.
AnySlayerWarning = Annotated[
    Union[
        NormalizationWarning,
        BroadcastGrainWarningPayload,
        AssociatedWarningPayload,
        UnrelatedDatasetWarningPayload,
        DegenerateReaggregationWarningPayload,
        SemiJoinPushedWarningPayload,
        ResponseTruncationWarning,
        StatementTimeoutSkippedWarning,
        WholePeriodsNonNestingWarningPayload,
        UnloadableDocumentWarning,
        ExtensionFieldInlinedWarning,
        NarrowedAccessWarning,
        LibraryNameShadowWarning,
        BrokenDependentWarning,
        WholeListWarning,
        VariableInStringWarning,
        UntypedFieldsWarning,
        DeprecatedInputWarning,
        DeprecatedSpellingWarning,
        ReadAsWarning,
        IgnoredArgumentWarning,
        NameCollisionWarning,
        GraphQLNameWarning,
        BuiltinAggregationCaseWarning,
        RestatedKeyWarning,
        SpineRelationshipDroppedWarning,
        UnknownStoredKeyWarning,
        DateOnlyMidnightWarning,
        AbsentValueWarning,
        ChangedReferenceWarning,
        ReturningReferenceWarning,
        ReadPathChangedWarning,
        RepeatedRowsWarning,
        StoredUpgradeNeededWarning,
        IgnoredStoredEntityWarning,
        TimeZoneUndeclaredWarning,
        OntologyMismatchWarning,
        RuleNotEvaluatedWarning,
    ],
    Field(discriminator="kind"),
]


class SlayerNormalizationWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``NormalizationWarning`` payload — one wording on both channels."""

    def __init__(self, payload: NormalizationWarning) -> None:
        super().__init__(payload)  # arg mirrors param; __str__ is the one wording (pytest-xdist degrades to str() for the unserializable payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerUnrelatedDatasetWarning(UserWarning):
    """Carrier ``UserWarning`` for an ``UnrelatedDatasetWarningPayload`` — one wording on both channels."""

    def __init__(self, payload: UnrelatedDatasetWarningPayload) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerWholePeriodsWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``WholePeriodsNonNestingWarningPayload`` — one wording on both channels."""

    def __init__(self, payload: WholePeriodsNonNestingWarningPayload) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerUnloadableDocumentWarning(UserWarning):
    """Carrier ``UserWarning`` for an ``UnloadableDocumentWarning`` payload — one wording on both channels."""

    def __init__(self, payload: UnloadableDocumentWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerStoredUpgradeNeededWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``StoredUpgradeNeededWarning`` payload — one wording on both channels."""

    def __init__(self, payload: StoredUpgradeNeededWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerIgnoredStoredEntityWarning(UserWarning):
    """Carrier ``UserWarning`` for an ``IgnoredStoredEntityWarning`` payload — one wording on both channels."""

    def __init__(self, payload: IgnoredStoredEntityWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerExtensionFieldInlinedWarning(UserWarning):
    """Carrier ``UserWarning`` for an ``ExtensionFieldInlinedWarning`` payload — one wording on both channels."""

    def __init__(self, payload: ExtensionFieldInlinedWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerNarrowedAccessWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``NarrowedAccessWarning`` payload — one wording on both channels."""

    def __init__(self, payload: NarrowedAccessWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerStatementTimeoutSkippedWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``StatementTimeoutSkippedWarning`` payload — one wording on both channels."""

    def __init__(self, payload: StatementTimeoutSkippedWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerLibraryNameShadowWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``LibraryNameShadowWarning`` payload — one wording on both channels."""

    def __init__(self, payload: LibraryNameShadowWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerBrokenDependentWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``BrokenDependentWarning`` payload — one wording on both channels."""

    def __init__(self, payload: BrokenDependentWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerVariableInStringWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``VariableInStringWarning`` payload — one wording on both channels."""

    def __init__(self, payload: VariableInStringWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerReadAsWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``ReadAsWarning`` payload — one wording on both channels."""

    def __init__(self, payload: ReadAsWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerWholeListWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``WholeListWarning`` payload — one wording on both channels."""

    def __init__(self, payload: WholeListWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerNameCollisionWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``NameCollisionWarning`` payload — one wording on both channels."""

    def __init__(self, payload: NameCollisionWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerSpineRelationshipDroppedWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``SpineRelationshipDroppedWarning`` payload — one wording on both channels."""

    def __init__(self, payload: SpineRelationshipDroppedWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerUnknownStoredKeyWarning(UserWarning):
    """Carrier ``UserWarning`` for an ``UnknownStoredKeyWarning`` payload — one wording on both channels."""

    def __init__(self, payload: UnknownStoredKeyWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerDateOnlyMidnightWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``DateOnlyMidnightWarning`` payload — one wording on both channels."""

    def __init__(self, payload: DateOnlyMidnightWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerAbsentValueWarning(UserWarning):
    """Carrier ``UserWarning`` for an ``AbsentValueWarning`` payload — one wording on both channels."""

    def __init__(self, payload: AbsentValueWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerTimeZoneUndeclaredWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``TimeZoneUndeclaredWarning`` payload — one wording on both channels."""

    def __init__(self, payload: TimeZoneUndeclaredWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerOntologyMismatchWarning(UserWarning):
    """Carrier ``UserWarning`` for an ``OntologyMismatchWarning`` or ``RuleNotEvaluatedWarning`` payload — one wording
    on both channels."""

    def __init__(self, payload: OntologyMismatchWarning | RuleNotEvaluatedWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerGraphQLNameWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``GraphQLNameWarning`` payload — one wording on both channels."""

    def __init__(self, payload: GraphQLNameWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerRestatedKeyWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``RestatedKeyWarning`` payload — one wording on both channels."""

    def __init__(self, payload: RestatedKeyWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerBuiltinAggregationCaseWarning(UserWarning):
    """Carrier ``UserWarning`` for a ``BuiltinAggregationCaseWarning`` payload — one wording on both channels."""

    def __init__(self, payload: BuiltinAggregationCaseWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class SlayerUnreadConnectionFieldWarning(UserWarning):
    """A saved datasource sets a connection field its type does not read."""


class SlayerUnaddressableRelationshipWarning(UserWarning):
    """Parallel relationships between two datasets include an unnamed one."""


class SlayerCompositeDatasetWarning(UserWarning):
    """A composite dataset resolves with an advisory."""


_RENAMED_CLASSES = {
    "ExtensionColumnInlinedWarning": "ExtensionFieldInlinedWarning",
    "SlayerExtensionColumnInlinedWarning": "SlayerExtensionFieldInlinedWarning",
    "SpineJoinDroppedWarning": "SpineRelationshipDroppedWarning",
    "SlayerSpineJoinDroppedWarning": "SlayerSpineRelationshipDroppedWarning",
}

if TYPE_CHECKING:
    @deprecated("ExtensionColumnInlinedWarning is deprecated; use ExtensionFieldInlinedWarning", category=None)
    class ExtensionColumnInlinedWarning(ExtensionFieldInlinedWarning): ...

    @deprecated("SlayerExtensionColumnInlinedWarning is deprecated; use SlayerExtensionFieldInlinedWarning",
                category=None)
    class SlayerExtensionColumnInlinedWarning(SlayerExtensionFieldInlinedWarning): ...

    @deprecated("SpineJoinDroppedWarning is deprecated; use SpineRelationshipDroppedWarning", category=None)
    class SpineJoinDroppedWarning(SpineRelationshipDroppedWarning): ...

    @deprecated("SlayerSpineJoinDroppedWarning is deprecated; use SlayerSpineRelationshipDroppedWarning",
                category=None)
    class SlayerSpineJoinDroppedWarning(SlayerSpineRelationshipDroppedWarning): ...


def __getattr__(name: str) -> Any:
    return vocabulary.renamed_name(name, namespace=globals(), renames=_RENAMED_CLASSES)
