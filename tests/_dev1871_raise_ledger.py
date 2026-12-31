"""Raise-site ledger.

One row per raise in the scanned modules; the parity test enforces that every
raise matches exactly one row with byte-identical literal message parts, so a
guard can relocate (module updated in lockstep) but its exception type and
message cannot drift unnoticed. ``…`` marks an interpolated segment (or a
keyword passed as a variable). A checker row's message is its
``_format_error_message`` rendering minus the ``ClassName: `` prefix.

Columns: module (slayer-root-relative) · function anchor · exception type ·
collapsed message · category (bind | checker | compiler | internal | control) ·
family · user-facing · final owner · sites (raises sharing the row) · deferral.
"""

from __future__ import annotations

from typing import Literal, Tuple

from pydantic import BaseModel, ConfigDict

Category = Literal["bind", "checker", "compiler", "internal", "control"]
Owner = Literal["bind", "checker", "compiler"]


class LedgerRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    module: str
    function: str
    exc: str
    message: str
    category: Category
    family: str
    user: bool
    owner: Owner
    sites: int = 1
    deferral: bool = False


def _row(module, function, exc, message, category, family, user, owner,
         sites=1, deferral=False) -> LedgerRow:
    return LedgerRow(
        module=module, function=function, exc=exc, message=message,
        category=category, family=family, user=user, owner=owner,
        sites=sites, deferral=deferral,
    )


_SP = "engine/compile/stages.py"
_PL = "engine/compile/projection.py"
_EE = "engine/elaborate_env.py"  # the checker: guards relocate here from the compilers
_BI = "engine/bind_inputs.py"  # the query-level bind pass: the bind block left the compiler
_CI = "engine/compile/__init__.py"  # the compile entry API
_RS = "engine/compile/row_supply.py"  # an inferred stage's and a second-order operand's row supply
_WD = "core/window_duration.py"  # the checker's one window= raise path

AT = "\n  at "
SUGGEST = "\n  suggestion: "

ROWS: Tuple[LedgerRow, ...] = (
    _row(module="engine/compile/stages.py", function="_assert_attached_reads_planned", exc="RuntimeError",
         message="attached value … read at … has … edges, not one",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module="engine/compile/stages.py", function="_assert_attached_reads_planned", exc="RuntimeError",
         message="attached value … names no producer",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module="engine/compile/stages.py", function="_assert_attached_reads_planned", exc="RuntimeError",
         message="attached value … joins …, not its producer grain",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module="engine/compile/stages.py", function="_assert_attached_reads_planned", exc="RuntimeError",
         message="attached value … joins on …, unresolved in its reader",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module="engine/compile/stages.py", function="_assert_attached_reads_planned", exc="RuntimeError",
         message="attached value … has no answer slot in its producer",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module="engine/compile/regroup.py", function="template", exc="RuntimeError",
         message="attached value … has no registered producer",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_CI, function="compile_query", exc="RuntimeError",
         message="An unresolved time-point comparison reached compilation.",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_CI, function="compile_query", exc="ValueError",
         message="compile_query needs an environment produced by elaborate_query (its compile inputs are unset).",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_EE, function="check_temporal_axis", exc="TimeAxisError",
         message="The operand of …() is at a grain that does not contain the time axis '…', so it does not vary along it."
         + AT + "… …"
         + SUGGEST + "…",
         category="checker", family="time-axis", user=True, owner="checker"),
    _row(module=_WD, function="parse_window_duration", exc="WindowDurationError",
         message="Window duration must be a compact duration string like '90d', got …."
         + SUGGEST + "Use syntax like '1y2m3w5d6h7min8s', e.g. '90d' or '3m'.",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_WD, function="parse_window_duration", exc="WindowDurationError",
         message="Window duration cannot be empty.",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_WD, function="parse_window_duration", exc="WindowDurationError",
         message="Invalid window duration '…'."
         + SUGGEST + "Use syntax like '1y2m3w5d6h7min8s', e.g. '90d' or '3m'.",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_WD, function="parse_window_duration", exc="WindowDurationError",
         message="Window duration parts must be positive in '…'.",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_EE, function="check_windowed_time_dimension", exc="TimeAxisError",
         message="Windowed metric could not resolve its time dimension." + SUGGEST + "…",
         category="checker", family="time-axis", user=True, owner="checker"),
    _row(module=_EE, function="check_transform_inputs", exc="TransformInputError",
         message="The transform cannot consume a boolean-shaped predicate: its desugared arithmetic subtracts the shifted series, and subtraction over truth values is undefined."
         + AT + "transform …"
         + SUGGEST + "Shift the predicate itself with time_shift, or compare the shifted values instead.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_transform_inputs", exc="TransformInputError",
         message="The transform cannot consume the row-level (non-aggregate) leaf '…', which refines the query grain: it would inflate the base grain to one row per (bucket, …-value)."
         + AT + "transform …"
         + SUGGEST + "Aggregate the leaf — e.g. …(sum(…)) — project '…' as a query dimension, or compute it in an earlier stage of a multi-stage `source_queries` dataset.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_raw_rows_filter_metric_ref", exc="DistinctDimensionValuesError",
         message="distinct_dimension_values=False rejects metric references, but the filter contains one."
         + AT + "filter …"
         + SUGGEST + "…",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_raw_rows_order_metric_ref", exc="DistinctDimensionValuesError",
         message="distinct_dimension_values=False rejects metric references, but the order item contains one."
         + AT + "order item …"
         + SUGGEST + "…",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_raw_rows_order_metric_ref", exc="DistinctDimensionValuesError",
         message="distinct_dimension_values=False rejects metric references, but the order item resolves to a saved metric on …."
         + AT + "order item …"
         + SUGGEST + "…",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_raw_rows_order_metric_ref", exc="DistinctDimensionValuesError",
         message="distinct_dimension_values=False rejects metric references, but the order item resolves to a saved metric."
         + AT + "order item …"
         + SUGGEST + "…",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_time_dimension_field", exc="TimeDimensionFieldError",
         message="Field … has the time role (dimension.is_time) but no calendar type (…); a time dimension needs a Date"
         " or DateTime field."
         + AT + "time dimension …"
         + SUGGEST + "Define a Date field over … (e.g. an expression building the date) and bucket that.",
         category="checker", family="time-axis", user=True, owner="checker"),
    _row(module=_EE, function="check_time_dimension_field", exc="TimeDimensionFieldError",
         message="A time dimension must reference a temporal … (DATE / TIMESTAMP); got … type …."
         + AT + "time dimension …" + SUGGEST + "…",
         category="checker", family="time-axis", user=True, owner="checker"),
    _row(module=_EE, function="check_time_dimension_field", exc="TimeDimensionFieldError",
         message="Cannot re-bucket to '…': the … is already bucketed at '…', which does not nest into '…'."
         + AT + "time dimension …"
         + SUGGEST + "Request the same or a nesting-coarser granularity, or bucket the raw field instead.",
         category="checker", family="time-axis", user=True, owner="checker"),
    _row(module=_EE, function="check_spine_time_dimension", exc="TimeSpineError",
         message="Time dimension `…` reads time_spine.timestamp inside an expression; an expression is never an axis."
         + AT + "time dimension …" + SUGGEST + "…",
         category="checker", family="time-axis", user=True, owner="checker"),
    _row(module=_EE, function="check_row_expression_home", exc="UnsafeRelationshipInputError",
         message="The expression reads …, from …: no dataset determines every field it reads." + AT + "…"
         + SUGGEST + "Aggregate one operand to a grain the other's dataset determines, or group by each field as "
         "its own dimension.",
         category="checker", family="cross-model", user=True, owner="checker"),
    _row(module=_EE, function="check_raw_row_determined", exc="DistinctDimensionValuesError",
         message="distinct_dimension_values=False lists one row per row of …, but the … reads … across the fanning or "
         "unproven relationship hop to …, which would repeat rows of …." + AT + "… …" + SUGGEST + "…",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_entry_dependencies_analyzable", exc="UnanalyzableDependencyError",
         message="The … reads derived field …, whose definition no supported dialect can analyse for relationship "
         "dependencies; an unanalyzable dependency is unsafe." + AT + "… …"
         + SUGGEST + "Fix the field's SQL, or remove it from the ….",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="_require_temporal", exc="DateOperandTypeError",
         message="…() needs a DATE or TIMESTAMP operand; `…` is not one."
         + SUGGEST + "Pass a field declared DATE / TIMESTAMP (set DatasetField.datatype), min/max/first/last of one, "
         "a date function, now() / current_date(), or an ISO literal such as '2024-01-31' or "
         "'2024-01-31 10:00:00'.",
         category="checker", family="date-operand", user=True, owner="checker"),
    _row(module=_EE, function="_require_temporal", exc="DateOperandTypeError",
         message="…() needs a DATE or TIMESTAMP operand; `…` is not one: its branches return both … and …."
         + SUGGEST + "CAST every non-temporal branch to DATE or TIMESTAMP.",
         category="checker", family="date-operand", user=True, owner="checker"),
    _row(module=_EE, function="_check_date_call", exc="DateOperandTypeError",
         message="date_add() count `…` is not numeric."
         + SUGGEST + "Pass an integer, or a numeric field or expression (it is truncated toward zero).",
         category="checker", family="date-operand", user=True, owner="checker"),
    _row(module=_EE, function="check_conditional_branches", exc="ScalarOperandTypeError",
         message="… `…` returns both … and …; its branches must share one type."
         + SUGGEST + "CAST one branch so both are … (or both …).",
         category="checker", family="mixed-type-coercion", user=True, owner="checker"),
    _row(module=_EE, function="check_result_names_case", exc="NameCollisionError",
         message="Result names … differ only in case; names match in any case, so they collide."
         + SUGGEST + "Rename one of them.",
         category="checker", family="names", user=True, owner="checker"),
    _row(module=_EE, function="check_whole_periods_axis", exc="TimeAxisError",
         message="whole_periods_only completes time-dimension periods, but the query groups by an integer extraction "
         "and has no time dimension." + SUGGEST + "Group by the time bucket ….",
         category="checker", family="time-axis", user=True, owner="checker"),
    _row(module=_EE, function="check_extraction_literal", exc="DateOperandTypeError",
         message="'…' is a date, but `…` is an integer extraction, never equal to a date."
         + SUGGEST + "Compare the time bucket instead: … … '…'.",
         category="checker", family="time-points", user=True, owner="checker"),
    _row(module=_EE, function="_number_literal", exc="ScalarOperandTypeError",
         message="'…' is not a number, so it cannot meet the number `…`."
         + SUGGEST + "Compare with a number (e.g. 100), or compare text with text.",
         category="checker", family="mixed-type-coercion", user=True, owner="checker"),
    _row(module=_EE, function="_raise_numeric_text", exc="ScalarOperandTypeError",
         message="…() reads numbers, but `…` is TEXT."
         + SUGGEST + "Convert numbers stored as text: …(TRY_CAST(… AS DOUBLE)).",
         category="checker", family="mixed-type-coercion", user=True, owner="checker"),
    _row(module=_EE, function="_text_concat_args", exc="ScalarOperandTypeError",
         message="Text concatenation has no portable spelling for the BOOLEAN `…`."
         + SUGGEST + "Spell it explicitly: CASE WHEN … THEN 'true' ELSE 'false' END.",
         category="checker", family="mixed-type-coercion", user=True, owner="checker"),
    _row(module=_EE, function="_raise_not_a_time_point", exc="TimeLiteralError",
         message="'…' is not a time point."
         + AT + "comparison with `…`"
         + SUGGEST + "Write ….",
         category="checker", family="time-literal", user=True, owner="checker"),
    _row(module=_EE, function="_raise_sub_day", exc="TimeLiteralError",
         message="`…` has day resolution (DATE), so the sub-day time point '…' cannot bound it."
         + SUGGEST + "Use a day-or-coarser time point, or compare a TIMESTAMP field.",
         category="checker", family="time-literal", user=True, owner="checker"),
    _row(module=_EE, function="_non_temporal_comparison", exc="DateOperandTypeError",
         message="'…' is a time point, but `…` is not a DATE or TIMESTAMP operand."
         + SUGGEST + "Declare the field's type as DATE or TIMESTAMP (set DatasetField.datatype), "
         "or compare it with a plain value.",
         category="checker", family="date-operand", user=True, owner="checker"),
    _row(module=_EE, function="check_time_transforms_resolved", exc="TimeAxisError",
         message="The … requires an unambiguous time dimension."
         + AT + "… …" + SUGGEST + "…",
         category="checker", family="time-axis", user=True, owner="checker"),
    _row(module=_EE, function="check_partition_key_resolves", exc="PartitionKeyError",
         message="The partition_by field '…' is ambiguous — it is a time dimension at multiple granularities."
         + AT + "…"
         + SUGGEST + "Partition by a single query dimension instead.",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_EE, function="check_partition_key_resolves", exc="PartitionKeyError",
         message="The partition_by bucket '…' is not one of the query's time dimensions."
         + AT + "…"
         + SUGGEST + "Add it to time_dimensions, or choose one of: ….",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_EE, function="check_partition_key_resolves", exc="PartitionKeyError",
         message="The partition_by … '…' is not a query dimension."
         + AT + "…"
         + SUGGEST + "…",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_EE, function="check_transform_partition_keys_in_operand_grain", exc="PartitionKeyError",
         message="The partition_by field '…' is not determined by the transform's operand grain (…); a rank-family transform partitions its operand's cells."
         + AT + "transform …"
         + SUGGEST + "Add it to the inner aggregate's partition_by=, or partition by one of: ….",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_SP, function="_assert_attach_covers_producer_grain", exc="ValueError",
         message="Regroup attach join keys do not match the producer's grouping grain; the join must cover the complete grain or it changes cardinality.",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_SP, function="_assert_in_place_transform_grains", exc="ValueError",
         message="Transform … would evaluate over rows at …, not its operand grain ….",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_EE, function="check_partition_key_analysable", exc="PartitionKeyError",
         message="The partition_by field '…' has a definition whose relationship paths cannot be analysed, so its attributability from the aggregate's home is unknown."
         + AT + "…"
         + SUGGEST + "Partition by a field whose definition references other fields by name.",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_EE, function="check_cross_dataset_inputs_safe", exc="UnsafeRelationshipInputError",
         message="The cross-dataset aggregate reads an input across an unproven relationship hop to … from …."
         + AT + "metric …"
         + SUGGEST + "…",
         category="checker", family="cross-model", user=True, owner="checker"),
    _row(module=_EE, function="check_cross_dataset_inputs_safe", exc="UnsafeRelationshipInputError",
         message="The cross-dataset aggregate ranks/reads by …, which is not attributable from … (…)."
         + AT + "metric …"
         + SUGGEST + "…",
         category="checker", family="cross-model", user=True, owner="checker"),
    # An input whose derived-field definition cannot be analysed is unsafe, not empty.
    _row(module=_EE, function="check_input_dependencies_analyzable", exc="UnanalyzableDependencyError",
         message="The aggregate names derived field …, whose definition no supported dialect can analyse for relationship dependencies; an unanalyzable dependency is unsafe."
         + AT + "metric …"
         + SUGGEST + "Fix the field's SQL, or remove it from the aggregate.",
         category="checker", family="cross-model", user=True, owner="checker"),
    # Its unnameable arm: the closure is unanalysable but no single field can be named.
    _row(module=_EE, function="check_input_dependencies_analyzable", exc="UnanalyzableDependencyError",
         message="The aggregate has an input dependency whose definition no supported dialect can analyse for relationship dependencies; an unanalyzable dependency is unsafe."
         + AT + "metric …"
         + SUGGEST + "Fix the input's SQL, or remove it from the aggregate.",
         category="checker", family="cross-model", user=True, owner="checker"),
    _row(module=_EE, function="check_inputs_trusted", exc="UnsafeRelationshipInputError",
         message="The aggregate reads an input across the untrusted relationship … → …: with repeated … rows it would "
         "read one of several matching values."
         + AT + "metric …"
         + SUGGEST + "Mark the relationship … → … trusted, or record its key as an enforced key of …; or omit "
         "to_many_handling to read one matching value per … row.",
         category="checker", family="cross-model", user=True, owner="checker"),
    _row(module=_EE, function="check_local_producer_inputs_safe", exc="UnsafeRelationshipInputError",
         message="The aggregate ranks/reads by …, which crosses an unproven relationship hop to … from …."
         + AT + "metric …"
         + SUGGEST + "…",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_EE, function="check_local_producer_inputs_safe", exc="UnsafeRelationshipInputError",
         message="The aggregate reads an input across an unproven relationship hop to … from …."
         + AT + "metric …"
         + SUGGEST + "…",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_EE, function="check_local_producer_inputs_safe", exc="UnsafeRelationshipInputError",
         message="The aggregate reads its source across an unproven or fanning relationship hop to … from …: a field of … cannot be aggregated across a to-many target."
         + AT + "metric …"
         + SUGGEST + "Aggregate the target field directly (<aggregation>(….<field>)), or declare a to-one cardinality or a covering unique key if the hop is to-one.",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_SP, function="_forward_hops", exc="_PushBlocked",
         message="unreachable from the aggregate's root (no relationship edge from … to …)",
         category="control", family="positions", user=False, owner="compiler"),
    _row(module=_SP, function="_reverse_hops", exc="_PushBlocked",
         message="unreachable from the aggregate's root (relationship path … does not resolve from …)",
         category="control", family="positions", user=False, owner="compiler"),
    _row(module=_SP, function="_resolve_ref_anchor", exc="_PushBlocked", message="",
         category="control", family="positions", user=False, owner="compiler"),
    _row(module=_SP, function="_ref_sql_dependency_paths", exc="_PushBlocked",
         message="unanalyzable definition fragment on ….… — cannot determine the semi-join hops it crosses",
         category="control", family="positions", user=False, owner="compiler"),
    _row(module=_EE, function="check_cross_dataset_source_resolves", exc="UnsafeRelationshipInputError",
         message="Cross-dataset aggregate source path … does not resolve to a dataset from ….",
         category="checker", family="cross-model", user=True, owner="checker"),
    _row(module=_EE, function="check_partition_keys_attributable", exc="PartitionKeyError",
         message="The aggregate declares partition_by=…, which …; outside association every explicit partition key must be attributable from …."
         + AT + "metric …"
         + SUGGEST + "Omit to_many_handling (or set 'associate') to compute at that grain over the distinct … rows, or declare relationship cardinality or a covering unique key on the target.",
         category="checker", family="cross-model", user=True, owner="checker"),
    _row(module=_EE, function="check_dims_attributable", exc="AssociationError",
         message="The aggregate has unattributable dimension(s) … (…), and to_many_handling='error' forbids associating them."
         + AT + "metric …"
         + SUGGEST + "Omit to_many_handling (or set 'associate') to associate them, declare relationship cardinality or a covering unique key on the target, or remove the dimension.",
         category="checker", family="association", user=True, owner="checker"),
    _row(module=_EE, function="check_windowed_time_axis_attributable", exc="TimeAxisError",
         message="The windowed aggregate has no active time dimension."
         + AT + "metric …"
         + SUGGEST + "Add a single time_dimensions entry.",
         category="checker", family="cross-model", user=True, owner="checker"),
    _row(module=_EE, function="check_windowed_time_axis_attributable", exc="TimeAxisError",
         message="The windowed aggregate needs the query's active time dimension ('…') attributable from …, but it crosses a fanning relationship."
         + AT + "metric …"
         + SUGGEST + "Omit to_many_handling (or set 'associate') to count each home row once per bucket, "
         "or declare relationship cardinality or a covering unique key on the target.",
         category="checker", family="cross-model", user=True, owner="checker"),
    _row(module=_EE, function="check_parameter_determined", exc="ParameterGrainError",
         message="Parameter … is not determined by the operand grain (…); the aggregation reads one value per cell of that grain."
         + AT + "metric …"
         + SUGGEST + "Aggregate the parameter to that grain, or add its determining keys to the operand's partition_by=.",
         category="checker", family="parameter", user=True, owner="checker"),
    # A filter conjunct whose dependency closure cannot be analysed.
    _row(module=_EE, function="check_filter_dependencies_analyzable", exc="UnanalyzableDependencyError",
         message="The filter names derived field …, whose definition no supported dialect can analyse for relationship dependencies; an unanalyzable dependency is unsafe."
         + AT + "filter …"
         + SUGGEST + "Fix the field's SQL, or remove the filter.",
         category="checker", family="filters", user=True, owner="checker"),
    # Its unnameable arm: the closure is unanalysable but no single field can be named.
    _row(module=_EE, function="check_filter_dependencies_analyzable", exc="UnanalyzableDependencyError",
         message="The filter has a dependency whose definition no supported dialect can analyse for relationship dependencies; an unanalyzable dependency is unsafe."
         + AT + "filter …"
         + SUGGEST + "Fix the referenced field's SQL, or remove the filter.",
         category="checker", family="filters", user=True, owner="checker"),
    _row(module=_EE, function="check_ranking_key_determined", exc="UnsafeRelationshipInputError",
         message="The ranking key … is not determined by …; each ranked row needs one key value."
         + AT + "aggregation …"
         + SUGGEST + "Rank by a field of the ranked dataset, or by an aggregate grained within it.",
         category="checker", family="ranking-key", user=True, owner="checker"),
    _row(module=_EE, function="check_reaggregation_filter_determined", exc="AggregationFilterError",
         message="FILTER (WHERE …) reads …, which the operand grain (…) does not determine; "
         "the outer aggregation filters the operand's cells."
         + AT + "metric …"
         + SUGGEST + "Add its determining keys to the operand's partition_by=, or filter the query's rows instead.",
         category="checker", family="reaggregation", user=True, owner="checker"),
    _row(module=_EE, function="check_reaggregation_dims_attributable", exc="ReaggregationError",
         message="The re-aggregation cannot attribute dimension(s) … to the operand dataset under to_many_handling='error'."
         + AT + "metric …"
         + SUGGEST + "Add them to the inner partition_by= so the operand is grained by them, or omit to_many_handling to associate them.",
         category="checker", family="reaggregation", user=True, owner="checker"),
    _row(module=_EE, function="check_reaggregation_outer_keys_determined", exc="PartitionKeyError",
         message="The re-aggregation's explicit outer partition_by key(s) … are not determined by its operand grain (…)."
         + AT + "metric …"
         + SUGGEST + "Add them to the inner partition_by= so the operand is grained by them, or omit to_many_handling (or set 'associate').",
         category="checker", family="reaggregation", user=True, owner="checker"),
    _row(module=_SP, function="_assert_total_routing", exc="ValueError",
         message="Aggregate … in a … received no routing disposition (inline, producer substitution, or explicit rejection) — the planner cannot compile this shape.",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_SP, function="_assert_inline_aggregates_determined", exc="ValueError",
         message="Aggregate … is computed inline by a producer at a grain its own does not determine — a routing gap the planner cannot compile.",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_RS, function="cells", exc="PopulationInferenceError", message="",
         category="compiler", family="population", user=True, owner="compiler"),
    _row(module=_RS, function="_unit_plan", exc="NoRowSourceError", message="",
         category="compiler", family="population", user=True, owner="compiler"),
    _row(module=_RS, function="_supplied_base", exc="ValueError", message="an inferred stage with metrics names no dataset",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_EE, function="check_raw_rows_no_aggregate_slots", exc="DistinctDimensionValuesError",
         message="distinct_dimension_values=False rejects metric references, but this query references the aggregation … in its filters or order."
         + SUGGEST + "…",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_order_target_has_slot", exc="PositionTypingError",
         message="ORDER BY expression is not supported: … has no materialisable slot."
         + SUGGEST + "Order by an aggregate, a transform, a composite arithmetic / scalar expression, a dimension, or declare the expression as a metric and order by its name.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_opaque_grouping_dim", exc="DimensionTypeError",
         message="The field cannot be used as a dimension: its type does not support the GROUP BY / DISTINCT this query requires."
         + AT + "dimension …"
         + SUGGEST + 'Define a derived field that extracts a comparable value instead, e.g. sql="payload->>\'status\'" with type TEXT.',
         category="checker", family="regroup-roots", user=True, owner="checker"),
    _row(module=_EE, function="check_partition_rows_keyed", exc="PartitionKeyWithoutPrimaryKeyError",
         message="… names the rows of …, which declares no primary key."
         + AT + "…"
         + SUGGEST + "Declare `primary_key` on the fields that identify a row of …, or name those fields.",
         category="checker", family="local-partitioned", user=True, owner="checker"),
    _row(module=_EE, function="check_raw_rows_dataset_dimension", exc="DistinctDimensionValuesError",
         message="distinct_dimension_values=False lists rows ungrouped, but the dimension … groups by the rows of …."
         + AT + "dimension …"
         + SUGGEST + "Name the fields to list, or set distinct_dimension_values=True (the default) to group.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_result_has_a_column", exc="NoResultColumnError",
         message="The result would hold no column: every dimension is a dataset dimension and there is no metric."
         + SUGGEST + "Add a dimension or a metric.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_computed_dim_name_collision", exc="NameCollisionError",
         message="The computed dimension name collides with a query metric of the same name."
         + AT + "dimension …"
         + SUGGEST + "Choose a different name.",
         category="checker", family="names", user=True, owner="checker"),
    _row(module=_EE, function="check_computed_dimension", exc="ComputedDimensionError",
         message="The transform '…' inside the computed dimension must take an aggregate input — a transform acts on aggregates, e.g. …(sum(orders.amount, partition_by=orders.city))."
         + AT + "…",
         category="checker", family="regroup-roots", user=True, owner="checker"),
    _row(module=_EE, function="check_computed_dimension", exc="ComputedDimensionError",
         message="The aggregate '…(…)' inside the transform in the computed dimension must declare partition_by= explicitly: the ungrained default (the query's own dimensions) would include the dimension being defined."
         + AT + "…",
         category="checker", family="regroup-roots", user=True, owner="checker"),
    _row(module=_EE, function="check_computed_dimension", exc="DistinctDimensionValuesError",
         message="The computed dimension references an aggregate, so it cannot be used with distinct_dimension_values=False (raw rows)."
         + AT + "…"
         + SUGGEST + "Remove the flag (the default aggregates) or drop the aggregate from the dimension.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_computed_dimension", exc="ComputedDimensionError",
         message="The aggregate inside the computed dimension must declare the grain it aggregates over with partition_by=, e.g. 'CASE WHEN sum(orders.amount, partition_by=orders.city) > 5000 THEN 1 ELSE 0 END'. Without partition_by the group key is a function of the query's own dimensions and adds no grouping."
         + AT + "…",
         category="checker", family="regroup-roots", user=True, owner="checker"),
    # Two sites: under a transform, and in the entry's own expression.
    _row(module=_EE, function="check_computed_dimension", exc="ComputedDimensionError",
         message="The metric … aggregates with no partition_by=, so in a dimension it would aggregate over the query's own dimensions and add no grouping."
         + AT + "…"
         + SUGGEST + "…",
         category="checker", family="regroup-roots", user=True, owner="checker", sites=2),
    # Under a transform in raw rows: the transform arm's type, the raw-row fix.
    _row(module=_EE, function="check_computed_dimension", exc="ComputedDimensionError",
         message="The computed dimension references the metric …, an aggregate, so it cannot be used with distinct_dimension_values=False (raw rows)."
         + AT + "…"
         + SUGGEST + "Either remove the metric reference, or set distinct_dimension_values=True (the default) to keep the auto-aggregating behaviour.",
         category="checker", family="regroup-roots", user=True, owner="checker"),
    _row(module=_EE, function="check_computed_dimension", exc="DistinctDimensionValuesError",
         message="The computed dimension references the metric …, an aggregate, so it cannot be used with distinct_dimension_values=False (raw rows)."
         + AT + "…"
         + SUGGEST + "Either remove the metric reference, or set distinct_dimension_values=True (the default) to keep the auto-aggregating behaviour.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_stage_flatten_collision", exc="NameCollisionError",
         message="Stage field name collision on …: two projected fields… flatten to the same downstream name."
         + SUGGEST + "Give one an explicit alias to disambiguate.",
         category="checker", family="names", user=True, owner="checker"),
    _row(module=_EE, function="check_metric_dedupe_collision", exc="NameCollisionError",
         message="Metrics … and … both derive the result key … but compute different values."
         + SUGGEST + "Rename one (set 'alias') to disambiguate.",
         category="checker", family="names", user=True, owner="checker"),
    _row(module=_EE, function="check_metric_dedupe_collision", exc="NameCollisionError",
         message="Metrics … and … merge into one result column … but declare different label/type."
         + SUGGEST + "Rename one (set 'alias') to disambiguate.",
         category="checker", family="names", user=True, owner="checker"),
    _row(module=_EE, function="check_derived_name_collision", exc="NameCollisionError",
         message="… and … both take the name …."
         + SUGGEST + "Give one an 'alias' to disambiguate.",
         category="checker", family="names", user=True, owner="checker"),
    _row(module=_EE, function="check_coerced_expression_reference", exc="NameCollisionError",
         message="… is listed by … with different datatypes, so its text names none of those columns."
         + SUGGEST + "Refer to the column by its alias.",
         category="checker", family="names", user=True, owner="checker"),

    _row(module=_EE, function="validate_dataset_filter", exc="DatasetFilterError",
         message="The dataset filter references metric …. Dataset filters can only reference row-level fields (WHERE)."
         + AT + "dataset filter …"
         + SUGGEST + "Use query-level filters for metric conditions.",
         category="checker", family="model-filters", user=True, owner="checker"),
    # Two sites: leaf-collision disambiguation and same-field multi-granularity.
    _row(module=_BI, function="_main_time_dimension", exc="AmbiguousReferenceError", message="",
         category="bind", family="time-axis", user=True, owner="bind", sites=2),
    _row(module=_BI, function="_main_time_dimension", exc="UnknownReferenceError", message="",
         category="bind", family="time-axis", user=True, owner="bind"),
    # Entries whose names read one another in a cycle.
    _row(module=_BI, function="visit", exc="MetricCycleError", message="",
         category="bind", family="names", user=True, owner="bind"),
    _row(module=_BI, function="bind_query_inputs", exc="GranularityCallError",
         message="Order key date_trunc('…', …) has no matching projected time dimension. Project date_trunc('…', …) in dimensions to order by its bucket.",
         category="bind", family="time-axis", user=True, owner="bind"),
    _row(module=_BI, function="_bind_inner_restriction", exc="AmbiguousRelationshipPathError", message="",
         category="bind", family="joins", user=True, owner="bind"),
    _row(module=_BI, function="_bind_inner_restriction", exc="UnresolvableDimensionRelationshipError", message="",
         category="bind", family="joins", user=True, owner="bind"),
    _row(module=_BI, function="_bind_inner_restriction", exc="QueryExtensionError",
         message="The … restricts the population, but no relationship path reaches … from it.",
         category="bind", family="joins", user=True, owner="bind"),
    _row(module=_BI, function="_assert_equivalent_tds_agree", exc="GranularityCallError",
         message="Conflicting time dimensions on … at … granularity: equivalent spellings must not differ in date range, name or label.",
         category="bind", family="time-axis", user=True, owner="bind"),
    _row(module=_BI, function='_check_filled_entries', exc='filled_dimension_error', message='',
         category='bind', family='local-partitioned', user=True, owner='bind'),
    _row(module=_BI, function='_check_filled_entries', exc='filled_raw_rows_error', message='',
         category='bind', family='local-partitioned', user=True, owner='bind'),
    _row(module=_BI, function='_fill_values', exc='filled_dimension_error', message='',
         category='bind', family='local-partitioned', user=True, owner='bind', sites=3),
    _row(module=_EE, function="type_position_conjunct", exc="PositionTypingError",
         message="This … expression is valid as neither a field nor a metric. Field typing failed: it references …, available only after aggregation. Metric typing failed: it references row-level …, not available at the query grain (not among the query dimensions)."
         + SUGGEST + "Split the top-level AND conjuncts so each resolves in one typing, or add the row-level reference to the query dimensions.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="type_position_conjunct", exc="PositionTypingError",
         message="This … expression references …, so it is not a field, and metric typing is unavailable because the query has no metric position (distinct_dimension_values=False).",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="type_filter_conjunct", exc="PositionTypingError",
         message="This filter expression is valid as neither a field, a metric, nor a field over its attached values. Field typing failed: it references …, available only after aggregation. Metric typing failed: …. Typing as a field over its attached values failed: …."
         + SUGGEST + "Read only fields the population reaches beside the aggregate, or split the top-level AND conjuncts so each resolves in one typing.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_metrics_at_query_grain", exc="PositionTypingError",
         message="'…' needs an aggregation inside an expression. This metric references row-level …, not available at the query grain (not among the query dimensions).\n  at metric …"
         + SUGGEST + "Wrap it in an aggregation (e.g., 'sum(…)', 'avg(…)'), or add it to the query dimensions. For COUNT(*), use 'count(<dataset>.*)'.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_metrics_at_query_grain", exc="PositionTypingError",
         message="This metric references row-level …, not available at the query grain (not among the query dimensions).\n  at metric …"
         + SUGGEST + "Add the row-level reference to the query dimensions, or aggregate it.",
         category="checker", family="positions", user=True, owner="checker"),
    _row(module=_EE, function="check_duplicate_metric_name", exc="DuplicateMetricNameError", message="",
         category="checker", family="names", user=True, owner="checker"),
    _row(module=_EE, function='check_dimension_call_known', exc='UnknownGranularityError',
         message="…\n  suggestion: For a time bucket write date_trunc('<unit>', expr); a custom aggregation used as a dimension must carry ``partition_by=``.",
         category="checker", family='granularities', user=True, owner="checker"),
    _row(module=_EE, function='check_granularity_known', exc='UnknownGranularityError',
         message='…',
         category="checker", family='granularities', user=True, owner="checker"),
    _row(module=_EE, function='check_spine_aggregation', exc='TimeSpineError',
         message="`…` aggregates over time_spine, which has no countable rows.\n  at …\n  suggestion: Aggregate a fact's own fields; group by time_spine.timestamp as a time dimension.",
         category="checker", family='time-spine', user=True, owner="checker"),
    _row(module=_EE, function='check_spine_clash', exc='TimeSpineError',
         message="A stored dataset is named 'time_spine', the built-in time spine's reserved name.\n  suggestion: Rename the stored dataset; the built-in time_spine cannot be shadowed.",
         category="checker", family='time-spine', user=True, owner="checker"),
    _row(module=_EE, function='check_spine_filter', exc='TimeSpineError',
         message="Filter `…` on time_spine.timestamp is not a lower or upper bound.\n  at …\n  suggestion: Filter the fact's own time field instead, or add it as a time dimension (time_dimensions) on that field.",
         category="checker", family='time-spine', user=True, owner="checker"),
    _row(module=_EE, function='check_spine_lower_bound', exc='TimeSpineError',
         message="A time_spine query needs a lower bound on time_spine.timestamp.\n  suggestion: Add a lower bound: a date_range on the spine time dimension, or a filter time_spine.timestamp >= '<time point>'.",
         category="checker", family='time-spine', user=True, owner="checker"),
    _row(module=_EE, function='check_spine_plain_use', exc='TimeSpineError',
         message='time_spine.timestamp in … `…` is not a bucketed time dimension.\n  at …\n  suggestion: …',
         category="checker", family='time-spine', user=True, owner="checker"),
    _row(module=_EE, function='check_spine_raw_rows', exc='TimeSpineError',
         message='A time_spine query cannot set distinct_dimension_values=false: the spine has no rows.\n  suggestion: …',
         category="checker", family='time-spine', user=True, owner="checker"),
    _row(module=_EE, function='check_unrelated_filter_sides', exc='UnrelatedDatasetError',
         message='The filter condition … reads … together with another dataset, but no relationship path reaches … from the population …: each condition must read one side alone.\n  suggestion: Split it into AND-ed conditions that each read one dataset.',
         category="checker", family='unrelated-datasets', user=True, owner="checker"),
    _row(module=_EE, function='check_reaggregation_in_one_group', exc='UnrelatedDatasetError',
         message='Metric … re-aggregates over the product …, which is computed only for an operand homed in one of its groups, with no partition_by= and no window= of its own.\n  suggestion: Re-aggregate one group\'s datasets without partition_by= or window=, or query that group alone.',
         category="checker", family='unrelated-datasets', user=True, owner="checker"),
    _row(module=_EE, function='check_unrelated_row_read', exc='UnrelatedDatasetError',
         message='… reads …, which no relationship path reaches from the population …: it meets … as a product, so it is read only through aggregates.\n  at …\n  suggestion: …',
         category="checker", family='unrelated-datasets', user=True, owner="checker"),
    _row(module=_PL, function="_slot_reads", exc="TypeError",
         message="_slot_reads has no case for …: classify the kind explicitly (slot-worthy, inlined composite, or never slottable).",
         category="internal", family="internal", user=False, owner="compiler"),
    _row(module=_SP, function='_forward_lateral', exc='_PushBlocked',
         message="a list child's hop back to its parent is its own row",
         category='control', family='positions', user=False, owner='compiler'),
    _row(module=_SP, function='_fill_cells', exc='misplaced_fill_key_error', message='',
         category='compiler', family='local-partitioned', user=True, owner='compiler', sites=2),
    _row(module=_EE, function='check_comparable_fill', exc='PartitionKeyError',
         message="…: its values are …, the member it fills is …; a fill set's values must compare with "
         "its member's." + SUGGEST + "Fill from a field of the member's type.",
         category='checker', family='local-partitioned', user=True, owner='checker'),
    _row(module=_EE, function='_check_native_lists', exc='ArrayAggUnsupportedError', message='',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_native_lists', exc='ListTypeError',
         message='… needs a database with native lists; … has none.'
         + SUGGEST + 'Run the query on ….',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_literal', exc='ListTypeError',
         message="The list literal … holds a NULL element; a list's elements are its non-NULL elements."
         + SUGGEST + 'Drop the NULL from the literal.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_literal', exc='ListTypeError',
         message='The list literal … mixes element types; every element must be of one type.'
         + SUGGEST + 'Write every element as text, or every element as a number.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_comparison', exc='ListTypeError',
         message='`…` is a list and cannot be compared with a scalar by ….',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_comparison', exc='ListTypeError',
         message='`…` is a list, which has no order: it cannot be compared with ….',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_comparable_sets', exc='ListTypeError',
         message='`…` and `…` hold … and … elements, which cannot be compared.'
         + SUGGEST + "Compare lists of one element type, or cast one list's elements (CAST(x AS …[])).",
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_known_elements', exc='ListTypeError',
         message='`…` holds opaque (Opaque) elements, which cannot be ….'
         + SUGGEST + "Declare the field's element_type.",
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_in', exc='ListTypeError',
         message='`…` is a list and cannot be IN a list of scalars.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_call', exc='ListTypeError',
         message='…() compares two lists; `…` is not a list.'
         + SUGGEST + 'Use contains(list, value) for one value, or contains(text, substring) on text.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_call', exc='ListTypeError',
         message='…([]): [] has no element type here.'
         + SUGGEST + 'Give the empty list a typed operand.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_call', exc='ListTypeError',
         message='`…` holds opaque (Opaque) elements, which …() cannot read.'
         + SUGGEST + "Declare the field's element_type.",
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_call', exc='ListTypeError',
         message='…() compares … elements with ….'
         + SUGGEST + 'Pass a … value.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_arguments', exc='ListTypeError',
         message='…() does not take the list `…`.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_aggregation', exc='ListTypeError',
         message='`…` is a list: an aggregation over a list is only count or count_distinct; …() cannot take it.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='_check_list_aggregation', exc='ListTypeError',
         message='…() cannot collect the opaque (Opaque) values of `…`.'
         + SUGGEST + 'Collect a field with a scalar type.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='check_list_dimension', exc='ListTypeError',
         message='Grouping by the list dimension … needs a database with native lists; … has none.'
         + SUGGEST + 'Run the query on ….',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function='check_list_order_key', exc='ListTypeError',
         message='Order key … is a list, which has no sort order.',
         category='checker', family='lists', user=True, owner='checker'),
    _row(module=_EE, function="check_row_window", exc="WindowFunctionError",
         message="The window `…` names no dataset, so no rows to run over: it reads no field, or only the time "
         "spine's." + SUGGEST + "Read a field of the dataset whose rows it numbers or aggregates, e.g. ORDER BY "
         "orders.id.",
         category="checker", family="windows", user=True, owner="checker"),
    _row(module=_EE, function="_check_window_operands", exc="WindowFunctionError",
         message="The window `…` reads `…` per cell, but it is neither aggregate-valued nor determined by the "
         "window's operand grain." + SUGGEST + "Add `…` as a dimension, or aggregate it.",
         category="checker", family="windows", user=True, owner="checker"),
    _row(module=_EE, function="check_keyless_window_anchor", exc="WindowFunctionError",
         message="The window `…` runs over the rows of …, which has no primary key, read from another dataset's "
         "rows: its values cannot be matched back to those rows." + SUGGEST + "Declare a primary key on …, or "
         "compute the window in an inner raw-row stage over … and read it from there.",
         category="checker", family="windows", user=True, owner="checker"),
    _row(module=_EE, function="_require_temporal", exc="DateOperandTypeError",
         message="…() does not take `…`: it is a time of day (Time), which only hour, minute and second read."
         + SUGGEST + "Read a part with date_part('hour' | 'minute' | 'second', x), or pass a DATE / TIMESTAMP value.",
         category="checker", family="time-of-day", user=True, owner="checker"),
    _row(module=_EE, function="_refuse_time_of_day", exc="ScalarOperandTypeError",
         message="`…` …: `…` is a time of day (Time)." + SUGGEST + "A time of day compares with another time of day "
         "(or a 'HH:MM:SS' string) and takes no arithmetic; read its parts with hour(), minute() and second().",
         category="checker", family="time-of-day", user=True, owner="checker"),
    _row(module=_EE, function="_time_literal", exc="TimeLiteralError",
         message="'…' is not a time of day." + AT + "comparison with `…`" + SUGGEST + "Write ….",
         category="checker", family="time-of-day", user=True, owner="checker"),
)
