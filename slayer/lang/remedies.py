"""A refusal of the native query a statement lowers to, placed and fixed in SLayer SQL terms."""

from __future__ import annotations

from collections.abc import Callable

from typing import Any, Optional, Tuple

from slayer.core.errors import (
    DistinctDimensionValuesError, QueryPart, QueryTypeError, Remedy, RemedyKind, RemedyReference, RepeatedRowsError,
    SlayerError, VariableError, remedies_text,
)
from slayer.core.syntax import DottedRef, Ref, canonical_metric_text, map_refs, parse_expr, statement_text
from slayer.core.warnings import (
    DICE_SLICE_HINT, AbsentValueWarning, BroadcastGrainWarningPayload, DegenerateReaggregationWarningPayload,
    RepeatedRowsWarning, SemiJoinPushedWarningPayload, WholeListWarning, stage_label,
)
from slayer.lang.lower import Conversion
from slayer.lang.native import WrittenPart
from slayer.lang.staged_joins import naked_aggregates

#: The relations a raw-row column the lowering added is read through.
_ADDED_RELATIONS = ("sql_stage_", "_rows")
_BUCKET = "a date_trunc('<unit>', <date>) item in GROUP BY"
_SPLIT = "split the condition into AND-ed conditions that each resolve in one typing"
_RAW_ROWS = "aggregate the statement with GROUP BY"


def _unnest(remedy: Remedy, element: str) -> str:
    return f"add CROSS JOIN UNNEST({_subject(remedy)}) AS {element} to FROM"


def _subject(remedy: Remedy) -> str:
    return remedy.reference(index=0, default="the field")


def _all(remedy: Remedy) -> str:
    return ", ".join(remedy.names) or "the field"


def _rest(remedy: Remedy) -> str:
    return ", ".join(remedy.names[1:]) or "(none)"


#: Each remedy as a statement's fix.
_SQL_REMEDIES: dict[RemedyKind, Callable[[Remedy], str]] = {
    RemedyKind.TIME_AXIS: lambda r: (f"Group by a time bucket, {_BUCKET}, or set main_time_dimension in WITH (…) to "
                                     f"choose among several."),
    RemedyKind.ONE_TIME_AXIS: lambda r: f"Group by one time bucket, {_BUCKET}.",
    RemedyKind.TIME_BUCKET: lambda r: (f"Group by the time bucket {_subject(r)}: an extraction is an integer, never a "
                                       f"time axis."),
    RemedyKind.PARTITION_FIELD: lambda r: f"Add {_subject(r)} to GROUP BY, or partition by one of: {_rest(r)}.",
    RemedyKind.PARTITION_KEY: lambda r: (f"Add {_subject(r)} to the select list and GROUP BY, or partition by one of: "
                                         f"{_rest(r)}."),
    RemedyKind.PARTITION_BUCKET: lambda r: (f"Group by the bucket {_subject(r)} as {_BUCKET}, or partition by one of: "
                                            f"{_rest(r)}."),
    RemedyKind.EVERY_VALUE: lambda r: ("To list every value as a row, group by the key WITH FILL [FROM (<query>)], or "
                                       "read FROM a dataset holding every value."),
    RemedyKind.SPLIT_OR_GROUP: lambda r: f"{_SPLIT.capitalize()}, or add {_all(r)} to GROUP BY.",
    RemedyKind.GROUP_OR_AGGREGATE: lambda r: f"Add {_all(r)} to GROUP BY, or aggregate it.",
    RemedyKind.WRAP_IN_AGGREGATE: lambda r: (f"Wrap it in an aggregate (e.g. SUM({_subject(r)}), AVG({_subject(r)})), "
                                             f"or add it to GROUP BY. To count rows, use COUNT(*)."),
    RemedyKind.REACHED_FIELDS: lambda r: f"Read only fields the FROM dataset reaches beside the aggregate, or {_SPLIT}.",
    RemedyKind.RAW_ROWS_NO_METRICS: lambda r: f"Either remove the aggregates, or {_RAW_ROWS}.",
    RemedyKind.RAW_ROWS_NO_REFERENCE: lambda r: f"Either remove the measure reference, or {_RAW_ROWS}.",
    RemedyKind.RAW_ROWS_DATASET: lambda r: f"Select the fields to list, or {_RAW_ROWS}.",
    RemedyKind.RAW_ROWS_FINER: lambda r: ("Read the finer dataset in FROM, declare the hop's cardinality or a covering "
                                          f"unique key, or {_RAW_ROWS}."),
    RemedyKind.SPINE_USE: lambda r: ("Read time_spine.timestamp only bucketed, as a date_trunc('<unit>', timestamp) item "
                                     "in GROUP BY, or in a lower or upper bound on it; for other date logic use the "
                                     "fact's own time field."),
    RemedyKind.SPINE_BUCKET: lambda r: ("Bucket time_spine.timestamp itself, as a date_trunc('<unit>', timestamp) item "
                                        "in GROUP BY, and compute other date logic from the fact's own field."),
    RemedyKind.SPINE_FILTER: lambda r: ("Filter the fact's own time field instead, or group by a date_trunc('<unit>', "
                                        "<date>) bucket of that field."),
    RemedyKind.SPINE_EXTEND: lambda r: ("Bucket its timestamp with date_trunc('<unit>', timestamp) in GROUP BY; add "
                                        "fields or relationships to the datasets instead."),
    RemedyKind.METRIC_CONDITION: lambda r: "Write a metric condition in the statement's HAVING.",
    RemedyKind.TRANSFORM_LEAF: lambda r: (f"Aggregate the leaf — e.g. {r.reference(index=0, default='op')}(SUM("
                                          f"{r.reference(index=1, default='<field>')})) — add "
                                          f"{r.reference(index=1, default='<field>')} to GROUP BY, or compute it in an "
                                          f"earlier CTE or subquery."),
    RemedyKind.NON_CELL_KEYS: lambda r: f"Or: {_subject(r)}.",
    RemedyKind.METRIC_AS_DIMENSION: lambda r: ("Select it outside GROUP BY; or, to group by its value, write its "
                                               "aggregate out with partition_by=."),
    RemedyKind.METRIC_IN_DIMENSION: lambda r: "Write its aggregate out with partition_by=.",
    RemedyKind.METRIC_ALIAS_IN_DIMENSION: lambda r: ("Add partition_by= to its aggregate in the select list, or write "
                                                     "the aggregate out in the grouping key with partition_by=."),
}

#: Each list remedy as a statement's fix, the list's elements read as the element alias given.
_SQL_LIST_REMEDIES: dict[RemedyKind, Callable[[Remedy, str], str]] = {
    RemedyKind.LIST_AGGREGATE: lambda r, e: (f"Aggregate its elements: {_unnest(r, e)}, then "
                                             f"{r.reference(index=1, default='op').upper()}({e})."),
    RemedyKind.LIST_ORDERED_COMPARISON: lambda r, e: (f"Compare whole lists with = or <>, or its elements: "
                                                      f"{_unnest(r, e)}, then compare {e}."),
    RemedyKind.LIST_MEMBERSHIP: lambda r, e: (f"Test membership with {r.reference(index=1, default='contains')}("
                                              f"{_subject(r)}, x), compare it with another list, or compare its "
                                              f"elements: {_unnest(r, e)}, then compare {e}."),
    RemedyKind.LIST_ELEMENT_COMPARISON: lambda r, e: f"Compare its elements: {_unnest(r, e)}, then compare {e}.",
    RemedyKind.LIST_IN: lambda r, e: (f"Use contains_any({_subject(r)}, [...]), compare whole lists with {_subject(r)} "
                                      f"IN ([...], [...]), or filter its elements: {_unnest(r, e)}, then filter {e} IN "
                                      f"(...)."),
    RemedyKind.LIST_ARGUMENT: lambda r, e: f"Pass its elements: {_unnest(r, e)}, then pass {e}; or use contains / length.",
    RemedyKind.LIST_ORDER_KEY: lambda r, e: (f"Order by a scalar field, by length({_subject(r)}), or by its elements: "
                                             f"{_unnest(r, e)}, then order by {e}."),
    RemedyKind.RAW_ROWS_LIST: lambda r, e: f"Read its elements as rows: {_unnest(r, e)}, then read {e}; or {_RAW_ROWS}.",
}

def _ungrained_key(remedy: Remedy) -> str:
    return (f"The metric {_subject(remedy)} aggregates with no partition_by=, so as a grouping key it would aggregate "
            f"over the statement's own grouping keys and add no grouping.")


#: A refusal's summary in a statement's terms, by the remedy it carries; ``None`` keeps the refusal's own.
_SQL_SUMMARIES: dict[RemedyKind, Callable[[Remedy], Optional[str]]] = {
    RemedyKind.RAW_ROWS_LIST: lambda r: (f"A row-level read of the elements of the list {_subject(r)} would repeat the "
                                         f"rows it is read beside."),
    RemedyKind.RAW_ROWS_NO_REFERENCE: lambda r: (f"The statement lists rows, so it cannot read the metric "
                                                 f"{_subject(r)}, an aggregate.") if r.references else None,
    RemedyKind.METRIC_AS_DIMENSION: _ungrained_key,
    RemedyKind.METRIC_IN_DIMENSION: _ungrained_key,
    RemedyKind.METRIC_ALIAS_IN_DIMENSION: _ungrained_key,
}


def remedy_sql(remedy: Remedy, *, element: str = "e") -> str:
    """``remedy`` as a statement's fix, a list's elements read as ``element``."""
    listed = _SQL_LIST_REMEDIES.get(remedy.kind)
    return listed(remedy, element) if listed is not None else _SQL_REMEDIES[remedy.kind](remedy)


def repeated_rows_in_sql(warning: RepeatedRowsWarning, conversion: Conversion) -> RepeatedRowsWarning:
    """``warning``, on a native query of ``conversion``, naming the aggregate as the statement writes it, its select
    item, and the statement's fix (lang/measures)."""
    entry = warning.entry
    if entry is None:
        return warning
    part = conversion.written_part(entry) or _named_part(entry, conversion)
    native = conversion.native_entry(entry) if part is not None and part.stage == entry.stage else None
    aggregation = _written_aggregate(warning.aggregation, part=part, entry=native) if part is not None \
        else warning.aggregation
    staged = part.staged if part is not None and part.aggregates \
        else _respelled(text=warning.aggregation, conversion=conversion) != warning.aggregation
    aggregation = _respelled(text=aggregation, conversion=conversion) or aggregation
    condition = _condition_written(warning, conversion=conversion)
    shown = part.text if part is not None else entry.name
    if conversion.strict:
        fix = (f"Define it as METRIC({aggregation}) AS <name> in a subquery on the relation it reads, and read it "
               f"with AGG(<name>): it then counts each row of that relation once.")
    elif staged:
        fix = f"Write AGG({aggregation}) to count each row of the relations it reads once."
    else:
        fix = (f"Move it into the subquery or CTE that joins, as AGG({aggregation}), to count each row of the "
               f"relations it reads once.")
    location = f"select item {shown!r}" if shown is not None else "the statement"
    return warning.model_copy(update={"aggregation": aggregation, "location": location, "fix": fix,
                                      "condition": condition})


def _condition_written(warning: RepeatedRowsWarning, *, conversion: Conversion) -> str:
    """``warning``'s join condition, its ``ON`` expression naming each column as the statement wrote it."""
    condition = warning.condition
    if not warning.on or not condition.endswith(warning.on):
        return condition
    return condition[:-len(warning.on)] + (_respelled(text=warning.on, conversion=conversion) or warning.on)


def _named_part(entry: QueryPart, conversion: Conversion) -> Optional[WrittenPart]:
    """The statement's select item a stage's entry is returned as: the one of its name."""
    found = [p for p in conversion.parts if p.stage is None and entry.name is not None and p.native == entry.name
             and p.kind != "filters"]
    return found[0] if len(found) == 1 else None


_STATEMENT = "the statement"
#: The entry lists a select item lowers to.
_ITEM_KINDS = ("dimensions", "time_dimensions", "metrics")
_PER_HINT = "add a finer PER (<key>) to the inner aggregate so the outer aggregation combines across distinct cells"


def warning_in_sql(warning: Any, conversion: Conversion) -> Any:
    """``warning``, on a native query of ``conversion``, in the statement's terms: its place a statement part, its
    metric as the statement names it, its fix as a statement writes it."""
    if isinstance(warning, RepeatedRowsWarning):
        restated = repeated_rows_in_sql(warning, conversion)
        return restated if restated is not warning else warning.model_copy(update={"location": _STATEMENT})
    if isinstance(warning, WholeListWarning):
        shown = _field_written(warning.list, conversion=conversion, stage=None, entry=None)
        element = conversion.element
        return warning.model_copy(update={"list": shown, "elements": element,
                                          "elements_from": f"CROSS JOIN UNNEST({shown}) AS {element}"})
    if isinstance(warning, AbsentValueWarning):
        written = conversion.written(warning.part) if warning.part is not None else None
        return warning.at(written if written is not None else _STATEMENT)
    if "location" not in type(warning).model_fields:
        return warning
    return warning.model_copy(update=_placed(warning=warning, conversion=conversion))


def _placed(*, warning: Any, conversion: Conversion) -> dict[str, Any]:
    """The fields of located ``warning`` a statement of ``conversion`` words otherwise."""
    index = next((i for i, q in enumerate(conversion.queries)
                  if stage_label(name=q.get("name"), index=i) == warning.location), None)
    stage = conversion.queries[index].get("name") if index is not None else None
    final = index is not None and index == len(conversion.queries) - 1
    items = [p for p in conversion.parts if p.kind in _ITEM_KINDS and p.stage == (None if final else stage)]
    named = {p.native: p.text for p in items if p.native is not None} if index is not None else {}
    metrics = [m for m in (getattr(warning, "metric", None), *getattr(warning, "metrics", [])) if m is not None]
    update: dict[str, Any] = {"location": _item_place(items=items, metrics=metrics) if final else conversion.places.get(
        stage or "", _STATEMENT)}
    if getattr(warning, "metric", None) in named:
        update["metric"] = named[warning.metric]
    if hasattr(warning, "metrics"):
        update["metrics"] = [named.get(m, m) for m in warning.metrics]
    if isinstance(warning, SemiJoinPushedWarningPayload):
        written = {p.text for p in conversion.parts if p.kind == "filters" and p.native == warning.filter_text}
        update["restricted"] = "the statement's rows"
        if len(written) == 1:
            update["filter_text"] = written.pop()
    elif isinstance(warning, BroadcastGrainWarningPayload):
        update["hint"] = DICE_SLICE_HINT
    elif isinstance(warning, DegenerateReaggregationWarningPayload):
        update["hint"] = _PER_HINT
    return update


def _item_place(*, items: list[WrittenPart], metrics: list[str]) -> str:
    """The select item among ``items`` that alone carries the one warned metric of ``metrics``, else the statement."""
    warned = [p for p in items if p.native in metrics]
    if len(metrics) != 1 or len(warned) != 1:
        return _STATEMENT
    written = warned[0].expression or warned[0].text
    alone = sum(1 for p in items if (p.expression or p.text) == written) == 1
    return f"select item {warned[0].text!r}" if alone else _STATEMENT


def _written_aggregate(native: str, *, part: WrittenPart, entry: Optional[dict]) -> str:
    """The statement's spelling of ``native``, a duplicate-sensitive aggregate of native ``entry`` behind ``part``."""
    if not part.aggregates:
        return native
    if len(part.aggregates) == 1 or entry is None:
        return part.aggregates[0]
    try:
        found = naked_aggregates(parse_expr(entry.get("metric") or entry.get("field") or ""))
    except ValueError:
        return native
    at = found.index(native) if native in found else len(part.aggregates)
    return part.aggregates[at] if at < len(part.aggregates) else native


def in_sql(error: QueryTypeError, conversion: Conversion) -> QueryTypeError:
    """``error``, refusing a native query of ``conversion``, placed at the statement part behind it (none when no one
    part is) and fixed in SQL terms."""
    if isinstance(error, RepeatedRowsError) and isinstance(error.repeated, RepeatedRowsWarning):
        restated = repeated_rows_in_sql(error.repeated, conversion)
        return RepeatedRowsError(summary=restated.human_message(), part=error.part, suggestion=restated.fix)
    error = _correlations_written(error=error, conversion=conversion)
    entry = getattr(error, "entry", None)
    naked = _naked_over_path(error, conversion=conversion, entry=entry)
    if naked is not None:
        return naked
    # A column the lowering added is no place a statement writes.
    place = conversion.written(entry) if entry is not None and entry.stage not in conversion.added_named else None
    stage = entry.stage if entry is not None else None
    remedies = [r.spelled(lambda ref: _respelled(
        text=_written(ref, conversion=conversion, stage=stage, entry=entry), conversion=conversion))
                for r in getattr(error, "remedies", [])]
    fix = remedies_text(remedies, lambda r: remedy_sql(r, element=conversion.element)) if remedies else error.suggestion
    summary = next((s for r in remedies if r.kind in _SQL_SUMMARIES and (s := _SQL_SUMMARIES[r.kind](r))), None)
    return error.restated(location=place, suggestion=fix,
                          summary=summary or _respelled(text=error.summary, conversion=conversion))


def _naked_over_path(error: QueryTypeError, *, conversion: Conversion,
                     entry: Optional[QueryPart]) -> Optional[QueryTypeError]:
    """``error`` refusing a raw-row column the lowering added for a naked aggregate's argument, a path that may reach
    several rows: placed at the part holding that aggregate, its fix the two spellings reading those rows
    (lang/entry-point); ``None`` for any other refusal."""
    if not isinstance(error, DistinctDimensionValuesError) or entry is None or entry.stage not in conversion.added_named:
        return None
    path = conversion.respelled.get(str(entry.name))
    split = _split_leaf(path) if path is not None else None
    if path is None or split is None:
        return None
    reached, name = split
    leaf = path[len(reached) + 1:]
    for part in conversion.parts:
        if part.stage == entry.stage:
            continue
        written = _respelled(text=part.expression or part.text, conversion=conversion) or ""
        aggregate = next((a for a in _naked_in(written) if path in _spellings(leaf=name, texts=[a])), None)
        if aggregate is not None:
            alias = conversion.element
            read = next((r.reference(index=0, default=path) for r in error.remedies), path)
            return error.restated(
                location=_respelled(text=part.text, conversion=conversion),
                summary=f"{aggregate} aggregates the joined rows of FROM, which hold no value of {read}: the path "
                        f"may reach several rows.",
                suggestion=f"Write AGG({aggregate}) to aggregate the rows the path reaches, each once; or add CROSS "
                           f"JOIN UNNEST({reached}) AS {alias} to FROM and aggregate {alias}.{leaf}.")
    return None


def _naked_in(text: str) -> list[str]:
    """The naked aggregates of a statement part's ``text``, as written; none when it does not parse."""
    try:
        return naked_aggregates(parse_expr(text), every=True)
    except ValueError:
        return []


def _split_leaf(path: str) -> Optional[Tuple[str, str]]:
    """Dotted ``path`` up to its last segment, as written, and that segment's name; ``None`` for anything but a
    dotted reference."""
    try:
        tree = parse_expr(path)
    except ValueError:
        return None
    if not isinstance(tree, DottedRef) or len(tree.parts) < 2:
        return None
    name = tree.parts[-1]
    leaf = statement_text(Ref(name=name, quoted=tree.quoted_at(len(tree.parts) - 1)))
    return (path[:-(len(leaf) + 1)], name) if path.endswith(f".{leaf}") else None


def _correlations_written(error: QueryTypeError, conversion: Conversion) -> QueryTypeError:
    """``error`` naming each read over a correlated subquery's relationship by that subquery's correlation columns, as
    written (lang/subqueries)."""
    remedies = list(getattr(error, "remedies", []))
    summary = error.summary
    changed = False
    for i, remedy in enumerate(remedies):
        natives = [r.native for r in remedy.references]
        columns = [_correlation_columns(n, conversion=conversion) for n in natives]
        if not any(columns):
            continue
        written = list(dict.fromkeys(c for n, found in zip(natives, columns) for c in (found or [n])))
        summary = summary.replace(", ".join(natives), ", ".join(written))
        for n, found in zip(natives, columns):
            summary = summary.replace(n, ", ".join(found)) if found else summary
        remedies[i] = remedy.model_copy(update={"references": [RemedyReference(native=w) for w in written]})
        changed = True
    if not changed:
        return error
    restated = error.restated(location=error.location, suggestion=error.suggestion, summary=summary)
    restated.remedies = remedies
    return restated


def _correlation_columns(native: str, *, conversion: Conversion) -> list[str]:
    """The correlation columns behind ``native``, a read over a correlated subquery's relationship; else none."""
    return next((conversion.correlations[p] for p in native.split(".")[:-1] if p in conversion.correlations), [])


def respelled(error: SlayerError, conversion: Conversion) -> SlayerError:
    """``error``, of a native query of ``conversion``, naming each column the lowering added or named as written; an
    undefined variable placed and fixed in the statement's terms."""
    if isinstance(error, VariableError) and error.variable is not None:
        return _undefined_variable(name=error.variable, conversion=conversion)
    if not (conversion.respelled or conversion.written_names):
        return error
    error.args = tuple(_respelled(text=a, conversion=conversion) if isinstance(a, str) else a for a in error.args)
    for key, value in vars(error).items():
        if isinstance(value, str):
            setattr(error, key, _respelled(text=value, conversion=conversion))
    return error


def _undefined_variable(*, name: str, conversion: Conversion) -> VariableError:
    """The refusal of variable ``name`` with no value: the statement part reading it, or the dataset it reads that
    requires it, and the setting that passes it."""
    written = list(dict.fromkeys(conversion.placeholders.get(name, [])))
    where = f"in {' and '.join(written)}" if written else "that a dataset the statement reads requires"
    return VariableError(
        message=f"Undefined variable {name!r} {where}. Set it in the statement's trailing setting: "
                f"WITH (variables = ({name} = <value>)).", variable=name)


def _respelled(text: Optional[str], conversion: Conversion) -> Optional[str]:
    """``text``, an expression, naming each raw-row column the lowering added by the reference it holds, and each
    column given a generated name by the name the statement wrote, as written; any other text unchanged."""
    if not text or not (conversion.respelled or conversion.written_names):
        return text
    try:
        tree = parse_expr(text)
    except ValueError:
        return text
    changed = False

    def written(ref: Any) -> Any:
        nonlocal changed
        found = _added_column(ref, conversion=conversion)
        if found is None:
            found = _generated_column(ref, conversion=conversion)
        if found is None:
            return ref
        changed = True
        return found
    respelt = map_refs(tree, written)
    return canonical_metric_text(respelt) if changed else text


def _added_column(ref: Any, *, conversion: Conversion) -> Any:
    """``ref`` as the reference a raw-row column the lowering added holds, as written; ``None`` for any other."""
    added = conversion.respelled.get(ref.name if isinstance(ref, Ref) else ref.parts[-1])
    if added is None or isinstance(ref, DottedRef) and not (len(ref.parts) == 2 and _added_relation(ref.parts[0])):
        return None
    return parse_expr(added)


def _generated_column(ref: Any, *, conversion: Conversion) -> Any:
    """``ref`` read by the name the statement wrote, when it reads a column given a generated name; else ``None``."""
    if isinstance(ref, Ref):
        name = conversion.written_column(None, ref.name)
        return None if name is None else ref.model_copy(update={"name": name, "quoted": False})
    if len(ref.parts) != 2:
        return None
    name = conversion.written_column(ref.parts[0], ref.parts[1])
    return None if name is None else ref.model_copy(update={"parts": (ref.parts[0], name),
                                                            "quoted_parts": (ref.quoted_at(0), False)})


def _added_relation(name: str) -> bool:
    """Whether ``name`` is a relation the lowering added: ``_rows``, ``_rows<n>`` or ``sql_stage_<n>``."""
    return any(name.startswith(p) and (name[len(p):].isdigit() or name == "_rows") for p in _ADDED_RELATIONS)


def _written(reference: RemedyReference, *, conversion: Conversion, stage: str | None,
             entry: Optional[QueryPart] = None) -> str:
    """``reference`` as the statement spells it: its entry's part as written, or a field as the refused ``entry``'s
    statement (or its stage) writes it."""
    if reference.field:
        return _field_written(reference.native, conversion=conversion, stage=stage, entry=entry)
    if reference.entry is not None:
        written = conversion.written(reference.entry.model_copy(update={"stage": stage}))
        if written is not None:
            return written
    return reference.native


def _field_written(native: str, *, conversion: Conversion, stage: str | None, entry: Optional[QueryPart]) -> str:
    """Field ``native`` spelled as the one spelling of its name in ``entry``'s part, else in its stage's parts."""
    held = conversion.written_part(entry) if entry is not None else None
    own = [p.expression or p.text for p in conversion.parts if p.stage == stage]
    for texts in ([held.expression or held.text] if held is not None else [], own):
        spellings = _spellings(leaf=native.rsplit(".", 1)[-1], texts=texts)
        if len(spellings) == 1:
            return spellings.pop()
    return native


def _spellings(leaf: str, texts: list[str]) -> set[str]:
    """Each spelling of a column named ``leaf`` the expressions ``texts`` read."""
    found: set[str] = set()

    def note(ref: Any) -> Any:
        if (ref.name if isinstance(ref, Ref) else ref.parts[-1]).lower() == leaf.lower():
            found.add(statement_text(ref))
        return ref
    for text in texts:
        try:
            map_refs(parse_expr(text), note)
        except ValueError:
            continue
    return found
