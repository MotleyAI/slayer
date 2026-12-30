"""Dataset-render core shared by the ``inspect`` surfaces.

Must NOT import ``slayer.mcp`` — ``mcp/server.py`` imports from here (circular).
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable
from typing import Any

from sqlalchemy.exc import DatabaseError, OperationalError

from slayer.core.enums import DataType, McpFlavor, NUMERIC_DATATYPES
from slayer.core.field_expression import Expression, ExpressionObject, dialect_tokens, portable_text
from slayer.core.range_keys import range_key_text
from slayer.core.relationship_edges import edge_reference
from slayer.core.relationship_walker import OrientedRelationship, canonical_token, neighbors
from slayer.core.syntax import (
    SelectItem, SqlName, SqlOption, SqlOptions, SqlQuery, SqlSelect, TableName, render_statement,
)
from pydantic import BaseModel

from slayer.core.models import (
    DatasetField, RelationshipOrigin, SlayerDataset, field_type_text, is_identifier, listed,
)
from slayer.core.ossie_content import AIContext, ai_context_data, ai_instructions
from slayer.core.names import entity_reference, qualified_reference
from slayer.core.query import (
    DatasetVariables,
    SlayerQuery,
    extension_variable_refs,
    extract_dataset_variables,
    extract_placeholder_names,
    filter_conditions,
    query_stages,
)
from slayer.live_schema.ingestion import _friendly_db_error
from slayer.engine.profiling import ensure_samples_fresh
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database.client import ResultColumnType
from slayer.inspect.learnings import Learnings, ShownStatement, dataset_ids, find_learnings, query_payload
from slayer.inspect.truncation import truncate_description
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures
from slayer.search.render import ai_context_lines, time_role_text

logger = logging.getLogger(__name__)

# Zero-arg aggregations needing no time-field context.
_SAFE_SAMPLE_AGGS = frozenset({"avg", "sum", "min", "max", "count", "count_distinct", "median"})

# Deliberately narrow: other failures must keep their own cause, not be relabeled as a type problem.
_UNSUPPORTED_GROUPING_SIGNATURES = (
    "could not identify an equality operator",
    "could not identify a comparison function",
)
# Postgres undefined_function, raised for the missing GROUP BY / DISTINCT operator.
_UNSUPPORTED_GROUPING_SQLSTATES = frozenset({"42883"})


def _is_unsupported_grouping_error(exc: BaseException) -> bool:
    """True when ``exc`` says the database can't group/deduplicate a column type (SQLSTATE, then message)."""
    for err in (exc, getattr(exc, "orig", None)):
        if err is None:
            continue
        code = getattr(err, "sqlstate", None) or getattr(err, "pgcode", None)
        if code in _UNSUPPORTED_GROUPING_SQLSTATES:
            return True
    text = str(exc).lower()
    orig = getattr(exc, "orig", None)
    if orig is not None:
        text = f"{text} {str(orig).lower()}"
    return any(sig in text for sig in _UNSUPPORTED_GROUPING_SIGNATURES)

# Dropped sections: these collapse to a names-only CSV, the omittable ones vanish.
_INSPECT_SECTIONS_NAMES_ONLY = ("fields", "metrics", "aggregations", "relationships")
_INSPECT_SECTIONS_OMITTABLE = ("samples", "learnings", "saved_queries")
_VALID_INSPECT_SECTIONS = _INSPECT_SECTIONS_NAMES_ONLY + _INSPECT_SECTIONS_OMITTABLE
_NONE_PLACEHOLDER = "_(none)_"
def _count_star(dataset: SlayerDataset) -> str:
    return f"count({qualified_reference(dataset.name)}.*)"


def _escape_md_cell(value: Any) -> str:
    """Escape a markdown table cell; ``None``/empty renders as an em-dash."""
    if value is None:
        return "—"
    s = str(value).replace("|", "\\|").replace("\r\n", " ").replace("\r", " ").replace("\n", " ").strip()
    return s if s else "—"


def _md_code_span(value: Any) -> str:
    """Wrap *value* in a CommonMark code span whose fence outruns any embedded backtick run."""
    text = str(value).replace("|", "\\|").replace("\r\n", " ").replace("\r", " ").replace("\n", " ").strip()
    if not text:
        return "` `"
    max_run = 0
    run = 0
    for ch in text:
        if ch == "`":
            run += 1
            if run > max_run:
                max_run = run
        else:
            run = 0
    fence = "`" * (max_run + 1)
    if text.startswith("`") or text.endswith("`"):
        return f"{fence} {text} {fence}"
    return f"{fence}{text}{fence}"


def _cell_is_present(value: Any) -> bool:
    """True unless ``None`` or a blank string."""
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    return True


class ModelContext(BaseModel):
    """The semantic model declaring a dataset, and its ``ai_context`` instructions, shown once on the dataset's view."""

    name: str
    instructions: str | None = None


def agent_context_payload(ai_context: AIContext | None, *, compact: bool, max_chars: int | None) -> dict[str, Any]:
    """A view's JSON keys for ``ai_context``: compact, its cut ``instructions``; full, the whole ``ai_context``."""
    if compact:
        instructions = truncate_description(ai_instructions(ai_context), max_chars)
        return {"instructions": instructions} if instructions else {}
    return {"ai_context": ai_context_data(ai_context)} if ai_context is not None else {}


def agent_context_lines(ai_context: AIContext | None, *, compact: bool, max_chars: int | None) -> list[str]:
    """A view's markdown lines for ``ai_context``: compact, its cut ``Instructions``; full, every part."""
    if compact:
        instructions = truncate_description(ai_instructions(ai_context), max_chars)
        return [f"Instructions: {instructions}"] if instructions else []
    return ai_context_lines(ai_context)


def model_context_line(context: ModelContext | None, *, max_chars: int | None) -> list[str]:
    if context is None:
        return []
    if not context.instructions:
        return [f"Semantic model: `{context.name}`"]
    return [f"Semantic model `{context.name}` instructions: {truncate_description(context.instructions, max_chars)}"]


def model_context_payload(context: ModelContext | None, *, max_chars: int | None) -> dict[str, Any]:
    if context is None:
        return {}
    if not context.instructions:
        return {"semantic_model": {"name": context.name}}
    return {"semantic_model": {"name": context.name,
                               "instructions": truncate_description(context.instructions, max_chars)}}


def _ai_cell(ai_context: AIContext | None) -> str | None:
    """A table cell holding every part of ``ai_context``."""
    return "; ".join(ai_context_lines(ai_context)) or None


def _dimension_payload(field: DatasetField) -> dict[str, Any]:
    is_time = field.dimension.is_time if field.dimension is not None else None
    return {} if is_time is None else {"dimension": {"is_time": is_time}}


def _hop_ai_context(hop: OrientedRelationship, *, dataset: SlayerDataset, peers: dict[str, SlayerDataset],
                    origin: RelationshipOrigin | None) -> AIContext | None:
    """The ``ai_context`` of the declared relationship ``hop`` (oriented from ``dataset``) derives from: the one it
    is read from, reversed or not, or for an inherited hop its ``origin``."""
    if origin is not None:
        owner = peers.get(origin.dataset)
        name, ends, pairs = origin.name, {origin.to}, set(origin.pairs)
    else:
        owner = dataset if hop.declaring_dataset == dataset.name else peers.get(hop.declaring_dataset)
        name, ends, pairs = hop.name, {hop.to, hop.source_dataset}, set(hop.column_pairs)
    orientations = (pairs, {(b, a) for a, b in pairs})
    found = next((j for j in owner.relationships
                  if j.name == name and j.to in ends and set(j.column_pairs) in orientations),
                 None) if owner is not None else None
    return found.ai_context if found is not None else None


def _format_meta(meta: dict[str, Any] | None) -> str | None:
    """Compact JSON for a meta cell; ``None`` stays ``None`` so the column can be pruned."""
    if meta is None:
        return None
    return json.dumps(meta, sort_keys=True, default=str)


def _resolve_inspect_sections(
    sections: list[str] | None,
) -> tuple[list[str], list[str]]:
    """Return ``(resolved, unknown)``, ``resolved`` in canonical order.

    ``None``/``[]`` mean all sections; a list of only unknown names resolves to ``[]``
    so a typo can't trigger the full expensive payload.
    """
    if not sections:
        return list(_VALID_INSPECT_SECTIONS), []
    valid_set = {s for s in sections if s in _VALID_INSPECT_SECTIONS}
    unknown = [s for s in sections if s not in _VALID_INSPECT_SECTIONS]
    resolved = [s for s in _VALID_INSPECT_SECTIONS if s in valid_set]
    return resolved, unknown


def _render_inspect_footer(
    *,
    included: list[str],
    names_only: list[str],
    omitted: list[str],
    unknown: list[str],
) -> str | None:
    """Quoted-markdown truncation footer, or ``None`` when nothing was trimmed or unknown."""
    if not (names_only or omitted or unknown):
        return None
    lines: list[str] = []
    if unknown:
        # repr() so a caller-supplied value can't forge extra footer lines.
        quoted = ", ".join(repr(u) for u in unknown)
        lines.append(
            f"> Warning: ignored unknown sections: {quoted}. "
            f"Valid: {', '.join(_VALID_INSPECT_SECTIONS)}."
        )
    if names_only or omitted:
        lines.append(f"> Sections shown: {', '.join(included) if included else '(none)'}.")
        if names_only:
            lines.append(f"> Names-only: {', '.join(names_only)}.")
        if omitted:
            lines.append(f"> Omitted: {', '.join(omitted)}.")
        lines.append("> Re-call inspect with `sections=[...]` to fetch.")
    return "\n".join(lines) if lines else None


def _markdown_table(rows: list[dict[str, Any]], fields: list[str]) -> str:
    """Render rows as a GFM table, pruning all-empty columns.

    A single surviving column renders as a comma-separated code-span list; none as ``_(none)_``.
    """
    if not rows:
        return _NONE_PLACEHOLDER

    kept = [c for c in fields if any(_cell_is_present(r.get(c)) for r in rows)]
    if not kept:
        return _NONE_PLACEHOLDER

    if len(kept) == 1:
        col = kept[0]
        rendered = []
        for r in rows:
            v = r.get(col)
            if not _cell_is_present(v):
                continue
            rendered.append(_md_code_span(v))
        return ", ".join(rendered)

    header = "| " + " | ".join(kept) + " |"
    sep = "| " + " | ".join("---" for _ in kept) + " |"
    body = [
        "| " + " | ".join(_escape_md_cell(r.get(c)) for c in kept) + " |"
        for r in rows
    ]
    return "\n".join([header, sep] + body)


def _render_field_type(field: DatasetField) -> str:
    """``datatype`` cell; opaque fields get their raw DB type and a not-queryable marker, a list its operations."""
    if field.datatype is None or not field.datatype.is_opaque:
        return field_type_text(field)
    detail = field.db_type or "unrecognized DB type"
    return f"{field.datatype} ({detail}; not queryable)"


def _choose_sample_dims(
    dataset: SlayerDataset,
) -> tuple[list[str], set]:
    """Up to two visible categorical non-identifier fields to group the sample by (not also aggregated)."""
    dims: list[str] = []
    dim_names: set = set()
    for c in dataset.fields:
        if not listed(c) or is_identifier(field=c, dataset=dataset):
            continue
        # Also excludes opaque fields, which can't be GROUP BY'd.
        if c.datatype not in (DataType.STRING, DataType.BOOLEAN):
            continue
        dims.append(qualified_reference(dataset.name, c.name))
        dim_names.add(c.name)
        if len(dims) >= 2:
            break
    return dims, dim_names


def _choose_sample_agg(
    field: DatasetField,
    *,
    metric_types: dict[str, ResultColumnType],
) -> str | None:
    """Pick a sample aggregation for ``field``, or ``None`` to skip it.

    Restricted aggs without ``avg`` → first zero-arg-safe one, else the first allowed (intentional).
    Opaque fields are skipped: no equality operator, so they'd sink the whole profile query.
    """
    if field.datatype is None or field.datatype.is_opaque:
        return None
    if field.datatype is DataType.ARRAY:
        return "count"
    allowed = field.allowed_aggregations
    if allowed is not None and "avg" not in allowed:
        if not allowed:
            return None
        safe = next((a for a in allowed if a in _SAFE_SAMPLE_AGGS), None)
        return safe if safe else allowed[0]
    inferred = metric_types.get(field.name)
    if inferred is not None and inferred.type not in NUMERIC_DATATYPES:
        return "count_distinct"
    if field.datatype not in NUMERIC_DATATYPES:
        return "count_distinct"
    return "avg"


def _build_sample_query_args(
    dataset: SlayerDataset,
    num_rows: int,
    metric_types: dict[str, ResultColumnType] | None = None,
) -> dict[str, Any]:
    """Sample-data query: ``count(*)`` plus one aggregation per visible ungrouped non-identifier field."""
    metric_types = metric_types or {}
    dims, dim_names = _choose_sample_dims(dataset)

    metrics: list[dict[str, str]] = [{"metric": _count_star(dataset)}]
    for c in dataset.fields:
        if not listed(c) or is_identifier(field=c, dataset=dataset) or c.name in dim_names:
            continue
        agg = _choose_sample_agg(c, metric_types=metric_types)
        if agg is None:
            continue
        metrics.append({"metric": f"{agg}({qualified_reference(dataset.name, c.name)})"})

    return {
        "population": dataset.name,
        "metrics": metrics,
        "dimensions": dims,
        "limit": num_rows,
    }


def _strip_dataset_prefix(
    fields: list[str],
    data: list[dict[str, Any]],
    dataset_name: str,
) -> tuple[list[str], list[dict[str, Any]]]:
    """Drop the redundant ``{dataset_name}.`` prefix from sample-data column keys."""
    prefix = f"{dataset_name}."

    def _strip(key: str) -> str:
        return key[len(prefix):] if key.startswith(prefix) else key

    new_cols = [_strip(c) for c in fields]
    new_data = [{_strip(k): v for k, v in row.items()} for row in data]
    return new_cols, new_data


async def _get_row_count(
    dataset: SlayerDataset, engine: SlayerQueryEngine,
) -> int | None:
    """Row count via a bare ``count(*)`` query, or ``None`` on any failure.

    Read positionally: the no-dimensions column is named ``{dataset}._count``, not ``{dataset}.count``.
    """
    try:
        q = SlayerQuery.model_validate({
            "population": dataset.name,
            "metrics": [{"metric": _count_star(dataset)}],
        })
        r = await engine.execute(query=q, data_source=dataset.data_source or None)
    except Exception:
        return None
    if not r.data or not r.columns:
        return None
    val = r.data[0].get(r.columns[0])
    if val is None:
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _build_backing_query_info(dataset: SlayerDataset, *, flavor: McpFlavor = McpFlavor.JSON,
                              shown: ShownStatement | None = None) -> dict | None:
    """``{variables, required_variables, stages}`` for a query-backed dataset, else ``None``; in the ``sql`` flavour
    ``sql`` (its ``shown`` statement, else the one it prints as) replaces ``stages`` when it prints; a statement shown
    with a warning keeps them."""
    if not dataset.source_queries:
        return None
    stage_dicts = [q.model_dump(mode="json", exclude_none=True) for q in dataset.source_queries]
    required = _backing_variables(dataset).required
    printed = query_payload(list(dataset.source_queries), flavor=flavor, shown=shown)
    stale = shown is not None and shown.warning is not None
    passed = required or sorted(dataset.query_variables)
    return {
        "variables": dict(dataset.query_variables),
        "required_variables": required,
        **({"sql": printed} if isinstance(printed, str) else {}),
        **({"stages": stage_dicts} if stale or not isinstance(printed, str) else {}),
        **({"variables_statement": _variables_statement(dataset=dataset, variables=passed)}
           if flavor is McpFlavor.SQL and passed else {}),
    }


def _backing_variables(dataset: SlayerDataset) -> DatasetVariables:
    """The variables ``dataset``'s backing query reads: required with no default in the dataset nor in the stage
    reading it, else optional; the dataset's defaults are optional too."""
    placeholders: set[str] = set()
    defaults = set(dataset.query_variables or {}) if dataset.source_queries else set()
    defaulted = set(defaults)
    for q in dataset.source_queries or []:
        if isinstance(q, SlayerQuery):
            placeholders |= extract_placeholder_names(q) | extension_variable_refs(q)
            defaulted |= set(q.variables or {})
    return DatasetVariables(required=sorted(placeholders - defaulted),
                            optional=sorted((placeholders & defaulted) | defaults))


def _variables_statement(*, dataset: SlayerDataset, variables: list[str]) -> str:
    """The statement reading ``dataset``, by its datasource when it has one, with a value for each of ``variables``."""
    setting = SqlOption(key=SqlName(name="variables"), value=dict.fromkeys(variables, "<value>"))
    relation = TableName(parts=tuple(SqlName(name=n) for n in (dataset.data_source, dataset.name) if n))
    select = SqlSelect(items=(SelectItem(star=()),), source=relation)
    return render_statement(SqlQuery(body=select, settings=SqlOptions(entries=(setting,))))


def _passing_line(statement: str) -> str:
    """The line showing ``statement``, in a code span no backtick of its own closes."""
    fence = "`" * (max((len(run) for run in re.findall(r"`+", statement)), default=0) + 1)
    span = f"{fence}{statement}{fence}" if len(fence) == 1 else f"{fence} {statement} {fence}"
    return f"Pass them in the statement's trailing setting: {span}"


def _render_field_value(v: Any) -> str:
    """Most descriptive label of a query-stage entry (alias, metric, a dimension's field, else ``str``)."""
    if not isinstance(v, dict):
        return str(v)
    keys = ("alias", "metric") if "granularity" in v else ("alias", "metric", "field")
    return next((v[k] for k in keys if isinstance(v.get(k), str) and v[k]), str(v))


def _render_stage_field_list(key: str, val: Any) -> str:
    """Render a stage's entry list (dimensions / metrics / time dimensions) or its filter."""
    if key == "filters":
        return "; ".join(f"`{f}`" for f in filter_conditions(val))
    return "; ".join(_render_field_value(v) for v in val)


def _render_source_dataset(src: Any) -> str | None:
    """Render a stage's ``population``."""
    return f"- population: `{src}`" if isinstance(src, str) else None


def _render_extensions(extensions: Any) -> str | None:
    """Render a stage's ``extensions`` as the datasets they extend."""
    names = [e["dataset"] for e in extensions or [] if isinstance(e, dict) and e.get("dataset")]
    return f"- extensions: {', '.join(f'`{n}`' for n in names)}" if names else None


def _render_stage(i: int, stage: dict, total: int) -> list[str]:
    """Render one stage's markdown lines."""
    title = stage.get("name") or ("final" if i == total else f"stage {i}")
    out: list[str] = [f"\n**{i}. {title}**"]
    for line in (_render_source_dataset(stage.get("population")), _render_extensions(stage.get("extensions"))):
        if line:
            out.append(line)
    for key in ("dimensions", "time_dimensions", "metrics", "filters"):
        val = stage.get(key)
        if not val:
            continue
        out.append(f"- {key}: {_render_stage_field_list(key, val)}")
    return out


def _backing_query_markdown_section(info: dict, *, flavor: McpFlavor = McpFlavor.JSON) -> str:
    """Format the ``backing_query`` info as a markdown section; in the ``sql`` flavour stages it carries are its JSON
    query."""
    lines: list[str] = ["## Backing Query"]
    if info.get("sql"):
        lines.append(f"\n```sql\n{info['sql']}\n```")
    stages = info.get("stages") or []
    if stages and flavor is McpFlavor.SQL:
        lines.append(f"\n```json\n{json.dumps(stages, indent=2)}\n```")
        stages = []
    for i, stage in enumerate(stages, start=1):
        lines.extend(_render_stage(i, stage, len(stages)))
    variables = info.get("variables") or {}
    required = info.get("required_variables") or []
    if variables or required:
        lines.append("\n**Variables:**")
        for k, v in variables.items():
            lines.append(f"- `{k}`: default `{v}`")
        for k in required:
            lines.append(f"- `{k}`: required")
    if info.get("variables_statement"):
        lines.append(f"\n{_passing_line(info['variables_statement'])}")
    return "\n".join(lines)


def _condition_cell(condition: Expression | None) -> str:
    """A relationship's condition as a table cell: its portable form, else the dialects it is written for."""
    if condition is None:
        return ""
    text = portable_text(condition)
    return text if text is not None else f"(written for {', '.join(dialect_tokens(condition))})"


def _condition_data(condition: Expression) -> Any:
    return condition.model_dump(mode="json", exclude_none=True) if isinstance(condition, ExpressionObject) \
        else condition


def _key_text(key: list[str]) -> str:
    return "(" + ", ".join(f"`{n}`" for n in key) + ")"


def _source_type_for(dataset: SlayerDataset) -> str:
    """Classify a dataset's source mode for summary/inspect output."""
    if dataset.source_queries:
        return "query"
    if dataset.source_table() is not None:
        return "table"
    if dataset.source_query() is not None:
        return "sql"
    return "unknown"


async def load_visible_datasets(
    storage: StorageBackend, ds_name: str, *, failures: DocumentLoadFailures | None = None,
) -> list[SlayerDataset]:
    """Visible, name-sorted datasets of one datasource; unloadable datasets are skipped with a warning."""
    loaded = (failures or DocumentLoadFailures()).skip(await storage.load_datasets(data_source=ds_name))
    return sorted((m for m in loaded if not m.hidden), key=lambda m: m.name)


def saved_queries_index(
    datasets: Iterable[SlayerDataset], *, max_chars: int | None,
) -> dict[str, list[dict[str, Any]]]:
    """Dataset name → the visible saved queries (``name``, ``description``) any of whose stages read it."""
    index: dict[str, list[dict[str, Any]]] = {}
    for m in datasets:
        if m.hidden or not m.source_queries:
            continue
        # Stage names are query-local, so a source naming one is not a dataset.
        local = {s.name for s in m.source_queries if s.name} | {m.name}
        for target in dict.fromkeys(s.population_name for s in query_stages(m.source_queries)):
            if target is not None and target not in local:
                index.setdefault(target, []).append(
                    {"name": m.name, "description": truncate_description(m.description, max_chars)},
                )
    return index


# Dataset schema skeleton
def dataset_skeleton_fields(
    *,
    dataset: SlayerDataset,
    max_chars: int | None = None,
    saved_queries: list[dict[str, Any]] | None = None,
    flavor: McpFlavor = McpFlavor.JSON,
) -> dict[str, Any]:
    """Cheap, DB-free structured skeleton of a dataset; in the ``sql`` flavour a query-backed one that takes variables
    carries the statement passing them.

    ``canonical_id`` falls back to the bare name when ``data_source`` is unset.
    """
    canonical_id = (
        entity_reference(dataset.data_source, dataset.name) if dataset.data_source else dataset.name
    )
    own, backing = extract_dataset_variables(dataset), _backing_variables(dataset)
    required = sorted({*own.required, *backing.required})
    optional = sorted({*own.optional, *backing.optional} - set(required))
    fields: dict[str, Any] = {
        "name": dataset.name,
        "canonical_id": canonical_id,
        "description": truncate_description(dataset.description, max_chars),
        **agent_context_payload(dataset.ai_context, compact=True, max_chars=max_chars),
        "field_names": [c.name for c in dataset.listed_fields],
        "metric_names": [m.name for m in dataset.listed_metrics if m.name is not None],
        "aggregation_names": [a.name for a in dataset.aggregations],
        "relationships_to": sorted({edge_reference(dataset=dataset, relationship=j) for j in dataset.relationships}),
        "variables": {"required": required, "optional": optional},
    }
    if flavor is McpFlavor.SQL and dataset.source_queries and (required or optional):
        fields["variables_statement"] = _variables_statement(dataset=dataset, variables=required or optional)
    if saved_queries:
        fields["saved_queries"] = saved_queries
    return fields


def _presentation(member: Any) -> dict[str, Any]:
    """A field's or metric's set presentation metadata: its UI groups, the aggregation and time bucket to suggest,
    and whether a higher value is better."""
    shown = {"group_labels": getattr(member, "group_labels", None),
             "suggested_aggregation": getattr(member, "default_aggregation", None),
             "suggested_time_bucket": getattr(member, "default_time_granularity", None),
             "desired_direction": getattr(member, "desired_direction", None)}
    return {k: v for k, v in shown.items() if v is not None}


def _presentation_text(member: Any) -> str | None:
    shown = _presentation(member)
    return "; ".join(f"{k}: {', '.join(v) if isinstance(v, list) else v}" for k, v in shown.items()) or None


def _skeleton_csv(names: list[str]) -> str:
    return ", ".join(names) if names else _NONE_PLACEHOLDER


def render_dataset_skeleton(
    *,
    dataset: SlayerDataset,
    max_chars: int | None = None,
    saved_queries: list[dict[str, Any]] | None = None,
    flavor: McpFlavor = McpFlavor.JSON,
) -> str:
    """Heading-less, DB-free markdown schema skeleton; the caller prepends the heading."""
    fields = dataset_skeleton_fields(dataset=dataset, max_chars=max_chars, saved_queries=saved_queries, flavor=flavor)
    lines: list[str] = []
    if fields["description"]:
        lines.append(fields["description"])
    if fields.get("instructions"):
        lines.append(f"Instructions: {fields['instructions']}")
    lines.extend([
        f"Fields: {_skeleton_csv(fields['field_names'])}",
        f"Metrics: {_skeleton_csv(fields['metric_names'])}",
        f"Aggregations: {_skeleton_csv(fields['aggregation_names'])}",
        f"Relationships to: {_skeleton_csv(fields['relationships_to'])}",
    ])
    var_line = _render_variables_line(fields["variables"])
    if var_line:
        lines.append(var_line)
    if "variables_statement" in fields:
        lines.append(_passing_line(fields["variables_statement"]))
    if saved_queries:
        lines.append(f"Saved queries: {', '.join(q['name'] for q in saved_queries)}")
    return "\n".join(lines)


def _saved_queries_markdown(saved_queries: list[dict[str, Any]]) -> str:
    lines = [f"## Saved queries ({len(saved_queries)})", ""]
    for q in saved_queries:
        lines.append(f"- `{q['name']}` — {q['description']}" if q["description"] else f"- `{q['name']}`")
    return "\n".join(lines)


def _render_variables_line(variables: dict[str, list[str]]) -> str | None:
    """``Variables:`` skeleton line, or ``None`` when the dataset takes no variables."""
    required = variables.get("required") or []
    optional = variables.get("optional") or []
    if not required and not optional:
        return None
    parts = [f"{name} (required)" for name in required] + list(optional)
    return f"Variables: {', '.join(parts)}"


def _inherited_origin(*, dataset: SlayerDataset, hop: OrientedRelationship) -> RelationshipOrigin | None:
    """The edge an inherited outgoing ``hop`` of ``dataset`` derives from; ``None`` for any other hop."""
    if hop.declaring_dataset != dataset.name or hop.source_dataset != dataset.name:
        return None
    pairs = set(hop.column_pairs)
    found = next((j for j in dataset.relationships
                  if j.to == hop.to and j.name == hop.name and set(j.column_pairs) == pairs), None)
    return None if found is None else found.inherited_from


async def _oriented_hops(
    dataset: SlayerDataset, storage: StorageBackend, *, failures: DocumentLoadFailures,
) -> tuple[list[OrientedRelationship], dict[str, SlayerDataset]]:
    """Declared outgoing plus peer-declared incoming hops, oriented from ``dataset``, and the peers read; unloadable
    peers skipped."""
    peers = {m.name: m for m in failures.skip(await storage.load_datasets(data_source=dataset.data_source,
                                                                          exclude=dataset.name))}
    return neighbors(dataset=dataset, datasets_by_name={**peers, dataset.name: dataset}), peers


_NON_NULL_TEXT = {"declared": "non-null, declared", "enforced": "non-null, enforced by the database"}


def _non_null_text(dataset: SlayerDataset, field: DatasetField) -> str | None:
    evidence = _non_null_evidence(dataset, field)
    return None if evidence is None else _NON_NULL_TEXT[evidence]


def _non_null_evidence(dataset: SlayerDataset, field: DatasetField) -> str | None:
    """``declared`` (``not_null``), ``enforced`` (``enforced_not_null``), or ``None``: the field's non-null evidence."""
    if field.not_null:
        return "declared"
    return "enforced" if field.name in dataset.enforced_not_null else None


async def render_dataset_inspection(  # NOSONAR(S3776) — the section-gating + cache-miss + dual markdown/json render is intentionally a single linear pass
    *,
    dataset: SlayerDataset,
    storage: StorageBackend,
    engine: SlayerQueryEngine | None,
    num_rows: int = 3,
    show_sql: bool = False,
    format: str = "markdown",
    sections: list[str] | None = None,
    descriptions_max_chars: int | None = None,
    model_context: ModelContext | None = None,
    flavor: McpFlavor = McpFlavor.JSON,
    shown: ShownStatement | None = None,
    statement_engine: SlayerQueryEngine | None = None,
) -> str:
    """Render a complete-yet-compact view of an already-resolved dataset; stored queries print in ``flavor``, its
    backing query as its ``shown`` statement when given.

    ``engine=None`` skips the DB-hitting blocks (row count, profiling, sample data); ``statement_engine`` (default
    ``engine``) checks the linked memories' stored statements.
    """
    fmt = format.lower().strip()
    if fmt not in ("markdown", "json"):
        raise ValueError(
            f"Invalid format '{format}'. Must be 'markdown' or 'json'."
        )
    failures = DocumentLoadFailures()
    if descriptions_max_chars is not None and descriptions_max_chars < 0:
        raise ValueError(
            f"descriptions_max_chars must be >= 0, got {descriptions_max_chars}."
        )

    included, unknown = _resolve_inspect_sections(sections)
    included_set = set(included)

    names_only_sections = [
        s for s in _INSPECT_SECTIONS_NAMES_ONLY if s not in included_set
    ]
    omitted_sections = [
        s for s in _INSPECT_SECTIONS_OMITTABLE if s not in included_set
    ]

    truncated_dataset_desc = truncate_description(dataset.description, descriptions_max_chars)
    out_sections: list[str] = [f"# Dataset: `{dataset.name}`"]
    if truncated_dataset_desc:
        out_sections.append(truncated_dataset_desc)
    agent_lines = [*ai_context_lines(dataset.ai_context),
                   *model_context_line(model_context, max_chars=descriptions_max_chars)]
    if agent_lines:
        out_sections.append("\n".join(agent_lines))

    meta: list[str] = []
    if dataset.data_source:
        meta.append(f"- **data_source:** `{dataset.data_source}`")
    if dataset.source_table() is not None:
        meta.append(f"- **source:** `{dataset.source}`")
    if dataset.primary_key:
        meta.append(f"- **primary_key:** {_key_text(dataset.primary_key)}")
    if dataset.unique_keys:
        meta.append(f"- **unique_keys:** {', '.join(_key_text(k) for k in dataset.unique_keys)}")
    if dataset.range_keys:
        meta.append(f"- **range_keys:** {'; '.join(range_key_text(k) for k in dataset.range_keys)}")
    if dataset.default_time_dimension:
        meta.append(
            f"- **default_time_dimension:** `{dataset.default_time_dimension}`"
        )
    if dataset.hidden:
        meta.append("- **hidden:** true")
    if dataset.access_tags:
        meta.append(f"- **access_tags:** {', '.join(f'`{t}`' for t in dataset.access_tags)}")
    if dataset.meta is not None:
        meta.append(f"- **meta:** {json.dumps(dataset.meta, sort_keys=True, default=str)}")
    row_count: int | None = None
    if engine is not None:
        row_count = await _get_row_count(dataset=dataset, engine=engine)
    if row_count is not None:
        meta.append(f"- **row_count:** {row_count:,}")
    if meta:
        out_sections.append("\n".join(meta))

    if show_sql and (query := dataset.source_query()) is not None:
        out_sections.append(f"## SQL\n\n```sql\n{query}\n```")

    if show_sql and dataset.filters:
        filter_lines = "\n".join(f"- `{f}`" for f in dataset.filters)
        out_sections.append(f"## Filters (dataset-level)\n\n{filter_lines}")

    # Backing-query structure is always on; only its SQL is gated by show_sql.
    backing_info = _build_backing_query_info(dataset, flavor=flavor, shown=shown)
    if backing_info is not None:
        out_sections.append(_backing_query_markdown_section(backing_info, flavor=flavor))

    # Rendered samples come only from the profiling owner's returned fields.
    sampled_by_name: dict[str, DatasetField] = {}
    if engine is not None and "fields" in included_set:
        outcome = await ensure_samples_fresh(
            dataset=dataset, fields=list(dataset.fields), engine=engine, storage=storage,
        )
        sampled_by_name = {
            c.name: c for c in outcome.fields
            if listed(c) and not is_identifier(field=c, dataset=dataset)
        }

    # Informs the sample query's avg vs count_distinct choice.
    metric_types: dict[str, ResultColumnType] = {}
    if engine is not None and "samples" in included_set:
        try:
            metric_types = await engine.get_result_column_types(
                dataset_name=dataset.name,
                data_source=dataset.data_source or None,
            )
        except ValueError:  # SlayerError included
            pass  # an unplannable dataset still renders; the profile reports its error

    visible_fields = dataset.listed_fields
    visible_metrics = dataset.listed_metrics
    if "fields" in included_set:
        col_rows: list[dict[str, Any]] = []
        for c in visible_fields:
            aggs = ", ".join(c.allowed_aggregations) if c.allowed_aggregations else "all"
            sampled_col = sampled_by_name.get(c.name)
            col_rows.append({
                "name": c.name,
                "datatype": _render_field_type(c),
                "sql": c.running_sql(None),
                "allowed_aggregations": aggs,
                "filter": c.filter,
                "time_zone": c.time_zone,
                "label": c.label,
                "hints": _presentation_text(c),
                "time_role": time_role_text(c),
                "non_null": _non_null_text(dataset, c),
                "description": truncate_description(c.description, descriptions_max_chars),
                "ai_context": _ai_cell(c.ai_context),
                "meta": _format_meta(c.meta),
                "sampled": sampled_col.sampled if sampled_col is not None else None,
            })
        col_columns = [
            "name", "datatype", "sql", "allowed_aggregations",
            "filter", *(["time_zone"] if any(c.time_zone for c in visible_fields) else []),
            "label", *(["hints"] if any(r["hints"] for r in col_rows) else []), "time_role",
            *(["non_null"] if any(r["non_null"] for r in col_rows) else []), "description",
            "ai_context", "meta", "sampled",
        ]
        if not show_sql:
            col_columns = [c for c in col_columns if c not in ("sql", "filter")]
        out_sections.append(
            f"## Fields ({len(col_rows)})\n\n"
            + _markdown_table(rows=col_rows, fields=col_columns)
        )
    elif visible_fields:
        csv = ", ".join(_md_code_span(c.name) for c in visible_fields)
        out_sections.append(
            f"## Fields ({len(visible_fields)} — names only)\n\n{csv}"
        )

    if "metrics" in included_set:
        metric_rows: list[dict[str, Any]] = []
        for mm in visible_metrics:
            metric_rows.append({
                "name": mm.name,
                "expression": mm.text,
                "label": mm.label,
                "hints": _presentation_text(mm),
                "description": truncate_description(mm.description, descriptions_max_chars),
                "ai_context": _ai_cell(mm.ai_context),
                "meta": _format_meta(mm.meta),
            })
        out_sections.append(
            f"## Metrics ({len(metric_rows)})\n\n"
            + _markdown_table(
                rows=metric_rows,
                fields=["name", "expression", "label", *(["hints"] if any(r["hints"] for r in metric_rows) else []),
                        "description", "ai_context", "meta"],
            )
        )
    elif visible_metrics:
        csv = ", ".join(_md_code_span(mm.name) for mm in visible_metrics)
        out_sections.append(
            f"## Metrics ({len(visible_metrics)} — names only)\n\n{csv}"
        )

    if "aggregations" in included_set:
        if dataset.aggregations:
            agg_rows: list[dict[str, Any]] = []
            for a in dataset.aggregations:
                if a.params:
                    if show_sql:
                        params = "; ".join(f"{p.name}={p.sql}" for p in a.params)
                    else:
                        params = ", ".join(p.name for p in a.params)
                else:
                    params = None
                agg_rows.append({
                    "name": a.name,
                    "expression": a.expression or "(built-in override)",
                    "params": params,
                    "description": truncate_description(
                        a.description, descriptions_max_chars,
                    ),
                    "meta": _format_meta(a.meta),
                })
            agg_columns = ["name", "expression", "params", "description", "meta"]
            if not show_sql:
                agg_columns = [c for c in agg_columns if c != "expression"]
            out_sections.append(
                f"## Aggregations ({len(agg_rows)})\n\n"
                + _markdown_table(rows=agg_rows, fields=agg_columns)
            )
    elif dataset.aggregations:
        csv = ", ".join(_md_code_span(a.name) for a in dataset.aggregations)
        out_sections.append(
            f"## Aggregations ({len(dataset.aggregations)} — names only)\n\n{csv}"
        )

    inherited_error: str | None = None
    if engine is not None and dataset.source_queries:
        relationships, inherited_error = await engine.relationships_as_read(dataset)
        dataset = dataset.model_copy(update={"relationships": relationships})
    hops, peers = await _oriented_hops(dataset, storage, failures=failures)
    origins = [_inherited_origin(dataset=dataset, hop=h) for h in hops]
    hop_contexts = [_hop_ai_context(h, dataset=dataset, peers=peers, origin=o) for h, o in zip(hops, origins)]
    if "relationships" in included_set:
        relationship_rows: list[dict[str, Any]] = []
        for h, origin, context in zip(hops, origins, hop_contexts):
            relationship_rows.append({
                "name": h.name or "",
                "to": h.to,
                "keys": "; ".join(f"{src} = {tgt}" for src, tgt in h.column_pairs),
                "condition": _condition_cell(h.condition),
                "cardinality": str(h.cardinality) if h.cardinality else "",
                "inherited": "" if origin is None else f"inherited from {origin.dataset_spelling}.{origin.relationship}",
                "ai_context": _ai_cell(context),
            })
        conditioned = ["condition"] if any(h.condition is not None for h in hops) else []
        out_sections.append(
            f"## Relationships ({len(relationship_rows)})\n\n"
            + _markdown_table(
                rows=relationship_rows,
                fields=["name", "to", "keys", *conditioned, "cardinality", *(["inherited"] if any(origins) else []),
                        "ai_context"],
            )
        )
    elif hops:
        csv = ", ".join(_md_code_span(canonical_token(h)) for h in hops)
        out_sections.append(
            f"## Relationships ({len(hops)} — names only)\n\n{csv}"
        )
    if inherited_error is not None and "relationships" in included_set:
        out_sections.append(f"> Inherited relationships could not be derived: {inherited_error}")

    sample_sql: str | None = None
    sample_data: dict[str, Any] | None = None
    sample_error: str | None = None
    # Lets JSON callers tell a count-only fallback from a complete profile.
    sample_reduced_reason: str | None = None
    if engine is not None and "samples" in included_set:
        query_args = _build_sample_query_args(
            dataset=dataset, num_rows=num_rows, metric_types=metric_types,
        )
        # Older datasets may hold ungroupable types as TEXT: retry count-only, but ONLY on that failure.
        note = ""
        try:
            try:
                sample_query = SlayerQuery.model_validate(query_args)
                sample_result = await engine.execute(
                    query=sample_query, data_source=dataset.data_source or None
                )
            except Exception as exc:
                if not _is_unsupported_grouping_error(exc):
                    raise
                minimal_args = dict(query_args)
                minimal_args["metrics"] = [{"metric": _count_star(dataset)}]
                minimal_args["dimensions"] = []
                sample_query = SlayerQuery.model_validate(minimal_args)
                try:
                    sample_result = await engine.execute(
                        query=sample_query, data_source=dataset.data_source or None
                    )
                except Exception:
                    # Report the original cause, not this second failure.
                    raise exc
                sample_reduced_reason = (
                    "at least one field's type does not support the "
                    "grouping/DISTINCT this profile uses"
                )
                note = f"\n\n_Reduced to a row count: {sample_reduced_reason}._"
            sample_sql = sample_result.sql
            cols, data = _strip_dataset_prefix(
                fields=sample_result.columns,
                data=sample_result.data,
                dataset_name=dataset.name,
            )
            sample_data = {"columns": cols, "rows": data}
            sample_result.columns = cols
            sample_result.data = data
            sample_section = f"## Data Profile\n\n{sample_result.to_markdown()}{note}"
            if show_sql and sample_sql:
                sample_section = (
                    f"## Data Profile SQL\n\n```sql\n{sample_sql}\n```\n\n"
                    + sample_section
                )
            out_sections.append(sample_section)
        except Exception as e:
            if isinstance(e, (OperationalError, DatabaseError)):
                err = _friendly_db_error(e)
            else:
                err = str(e)
            sample_error = err
            sample_section = f"## Data Profile\n\n_Error fetching data profile: {err}_"
            if show_sql and sample_sql:
                sample_section = (
                    f"## Data Profile SQL\n\n```sql\n{sample_sql}\n```\n\n"
                    + sample_section
                )
            out_sections.append(sample_section)

    learnings = Learnings.none()
    if "learnings" in included_set:
        learnings = await find_learnings(storage, wanted=dataset_ids(dataset), compact=False,
                                         max_chars=descriptions_max_chars, failures=failures, flavor=flavor,
                                         engine=statement_engine or engine)
        if learnings.memories:
            out_sections.append(learnings.markdown())

    saved_queries: list[dict[str, Any]] = []
    if "saved_queries" in included_set:
        peers = await load_visible_datasets(storage, dataset.data_source, failures=failures)
        saved_queries = saved_queries_index(peers, max_chars=descriptions_max_chars).get(dataset.name, [])
        if saved_queries:
            out_sections.append(_saved_queries_markdown(saved_queries))

    footer = _render_inspect_footer(
        included=included,
        names_only=names_only_sections,
        omitted=omitted_sections,
        unknown=unknown,
    )

    if fmt == "json":
        payload: dict[str, Any] = {
            "dataset_name": dataset.name,
            "description": truncated_dataset_desc,
            **agent_context_payload(dataset.ai_context, compact=False, max_chars=descriptions_max_chars),
            **model_context_payload(model_context, max_chars=descriptions_max_chars),
            "data_source": dataset.data_source,
            "source_type": _source_type_for(dataset),
        }
        if show_sql:
            payload["source"] = dataset.source
        payload["primary_key"] = list(dataset.primary_key)
        payload["unique_keys"] = [list(k) for k in dataset.unique_keys]
        if dataset.range_keys:
            payload["range_keys"] = [k.model_dump(mode="json") for k in dataset.range_keys]
        payload["nonportable_extensions"] = dataset.nonportable_extensions
        if backing_info is not None:
            payload["backing_query"] = backing_info
        payload["default_time_dimension"] = dataset.default_time_dimension
        payload["hidden"] = dataset.hidden
        payload["access_tags"] = dataset.access_tags
        payload["meta"] = dataset.meta
        payload["row_count"] = row_count
        if show_sql:
            payload["filter"] = dataset.filters

        # Fields
        if "fields" in included_set:
            col_payloads: list[dict[str, Any]] = []
            for c in visible_fields:
                sampled_col = sampled_by_name.get(c.name)
                col_payloads.append({
                    "name": c.name,
                    "datatype": str(c.datatype),
                    **({"element_type": str(c.element_type)} if c.element_type is not None else {}),
                    # Opaque fields only (see _render_field_type).
                    **(
                        {"db_type": c.db_type, "queryable": False}
                        if c.datatype is not None and c.datatype.is_opaque else {}
                    ),
                    **({"granularity": str(c.granularity)} if c.granularity is not None else {}),
                    **({"time_zone": c.time_zone} if c.time_zone is not None else {}),
                    **({"sql": c.definition_sql} if show_sql else {}),
                    "allowed_aggregations": c.allowed_aggregations,
                    **({"filter": c.filter} if show_sql else {}),
                    "label": c.label,
                    **_presentation(c),
                    **_dimension_payload(c),
                    **({"non_null": evidence} if (evidence := _non_null_evidence(dataset, c)) else {}),
                    "description": truncate_description(
                        c.description, descriptions_max_chars,
                    ),
                    **agent_context_payload(c.ai_context, compact=False, max_chars=descriptions_max_chars),
                    "meta": c.meta,
                    "nonportable_extensions": c.nonportable_extensions,
                    "sampled": sampled_col.sampled if sampled_col is not None else None,
                    # Structured top-50 + cardinality: JSON shape only.
                    "sampled_values": sampled_col.sampled_values if sampled_col is not None else None,
                    "distinct_count": sampled_col.distinct_count if sampled_col is not None else None,
                })
            payload["fields"] = col_payloads
        elif visible_fields:
            payload["fields_names"] = [c.name for c in visible_fields]

        # Metrics
        if "metrics" in included_set:
            payload["metrics"] = [
                {
                    "name": mm.name,
                    "expression": mm.text,
                    "label": mm.label,
                    **_presentation(mm),
                    "description": truncate_description(
                        mm.description, descriptions_max_chars,
                    ),
                    **agent_context_payload(mm.ai_context, compact=False, max_chars=descriptions_max_chars),
                    "meta": mm.meta,
                    "nonportable_extensions": mm.nonportable_extensions,
                }
                for mm in visible_metrics
            ]
        elif visible_metrics:
            payload["metrics_names"] = [mm.name for mm in visible_metrics]

        # Aggregations
        if "aggregations" in included_set:
            payload["aggregations"] = [
                {
                    "name": a.name,
                    **({"expression": a.expression} if show_sql else {}),
                    "params": [
                        ({"name": p.name, "sql": p.sql} if show_sql else {"name": p.name})
                        for p in (a.params or [])
                    ],
                    "description": truncate_description(
                        a.description, descriptions_max_chars,
                    ),
                    "meta": a.meta,
                }
                for a in dataset.aggregations
            ]
        elif dataset.aggregations:
            payload["aggregations_names"] = [a.name for a in dataset.aggregations]

        # Relationships — declared outgoing plus reverse-reachable incoming, oriented.
        if "relationships" in included_set:
            payload["relationships"] = [
                {
                    "name": h.name,
                    "to": h.to,
                    "from_columns": [src for src, _ in h.column_pairs],
                    "to_columns": [tgt for _, tgt in h.column_pairs],
                    **({} if h.condition is None else {"condition": _condition_data(h.condition)}),
                    "cardinality": h.cardinality,
                    **({} if origin is None else {
                        "inherited": True,
                        "inherited_from": {"dataset": origin.dataset_spelling, "relationship": origin.relationship},
                    }),
                    **agent_context_payload(context, compact=False, max_chars=descriptions_max_chars),
                }
                for h, origin, context in zip(hops, origins, hop_contexts)
            ]
            if dataset.source_queries:
                payload["inherited_relationships_error"] = inherited_error
        elif hops:
            payload["relationships_names"] = [canonical_token(h) for h in hops]

        # Samples
        if "samples" in included_set:
            payload["sample_data"] = sample_data
            payload["sample_data_error"] = sample_error
            payload["sample_data_reduced"] = sample_reduced_reason is not None
            payload["sample_data_reduced_reason"] = sample_reduced_reason
            if show_sql and sample_sql:
                payload["sample_sql"] = sample_sql

        learnings.into(payload)

        if saved_queries:
            payload["saved_queries"] = saved_queries

        # Top-level gating-state arrays (only when non-empty)
        if names_only_sections:
            payload["names_only_sections"] = names_only_sections
        if omitted_sections:
            payload["omitted_sections"] = omitted_sections
        if unknown:
            payload["unknown_sections"] = unknown

        return json.dumps(payload, indent=2, default=str)

    if footer:
        out_sections.append(footer)
    return "\n\n".join(out_sections)
