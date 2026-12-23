"""Shared renderers for the ``inspect`` collection views.

A null/omitted ``reference`` on ``inspect`` renders the *collection* at an
``entity_type``. These pure renderers are the single code path shared by the
``inspect`` collection dispatch AND the ``datasets_summary`` / ``list_datasources``
MCP tools (kept as thin aliases), guaranteeing byte-identical output.

``slayer.inspect`` must NOT import ``slayer.mcp`` (cycle avoidance); the shared
markdown/skeleton helpers live in ``slayer.inspect.dataset_render``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel

from slayer.core.keys import display_token
from slayer.core.ossie_content import AIContext, ai_instructions
from slayer.core.relationship_walker import addressable_token, neighbors
from slayer.core.models import SlayerDataset, field_type_text, listed
from slayer.core.semantic_model import ModelScopedMetric
from slayer.core.document_text import parse_document_text
from slayer.core.errors import OssieDocumentInvalidError, UnreadableDocumentError
from slayer.search.render import document_ai_context, document_description, expression_text
from slayer.storage.base import StorageBackend
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine
from slayer.inspect.composite_render import presented
from slayer.inspect.dataset_render import (
    _markdown_table,
    dataset_skeleton_fields,
    saved_queries_index,
)
from slayer.inspect.truncation import truncate_description

class ModelSummary(BaseModel):
    """A semantic model of a datasource as ``datasets_summary`` lists it."""

    name: str
    description: str | None = None
    ai_context: AIContext | None = None


async def model_summaries(storage: StorageBackend, data_source: str) -> list[ModelSummary]:
    """Each semantic model of ``data_source``, by name; an unreadable one by name alone."""
    out: list[ModelSummary] = []
    for _, name in sorted(await storage.list_semantic_models(data_source=data_source)):
        try:
            text = await storage.get_semantic_model_text(name, data_source=data_source)
            doc = parse_document_text(text) if text else {}
        except (UnreadableDocumentError, OssieDocumentInvalidError):
            doc = {}
        doc = doc if isinstance(doc, dict) else {}
        out.append(ModelSummary(name=name, description=document_description(doc), ai_context=document_ai_context(doc)))
    return out


def _instructions(desc, entity: Any) -> dict[str, Any]:
    """``entity``'s instructions under ``instructions``, cut like its description; empty when it has none."""
    instructions = desc(ai_instructions(entity.ai_context))
    return {"instructions": instructions} if instructions else {}


def _models_payload(models: list[ModelSummary], *, desc) -> list[dict[str, Any]]:
    return [{"name": m.name, **({"description": desc(m.description)} if m.description else {}),
             **_instructions(desc, m)} for m in models]


def _models_markdown(models: list[ModelSummary], *, desc) -> str:
    """The semantic models section; empty without any."""
    if not models:
        return ""
    lines = []
    for m in _models_payload(models, desc=desc):
        parts = [p for p in (m.get("description"), m.get("instructions") and f"Instructions: {m['instructions']}") if p]
        lines.append(f"- `{m['name']}`" + (f" — {'; '.join(parts)}" if parts else ""))
    return "## Semantic models\n" + "\n".join(lines)


# markdown rule separating per-datasource blocks in compact=False collections
# (same rule the batch view uses between per-id blocks).
BLOCK_SEP = "\n\n---\n\n"

_NO_DATASOURCES = (
    "No datasources configured. Use create_datasource to add a database "
    "connection."
)
_NO_DATASOURCES_READ_ONLY = "No datasources configured."


def _visible_field_count(dataset: SlayerDataset) -> int:
    return len(dataset.listed_fields)


def _relationship_targets(
    dataset: SlayerDataset, all_datasets: list[SlayerDataset] | None = None
) -> list[str]:
    """The hop token of every one-hop neighbour, in either direction, and each unaddressable neighbour
    marked ambiguous; with ``all_datasets`` reverse-reachable neighbours are included, else only declared
    forward targets. The spine's virtual edges are left out (its description names its wiring)."""
    if is_spine(dataset):
        return []
    datasets_by_name = {m.name: m for m in (all_datasets or [dataset])}
    datasets_by_name.setdefault(dataset.name, dataset)
    tokens: set[str] = set()
    ambiguous: set[str] = set()
    for hop in neighbors(dataset=dataset, datasets_by_name=datasets_by_name):
        if hop.to == TIME_SPINE_DATASET:
            continue
        token = addressable_token(current=dataset, edge=hop, datasets_by_name=datasets_by_name)
        if token is None:
            ambiguous.add(hop.to)
        else:
            tokens.add(display_token(token))
    return sorted(tokens) + [f"{t} (ambiguous: name the edges)" for t in sorted(ambiguous)]


async def with_relationships_as_read(
    datasets: list[SlayerDataset], engine: Any,
) -> tuple[list[SlayerDataset], dict[str, str]]:
    """``datasets`` with each query-backed one's inherited edges merged in (none without an ``engine``), and why
    a dataset's could not be derived, by dataset name."""
    if engine is None:
        return datasets, {}
    out: list[SlayerDataset] = []
    errors: dict[str, str] = {}
    for m in datasets:
        if m.source_queries:
            relationships, error = await engine.relationships_as_read(m)
            m = m.model_copy(update={"relationships": relationships})
            if error is not None:
                errors[m.name] = error
        out.append(m)
    return out, errors


def _inherited_payload(m: SlayerDataset, errors: Mapping[str, str]) -> dict[str, Any]:
    """A query-backed dataset's inherited edges with their source edges, and why they could not be derived."""
    if not m.source_queries:
        return {}
    return {
        "inherited_relationships": [
            {"name": j.name, "to": j.to,
             "inherited_from": {"dataset": o.dataset_spelling, "relationship": o.relationship}}
            for j in m.relationships if (o := j.inherited_from) is not None
        ],
        "inherited_relationships_error": errors.get(m.name),
    }


def _inherited_lines(m: SlayerDataset, errors: Mapping[str, str]) -> list[str]:
    """Markdown twin of ``_inherited_payload``."""
    if not m.source_queries:
        return []
    listed = [f"`{j.name or j.to}` (inherited from `{o.dataset_spelling}.{o.relationship}`)"
              for j in m.relationships if (o := j.inherited_from) is not None]
    lines = [f"Inherited relationships: {', '.join(listed)}"] if listed else []
    if m.name in errors:
        lines.append(f"Inherited relationships unavailable: {errors[m.name]}")
    return lines


# ---------------------------------------------------------------------------
# datasets_summary — extracted verbatim from the MCP tool (byte-identical)
# ---------------------------------------------------------------------------


async def render_datasource_summary(
    *,
    storage: StorageBackend,
    datasource_name: str,
    datasets: list[SlayerDataset],
    fmt: str,
    compact: bool,
    descriptions_max_chars: int | None = None,
    inherited_errors: Mapping[str, str] | None = None,
) -> str:
    """``datasets_summary`` of a datasource from its read ``datasets`` and what its storage holds besides them."""
    return render_datasets_summary(
        datasource_name=datasource_name, datasets=datasets, fmt=fmt, compact=compact,
        descriptions_max_chars=descriptions_max_chars, inherited_errors=inherited_errors,
        model_metrics=[m for m in await storage.list_model_scoped_metrics(datasource_name) if listed(m)],
        ignored=await storage.ignored_entities(datasource_name),
        semantic_models=await model_summaries(storage, datasource_name),
    )


def render_datasets_summary(
    *,
    datasource_name: str,
    datasets: list[SlayerDataset],
    fmt: str,
    compact: bool,
    descriptions_max_chars: int | None = None,
    inherited_errors: Mapping[str, str] | None = None,
    model_metrics: list[ModelScopedMetric] | None = None,
    ignored: list[str] | None = None,
    semantic_models: list[ModelSummary] | None = None,
) -> str:
    """Render a datasource's (already hidden-filtered + name-sorted) datasets and its model-scoped metrics.

    Extracted from ``mcp/server.py::datasets_summary`` so both the tool and the
    ``inspect`` dataset collection (compact=False) render through one path. With
    ``descriptions_max_chars=None`` the output is byte-identical to the tool. ``ignored`` lists the stored entities
    loaded inert; ``semantic_models`` the datasource's models, each listed once.
    """
    datasets = presented(datasets)
    if ignored:
        rendered = render_datasets_summary(datasource_name=datasource_name, datasets=datasets, fmt=fmt,
                                           compact=compact, descriptions_max_chars=descriptions_max_chars,
                                           inherited_errors=inherited_errors, model_metrics=model_metrics,
                                           semantic_models=semantic_models)
        if fmt == "json":
            return json.dumps({**json.loads(rendered), "ignored_entities": list(ignored)}, indent=2)
        return rendered + "\n\n## Ignored stored entities\n" + "\n".join(f"- {line}" for line in ignored)
    if not (datasets or model_metrics or semantic_models):
        # An empty datasource must still emit valid JSON under fmt="json"
        # (a plain-text sentinel would break json.loads for the caller).
        if fmt == "json":
            return json.dumps(
                {"datasource_name": datasource_name, "dataset_count": 0, "datasets": []},
                indent=2,
            )
        return f"Datasource '{datasource_name}' has no datasets."
    desc = _desc_fn(descriptions_max_chars)
    errors = inherited_errors or {}
    if fmt == "json":
        out = json.loads(_datasets_summary_json(
            datasource_name=datasource_name, datasets=datasets, compact=compact,
            desc=desc, errors=errors,
        ))
        if model_metrics:
            out["model_scoped_metrics"] = [_model_metric_payload(m, compact=compact, desc=desc) for m in model_metrics]
        if semantic_models:
            out["semantic_models"] = _models_payload(semantic_models, desc=desc)
        return json.dumps(out, indent=2)
    text = _datasets_summary_markdown(
        datasource_name=datasource_name, datasets=datasets, compact=compact,
        desc=desc, errors=errors, models=_models_markdown(semantic_models or [], desc=desc),
    )
    return text + _model_metrics_markdown(model_metrics or [], compact=compact, desc=desc)


def _model_metric_payload(metric: ModelScopedMetric, *, compact: bool, desc) -> dict[str, Any]:
    payload: dict[str, Any] = {"name": metric.name, "semantic_model": metric.semantic_model}
    if not compact:
        payload.update(expression=expression_text(metric.expression), description=desc(metric.description),
                       **_instructions(desc, metric))
    return payload


def _model_metrics_markdown(metrics: list[ModelScopedMetric], *, compact: bool, desc) -> str:
    """The model-scoped metrics section; empty without any."""
    if not metrics:
        return ""
    if compact:
        return "\n\n## Model-scoped metrics\n" + ", ".join(f"`{m.name}` ({m.semantic_model})" for m in metrics)
    rows = [{"name": m.name, "semantic_model": m.semantic_model, "expression": expression_text(m.expression),
             "description": desc(m.description), **_instructions(desc, m)} for m in metrics]
    return "\n\n## Model-scoped metrics\n\n" + _markdown_table(
        rows=rows, fields=["name", "semantic_model", "expression", "description", "instructions"])


def _desc_fn(descriptions_max_chars: int | None):
    def _desc(text: str | None) -> str | None:
        return truncate_description(text, descriptions_max_chars)
    return _desc


def _datasets_summary_json(
    *, datasource_name: str, datasets: list[SlayerDataset], compact: bool, desc, errors: Mapping[str, str],
) -> str:
    if compact:
        dataset_payload = [
            {
                "name": m.name,
                "description": desc(m.description),
                **_instructions(desc, m),
                "field_count": _visible_field_count(m),
                "metric_names": [mm.name for mm in m.listed_metrics],
                "relationships_to": _relationship_targets(m, datasets),
                **({"semantic_model": m.semantic_model} if m.semantic_model else {}),
                **_inherited_payload(m, errors),
            }
            for m in datasets
        ]
    else:
        dataset_payload = [
            {
                "name": m.name,
                "description": desc(m.description),
                **_instructions(desc, m),
                "fields": [
                    {
                        "name": c.name,
                        "datatype": str(c.datatype),
                        **({"element_type": str(c.element_type)} if c.element_type is not None else {}),
                        "description": desc(c.description),
                        **_instructions(desc, c),
                    }
                    for c in m.listed_fields
                ],
                "metrics": [
                    {
                        "name": mm.name,
                        "expression": mm.text,
                        "description": desc(mm.description),
                        **_instructions(desc, mm),
                    }
                    for mm in m.listed_metrics
                ],
                "relationships_to": _relationship_targets(m, datasets),
                **({"semantic_model": m.semantic_model} if m.semantic_model else {}),
                **_inherited_payload(m, errors),
            }
            for m in datasets
        ]
    return json.dumps(
        {
            "datasource_name": datasource_name,
            "dataset_count": len(datasets),
            "datasets": dataset_payload,
        },
        indent=2,
    )


def _datasets_summary_markdown(
    *, datasource_name: str, datasets: list[SlayerDataset], compact: bool, desc, errors: Mapping[str, str],
    models: str = "",
) -> str:
    sections: list[str] = [
        f"# Datasource: `{datasource_name}` — {len(datasets)} dataset(s)", *([models] if models else []),
    ]
    for m in datasets:
        dataset_lines: list[str] = [f"## `{m.name}`"]
        if m.description:
            dataset_lines.append(desc(m.description) or "")
        if instructions := _instructions(desc, m):
            dataset_lines.append(f"Instructions: {instructions['instructions']}")
        if m.semantic_model:
            dataset_lines.append(f"Semantic model: `{m.semantic_model}`")
        if compact:
            _append_compact_dataset_lines(
                dataset_lines=dataset_lines, m=m, all_datasets=datasets,
            )
        else:
            _append_verbose_dataset_lines(
                dataset_lines=dataset_lines, m=m, desc=desc, all_datasets=datasets,
            )
        dataset_lines.extend(_inherited_lines(m, errors))
        sections.append("\n".join(dataset_lines))
    return "\n\n".join(sections)


def _append_compact_dataset_lines(
    *, dataset_lines: list[str], m: SlayerDataset,
    all_datasets: list[SlayerDataset] | None = None,
) -> None:
    dataset_lines.append(f"Fields: {_visible_field_count(m)}")
    metric_names = ", ".join(mm.name for mm in m.listed_metrics if mm.name is not None)
    dataset_lines.append(f"Metrics: {metric_names}")
    targets = _relationship_targets(m, all_datasets)
    if targets:
        rendered = ", ".join(f"`{t}`" for t in targets)
        dataset_lines.append(f"Relationships to: {rendered}")
    else:
        dataset_lines.append("Relationships to: _(none)_")


def _append_verbose_dataset_lines(
    *, dataset_lines: list[str], m: SlayerDataset, desc,
    all_datasets: list[SlayerDataset] | None = None,
) -> None:
    col_rows = [
        {"name": c.name, "datatype": field_type_text(c), "description": desc(c.description), **_instructions(desc, c)}
        for c in m.listed_fields
    ]
    dataset_lines.extend([
        f"**Fields ({len(col_rows)}):**",
        "",
        _markdown_table(rows=col_rows, fields=["name", "datatype", "description", "instructions"]),
        "",
    ])

    metric_rows = [
        {"name": mm.name, "expression": mm.text, "description": desc(mm.description), **_instructions(desc, mm)}
        for mm in m.listed_metrics
    ]
    dataset_lines.extend([
        f"**Metrics ({len(metric_rows)}):**",
        "",
        _markdown_table(rows=metric_rows, fields=["name", "expression", "description", "instructions"]),
        "",
    ])

    targets = _relationship_targets(m, all_datasets)
    if targets:
        rendered = ", ".join(f"`{t}`" for t in targets)
        dataset_lines.append(f"**Relationships to:** {rendered}")
    else:
        dataset_lines.append("**Relationships to:** _(none)_")
    warned = [(kind, e) for kind, entities in (("field", m.fields), ("metric", m.metrics))
              for e in entities if e.load_warning]
    if warned:
        dataset_lines.extend(["", "**Load warnings:**",
                              *(f"- {kind} `{e.name}`: {e.load_warning}" for kind, e in warned)])


# ---------------------------------------------------------------------------
# Dataset collection — compact=True one-liner index
# ---------------------------------------------------------------------------

# A per-DS group is (data_source, datasets) where ``datasets is None`` marks a
# datasource whose config failed to load (invalid-config tolerance).
DatasetGroup = tuple[str, list[SlayerDataset] | None]


def render_dataset_oneliner_index(
    *,
    groups: list[DatasetGroup],
    fmt: str,
    warnings: list[str],
    inherited_errors: Mapping[str, Mapping[str, str]] | None = None,
) -> str:
    """The compact=True dataset collection: one terse line per dataset, grouped by
    datasource. Deliberately terser than ``datasets_summary`` (scales to large
    catalogs)."""
    errors = inherited_errors or {}
    groups = [(ds, presented(datasets) if datasets is not None else None) for ds, datasets in groups]
    if fmt == "json":
        return _oneliner_index_json(groups=groups, warnings=warnings, errors=errors)
    return _oneliner_index_markdown(groups=groups, warnings=warnings, errors=errors)


def _oneliner_index_json(
    *, groups: list[DatasetGroup], warnings: list[str], errors: Mapping[str, Mapping[str, str]],
) -> str:
    entries: list[dict[str, Any]] = []
    for ds, datasets in groups:
        if datasets is None:
            entries.append(
                {"data_source": ds, "error": "invalid config", "datasets": []}
            )
            continue
        entries.append({
            "data_source": ds,
            "dataset_count": len(datasets),
            "datasets": [
                {
                    "name": m.name,
                    "field_count": _visible_field_count(m),
                    "relationships_to": _relationship_targets(m, datasets),
                    **({"composite": m.description} if m.composite is not None else {}),
                    **_inherited_payload(m, errors.get(ds, {})),
                }
                for m in datasets
            ],
        })
    return json.dumps({
        "entity_type": "dataset",
        "collection": True,
        "datasources": entries,
        "warnings": warnings,
    }, indent=2, default=str)


def _oneliner_index_markdown(
    *, groups: list[DatasetGroup], warnings: list[str], errors: Mapping[str, Mapping[str, str]],
) -> str:
    blocks: list[str] = []
    for ds, datasets in groups:
        if datasets is None:
            blocks.append(f"# Datasource: `{ds}` — (ERROR: invalid config)")
            continue
        lines = [f"# Datasource: `{ds}` — {len(datasets)} dataset(s)"]
        for m in datasets:
            relationships = _relationship_targets(m, datasets)
            relationships_str = (
                ", ".join(f"`{t}`" for t in relationships) if relationships else "_(none)_"
            )
            composite = f" — {m.description}" if m.composite is not None and m.description else ""
            lines.append(
                f"- `{m.name}` ({_visible_field_count(m)} fields; "
                f"relationships: {relationships_str}){composite}"
            )
            lines.extend(f"  - {line}" for line in _inherited_lines(m, errors.get(ds, {})))
        blocks.append("\n".join(lines))
    body = "\n\n".join(blocks)
    if warnings:
        warn_block = "\n".join(f"> Warning: {w}" for w in warnings)
        return f"{body}\n\n{warn_block}" if body else warn_block
    return body


# ---------------------------------------------------------------------------
# Datasource collection — compact=True listing (list_datasources alias)
# ---------------------------------------------------------------------------

# A datasource pair is (name, type) where ``type is None`` marks an
# invalid-config datasource.
DatasourcePair = tuple[str, str | None]


def render_datasource_list(
    *,
    pairs: list[DatasourcePair],
    fmt: str,
    warnings: list[str] | None = None,
    read_only: bool = False,
) -> str:
    """The compact=True datasource collection. In markdown this is byte-identical
    to the ``list_datasources`` tool (the tool delegates here); ``read_only`` names no write tool."""
    if fmt == "json":
        entries: list[dict[str, Any]] = []
        for name, ds_type in pairs:
            if ds_type is None:
                entries.append({"name": name, "error": "invalid config"})
            else:
                entries.append({"name": name, "type": ds_type})
        return json.dumps({
            "entity_type": "datasource",
            "collection": True,
            "datasources": entries,
            "warnings": warnings or [],
        }, indent=2)

    if not pairs:
        return _NO_DATASOURCES_READ_ONLY if read_only else _NO_DATASOURCES
    lines = [
        f"- {name} ({ds_type})" if ds_type is not None
        else f"- {name} (ERROR: invalid datasource config)"
        for name, ds_type in pairs
    ]
    return "\n".join(lines)


def datasource_skeleton_fields(
    *,
    name: str,
    description: str | None,
    datasets: list[SlayerDataset],
    descriptions_max_chars: int | None,
) -> dict[str, Any]:
    """The datasource compact=False JSON per-DS element: name + description +
    per-dataset skeletons."""
    saved = saved_queries_index(datasets, max_chars=descriptions_max_chars)
    return {
        "name": name,
        "description": truncate_description(description, descriptions_max_chars),
        "datasets": [
            dataset_skeleton_fields(
                dataset=m, max_chars=descriptions_max_chars, saved_queries=saved.get(m.name),
            )
            for m in datasets
        ],
    }
