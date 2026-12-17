"""A datasource stored before ``ARRAY_AGG`` took SQL's meaning: each document entity whose core expression reads
``ARRAY_AGG(DISTINCT x)`` keeps ``collect(x)``'s meaning in a fingerprinted ``SLAYER`` override, its core text never
touched; text a ``SLAYER`` entry holds is SLayer's own and is rewritten in place. In memory on every load until
``slayer storage upgrade`` persists it and stamps the datasource config.

Pure: the storage gates it on the stored config version."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from slayer.core import slayer_extension as ext
from slayer.core.field_expression import portable_text
from slayer.core.models import DatasetMetric, name_problem
from slayer.core.ossie_expression import OSIExpression
from slayer.core.semantic_model import OssieExpression
from slayer.core.syntax import text_references
from slayer.storage.array_agg_migration import upgraded_expression
from slayer.storage.document_keys import CURRENT_KEYS
from slayer.storage.document_mapping import runnable_field, set_slayer, slayer_data
from slayer.storage.mode_b_texts import distinct_array_aggs_as_collect, rewrite_query_doc
from slayer.storage.semantic_models import runnable_metric
from slayer.storage.stored_layout import Folder, FolderWrite, classify, parsed_shared, rewritten
from slayer.sql.ossie_dialects import expression_digest, ossie_token, source_digest

__all__ = ["ARRAY_AGG_HOLD_VERSION", "held_collect_write", "held_collects"]

#: The first datasource config version whose documents' ``ARRAY_AGG`` has SQL's meaning.
ARRAY_AGG_HOLD_VERSION = 6

def _rewritten(expression: Any) -> Any:
    """``expression`` (text, a model or its dict) with each Mode-B text's ``ARRAY_AGG(DISTINCT x)`` as ``collect(x)``;
    ``expression`` itself when none is."""
    if isinstance(expression, BaseModel):
        dumped = expression.model_dump(mode="json", exclude_none=True)
        out = upgraded_expression(dumped)
        return expression if out is dumped else type(expression).model_validate(out)
    return upgraded_expression(expression)


def _digest(entity: dict[str, Any]) -> Any:
    return expression_digest(OSIExpression.model_validate(entity.get("expression") or {}))


def _payload(entity: dict[str, Any]) -> tuple[ext.Payload | None, bool]:
    """``entity``'s decoded ``SLAYER`` payload (``None``: none, or one that does not decode) and whether it matches."""
    data = slayer_data(entity)
    if data is None:
        return None, False
    try:
        payload = ext.decode(data)
    except ValueError:
        return None, False
    return payload, ext.matches(payload, ossie=_digest(entity)) and not payload.legacy_sql


def _held_field(field: dict[str, Any], *, target: str) -> dict[str, Any]:
    payload, matched = _payload(field)
    if payload is not None and not (matched and isinstance(payload, ext.FieldPayload)):
        return field
    if isinstance(payload, ext.FieldPayload) and payload.field.expression is not None:
        expression = _rewritten(payload.field.expression)
        if expression is payload.field.expression:
            return field
    else:
        try:
            loaded, _ = runnable_field(OssieExpression.model_validate(field.get("expression") or {}), target=target)
        except ValueError:
            return field
        expression = _rewritten(loaded)
        if expression is loaded:
            return field
    content = payload.field if isinstance(payload, ext.FieldPayload) else ext.FieldContent()
    out = dict(field)
    set_slayer(out, ext.encode(ext.FieldPayload(entity=str(field.get("name")),
                                                field=content.model_copy(update={"expression": expression})),
                               ossie=_digest(field)))
    return out


def _aggregations(dataset: Any) -> list[str]:
    """The aggregations ``dataset``'s ``SLAYER`` entry declares."""
    data = slayer_data(dataset) if isinstance(dataset, dict) else None
    try:
        payload = ext.decode(data) if data is not None else None
    except ValueError:
        return []
    return [a.name for a in payload.aggregations] if isinstance(payload, ext.DatasetPayload) else []


def _held_metric(metric: dict[str, Any], *, home: str, target: str, aggregations: list[str]) -> dict[str, Any]:
    payload, matched = _payload(metric)
    if payload is not None and not (matched and isinstance(payload, ext.MetricPayload)):
        return metric
    if isinstance(payload, ext.MetricPayload):
        expression = _rewritten(payload.metric.expression)
        if expression is payload.metric.expression:
            return metric
        held = payload.model_copy(update={"metric": payload.metric.model_copy(update={"expression": expression})})
    else:
        try:
            loaded, problem = runnable_metric(OssieExpression.model_validate(metric.get("expression") or {}),
                                              target=target, aggregations=aggregations)
        except ValueError:
            return metric
        text = portable_text(loaded)
        if problem is not None or text is None or distinct_array_aggs_as_collect(text) == text:
            return metric
        name = str(metric.get("name"))
        if name_problem("metric", name) is not None:  # loaded inert, so it holds nothing
            return metric
        held = ext.MetricPayload(entity=name, dataset=home,
                                 metric=DatasetMetric(name=name, expression=distinct_array_aggs_as_collect(text)))
    out = dict(metric)
    set_slayer(out, ext.encode(held, ossie=_digest(metric)))
    return out


def _held_stage(stage: Any) -> Any:
    return rewrite_query_doc(stage, distinct_array_aggs_as_collect, keys=CURRENT_KEYS) if isinstance(stage, dict) \
        else stage


def _held_dataset_payload(dataset: dict[str, Any], *, reader: str) -> dict[str, Any]:
    """``dataset`` with the text its matching ``SLAYER`` entry holds rewritten."""
    data = slayer_data(dataset)
    if data is None or "source" not in dataset:
        return dataset
    digest = source_digest(dataset["source"], reader=reader)
    try:
        payload = ext.decode(data)
    except ValueError:
        return dataset
    if not isinstance(payload, ext.DatasetPayload) or payload.legacy_sql or not ext.matches(payload, ossie=digest):
        return dataset
    source = payload.source
    held = payload.model_copy(update={
        "fields": [f.model_copy(update={"expression": _rewritten(f.expression)}) for f in payload.fields],
        "metrics": [m.model_copy(update={"expression": _rewritten(m.expression)}) for m in payload.metrics],
        "source": source.model_copy(update={
            "filters": None if source.filters is None else [distinct_array_aggs_as_collect(f) for f in source.filters],
            "source_queries": None if source.source_queries is None else [
                _held_stage(q) for q in source.source_queries]}),
    })
    if held.content() == payload.content():
        return dataset
    out = dict(dataset)
    set_slayer(out, ext.encode(held, ossie=digest))
    return out


def _held_members(node: dict[str, Any], key: str, held: Any) -> dict[str, Any]:
    items = node.get(key)
    if not isinstance(items, list):
        return node
    out = [held(i) if isinstance(i, dict) else i for i in items]
    return node if all(a is b for a, b in zip(out, items)) else {**node, key: out}


def _held_dataset(dataset: Any, *, reader: str, target: str) -> Any:
    if not isinstance(dataset, dict):
        return dataset
    home = str(dataset.get("name"))
    aggregations = _aggregations(dataset)
    out = _held_members(dataset, "fields", lambda f: _held_field(f, target=target))
    out = _held_members(out, "metrics", lambda m: _held_metric(m, home=home, target=target,
                                                               aggregations=aggregations))
    return _held_dataset_payload(out, reader=reader)


def _model_home(metric: dict[str, Any], *, datasets: list[str]) -> str:
    """The dataset a model-scoped metric's override names: the first it qualifies a name by, else the first one."""
    expression = metric.get("expression")
    texts = [str(expression.get("sql") or ""), *(str(e.get("expression")) for e in expression.get(
        "nonportable_dialects") or [] if isinstance(e, dict))] if isinstance(expression, dict) else [str(expression)]
    named = {n.casefold(): n for n in datasets}
    heads = (parts[0] for t in texts for parts, _ in text_references(t) if len(parts) > 1)
    return next((named[q.casefold()] for q in heads if q.casefold() in named), datasets[0] if datasets else "")


def _held_document_payload(doc: dict[str, Any]) -> dict[str, Any]:
    data = slayer_data(doc)
    if data is None:
        return doc
    try:
        payload = ext.decode(data)
    except ValueError:
        return doc
    if not isinstance(payload, ext.DocumentPayload) or not ext.matches(payload, ossie=doc.get("name")):
        return doc
    held = payload.model_copy(update={"metrics": [m.model_copy(update={"expression": _rewritten(m.expression)})
                                                  for m in payload.metrics]})
    if held.content() == payload.content():
        return doc
    out = dict(doc)
    set_slayer(out, ext.encode(held, ossie=doc.get("name")))
    return out


def held_collects(document: Any, *, ds_type: str | None, reader: str) -> Any:
    """A model document (its datasets inline or resolved) with every ``ARRAY_AGG(DISTINCT x)`` reading held as
    ``collect(x)``; ``document`` itself when none is."""
    if not isinstance(document, dict):
        return document
    target = ossie_token(ds_type)
    out = _held_members(document, "datasets", lambda d: _held_dataset(d, reader=reader, target=target))
    names = [d["name"] for d in out.get("datasets") or [] if isinstance(d, dict) and isinstance(d.get("name"), str)]
    declared = [a for d in out.get("datasets") or [] for a in _aggregations(d)]
    out = _held_members(out, "metrics", lambda m: _held_metric(m, home=_model_home(m, datasets=names), target=target,
                                                               aggregations=declared))
    return _held_document_payload(out)


def held_collect_write(folder: Folder, *, ds_type: str | None, reader: str) -> FolderWrite:
    """The write persisting the held readings in every document of ``folder``; each text keeps its comments and
    formatting."""
    layout = classify(folder)
    write = FolderWrite()
    target = ossie_token(ds_type)
    for file in sorted(folder.texts):
        held, reasons = parsed_shared(folder.texts[file])
        if reasons or not isinstance(held, dict):
            continue
        if file in layout.datasets:
            wanted = {**held, "dataset": _held_dataset(held.get("dataset"), reader=reader, target=target)}
            target_writes = write.writes
        elif file in layout.models.values():
            wanted = held_collects(held, ds_type=ds_type, reader=reader)
            target_writes = write.model_writes
        else:
            continue
        if wanted != held:
            target_writes[file] = rewritten(folder.texts[file], held=held, wanted=wanted)
    return write
