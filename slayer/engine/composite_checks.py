"""``validate_datasets`` for composite datasets: a complete member checked against the data, and each composite a
drift delete leaves unresolved named on it (``models/composite-datasets`` › A complete member is checked against the
data, › Drift reports a composite as a dependent)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from typing import Any, TypeVar

from slayer.core.composite import declared_names, expression_text, is_composite, resolve
from slayer.core.enums import DataType
from slayer.core.minting import mint
from slayer.core.models import SlayerDataset
from slayer.core.names import qualified_reference
from slayer.core.syntax import variable_names
# A module import: ``schema_drift`` reaches this module through the engine while it is still loading.
from slayer.live_schema import schema_drift

#: Runs a query list, returning its rows.
Execute = Callable[[list[dict[str, Any]]], Awaitable[list[dict[str, Any]]]]
_SAMPLES = 5
_Entry = TypeVar("_Entry", bound="schema_drift.DriftReportEntry")


def _plain_key(dataset: SlayerDataset, *, entry: Any, parts: Sequence[str],
               peers: dict[str, SlayerDataset]) -> list[str] | None:
    """The fields of ``dataset`` binding ``parts``: its fields, a composite's the columns of its rows."""
    columns = set(resolve(dataset, peers=peers).columns) if is_composite(dataset) else None
    values = [expression_text(entry.on.get(p)) for p in parts]
    if any(v is None or (v not in columns if columns is not None else dataset.get_field(v) is None) for v in values):
        return None
    return [v for v in values if v is not None]


def _declared(dataset: SlayerDataset, *, peers: dict[str, SlayerDataset]) -> list[str]:
    """``dataset``'s field, metric and relationship names; a composite's resolved names too."""
    own = [*(f.name for f in dataset.fields), *(m.name for m in dataset.metrics if m.name),
           *(r.name or r.to for r in dataset.relationships)]
    return [*own, *declared_names(resolve(dataset, peers=peers))] if is_composite(dataset) else own


def stated_string_problems(dataset: SlayerDataset, *, types: Mapping[str, DataType],
                           unset: Collection[str] = ()) -> list[str]:
    """Each own field of composite ``dataset`` stating ``String`` whose definition evaluates to another known type;
    ``types``: a read's planned type per ``<dataset>.<field>``; a definition reading a variable of ``unset``, which
    has no value yet, has no known type."""
    out: list[str] = []
    for field in dataset.fields:
        found = types.get(qualified_reference(dataset.name, field.name))
        stated = field.datatype is DataType.STRING and "datatype" in field.model_fields_set
        text = expression_text(field.expression)
        if text is not None and set(variable_names(text)) & set(unset):
            continue
        if stated and found is not None and found is not DataType.STRING and not found.is_opaque:
            out.append(f"field {field.name!r} states String, but its definition evaluates to {found.value}; state "
                       f"{found.value} or no datatype")
    return out


def complete_member_queries(dataset: SlayerDataset, *, peers: dict[str, SlayerDataset]) -> list[dict[str, Any]] | None:
    """The query list whose rows are the key tuples ``dataset``'s other members hold and its complete member lacks;
    ``None`` when it has no complete member, or a binding is no field."""
    definition = dataset.composite
    if definition is None or not definition.key:
        return None
    complete = next((m for m in definition.members if m.complete), None)
    if complete is None or complete.dataset is None or complete.dataset not in peers:
        return None
    parts = list(definition.key)
    held = _plain_key(peers[complete.dataset], entry=complete, parts=parts, peers=peers)
    if held is None:
        return None
    taken = {*peers, *parts, *(n for m in definition.members if m.dataset in peers
                               for n in _declared(peers[m.dataset], peers=peers))}
    stages: list[dict[str, Any]] = []
    for entry in (m for m in definition.members if not m.complete):
        member = peers.get(entry.dataset or "")
        fields = _plain_key(member, entry=entry, parts=parts, peers=peers) if member is not None else None
        if member is None or fields is None:
            return None
        edge = mint("complete", taken=taken)
        name = mint("missing", taken={*taken, edge})
        taken |= {edge, name}
        stages.append({
            "name": name, "population": member.name,
            "dimensions": [{"field": qualified_reference(member.name, f), "alias": p} for f, p in zip(fields, parts)],
            "filters": [*(f"{qualified_reference(member.name, f)} IS NOT NULL" for f in fields),
                        f"{qualified_reference(member.name, edge, held[0])} IS NULL"],
            "extensions": [{"dataset": member.name, "relationships": [{
                "name": edge, "to": complete.dataset, "from_columns": fields, "to_columns": held,
                "cardinality": "many_to_one"}]}]})
    if not stages:
        return None
    if len(stages) > 1:
        stages.append({"name": mint("missing", taken=taken), "operation": "union",
                       "inputs": [s["name"] for s in stages]})
    head = stages[-1]["name"]
    stages.append({"population": head,
                   "dimensions": [{"field": qualified_reference(head, p), "alias": p} for p in parts],
                   "order": [{"field": qualified_reference(head, p)} for p in parts]})
    return stages


async def complete_member_findings(datasets: Sequence[SlayerDataset], *, data_source: str,
                                   execute: Execute) -> list[schema_drift.CompleteMemberFinding]:
    """Each key composite's complete member checked: the key tuples another member holds that it lacks."""
    peers = {d.name: d for d in datasets}
    out: list[schema_drift.CompleteMemberFinding] = []
    for dataset in datasets:
        queries = complete_member_queries(dataset, peers=peers) if is_composite(dataset) else None
        if queries is None:
            continue
        assert dataset.composite is not None
        complete = next(m for m in dataset.composite.members if m.complete)
        try:
            rows = await execute(queries)
        except Exception as exc:  # noqa: BLE001  # a check the database refuses is listed, not fatal
            out.append(schema_drift.CompleteMemberFinding(dataset_name=dataset.name, data_source=data_source,
                                                          member=complete.name, missing=None, error=str(exc)))
            continue
        if not rows:
            continue
        parts = list(dataset.composite.key or [])
        samples = [row[parts[0]] if len(parts) == 1 else [row[p] for p in parts] for row in rows[:_SAMPLES]]
        out.append(schema_drift.CompleteMemberFinding(dataset_name=dataset.name, data_source=data_source,
                                                      member=complete.name, missing=len(rows), samples=samples))
    return out


def _after(entry: schema_drift.DriftReportEntry, peers: dict[str, SlayerDataset]) -> dict[str, SlayerDataset] | None:
    """``peers`` as ``entry`` leaves them; ``None`` for an entry that deletes nothing."""
    if isinstance(entry, schema_drift.WholeDatasetDelete):
        return {n: d for n, d in peers.items() if n != entry.dataset_name}
    if isinstance(entry, schema_drift.EditDatasetDelete) and entry.dataset_name in peers:
        dataset = peers[entry.dataset_name]
        gone_fields, gone_metrics = set(entry.remove.fields), set(entry.remove.metrics)
        return {**peers, dataset.name: dataset.model_copy(update={
            "fields": [f for f in dataset.fields if f.name not in gone_fields],
            "metrics": [m for m in dataset.metrics if m.name not in gone_metrics]})}
    return None


def with_composite_dependents(entries: list[_Entry], *, datasets: Sequence[SlayerDataset]) -> list[_Entry]:
    """``entries``, each delete naming the composites it leaves unresolved and why."""
    peers = {d.name: d for d in datasets}
    composites = [d for d in datasets if is_composite(d)]
    if not composites:
        return entries
    out: list[_Entry] = []
    for entry in entries:
        after = _after(entry, peers)
        if after is None or not isinstance(entry, (schema_drift.WholeDatasetDelete, schema_drift.EditDatasetDelete)):
            out.append(entry)
            continue
        reasons = list(entry.reasons)
        for composite in composites:
            if composite.name not in after:
                continue
            was = set(resolve(composite, peers=peers).problems)
            new = [p for p in resolve(composite, peers=after).problems if p not in was]
            if new:
                reasons.append(schema_drift.DeleteReason(target=f"dataset:{composite.name}", reason=(
                    f"composite dataset {composite.name!r} reads it and is left unresolved: {'; '.join(new)}")))
        out.append(entry.model_copy(update={"reasons": reasons}))
    return out
