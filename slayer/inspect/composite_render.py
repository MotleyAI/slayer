"""A composite dataset as ``inspect`` shows it: its resolved fields and metrics, its row definition, each member with
its binding or join and what it exposes, and its problems when unresolved (``models/composite-datasets`` › Every
dataset interface takes and shows a composite)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, InstanceOf

from slayer.core.composite import Resolution, ResolvedMember, resolve
from slayer.core.models import CompositeMember, DatasetField, DatasetMetric, RelationshipBinding, SlayerDataset
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures


class CompositeInspection(BaseModel):
    """A composite's resolution, and the dataset ``inspect`` renders for it: its own names as fields and metrics."""

    resolution: InstanceOf[Resolution]
    view: InstanceOf[SlayerDataset]

    @property
    def unresolved(self) -> bool:
        return bool(self.resolution.problems)


async def composite_inspection(dataset: SlayerDataset, *, storage: StorageBackend) -> CompositeInspection:
    """``dataset``, a composite, resolved against its datasource as ``inspect`` shows it."""
    loaded = DocumentLoadFailures().skip(await storage.load_datasets(data_source=dataset.data_source))
    resolution = resolve(dataset, peers={d.name: d for d in loaded})
    time = dataset.composite.time if dataset.composite is not None else None
    view = dataset.model_copy(update={
        "fields": resolution.fields, "metrics": resolution.metrics, "primary_key": resolution.primary_key,
        "default_time_dimension": dataset.default_time_dimension or (time.name if time is not None else None)})
    return CompositeInspection(resolution=resolution, view=view)


def _binding(value: Any) -> Any:
    if isinstance(value, RelationshipBinding):
        return {"relationship": value.relationship}
    return value


def _arity(member: ResolvedMember) -> str:
    if member.to_one is None:
        return "unproven"
    return "to-one" if member.to_one else "to-many"


def _names(dataset: SlayerDataset | None, names: list[str], *, metrics: bool) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for name in names:
        part: DatasetField | DatasetMetric | None = None
        if dataset is not None:
            part = dataset.get_metric(name) if metrics else dataset.get_field(name)
        entry: dict[str, Any] = {"name": name}
        if part is not None and part.description:
            entry["description"] = part.description
        datatype = getattr(part, "datatype", None)
        if not metrics and datatype is not None:
            entry["datatype"] = datatype.value
        out.append(entry)
    return out


def member_payload(member: ResolvedMember) -> dict[str, Any]:
    entry = member.entry
    out: dict[str, Any] = {"alias": member.alias, "dataset": member.dataset_name, "arity": _arity(member)}
    if member.base:
        out["base"] = True
    if isinstance(entry, CompositeMember):
        if entry.on:
            out["on"] = {k: _binding(v) for k, v in entry.on.items()}
        if entry.complete:
            out["complete"] = True
        if member.parent is not None:
            out["from"] = member.parent
            out["type"] = entry.type or "left"
    out["fields"] = _names(member.dataset, member.fields, metrics=False)
    out["metrics"] = _names(member.dataset, member.metrics, metrics=True)
    return out


def composite_payload(inspection: CompositeInspection) -> dict[str, Any]:
    """The JSON ``inspect`` adds for a composite."""
    resolution = inspection.resolution
    definition = resolution.definition
    rows: dict[str, Any] = {"row_definition": resolution.kind}
    if definition.key:
        rows["key"] = list(definition.key)
    if definition.shared:
        rows["shared"] = [s.model_dump(mode="json", exclude_none=True, exclude_defaults=True) | {"name": s.name}
                          for s in definition.shared]
    if definition.base is not None:
        rows["base"] = resolution.members[0].alias if resolution.members else definition.base
    if definition.relation is not None:
        rows["relation"] = definition.relation.model_dump(mode="json", exclude_none=True)
    out: dict[str, Any] = {"composite": rows, "members": [member_payload(m) for m in resolution.members]}
    if inspection.unresolved:
        out["status"] = "unresolved"
        out["problems"] = list(resolution.problems)
    return out


def composite_markdown(inspection: CompositeInspection) -> str:
    """The section ``inspect`` adds for a composite."""
    payload = composite_payload(inspection)
    rows = payload["composite"]
    lines = [f"## Composite ({rows['row_definition']})"]
    if inspection.unresolved:
        lines.append("**Unresolved** — every read through it fails until it is saved again:")
        lines += [f"- {p}" for p in payload["problems"]]
    for key in ("key", "base"):
        if key in rows:
            lines.append(f"- **{key}:** `{rows[key]}`")
    for shared in rows.get("shared", []):
        target = f" → `{shared['to']}`" if shared.get("to") else ""
        time = " (time)" if shared.get("time") else ""
        lines.append(f"- **shared:** `{shared['name']}`{target}{time}")
    lines.extend(["", "| member | dataset | on | rows | fields | metrics |", "|---|---|---|---|---|---|"])
    for m in payload["members"]:
        on = ", ".join(f"{k} = {v}" for k, v in (m.get("on") or {}).items())
        if m.get("from"):
            on = f"{m['type']} from {m['from']}: {on}"
        fields = ", ".join(f["name"] for f in m["fields"])
        metrics = ", ".join(f["name"] for f in m["metrics"])
        lines.append(f"| {m['alias']} | {m['dataset']} | {on} | {m['arity']} | {fields} | {metrics} |")
    return "\n".join(lines)


def composite_note(resolution: Resolution) -> str:
    """One line naming a composite, its row definition and members, and its problems when unresolved."""
    members = ", ".join(m.alias for m in resolution.members)
    note = f"Composite dataset by {resolution.kind} over {members}."
    if resolution.problems:
        note += " Unresolved: " + "; ".join(resolution.problems) + "."
    return note


def presented(datasets: list[SlayerDataset]) -> list[SlayerDataset]:
    """``datasets`` as listings show them: each composite with its resolved fields and metrics, described as one."""
    peers = {d.name: d for d in datasets}
    out: list[SlayerDataset] = []
    for dataset in datasets:
        if dataset.composite is None:
            out.append(dataset)
            continue
        resolution = resolve(dataset, peers=peers)
        note = composite_note(resolution)
        out.append(dataset.model_copy(update={
            "fields": resolution.fields, "metrics": resolution.metrics, "primary_key": resolution.primary_key,
            "description": f"{note} {dataset.description}" if dataset.description else note}))
    return out
