"""Shared seed and readers for the inspect ``Learnings`` and model-scoped memory reference tests."""

from __future__ import annotations

import json
import re
from typing import Any

from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.help import builtin_catalog
from slayer.inspect.service import InspectService
from slayer.memories.service import MemoryService
from slayer.storage.base import StorageBackend

DS = "shop"
AMOUNT = "shop.orders.amount"
STATUS = "shop.orders.status"
ARPU_DESCRIPTION = "Average salary per employee."
KPIS = """\
version: 0.3.0.dev0
name: kpis
description: Staff KPIs.
datasets:
  - name: payroll
    source: payroll
    primary_key: [id]
    fields:
      - name: id
        expression: {sql: id}
        datatype: Integer
      - name: salary
        expression: {sql: salary}
        datatype: Float
metrics:
  - name: arpu
    expression: {sql: SUM(payroll.salary) / COUNT(DISTINCT payroll.id)}
    description: Average salary per employee.
"""
#: ``KPIS`` without its model-scoped metric.
KPIS_WITHOUT_ARPU = KPIS[:KPIS.index("metrics:")]

_ENTRY = re.compile(r"^- \*\*memory:(?P<id>[^*#]+)(?:#[^*]*)?\*\* \((?P<matched>[^)]*)\): ", re.MULTILINE)


def orders(*extra_fields: str) -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="orders", data_source=DS, description="Checkout orders.",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", datatype=DataType.FLOAT, description="Order total in USD."),
                DatasetField(name="status", datatype=DataType.STRING),
                *(DatasetField(name=f, datatype=DataType.FLOAT) for f in extra_fields)],
        primary_key=["id"],
        metrics=[DatasetMetric(name="revenue", expression="sum(amount)")],
        aggregations=[Aggregation(name="p90", expression="MAX({col})")],
    )


async def seed(storage: StorageBackend, *, extra_fields: tuple[str, ...] = ()) -> StorageBackend:
    """Datasource ``shop``: dataset ``orders`` (field ``amount``, metric ``revenue``, aggregation ``p90``), dataset
    ``customers``, and document ``kpis`` holding dataset ``payroll`` and model-scoped metric ``arpu``."""
    await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=":memory:"))
    await storage.save_dataset(orders(*extra_fields))
    await storage.save_dataset(SlayerDataset(name="customers", source="customers", data_source=DS,
                                             fields=[DatasetField(name="id", datatype=DataType.INTEGER)],
                                             primary_key=["id"]))
    await storage.save_semantic_model_text(data_source=DS, name="kpis", text=KPIS)
    await storage.set_datasource_priority([DS])
    return storage


async def save(storage: StorageBackend, *, learning: str, linked_entities: Any = None, id: str | None = None,  # noqa: A002
               description: str | None = None) -> str:
    """``save_memory`` through the memory service; the saved id."""
    response = await MemoryService(storage=storage, help_catalog=builtin_catalog()).save_memory(
        learning=learning, linked_entities=linked_entities, id=id, description=description)
    return response.memory_id


async def inspect(storage: StorageBackend, reference: str | list[str] | None, entity_type: str, **kwargs: Any) -> str:
    return await InspectService(storage=storage, help_catalog=builtin_catalog()).inspect(
        reference=reference, entity_type=entity_type, **kwargs)


def learnings_block(markdown: str) -> str:
    """The ``## Learnings`` block of one rendered entity, up to its warnings; empty when it has none."""
    start = markdown.find("## Learnings")
    if start < 0:
        return ""
    return markdown[start:].split("\n> Warning:")[0]


def listed(rendered: str, *, fmt: str) -> dict[str, list[str]]:
    """Each listed memory id and its matched entities, from one entity's markdown or JSON object."""
    if fmt == "json":
        payload = json.loads(rendered) if isinstance(rendered, str) else rendered
        return {e["id"]: e["matched_entities"] for e in payload.get("learnings", [])}
    block = learnings_block(rendered)
    out: dict[str, list[str]] = {}
    for m in _ENTRY.finditer(block):
        out.setdefault(m.group("id"), re.findall(r"`([^`]+)`", m.group("matched")))
    if block:
        header = re.match(r"## Learnings \((\d+)\)\n", block)
        assert header is not None, block
        assert int(header.group(1)) == len(out) > 0, block
    return out


def batch_blocks(markdown: str) -> dict[str, str]:
    """A markdown batch's blocks by their ``## <canonical id>`` header."""
    out: dict[str, str] = {}
    for block in markdown.split("\n\n---\n\n"):
        header, _, body = block.partition("\n")
        out[header.removeprefix("## ")] = body
    return out


def one_entity(rendered: str, *, fmt: str, batch: bool) -> str:
    """The single entity of a one-reference batch, or ``rendered`` itself."""
    if not batch:
        return rendered
    if fmt == "json":
        [element] = json.loads(rendered)
        return json.dumps(element)
    [body] = batch_blocks(rendered).values()
    return body


def listed_order(rendered: str, *, fmt: str) -> list[str]:
    """The listed memory ids in order, sections of one memory collapsed."""
    if fmt == "json":
        return [e["id"] for e in json.loads(rendered).get("learnings", [])]
    ids = [m.group("id") for m in _ENTRY.finditer(learnings_block(rendered))]
    return [i for n, i in enumerate(ids) if i not in ids[:n]]
