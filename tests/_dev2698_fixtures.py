"""Shared seeds, documents and accessors for the ``ai_context`` and time-role tests.

New attributes are read through the accessors below, so a name the implementation has not added yet fails the tests
that need it rather than the whole module's collection.
"""

from __future__ import annotations

import json
from typing import Any

from slayer.core.models import DatasetField
from slayer.mcp.server import create_mcp_server
from slayer.storage.base import StorageBackend
from tests._dev1737_fixtures import TableSpec
from tests._dev2243_fixtures import dataset, document_text, field, metric, relationship
from tests._mcp_results import text_blocks

BACKENDS = ("sqlite", "duckdb")
JAN_JUN = ["2025-01-01", "2025-06-30"]

#: ``order_date`` puts O1, O2 in January and O3 in February; ``created_at`` puts all three in March, O1 latest.
ORDERS = TableSpec(
    name="orders",
    columns=[("order_id", "TEXT"), ("customer_id", "TEXT"), ("order_date", "DATE"), ("created_at", "DATE"),
             ("amount", "DOUBLE"), ("status", "TEXT"), ("note", "TEXT")],
    rows=[("O1", "C1", "2025-01-10", "2025-03-09", 100.0, "ok", "a"),
          ("O2", "C2", "2025-01-20", "2025-03-05", 50.0, "ok", "b"),
          ("O3", "C1", "2025-02-05", "2025-03-01", 70.0, "hold", "c")],
)
CUSTOMERS = TableSpec(name="customers", columns=[("customer_id", "TEXT"), ("region", "TEXT")],
                      rows=[("C1", "EAST"), ("C2", "WEST")])
AUDIT = TableSpec(name="audit", columns=[("id", "TEXT"), ("created_at", "DATE")],
                  rows=[("A1", "2025-01-03"), ("A2", "2025-02-04")])
BALANCES = TableSpec(name="balances", columns=[("id", "TEXT"), ("year", "INT"), ("amount", "DOUBLE")],
                     rows=[("B1", 2025, 10.0), ("B2", 2026, 20.0)])
TABLES = [ORDERS, CUSTOMERS, AUDIT, BALANCES]

OPTED_OUT = {"is_time": False}
OPTED_IN = {"is_time": True}


def plain(value: Any) -> Any:
    """``value`` as plain JSON data (a model dumped without unset keys)."""
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json", exclude_none=True)
    if isinstance(value, list):
        return [plain(v) for v in value]
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    return value


def ai(entity: Any) -> Any:
    """The entity's ``ai_context`` attribute, as plain data."""
    return plain(getattr(entity, "ai_context"))


def dimension(dataset_field: DatasetField) -> Any:
    """The field's ``dimension`` attribute, as plain data."""
    return plain(getattr(dataset_field, "dimension"))


def time_role(dataset_field: DatasetField) -> bool:
    """The field's derived time role."""
    return bool(getattr(dataset_field, "time_role"))


def orders_doc(*, created_at: dict[str, Any] | None = None, extra_fields: list[dict[str, Any]] | None = None,
               name: str = "sales", **orders_extra: Any) -> str:
    """``orders`` (``order_date`` and ``created_at`` Date) and ``customers`` with ``orders_to_customers``."""
    created = field("created_at", datatype="Date")
    if created_at is not None:
        created["dimension"] = created_at
    return document_text(name=name, datasets=[
        dataset("orders", primary_key=["order_id"], fields=[
            field("order_id"), field("customer_id"), field("order_date", datatype="Date"), created,
            field("amount", datatype="Float"), field("status"), *(extra_fields or [])],
            metrics=[metric("revenue", "SUM(amount)")], **orders_extra),
        dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")]),
    ], relationships=[relationship("orders_to_customers", src="orders", to="customers",
                                   from_columns=["customer_id"], to_columns=["customer_id"])])


def find_dicts(node: Any, predicate: Any) -> list[dict[str, Any]]:
    """Every mapping under ``node`` (JSON data) for which ``predicate`` holds."""
    out: list[dict[str, Any]] = []
    if isinstance(node, dict):
        if predicate(node):
            out.append(node)
        for child in node.values():
            out.extend(find_dicts(child, predicate))
    elif isinstance(node, list):
        for child in node:
            out.extend(find_dicts(child, predicate))
    return out


def named(node: Any, name: str) -> list[dict[str, Any]]:
    """Every mapping under ``node`` whose ``name`` is ``name``."""
    return find_dicts(node, lambda d: d.get("name") == name)


def labelled(text: str, label: str, value: str) -> bool:
    """``text`` has a line labelled ``label`` that shows ``value``."""
    return any(label in line and value in line for line in text.splitlines())


def section(text: str, heading: str) -> str:
    """The markdown section of ``text`` under the first heading starting with ``heading``, up to the next heading."""
    lines = text.splitlines()
    starts = [i for i, line in enumerate(lines) if line.lstrip("#").strip().startswith(heading) and line.startswith("#")]
    assert starts, (heading, text)
    end = next((i for i in range(starts[0] + 1, len(lines)) if lines[i].startswith("#")), len(lines))
    return "\n".join(lines[starts[0]:end])


def row(text: str, name: str) -> str:
    """The first line of ``text`` naming ``name`` as a whole word or code span."""
    hits = [line for line in text.splitlines() if f"`{name}`" in line or f"| {name} " in line or f" {name} |" in line]
    assert hits, (name, text)
    return hits[0]


def as_json(text: str) -> Any:
    return json.loads(text)


async def reply(storage: StorageBackend, tool: str, **arguments: Any) -> str:
    """One MCP ``tool`` call's text reply; a raised refusal as ``<type>: <message>``."""
    server = create_mcp_server(storage=storage, _seed_help=False)
    try:
        blocks = text_blocks(await server.call_tool(name=tool, arguments=arguments))
        return getattr(next(iter(blocks)), "text")
    except Exception as exc:  # noqa: BLE001 — the refusal text is the assertion subject
        return f"{type(exc).__name__}: {exc}"
    finally:
        await getattr(server, "_slayer_engine").aclose()
