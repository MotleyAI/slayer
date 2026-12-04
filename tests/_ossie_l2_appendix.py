"""Layer 2's Appendix A worked examples over ``APPENDIX_TABLES``: the model, each example's text and its exact rows."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._ossie_gate import PASS, Declared, expand, gap
from tests._ossie_gate_fixtures import APPENDIX_SCHEMA, APPENDIX_TABLES as APPENDIX_TABLES
from tests._ossie_gate_fixtures import Provider, gate_engine, placed_model
from tests._ossie_gate_suite import JOINED_RELATIONS
from tests._ossie_l2_differential import (
    Filter, GroupField, Join, Occurrence, Output, QuerySpec, read_model, reference_sql as spec_reference_sql,
    rows_problem,
)

APPENDIX_MODEL_NAME = "appendix_model"
APPENDIX_DS = "appendix"


def _source(name: str) -> str:
    return f"{APPENDIX_SCHEMA}.{name}"


APPENDIX_MODEL = document_text(name=APPENDIX_MODEL_NAME, datasets=[
    dataset("orders", source=_source("orders"), primary_key=["order_id"], fields=[
        field("order_id", datatype="Integer"), field("category"), field("state_id", datatype="Integer"),
        field("region_id", datatype="Integer"), field("quantity", datatype="Integer"),
        field("revenue", datatype="Float")],
        metrics=[metric("total_quantity", "SUM(quantity)"), metric("total_revenue", "SUM(revenue)")]),
    dataset("order_items", source=_source("order_items"), primary_key=["item_id"], fields=[
        field("item_id", datatype="Integer"), field("order_id", datatype="Integer"), field("sku")],
        metrics=[metric("item_count", "COUNT(*)")]),
    dataset("sales", source=_source("sales"), primary_key=["sale_id"], fields=[
        field("sale_id", datatype="Integer"), field("region"), field("region_id", datatype="Integer"),
        field("amount", datatype="Float")],
        metrics=[metric("total_sales", "SUM(amount)")]),
    dataset("tickets", source=_source("tickets"), primary_key=["ticket_id"], fields=[
        field("ticket_id", datatype="Integer"), field("region"), field("region_id", datatype="Integer")],
        metrics=[metric("ticket_count", "COUNT(*)")]),
    dataset("regions", source=_source("regions"), primary_key=["region_id"], fields=[
        field("region_id", datatype="Integer"), field("region_name")]),
])


class Example(BaseModel):
    """One worked example: its rows compare by position, as a multiset; ``approximate`` positions round to 2 places."""

    model_config = ConfigDict(frozen=True)

    name: str
    text: str
    rows: tuple[tuple[Any, ...], ...]
    approximate: frozenset[int] = frozenset()


_REGION_METRICS = """WITH region_metrics AS (
  SELECT r.region_id, r.region_name,
         (AGG(sales.total_sales) / AGG(tickets.ticket_count)) TO MEASURE AS sales_per_ticket
  FROM regions r
  LEFT JOIN sales ON sales.region_id = r.region_id
  LEFT JOIN tickets ON tickets.region_id = r.region_id)
"""

# State revenue: 1 -> 20 + 50 = 70, 2 -> 30, 3 -> 15, NULL -> 10.
EXAMPLES: tuple[Example, ...] = (
    # toys 2 + 3, books 5 + 1, games 4.
    Example(name="A.1", text="SELECT category, AGG(total_quantity) FROM orders GROUP BY category",
            rows=(("books", 6), ("games", 4), ("toys", 5))),
    # Top two states 1 and 2: orders 1 (toys 2), 2 (toys 3), 3 (books 5).
    Example(name="A.2", text="""SELECT o.category, AGG(o.total_quantity)
FROM orders o
JOIN (
  SELECT state_id, AGG(total_revenue) AS r
  FROM orders
  GROUP BY state_id
  ORDER BY r DESC, state_id
  LIMIT 2
) t ON o.state_id = t.state_id
GROUP BY o.category""", rows=(("books", 5), ("toys", 5))),
    # toys over states 1, 2: (70 + 30) / 2; books over 1, 3: (70 + 15) / 2; games over NULL: 10.
    Example(name="A.3", text="""SELECT d.category, AVG(m.state_revenue)
FROM (SELECT category, state_id FROM orders GROUP BY category, state_id) d
JOIN (SELECT state_id, AGG(total_revenue) AS state_revenue
      FROM orders GROUP BY state_id) m
  ON d.state_id IS NOT DISTINCT FROM m.state_id
GROUP BY d.category""", rows=(("books", 42.5), ("games", 10.0), ("toys", 50.0)), approximate=frozenset({1})),
    # NORTH: 3 tickets x 2 sales joined; 3 tickets, 100.5 + 49.5 sales, 150 / 3.
    Example(name="A.4", text="""SELECT s.region,
       AGG(t.ticket_count),
       AGG(s.total_sales),
       AGG(s.total_sales) / AGG(t.ticket_count) AS sales_per_ticket
FROM tickets t JOIN sales s ON t.region = s.region
GROUP BY s.region""", rows=(("NORTH", 3, 150.0, 50.0),), approximate=frozenset({3})),
    # Order 1's three items count its revenue once: toys 20 + 30, books 50; orders 4 and 5 have no item.
    Example(name="A.5", text="""SELECT o.category, AGG(o.total_revenue)
FROM orders o
JOIN order_items i ON i.order_id = o.order_id
GROUP BY o.category""", rows=(("books", 50.0), ("toys", 50.0))),
    Example(name="A.6.inner", text="""SELECT s.region, AGG(s.total_sales), AGG(t.ticket_count)
FROM sales s JOIN tickets t ON s.region = t.region
GROUP BY s.region""", rows=(("NORTH", 150.0, 3),)),
    # SOUTH has sales and no tickets: COUNT's empty-input value.
    Example(name="A.6.left", text="""SELECT s.region, AGG(s.total_sales), AGG(t.ticket_count)
FROM sales s LEFT JOIN tickets t ON s.region = t.region
GROUP BY s.region""", rows=(("NORTH", 150.0, 3), ("SOUTH", 30.25, 0))),
    # SOUTH's ratio divides by zero, so it is filtered out. NORTH 150 / 3; WEST has no sales: NULL / 1.
    Example(name="A.7", text=_REGION_METRICS + """SELECT region_name, AGG(sales_per_ticket)
FROM region_metrics
WHERE region_name <> 'SOUTH'
GROUP BY region_name""", rows=(("NORTH", 50.0), ("WEST", None)), approximate=frozenset({1})),
    # Joined to orders the ratio holds; quantity NORTH 2 + 3 + 4, WEST 5 + 1.
    Example(name="A.7.joined", text=_REGION_METRICS + """SELECT rm.region_name, AGG(rm.sales_per_ticket), AGG(o.total_quantity)
FROM region_metrics rm JOIN orders o ON o.region_id = rm.region_id
WHERE rm.region_name <> 'SOUTH'
GROUP BY rm.region_name""", rows=(("NORTH", 50.0, 9), ("WEST", None, 6)), approximate=frozenset({1})),
)

# --------------------------------------------------------------------------- #
# The reference strategy
# --------------------------------------------------------------------------- #
APPENDIX_REF = read_model(APPENDIX_MODEL)


def _occ(alias: str, name: str) -> Occurrence:
    return Occurrence(alias=alias, dataset=name)


def _group(alias: str, name: str) -> tuple[GroupField, ...]:
    return (GroupField(occurrence=alias, field=name, name=name),)


def _out(*expressions: str) -> tuple[Output, ...]:
    return tuple(Output(name=f"c{i}", expression=e) for i, e in enumerate(expressions))


_SALES_TICKETS = (Join(kind="left", occurrence=_occ("sales", "sales"), on="sales.region_id = r.region_id"),
                  Join(kind="left", occurrence=_occ("tickets", "tickets"), on="tickets.region_id = r.region_id"))
_NOT_SOUTH = Filter(sql="r.region_name <> 'SOUTH'", occurrence="r")
_RATIO = "AGG(sales.total_sales) / AGG(tickets.ticket_count)"
_SPECS: dict[str, QuerySpec] = {
    "A.1": QuerySpec(relation=_occ("o", "orders"), group_by=_group("o", "category"), outputs=_out("AGG(o.total_quantity)")),
    "A.4": QuerySpec(relation=_occ("t", "tickets"),
                     joins=(Join(kind="inner", occurrence=_occ("s", "sales"), on="t.region = s.region"),),
                     group_by=_group("s", "region"),
                     outputs=_out("AGG(t.ticket_count)", "AGG(s.total_sales)", "AGG(s.total_sales) / AGG(t.ticket_count)")),
    "A.5": QuerySpec(relation=_occ("o", "orders"),
                     joins=(Join(kind="inner", occurrence=_occ("i", "order_items"), on="i.order_id = o.order_id"),),
                     group_by=_group("o", "category"), outputs=_out("AGG(o.total_revenue)")),
    "A.6.inner": QuerySpec(relation=_occ("s", "sales"),
                           joins=(Join(kind="inner", occurrence=_occ("t", "tickets"), on="s.region = t.region"),),
                           group_by=_group("s", "region"), outputs=_out("AGG(s.total_sales)", "AGG(t.ticket_count)")),
    "A.6.left": QuerySpec(relation=_occ("s", "sales"),
                          joins=(Join(kind="left", occurrence=_occ("t", "tickets"), on="s.region = t.region"),),
                          group_by=_group("s", "region"), outputs=_out("AGG(s.total_sales)", "AGG(t.ticket_count)")),
    "A.7": QuerySpec(relation=_occ("r", "regions"), joins=_SALES_TICKETS, where=_NOT_SOUTH,
                     group_by=_group("r", "region_name"), outputs=_out(_RATIO)),
    "A.7.joined": QuerySpec(relation=_occ("r", "regions"),
                            joins=(*_SALES_TICKETS, Join(kind="inner", occurrence=_occ("o", "orders"),
                                                         on="o.region_id = r.region_id")),
                            where=_NOT_SOUTH, group_by=_group("r", "region_name"),
                            outputs=_out(_RATIO, "AGG(o.total_quantity)")),
}
#: Examples whose derived tables the specs cannot express, written by the same strategy.
_HAND_SQL = {
    "A.2": """WITH t AS (SELECT state_id, SUM(revenue) AS r FROM appendix.orders GROUP BY state_id
                    ORDER BY r DESC, state_id LIMIT 2),
  joined AS (SELECT o.order_id, o.category, o.quantity FROM appendix.orders AS o JOIN t ON o.state_id = t.state_id),
  spine AS (SELECT DISTINCT category FROM joined)
SELECT spine.category,
       (SELECT SUM(quantity) FROM (SELECT order_id, ANY_VALUE(quantity) AS quantity FROM joined AS j
                                   WHERE j.category IS NOT DISTINCT FROM spine.category GROUP BY order_id) AS x)
FROM spine""",
    "A.3": """SELECT d.category, AVG(m.state_revenue)
FROM (SELECT category, state_id FROM appendix.orders GROUP BY category, state_id) AS d
JOIN (SELECT state_id, SUM(revenue) AS state_revenue FROM appendix.orders GROUP BY state_id) AS m
  ON d.state_id IS NOT DISTINCT FROM m.state_id
GROUP BY d.category""",
}


def reference_sql(name: str) -> str:
    """Example ``name`` by the reference strategy, as DuckDB SQL over ``APPENDIX_TABLES``."""
    if name in _HAND_SQL:
        return _HAND_SQL[name]
    return spec_reference_sql(_SPECS[name], model=APPENDIX_REF)


#: A.3 without its join: the per-state ``AGG`` stage, then an ordinary aggregate over its values.
A3_STEPS: tuple[Example, ...] = (
    Example(name="A.3.states", text="SELECT state_id, AGG(total_revenue) AS state_revenue FROM orders GROUP BY state_id",
            rows=((1, 70.0), (2, 30.0), (3, 15.0), (None, 10.0))),
    # (70 + 30 + 15 + 10) / 4.
    Example(name="A.3.average", text="""SELECT AVG(m.state_revenue) AS a
FROM (SELECT state_id, AGG(total_revenue) AS state_revenue FROM orders GROUP BY state_id) m""",
            rows=((31.25,),), approximate=frozenset({0})),
)
A3_STEP_REFERENCES = {
    "A.3.states": "SELECT state_id, SUM(revenue) FROM appendix.orders GROUP BY state_id",
    "A.3.average": "SELECT AVG(state_revenue) FROM (SELECT state_id, SUM(revenue) AS state_revenue "
                   "FROM appendix.orders GROUP BY state_id) AS m",
}


# --------------------------------------------------------------------------- #
# Declarations and the run
# --------------------------------------------------------------------------- #
_JOINED = (gap(JOINED_RELATIONS, SlayerError),)
EXAMPLE_STATES: dict[str, tuple[Declared, ...]] = {
    "A.1": (PASS,), "A.2": _JOINED, "A.3": _JOINED, "A.4": _JOINED, "A.5": _JOINED, "A.6.inner": _JOINED, "A.6.left": _JOINED, "A.7": _JOINED, "A.7.joined": _JOINED,
}


def example_state(name: str, engine: str) -> Declared:
    return expand(name, EXAMPLE_STATES[name])[engine]


@contextlib.asynccontextmanager
async def appendix_engine(provider: Provider, base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over the Appendix A model, placed on ``provider``'s tables."""
    model = placed_model(APPENDIX_MODEL, provider.placement)
    async with gate_engine(provider, base, data_source=APPENDIX_DS, documents=[model]) as engine:
        yield engine


async def check_example(engine: Any, example: Example, *, conformance: str, engine_name: str) -> None:
    """The example returns its rows."""
    response = await engine.execute_slayer_sql(example.text, conformance=conformance)
    width = len(example.rows[0])
    assert len(response.columns) == width, response.columns
    got = [tuple(row[c] for c in response.columns) for row in response.data]
    problem = rows_problem(got, example.rows, approximate=[i in example.approximate for i in range(width)],
                           engine=engine_name)
    assert problem is None, f"{problem}\n{response.sql}"
