"""Layer 2's Appendix A worked examples over ``APPENDIX_TABLES``: the model, each example's text and its exact rows."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict

from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._ossie_gate_fixtures import APPENDIX_SCHEMA, APPENDIX_TABLES as APPENDIX_TABLES

APPENDIX_MODEL_NAME = "appendix_model"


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
