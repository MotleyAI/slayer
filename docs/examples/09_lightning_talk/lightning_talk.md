# SLayer in 10 minutes

In ten minutes, you see what an AI agent gets from SLayer: a map of your data, trusted metrics, complex queries, and
business notes it can find again. You run six short steps on the demo, from the terminal.

The [notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/09_lightning_talk/lightning_talk_nb.ipynb) runs the same steps in Python, as a talk.

## Before you start

Install SLayer as in the [Quickstart](../../getting-started/index.md), then build the demo:

```bash
slayer datasources create demo --ingest
```

It builds the database of a small sandwich shop and lists a dataset for each of its tables.

## 1. See what data there is

```bash
slayer datasets list
```

Your agent gets the same list, with a description of each dataset:

```text
customers  — Customers of the Jaffle Shop — one row per person.
items  — Order line items — one row per unit sold on an order.
orders  — Customer orders — one row per order. Monetary amounts are in dollars. ...
stores  — Physical Jaffle Shop locations, each in one region.
...
```

## 2. Get a metric from its definition

`order_total` is defined once, on `orders`. The query picks how to add it up: here a sum and an average.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "avg(orders.order_total)", "alias": "avg_order"}
  ],
  "dimensions": ["stores.name"],
  "order": [{"field": "revenue", "direction": "desc"}]
}
```

| stores.name | revenue | avg_order |
|-------------|---------|-----------|
| Brooklyn | 1454657.90 | 10.951275314311527 |
| Philadelphia | 1303962.44 | 11.037620748616025 |
| Chicago | 149107.18 | 11.170750674258317 |
| San Francisco | 121970.28 | 11.242536639321596 |

## 3. Ask a complex question

Which store-months grew fastest, and how did they compare with the year before? One query answers it.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "change_pct(sum(orders.order_total))", "alias": "mom_growth"},
    {"metric": "sum(orders.order_total) / time_shift(sum(orders.order_total), -1, 'year') - 1", "alias": "yoy_growth"}
  ],
  "dimensions": ["stores.name"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}],
  "filters": ["change_pct(sum(orders.order_total)) > 0"],
  "order": [{"field": "mom_growth", "direction": "desc"}],
  "limit": 10,
  "whole_periods_only": true
}
```

You get the ten fastest-growing store-months. Your months differ, because the demo's dates follow the day you build it.

| stores.name | orders.ordered_at | revenue | mom_growth | yoy_growth |
|-------------|-------------------|---------|------------|------------|
| Philadelphia | 2025-01-01 | 20466.58 | 7.861218870146515 |  |
| Chicago | 2026-09-01 | 33739.85 | 3.3509240918985275 |  |
| Philadelphia | 2025-03-01 | 33777.39 | 0.5211093878345078 |  |
| ... | | | | |

Run it with `slayer query --dry-run` to see the SQL SLayer writes for you.

## 4. Build on a query

A query can read the result of another query. The first stage sums revenue per store and month. The second averages
those monthly sums per store.

```json
[
  {
    "name": "monthly_store_revenue",
    "population": "orders",
    "metrics": ["sum(orders.order_total)"],
    "dimensions": ["stores.name"],
    "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}]
  },
  {
    "population": "monthly_store_revenue",
    "metrics": ["avg(monthly_store_revenue.order_total_sum)"],
    "dimensions": ["monthly_store_revenue.stores__name"],
    "order": [{"field": "monthly_store_revenue.order_total_sum_avg", "direction": "desc"}]
  }
]
```

| monthly_store_revenue.stores__name | monthly_store_revenue.order_total_sum_avg |
|------------------------------------|-------------------------------------------|
| Brooklyn | 80814.32777777778 |
| Philadelphia | 52158.4976 |
| San Francisco | 30492.57 |
| Chicago | 29821.436 |

## 5. Save business context

Some facts live in no table. Save one as a memory, linked to the fields it is about:

```bash
slayer memory save --id brooklyn_pos \
  --learning "Brooklyn switched to a new POS system in late 2024. Exclude Brooklyn orders before 2025 when comparing stores." \
  --entities jaffle_shop.orders.order_total,jaffle_shop.stores.name
```

```text
Saved memory brooklyn_pos.
Resolved entities: jaffle_shop.orders.order_total, jaffle_shop.stores.name
```

## 6. Find it again

Your agent searches before it queries. Ask in plain words:

```bash
slayer search "What should I know before comparing Brooklyn revenue to other stores?" --max-results 3
```

The memory comes first, next to the revenue metrics:

```text
Results (3):
  M brooklyn_pos (score=0.0164)
    Brooklyn switched to a new POS system in late 2024. Exclude Brooklyn orders before 2025 when comparing stores.
  [metric] jaffle_shop.orders.total_revenue (score=0.0161)
    Gross sales including tax, in dollars, counting refunded and cancelled orders too.
  [metric] jaffle_shop.orders.net_sales (score=0.0159)
    Sales before tax, in dollars.
```

To remove the memory again, run `slayer memory forget brooklyn_pos`.

## Try it in your agent

```bash
claude mcp add slayer -- uvx --from motley-slayer slayer mcp --demo
```

Then ask Claude: *"What stores are in jaffle_shop and which one has the highest revenue?"* It calls the same tools you
used above.

## Next

- [Datasets](../../concepts/datasets.md): fields, metrics and relationships.
- [Queries](../../concepts/queries.md) and [Saved and multistage queries](../../concepts/saved-and-multistage-queries.md).
- [Memories](../../concepts/memories.md) and [Search](../../concepts/search.md).
- [Expressions](../../concepts/expressions.md): `change_pct`, `time_shift` and the other transforms.
