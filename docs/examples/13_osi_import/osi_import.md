# Load an Ossie document

In this tutorial, you import an [Ossie](https://github.com/apache/ossie) document into SLayer and query its metrics.
At the end, your agent can query them through MCP. Ossie, also called OSI, is the open standard for semantic models.

You use [`shop.osi.yaml`](shop.osi.yaml), a small document about a retail shop, and a small DuckDB file that holds the
shop's data. Two notebooks run the same steps:

- [`osi_import_agent_nb.ipynb`](https://github.com/MotleyAI/slayer/blob/main/docs/examples/13_osi_import/osi_import_agent_nb.ipynb): the commands on this page, then the MCP tools an agent
  calls.
- [`osi_import_nb.ipynb`](https://github.com/MotleyAI/slayer/blob/main/docs/examples/13_osi_import/osi_import_nb.ipynb): the same steps from Python.

Both run offline.

## 1. Get the data

Run the first step of either notebook. It builds the shop's database at `.cache/shop.duckdb`, with orders,
customers, products and regions. Run the commands below from the notebook's folder, `docs/examples/13_osi_import/`.

## 2. Choose a store

Install SLayer as in the [Quickstart](../../getting-started/index.md). Then choose a folder for SLayer to keep its
datasources and datasets in:

```bash
export SLAYER_STORAGE=~/slayer-data
```

Every command below uses it.

## 3. Add the datasource

An Ossie document has no connection of its own. Add the database it describes:

```bash
slayer datasources create "duckdb:///$PWD/.cache/shop.duckdb" --name shop_osi
```

```text
Created datasource 'shop_osi' (duckdb).
```

## 4. Import the document

```bash
slayer import-osi shop.osi.yaml --datasource shop_osi
```

```text
Stored semantic model: shop

Done: 1 stored, 0 refused
```

SLayer stores the document as written. Its datasets, relationships and metrics are ready to query.

## 5. Query a metric

`total_amount` is a metric of the `orders` dataset in the document.

!!! note "Illustrative schema"
    The `orders` dataset here comes from `shop.osi.yaml`, not from the demo.

```json
{"population": "orders", "metrics": ["orders.total_amount"]}
```

| orders.total_amount |
|---------------------|
| 1400.0 |

## 6. Group by a dataset two relationships away

The document links orders to customers, and customers to regions. You name the path, and SLayer writes the joins.

!!! note "Illustrative schema"
    The datasets here come from `shop.osi.yaml`, not from the demo.

```json
{
  "population": "orders",
  "metrics": ["orders.total_amount"],
  "dimensions": ["customers.regions.name"],
  "order": [{"field": "customers.regions.name"}]
}
```

| customers.customers_to_regions.name | orders.total_amount |
|-------------------------------------|---------------------|
| North | 750.0 |
| South | 650.0 |

The result column names each relationship by its name in the document.

## 7. Query a metric that belongs to no dataset

`cust_reach` is a top-level metric of the document. It divides the order amount by the number of distinct customers.
Ask for it by its bare name:

!!! note "Illustrative schema"
    `cust_reach` comes from `shop.osi.yaml`, not from the demo.

```json
{"metrics": ["cust_reach"]}
```

| cust_reach |
|------------|
| 467 |

## 8. Connect your agent

```bash
claude mcp add slayer -- slayer mcp --storage "$SLAYER_STORAGE"
```

Ask your agent about the shop's orders. It finds the datasets with `datasets_summary`, `inspect` and `search`, then
sends queries like the ones above.

## Next

- [Import from Ossie](../../osi/osi_import.md): what the import checks and reports.
- [Semantic models](../../concepts/semantic-models.md): how SLayer stores an Ossie document.
- [MCP server](../../reference/mcp.md): the tools your agent gets.
