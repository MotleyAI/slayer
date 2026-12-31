# Fix schema drift

Schema drift is a change in your database that your datasets do not know about. In this example you break the demo
database on purpose, then find and fix the drift with a few commands.

You will rename a column, drop a column and add a column. Each change has its own fix. See
[Schema drift](../concepts/schema-drift.md) for how the check works.

## Before you start

You need the bundled demo and the DuckDB command line, `duckdb`. Set up the demo:

```bash
slayer datasources create demo --ingest --yes
```

The demo database is in your [SLayer folder](../configuration/storage.md#default-location). The commands below use
the Linux path, `~/.local/share/slayer`. Change it if yours differs.

## 1. Rename a column

Rename the `cost` column of the `supplies` table to `unit_cost`:

```bash
duckdb ~/.local/share/slayer/demo/jaffle_shop.duckdb \
  -c "ALTER TABLE supplies RENAME COLUMN cost TO unit_cost"
```

## 2. Run a query that reads it

Any query that reads `cost` now fails, from the CLI or from your agent. The error names the dataset that drifted.

```bash
slayer query '{"population": "supplies", "metrics": ["supplies.total_supply_cost"]}'
```

```text
Error: Schema drift detected on datasets ['supplies']. Run validate_datasets to inspect the 1 pending delete(s). Original error: ...
```

## 3. Find the drift

```bash
slayer validate-datasets --dataset supplies
```

```text
EDIT DATASET: supplies (datasource: jaffle_shop)
  drop fields: cost
  drop metrics: total_supply_cost, avg_unit_cost
    - field:cost: Live column 'cost' not found
    - metric:total_supply_cost: Expression 'sum(cost)' references dropped field supplies.'cost'
    - metric:avg_unit_cost: Expression 'avg(cost)' references dropped field supplies.'cost'

Relationship safety
  [jaffle_shop] supplies → products: Relationship supplies → products is provably to-one; the reverse hop products → supplies fans out.
```

The field `cost` has lost its column. The two metrics are on the list because they read `cost`.

A dataset whose query uses [variables](../concepts/datasets.md#variables-in-dataset-sql) is checked with their
defaults. If one outside a `{? ?}` block has no default, the report says `SOURCE NOT CHECKED` for it and lists no drift.

## 4. Fix a rename: point the field at the new column

Use this fix when the data is still there under a new name. The field and its metrics keep their names, so your
agent's queries keep working.

Open `semantic_models/jaffle_shop/supplies.dataset.yaml` in your SLayer folder. Change the column the `cost` field
reads:

```yaml
- name: cost
  expression:
    sql: unit_cost
```

Your agent can make the same change with the MCP `edit_dataset` tool. Check again, then rerun the query:

```bash
slayer validate-datasets --dataset supplies
slayer query '{"population": "supplies", "metrics": ["supplies.total_supply_cost"]}'
```

```text
No drift detected.

Relationship safety
  [jaffle_shop] supplies → products: Relationship supplies → products is provably to-one; the reverse hop products → supplies fans out.
supplies.total_supply_cost
--------------------------
$18.76

1 row(s)
```

## 5. Fix a dropped column: apply the deletes

Use this fix when the data is gone. Drop the `content` column of the `tweets` table:

```bash
duckdb ~/.local/share/slayer/demo/jaffle_shop.duckdb \
  -c "ALTER TABLE tweets DROP COLUMN content"
```

`--force-clean` removes the field, and everything that reads it, from your datasets. `--yes` skips the question
before it does.

```bash
slayer validate-datasets --dataset tweets --force-clean --yes
```

```text
EDIT DATASET: tweets (datasource: jaffle_shop)
  drop fields: content
    - field:content: Live column 'content' not found

Relationship safety
  [jaffle_shop] tweets → customers: Relationship tweets → customers is provably to-one; the reverse hop customers → tweets fans out.

Applied 1 entry/entries.

✓ no remaining drift
```

## 6. Pick up a new column

Drift checks only remove. To add a column that is new in the database, re-ingest. Add a `likes` column to `tweets`:

```bash
duckdb ~/.local/share/slayer/demo/jaffle_shop.duckdb \
  -c "ALTER TABLE tweets ADD COLUMN likes INTEGER DEFAULT 0"
slayer ingest --datasource jaffle_shop
```

```text
Updated: tweets (+fields: likes)
```

Re-ingesting adds fields. It keeps your descriptions and metrics, and it never deletes.

## Put the demo back

Delete the two changed datasets, then run the setup again. It rebuilds the demo database and creates the datasets
afresh.

```bash
slayer datasets delete supplies
slayer datasets delete tweets
slayer datasources create demo --ingest --yes
```
