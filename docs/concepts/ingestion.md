# Ingestion

SLayer can automatically draft datasets from your database schema. You get one dataset per table, with its
columns as fields and its foreign keys as relationships.

The draft is often useful as a starting point. It has no metrics, and it knows nothing about what your data
means. Edit it: add the metrics, descriptions and relationships for agents to see and use.

Ingestion can be run through the MCP tool `ingest_datasource`, via CLI with `slayer ingest`, with
`POST /ingest`, or on server startup with `--ingest-on-startup`. The ingested datasets can be queried immediately.

You can run ingestion again at any time. It adds what is new and keeps your edits.

!!! example "How it works"

    ```bash
    slayer ingest --datasource jaffle_shop
    ```

    The first run on the demo database prints:

    ```text
    Created: customers (2 fields)
    Created: orders (9 fields)
    Created: stores (5 fields)
    ...
    ```

    This is the `orders` dataset it writes, with some fields left out:

    ```yaml
    name: orders
    data_source: jaffle_shop
    source: orders
    primary_key: [id]
    fields:
      - {name: id, datatype: String}
      - {name: customer_id, datatype: String}
      - {name: store_id, datatype: String}
      - {name: ordered_at, datatype: Date}
      - {name: order_total, datatype: Decimal}
      - {name: status, datatype: String}
    relationships:
      - {to: customers, from_columns: [customer_id], to_columns: [id], cardinality: many_to_one}
      - {to: stores, from_columns: [store_id], to_columns: [id], cardinality: many_to_one}
    ```

    You can query it right away:

    ```json
    {"dimensions": ["customers.name"], "metrics": ["sum(orders.order_total)"], "limit": 3}
    ```

    | customers.name | orders.order_total_sum |
    |----------------|------------------------|
    | Aaron Ellis | 472.52 |
    | Aaron Gardner | 2111.33 |
    | Aaron Haynes | 33.31 |

## What ingestion writes

- **One dataset per table or view**, named after it.
- **One field per column**, typed from the database.
- **Keys**: the table's primary key as `primary_key`, and each `UNIQUE` constraint in `unique_keys`.
- **`NOT NULL` key columns**: each unique-key column the database keeps `NOT NULL`, in `enforced_not_null`. Once every
  column of a unique key is listed, grouping by that key gives one row per group.
  See [Cell keys](datasets.md#cell-keys).
- **One relationship per foreign key**, with a guess of its cardinality.
- **Descriptions** from table and column comments, where the database has them.
- **Hidden datasets** for the bookkeeping tables of ELT and migration tools.

It writes no metrics and no filters. Those are yours to add.

## Examples

### From an agent

Your agent calls `ingest_datasource`. It gets back what was created, updated, skipped and hidden.

```text
ingest_datasource(datasource_name="jaffle_shop", include_tables="orders,customers")
```

### Create a datasource and ingest it

`--ingest` runs ingestion right after the datasource is saved. The MCP tool `create_datasource` ingests by default.

```bash
slayer datasources create postgresql://user:pass@host/shop --ingest
```

### Only some tables

`--include` and `--exclude` take comma-separated table names.

```bash
slayer ingest --datasource jaffle_shop --include orders,customers
slayer ingest --datasource jaffle_shop --exclude tweets,supplies
```

### Another schema

Without a schema, ingestion reads the connection's default schema. See [Schemas](#schema-scope).

```bash
slayer ingest --datasource jaffle_shop --schema analytics
```

### From an app

```bash
curl -X POST http://localhost:5143/ingest \
  -H "Content-Type: application/json" \
  -d '{"datasource": "jaffle_shop", "include_tables": ["orders", "customers"]}'
```

For Python, see [the query engine](../reference/python-client.md#the-query-engine).

<a id="idempotent-re-ingestion"></a>

## Run it again

A second run is safe. It adds new tables, columns and foreign keys, and it never deletes anything.

Your edits stay. Ingestion only fills gaps: an empty description, a missing cardinality, a missing key, a missing
`enforced_not_null` entry. It never replaces a value you set. Datasets ingested by an older SLayer get their
`enforced_not_null` this way.

```text
Updated: orders (+fields: channel)
Updated: orders (+descriptions: status)
```

A column or table that is gone is reported as drift, not removed:

```text
Pending drift (run `slayer validate-datasets` to inspect):
  - edit_dataset: orders
```

To apply it, run `slayer validate-datasets --force-clean`. See [Schema drift](schema-drift.md).

## Relationships

Each foreign key becomes one relationship, on the dataset that holds the key column. Queries chain them, so
`stores.regions.name` works from `orders` with no extra relationship.

Ingestion guesses `cardinality` from the keys alone. It writes `many_to_one`, or `one_to_one` when the key column is
unique too. It leaves cardinality out when it cannot tell. To measure it from the data, run
`slayer validate-datasets --cardinality`.

<a id="diamond-relationships"></a><a id="cycle-handling"></a>

### Two keys to the same table

When two foreign keys join the same pair of tables, each relationship gets a name from its key column. In the demo,
`loyalty_accounts` has `customer_id` and `referrer_id`, both pointing at `customers`. They become `customer` and
`referrer`, and a query can use both:

```json
{
  "dimensions": ["loyalty_accounts.customer.name", "loyalty_accounts.referrer.name"],
  "metrics": ["count(loyalty_accounts.*)"],
  "limit": 2
}
```

| loyalty_accounts.customer.name | loyalty_accounts.referrer.name | loyalty_accounts._count |
|--------------------------------|--------------------------------|-------------------------|
| Aaron Haynes | | 1 |
| Aaron Smith | Ann Miranda | 1 |

Each name gets its own join. Without the name, `loyalty_accounts.customers.name` is an error, because two
relationships lead there.

<a id="foreign-keys-not-modelled"></a>

### Foreign keys that become no relationship

A foreign key between two schemas becomes a relationship when one run ingests both: `--schema sales,crm`. Ingestion
lists every foreign key it could not use under `Foreign keys not modelled`, with the reason:

- The other schema is not in this run. Add it to `--schema`, or pass `--all-schemas`.
- The key points at its own table, such as `employees.manager_id` → `employees.id`. A dataset cannot join to itself.
  Add a second dataset over the same table, such as `managers`, and a relationship from `employees.manager_id` to it.

<a id="schema-scope"></a>

## Schemas

By default, ingestion reads the connection's default schema. Its tables keep bare names, such as `source: orders`.

| You pass | Ingestion reads | `source` |
|----------|-----------------|-------------|
| Nothing | The default schema. | `orders` |
| `--schema analytics` | That schema. | `analytics.orders` |
| `--schema public,analytics` | Both schemas. | Bare for the default schema, `analytics.orders` for the other. |
| `--all-schemas` | Every schema but the database's system schemas. | Bare for the default schema, qualified for the others. |

Quote a schema name that holds a dot or a comma: `--schema '"sales.v1"'`. `slayer datasources create --schema X` saves
`X` as the default for later runs.

When two schemas have a table with the same name, one dataset gets the name. The default schema wins. The other table
is listed under `Skipped`.

## Views

Ingestion reads views and materialized views too, because tools like dbt build many models as views. Pass
`--no-views` to read tables only.

A view's dataset has `source_kind: view` and shows as `[view]` in the output. Views have no primary key and no foreign
keys, so their datasets get no relationships. Add them by hand.

## Comments and descriptions

Ingestion copies comments from the database:

- A column comment becomes the field's `description`.
- A table comment becomes the dataset's `description`.
- On BigQuery, the dataset description becomes the datasource's `description`.

Your agent reads these descriptions through `search` and `inspect`.

Ingestion only fills empty descriptions. A description you wrote is never replaced. To pull a comment in again, clear
the description and run ingestion.

| Database | Column comments | Table comments |
|----------|-----------------|----------------|
| BigQuery, Postgres, MySQL, SQL Server, Snowflake, ClickHouse, Trino, DuckDB | Yes | Yes |
| SQLite | No | No |

## Recognised internals

ELT and migration tools keep bookkeeping tables next to your data. Ingestion still makes a dataset for each, but
hides it and lists it under `Hidden`:

```text
Hidden (1) — recognised ELT/migration internals (excluded from datasets_summary; still queryable by name):
  - _dlt_loads: dlt
```

A hidden dataset is left out of listings, search and BI catalogs. Your agent can still query it by name and join to
it, so `_dlt_loads` can still answer "when did this last load?".

Names match without regard to case. The rules:

| Rule | Matches | Tool |
|------|---------|------|
| Prefix `_dlt_` | `_dlt_loads`, `_dlt_pipeline_state`, `_dlt_version` | dlt |
| Prefix `_airbyte_` | `_airbyte_destination_state`, `_airbyte_raw_*` | Airbyte |
| Exact | `_fivetran_audit`, `_fivetran_audit_warning` | Fivetran |
| Exact | `flyway_schema_history`, `schema_version` | Flyway |
| Exact | `databasechangelog`, `databasechangeloglock` | Liquibase |
| Exact | `alembic_version` | Alembic |
| Exact | `django_migrations` | Django |
| Exact | `schema_migrations`, `ar_internal_metadata` | Rails |
| Exact | `sequelizemeta` | Sequelize |
| Exact | `pgmigrations` | node-pg-migrate |
| Exact | `__efmigrationshistory`, `__migrationhistory` | Entity Framework |
| Exact | `knex_migrations`, `knex_migrations_lock` | Knex |

A dataset is hidden only when ingestion creates it. A later run never hides it again, so un-hiding sticks:

- To un-hide one, edit the dataset and set `hidden: false`.
- To keep new internals visible, pass `--surface-internals`.
- To leave one out of storage, pass `--exclude`. `--include` does not make it visible.

<a id="unmodellable-objects"></a>


### Partitions

On Postgres, a partition of a partitioned table, such as `payment_p2022_01` of `payment`, is hidden the same way and
listed as `partition of payment`. Query the parent: it reads every partition. A foreign key declared only on
partitions becomes a relationship on the parent too, so `payment.rental.rental_date` works.

Tables that use `INHERITS` stay visible.

## Skipped objects

Some objects cannot become a dataset. Ingestion lists them under `Skipped` and goes on with the rest:

- A table that loses a same-name clash between schemas.
- A table that fails to read.

To stop seeing a skip, pass `--exclude <name>`. Any table name works, with dots, spaces or `__`: `a.b` keeps its name.

<a id="sqlite-affinity-probing"></a>

## SQLite columns with mixed values

On SQLite, a column declared `INTEGER` can still hold decimals or text. Ingestion checks up to 100,000 rows of each such
column and types the field `Float` or `String` when the values do not fit.

A later run widens a stored `Integer` field the same way, and prints `Updated: <dataset> (widened: <column>)`. Other
databases enforce their types, so they skip this check.

## SQLite primary keys that allow NULL

SQLite lets most primary-key columns hold NULL. Ingestion lists such a key in `unique_keys`, not as the `primary_key`,
so rows with a NULL key still count.

A key stays the `primary_key` when SQLite keeps it non-NULL: every column is `NOT NULL`, the table is `WITHOUT ROWID`
or `STRICT`, or the key aliases the table's rowid, as `id INTEGER PRIMARY KEY` does. `id INTEGER PRIMARY KEY DESC`
does not, so it becomes a unique key.

A dataset you already stored keeps its `primary_key`. To drop it, edit the dataset, or delete it and ingest again.

## Ingesting at startup

By default, the server starts with the datasets you already have. `--ingest-on-startup` ingests every datasource first:

```bash
slayer serve --ingest-on-startup
slayer mcp --ingest-on-startup
```

Setting `SLAYER_INGEST_ON_STARTUP` to `1`, `true` or `yes` does the same.

Use it when you want a dataset for every table and new tables picked up at each start. Examples are a development
database, or a container whose storage holds the datasource but no datasets yet. A datasource must already be in
storage: with none, startup ingestion does nothing.

!!! warning "It adds back what you left out"

    Every start creates a dataset for each table that has none. That includes datasets you deleted and tables you
    skipped with `--include` or `--exclude`. To keep a table out of listings and
    search, keep its dataset and set `hidden: true`. Your agent can still query it by name.

- `slayer serve` ingests first, then starts to answer requests.
- `slayer mcp` ingests in the background. Tool calls wait until it is done.
- A datasource that fails is reported, and the server starts anyway.
- Drift is reported, never applied.
- All output goes to stderr. The last line reads `Ingest-on-startup: N/M datasources ingested`.

It cannot run with `--read-only-storage`, because it writes to storage.

## Reference

### MCP

| Tool | Parameters |
|------|------------|
| `ingest_datasource` | `datasource_name`, `include_tables`, `schema_name`, `schemas`, `all_schemas`. |
| `create_datasource` | Ingests unless `auto_ingest` is `false`. Takes `schema_name`, `schemas` and `all_schemas`. |

### REST: `POST /ingest`

| Body field | What it does |
|------------|--------------|
| `datasource` | Required. The datasource to read. |
| `include_tables`, `exclude_tables` | Lists of table names. |
| `schema_name` | One schema. |
| `schemas` | A list of schemas. |
| `all_schemas` | Reads every schema but the system ones. |
| `surface_internals` | Keeps new internals visible. |

Set at most one of `schema_name`, `schemas` and `all_schemas`. The response is `404` for an unknown datasource. It is
`422` when the database cannot be read or a dataset failed to save. Skipped objects still return `200`.

### `slayer ingest`

| Flag | What it does |
|------|--------------|
| `--datasource` | Required. The datasource to read. |
| `--schema` | Schemas to read, comma-separated. |
| `--all-schemas` | Reads every schema but the system ones. Not with `--schema`. |
| `--include` | Reads only these tables, comma-separated. |
| `--exclude` | Skips these tables, comma-separated. |
| `--no-views` | Skips views and materialized views. |
| `--surface-internals` | Keeps new [internals](#recognised-internals) visible. |
| `--storage` | The storage to write to. |

`slayer datasources create --ingest` takes the same scope flags, from `--schema` to `--surface-internals`.

| Exit code | Meaning |
|-----------|---------|
| `0` | Done, with nothing skipped and no errors. Drift alone still exits `0`. |
| `1` | An object was skipped, a dataset failed to save, or the schema had no tables or views. |

When the schema is empty, the output lists the schemas that exist, so a typo in `--schema` shows.

### Result

The REST response has these fields. The CLI and MCP print the same, as text.

| Field | What it holds |
|-------|---------------|
| `additions` | Datasets created, and fields, relationships and descriptions added. |
| `to_delete` | Drift to apply with `slayer validate-datasets --force-clean`. |
| `skipped` | Objects that could not become a dataset. |
| `hidden_internals` | Internals that were hidden. |
| `errors` | Datasets that failed. The rest still saved. |
| `broken_dependents` | Saved definitions that a changed column type broke. |
| `key_read_failures` | Tables whose keys could not be read. They are saved without them. |

### Column types

| Database column | Field `datatype` |
|-----------------|------------------|
| Text | `String` |
| Whole number | `Integer` |
| Exact numeric, such as `NUMERIC(12,2)` | `Decimal` |
| Floating point | `Float` |
| Boolean | `Boolean` |
| Date | `Date` |
| Timestamp | `DateTime` |
| Timestamp with a time zone | `DateTimeTz` |
| List, such as `VARCHAR[]` | `Array`, with its `element_type` |
| A type SLayer cannot compute with | `Opaque` |

Where the type loses detail, the field also keeps the database's own type in `db_type`.

## Worth knowing

- **Ingestion never deletes.** Removed columns and tables are reported as drift until you apply it.
- **Your edits stay.** A re-run never replaces a description, label, format or cardinality you set.
- **Views get no relationships.** They have no keys to read.
- **Sample values are not read during ingestion.** They load on the first `inspect` of a field, or with
  `slayer datasources refresh-samples`. See [Search](search.md#sample-value-cache).
- **New and changed datasets can be found by meaning after each run,** when
  [embeddings](search.md#embeddings) are set up.

## See also

- [Datasets](datasets.md): what to add to the draft.
- [Schema drift](schema-drift.md): what happens when the database changes.
- [dbt import](../dbt/dbt_import.md): start from a dbt project instead.
