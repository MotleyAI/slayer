# Semantic models

A semantic model is a group of datasets kept in one document. It also holds the relationships between those
datasets, and metrics that span several of them. The document is in [Ossie](https://github.com/apache/ossie) format,
an open standard for semantic models.

Queries do not name a semantic model. The model's datasets work as usual, and your agent calls the model's metrics
by bare name, such as `revenue_per_buyer`. You get metrics that span datasets, and one file you can
share with any Ossie tool.

By default, if you don't organize your datasets into models, SLayer creates a model named after the datasource
and stores the datasets there.

!!! example "What it looks like"

    ```yaml
    version: "0.3.0.dev0"
    name: sales
    description: Orders and the customers who place them.
    datasets:
      - name: sales
        source: orders
        primary_key: [id]
        fields:
          - {name: id, expression: {sql: id}}
          - {name: customer_id, expression: {sql: customer_id}}
          - {name: status, expression: {sql: status}, datatype: String}
          - {name: order_total, expression: {sql: order_total}, datatype: Decimal}
        metrics:
          - {name: revenue, expression: {sql: SUM(order_total)}}
      - name: buyers
        source: customers
        primary_key: [id]
        fields:
          - {name: id, expression: {sql: id}}
          - {name: name, expression: {sql: name}}
    relationships:
      - {name: sales_buyers, from: sales, to: buyers, from_columns: [customer_id], to_columns: [id]}
    metrics:
      - name: revenue_per_buyer
        expression: {sql: AGG(sales.revenue) / COUNT(DISTINCT buyers.id)}
    ```

    With this model saved, your agent asks for the metric by name, through the MCP `query` tool:

    <!-- doc-check: needs-setup -->
    ```json
    {"metrics": ["revenue_per_buyer"]}
    ```

    | revenue_per_buyer |
    |-------------------|
    | 1698.26 |

## The parts of a semantic model

- **Datasets**: each one a [dataset](datasets.md) written in Ossie: a source, fields and metrics.
- **Relationships**: how the datasets join, on key fields.
- **Model-scoped metrics**: metrics over several datasets of the model. Queries name them bare.
- **Description and `ai_context`**: notes for agents. They show in `inspect` and help `search` find the model.

## Model-scoped metrics

A model-scoped metric belongs to the model, not to one dataset. It can read every dataset in its model. Each aggregate
in it counts its own dataset's rows.

In `revenue_per_buyer`, `AGG(sales.revenue)` sums every sale. `COUNT(DISTINCT buyers.id)` counts every buyer, with or
without sales.

| In the expression | It means |
|-------------------|----------|
| `buyers.id` | A field. Always write its dataset, and use it inside an aggregate. |
| `AGG(sales.revenue)` | The dataset metric `sales.revenue`. |
| `revenue_per_buyer` | Another model-scoped metric. |

In a query, a model-scoped metric works like any metric: inside an expression, in `filters` and in `order`. Its
column is named after the metric.

Your agent finds it with `search`, as `<data_source>.<metric>`. `inspect` shows its expression and description.

### AGG

`AGG(d.m)` reads the dataset metric `m` of dataset `d`. It returns the same values as `d.m`. Its argument must be one
dataset metric.

It works in model-scoped metrics, in queries and in dataset metrics. In a dataset metric, `AGG(m)` reads a metric of
the same dataset.

`AGG(d.m) FILTER (WHERE condition)` reads the metric over the rows that pass the condition. Ossie has no such form.
Use it in a query, or save it through `edit_semantic_model`, which keeps it in the [`SLAYER` entry](#slayer-entries).

## Examples

The examples add to the `sales` model above and run on the bundled demo. [Create and change semantic
models](#create-and-change-semantic-models) shows how to save them.

### A share of a total

The `CASE` keeps only completed orders in the first sum.

```yaml
metrics:
  - name: completed_share
    expression: {sql: "SUM(CASE WHEN sales.status = 'completed' THEN sales.order_total END) / AGG(sales.revenue)"}
```

<!-- doc-check: needs-setup -->
```json
{"metrics": ["completed_share"]}
```

| completed_share |
|-----------------|
| 0.8996 |

### A model-scoped metric inside a query expression

Use its bare name like any other metric.

<!-- doc-check: needs-setup -->
```json
{"metrics": [{"metric": "revenue_per_buyer / 1000", "alias": "thousands_per_buyer"}]}
```

| thousands_per_buyer |
|---------------------|
| 1.698 |

### A metric on the datasource model

You don't need a model of your own to add a model-scoped metric. The demo's datasource model, `jaffle_shop`, holds
`orders` and `customers`, so this metric can read both. Save the list with `edit --metrics`, shown below.

```yaml
- name: revenue_per_customer
  expression: AGG(orders.total_revenue) / AGG(customers.customer_count)
  description: Revenue divided by the number of customers.
```

<!-- doc-check: needs-setup -->
```json
{"metrics": ["revenue_per_customer"]}
```

| revenue_per_customer |
|----------------------|
| 1698.26 |

## Create and change semantic models

Save a model document with `slayer semantic-models create`. On the demo, the `sales` model above is saved like this:

```bash
slayer semantic-models create sales --datasource jaffle_shop --file sales.yaml
```

Add or replace model-scoped metrics with `edit`. The file lists metrics, as in the last example above:

```bash
slayer semantic-models edit jaffle_shop --datasource jaffle_shop --metrics metrics.yaml
```

Group datasets you already have into a new model. They keep their names, and their relationships move with them:

```bash
slayer semantic-models create shop --datasource jaffle_shop --datasets orders,customers
```

Your agent does the same with the MCP tools `create_semantic_model` and `edit_semantic_model`. Apps use the
[REST API](../reference/rest-api.md) or the [Python client](../reference/python-client.md#semantic-models).

To change a dataset inside a model, use the dataset tools, such as `edit_dataset`. SLayer edits the document in
place. To bring in Ossie files from elsewhere, or write them out, see [Importing](../osi/osi_import.md) and
[Exporting](../osi/osi_export.md).

## Reference

### Commands and tools

| Task | MCP | CLI | REST |
|------|-----|-----|------|
| List | `datasets_summary` shows each dataset's model and the model-scoped metrics. | `slayer semantic-models list` | `GET /semantic-models` |
| Read | `inspect` with `entity_type="semantic_model"` | `slayer semantic-models show <name>` | `GET /semantic-models/{data_source}/{name}` |
| Create | `create_semantic_model` | `slayer semantic-models create` | `POST /semantic-models` |
| Replace the text | | | `PUT /semantic-models/{data_source}/{name}` |
| Edit | `edit_semantic_model` | `slayer semantic-models edit` | `PATCH /semantic-models/{data_source}/{name}` |
| Delete, with its datasets | `delete_semantic_model` | `slayer semantic-models delete` | `DELETE /semantic-models/{data_source}/{name}` |

### Create options

| Option | CLI flag | What it does |
|--------|----------|--------------|
| `name` | positional | The model's name. |
| `data_source` | `--datasource` | The datasource it belongs to. |
| `content` | `--file` | A whole Ossie document, as YAML or JSON. |
| `datasets` | `--datasets` | Datasets of the datasource to move in, instead of `content`. |
| `layout` | `--layout` | `flat` or `split`. See [The stored format](#the-stored-format). |

### Edit options

| Option | CLI flag | What it does |
|--------|----------|--------------|
| `description` | `--description` | A new description. |
| `ai_context` | | New notes for agents. |
| `metrics` | `--metrics` | Model-scoped metrics to add or replace, by name. |
| `remove_metrics` | `--remove-metrics` | Model-scoped metrics to remove, by name. |
| `relationships` | | Relationships to add or replace, by name. |
| `remove_relationships` | | Relationships to remove, by name. |
| `add_datasets` | `--add-datasets` | Datasets of the datasource to move in. |
| `layout` | `--layout` | `flat` or `split`. |

### Model keys

| Key | What it does |
|-----|--------------|
| `version` | Required. Always `"0.3.0.dev0"`, the Ossie version. |
| `name` | Required. The model's name. |
| `datasets` | Required. The datasets, written inline or as a reference to a dataset file. |
| `relationships` | How the datasets join. |
| `metrics` | Model-scoped metrics. |
| `description` | What the model covers. |
| `ai_context` | Notes for agents: text, or `instructions`, `synonyms` and `examples`. |
| `nonportable_extensions` | Settings for one tool. SLayer keeps its own in a [`SLAYER` entry](#slayer-entries). |

A key Ossie does not define makes the document fail to load. To upgrade an older document, use
[`slayer import-osi`](../osi/osi_import.md).

### Dataset keys

| Key | What it does |
|-----|--------------|
| `name` | Required. The dataset's name. |
| `source` | Required. A table, such as `orders`, or a SQL query. |
| `primary_key` | The fields that identify a row. See [Keys](datasets.md#keys). |
| `unique_keys` | Other sets of fields that are unique on each row, each of one field or several. |
| `fields` | The fields you can query. A column no field lists is not on the dataset. |
| `metrics` | Dataset metrics, read in queries as `<dataset>.<metric>`. |
| `description`, `ai_context` | What one row is, and notes for agents. |
| `nonportable_extensions` | Settings for one tool. |

`source` can also name a table by its parts: `{kind: table, identifier: [main, orders]}`.

### Field keys

| Key | What it does |
|-----|--------------|
| `name` | Required. |
| `expression` | Required. `{sql: ...}` holds the SQL, usually the column name. |
| `datatype` | One of the [data types](datasets.md#data-types). Leave it out and SLayer reads it from the database. |
| `dimension` | `{is_time: false}` takes a date off the time axis. See [The time role](datasets.md#the-time-role). |
| `display_name` | The name shown with results. |
| `label` | A category, kept as written and shown by `inspect`. |
| `description`, `ai_context` | What the field holds, and notes for agents. |
| `extended_metadata` | `hidden`, `group_labels`, `default_aggregation` and `default_time_granularity`. |

### Metric keys

These keys apply to dataset metrics and model-scoped metrics.

| Key | What it does |
|-----|--------------|
| `name` | Required. |
| `expression` | Required. `{sql: ...}` holds the expression. |
| `display_name` | The name shown with results. |
| `datatype` | The result's type. |
| `description`, `ai_context` | What it measures, and notes for agents. |
| `extended_metadata` | `hidden`, `group_labels` and `desired_direction`. |

### Relationship keys

| Key | What it does |
|-----|--------------|
| `name` | Required. |
| `from`, `to` | Required. The two datasets. |
| `from_columns`, `to_columns` | Required. Matching key fields. |
| `cardinality` | `ManyToOne` (default), `OneToMany` or `OneToOne`, read from `from` to `to`. |
| `ai_context` | Notes for agents. |

A relationship can also join datasets of two models in the same datasource.

### The stored format

Each datasource's models live in one folder. In YAML storage, it is `semantic_models/<data_source>/`. SQLite storage
keeps the same files, word for word, in its `documents` table.

```
semantic_models/jaffle_shop/
  jaffle_shop.semantic_model.yaml    # the datasource model
  orders.dataset.yaml                # a dataset it holds
  customers.dataset.yaml
  sales.semantic_model.yaml          # a flat model
```

A model has one of two layouts:

- **Split**: each dataset has its own file. The model lists it by `name` and `iri`, the file name.
- **Flat**: every dataset is written inside the model file.

A model SLayer creates is split. A model saved from your text keeps its layout. Switch with `layout`, on create or
edit. See also [Storage](../configuration/storage.md#yamlstorage-default).

A model with a broken file does not load. Your other models still load, and a warning names the broken one. A
dataset file that no model lists is ignored, with a warning.

### SLAYER entries

Some settings have no place in Ossie, such as dataset filters, access tags, many-to-many relationships and the
statement a saved query was written as. SLayer keeps them in a `nonportable_extensions` entry with `vendor_name: SLAYER`. A document without one loads as plain Ossie.

If you edit the Ossie part by hand, it wins over the entry, and `inspect` shows a warning.

### One namespace per datasource

Names are shared by every model of a datasource:

- Dataset names are unique across all its models.
- Model-scoped metric names are unique, and differ from every dataset name.

A save that would repeat a name is refused, naming both owners.

### What loads but cannot be evaluated yet

A valid document can hold things SLayer cannot run yet. They load with a warning, shown by `inspect`,
`datasets_summary`, `search` and the import report. A query that reads one fails, and nothing else is affected.

Some examples:

- An expression SLayer cannot read, such as the subquery `(SELECT 1)`.
- An expression written only for another language, such as `DAX`.
- `AGG(source.measure)` in a dataset metric, except on BigQuery measure graphs. See
  [Engine compliance](../interfaces/engine-compliance.md).
- A call to a function SLayer does not know, such as `foo(amount)`. SLayer refuses to save one itself.
- A model-scoped metric that reads any of these.

### Editing

A save changes only what it edits. Your comments, key order and formatting elsewhere stay. A document you edit by hand
is read on the next query.

A change that would break a model-scoped metric is refused. This covers deleting or renaming what the metric reads,
such as a dataset, a field or a dataset metric. The error lists each metric that would break. Fix or remove it first.
Changes that follow the database, such as ingestion, apply anyway and warn.

Through an [access-filtered store](../configuration/storage-in-python.md#access-filtered-storage), a hidden dataset's
model-scoped metrics are hidden too. A change that would touch hidden content is refused.

## Worth knowing

- **A dataset shows only the fields its model lists.** Other columns of the table are not queryable.
- **A model-scoped metric reads only datasets of its own model.** Group datasets into one model to combine them.
- **Deleting a model deletes its datasets** and its model-scoped metrics.
- **A field without a `datatype` still works.** SLayer reads the type from the database at query time.
  [`slayer validate-datasets`](schema-drift.md#untyped-findings) reports it, and `--force-clean` writes it in.
- **The datasource model comes and goes by itself.** Its first dataset creates it, and its last one deletes it.

## See also

- [Datasets](datasets.md): what each dataset in a model holds.
- [Queries](queries.md): how your agent asks for data.
- [Ontologies](ontologies.md): concepts mapped onto one semantic model.
- [Importing](../osi/osi_import.md) and [Exporting](../osi/osi_export.md) Ossie documents.
