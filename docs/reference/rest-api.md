# REST API

The REST API serves SLayer over HTTP, as JSON. `slayer serve` starts it, on port 5143 by default.

Your app sends a query to `POST /query`, or a [SLayer SQL](../interfaces/slayer-sql.md) statement to `POST /sql`, and
gets rows back as JSON. Other routes manage datasets, datasources and memories, and let an app search and inspect
them. Your agent usually connects through [MCP](mcp.md) instead, which
the same server serves at `/mcp`.

!!! example "What it looks like"

    ```bash
    slayer serve --demo    # in one terminal

    curl -X POST http://localhost:5143/query \
      -H "Content-Type: application/json" \
      -d '{"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}'
    ```

    The response, trimmed:

    ```json
    {
      "data": [
        {"orders.status": "cancelled", "orders._count": 8300},
        {"orders.status": "completed", "orders._count": 247716},
        {"orders.status": "refunded", "orders._count": 19149}
      ],
      "row_count": 3,
      "columns": ["orders.status", "orders._count"],
      "warnings": []
    }
    ```

    The body is a [query](../concepts/queries.md), the same JSON your agent sends through the MCP `query` tool.

## The parts

- **`POST /query`** runs a query and returns rows. **`POST /sql`** does the same for a SLayer SQL statement.
- **Dataset and datasource routes** list, read, create, change and delete what SLayer knows about your data.
- **Search, inspect and memories** give an app what your agent reads through MCP to find its way.
- **Model and ontology routes** manage [semantic models](../concepts/semantic-models.md) and
  [ontologies](../concepts/ontologies.md).
- **`/mcp` and `/graphql`** serve the same data to agents and to GraphQL clients.

## Examples

The examples run on the bundled demo, served by `slayer serve --demo`.

### Save a query and run it by name

A dataset with `source_queries` is a
[saved query](../concepts/saved-and-multistage-queries.md#run-a-saved-query-by-name). A body with `name` runs it, and
`refine` adds clauses such as a `limit`.

```bash
curl -X POST http://localhost:5143/datasets \
  -H "Content-Type: application/json" \
  -d '{"name": "monthly_revenue", "data_source": "jaffle_shop", "source_queries": [
    {"population": "orders", "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}],
     "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}]}
  ]}'

curl -X POST http://localhost:5143/query \
  -H "Content-Type: application/json" \
  -d '{"name": "monthly_revenue", "refine": {"limit": 2}}'
```

The rows, trimmed. Your months and numbers depend on the day you built the demo.

```json
{"data": [{"orders.ordered_at": "2024-12-01", "revenue": 7539.51},
          {"orders.ordered_at": "2025-01-01", "revenue": 21755.41}]}
```

### See the SQL without running it

`dry_run` returns the SQL in `sql` and no rows.

```bash
curl -X POST http://localhost:5143/query \
  -H "Content-Type: application/json" \
  -d '{"dimensions": ["orders.status"], "metrics": ["count(orders.*)"], "dry_run": true}'
```

```sql
SELECT
  orders.status AS "orders.status",
  COUNT(*) AS "orders._count"
FROM orders AS orders
GROUP BY
  orders.status
ORDER BY
  "orders.status" ASC
```

### Run several stages

A body with `queries` runs a [multistage query](../concepts/saved-and-multistage-queries.md). The last stage is the
result. This one finds the most orders any store has.

```bash
curl -X POST http://localhost:5143/query \
  -H "Content-Type: application/json" \
  -d '{"queries": [
    {"name": "per_store", "population": "orders", "dimensions": ["orders.store_id"], "metrics": ["count(orders.*)"]},
    {"population": "per_store", "metrics": ["max(per_store._count)"]}
  ]}'
```

```json
{"data": [{"per_store._count_max": 132830}]}
```

### Send SQL instead

`POST /sql` takes a [SLayer SQL](../interfaces/slayer-sql.md) statement. `parameters` fills its `$1`, `$2` and so on.

```bash
curl -X POST http://localhost:5143/sql \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT status, AGG(order_count) AS orders FROM jaffle_shop.orders WHERE ordered_at >= $1 GROUP BY status ORDER BY status",
       "parameters": [{"type": "date", "value": "2024-01-01"}]}'
```

The response has the same shape as `POST /query`.

### List datasets and read one

```bash
curl http://localhost:5143/datasets
curl http://localhost:5143/datasets/orders
```

### Read what the agent reads

`POST /inspect` returns one dataset, field or metric, written for an agent. With `entity_type` set to `help`, it
returns a [help topic](mcp.md#help-topics), such as `help:intro`.

```bash
curl -X POST http://localhost:5143/inspect \
  -H "Content-Type: application/json" \
  -d '{"reference": "jaffle_shop.orders", "entity_type": "dataset"}'
```

### Save a memory

A [memory](../concepts/memories.md) is a note your agent finds through search. This one is linked to the `status`
field.

```bash
curl -X POST http://localhost:5143/memories \
  -H "Content-Type: application/json" \
  -d '{"learning": "Count only completed orders for net revenue.", "linked_entities": ["jaffle_shop.orders.status"], "id": "kb.orders.net"}'
```

## Run the server

```bash
slayer serve --storage ./slayer_data
# Let other machines connect (the server has no sign-in)
slayer serve --host 0.0.0.0 --port 8080 --storage ./slayer_data
slayer serve --read-only-storage --storage ./slayer_data
```

With `--read-only-storage`, the server serves only the routes that read. A route that writes answers 405 or 404, and
is left out of `/openapi.json`. See [Read-only storage](../configuration/storage.md#read-only-storage).

[CLI reference](cli.md) lists every flag of `slayer serve`.

## Reference

### Routes

`GET /openapi.json` returns the full schema, and `GET /docs` shows it as a page.

| Method | Path | What it does |
|--------|------|--------------|
| **Query** | | |
| `POST` | `/query` | Runs a query and returns rows. |
| `POST` | `/sql` | Runs a [SLayer SQL](../interfaces/slayer-sql.md) statement and returns rows. See [`POST /sql`](#post-sql). |
| `POST` | `/recommend-population` | Suggests a population for a list of fields and metrics. See [Choosing a root dataset](../concepts/cross-dataset-queries.md#choosing-a-root-dataset). |
| `POST` | `/graphql` | Runs a GraphQL query. See [GraphQL API](graphql.md). |
| **Datasets** | | |
| `GET` | `/datasets` | Lists datasets. `?data_source=` keeps one datasource. |
| `GET` | `/datasets/{name}` | Returns one dataset. A dataset saved from a SLayer SQL statement holds it as `source_statement`. |
| `POST` | `/datasets` | Creates a dataset. The body is the [dataset](../concepts/datasets.md) as JSON, such as `{"name": "orders", "source": "public.orders", "data_source": "mydb", ...}`. A [composite dataset](../concepts/composite-datasets.md) sends `composite` in place of `source`. |
| `PUT` | `/datasets/{name}` | Replaces a dataset. |
| `DELETE` | `/datasets/{name}` | Deletes a dataset. |
| `POST` | `/validate-datasets` | Lists what no longer matches the database. Changes nothing. See [Schema drift](../concepts/schema-drift.md). |
| `POST` | `/ingest` | Creates or updates datasets from a datasource's tables. See [Ingestion](../concepts/ingestion.md). |
| **Datasources** | | |
| `GET` | `/datasources` | Lists datasources, each one that fails to load as `{"name": …, "error": "invalid config"}`. |
| `GET` | `/datasources/{name}` | Returns one datasource, each secret masked as `***` unless it is one whole `${NAME}` reference. |
| `POST` | `/datasources` | Creates a datasource. The body is the [datasource](../configuration/datasources.md) as JSON. |
| `DELETE` | `/datasources/{name}` | Deletes a datasource. |
| `GET` | `/datasources/priority` | Returns the datasource order, most preferred first. |
| `PUT` | `/datasources/priority` | Sets the order: `{"priority": [...]}`. `[]` clears it. |
| **Search, inspect and memories** | | |
| `POST` | `/search` | Finds memories, datasets, fields, metrics and help topics. See [`POST /search`](#post-search). |
| `POST` | `/inspect` | Returns one entity, or every dataset, datasource or help topic. See [`POST /inspect`](#post-inspect). |
| `POST` | `/memories` | Saves a memory. See [`POST /memories`](#post-memories). |
| `DELETE` | `/memories/{memory_id}` | Deletes a memory, and removes links to it from other memories. |
| **Semantic models** | | |
| `GET` | `/semantic-models` | Lists models. `?data_source=` keeps one datasource. |
| `GET` | `/semantic-models/{data_source}/{name}` | Returns a model's stored text. |
| `POST` | `/semantic-models` | Creates a model from a document, or from existing `datasets`. |
| `PUT` | `/semantic-models/{data_source}/{name}` | Replaces a model's document. |
| `PATCH` | `/semantic-models/{data_source}/{name}` | Edits a model in place. |
| `DELETE` | `/semantic-models/{data_source}/{name}` | Deletes a model and its datasets. |
| **Ontologies** | | |
| `GET` | `/ontologies` | Lists ontologies. |
| `GET` | `/ontologies/{name}` | Returns an ontology's stored text. |
| `POST` | `/ontologies` | Creates an ontology, under the name in its document. |
| `PUT` | `/ontologies/{name}` | Replaces an ontology. |
| `DELETE` | `/ontologies/{name}` | Deletes an ontology. |
| `GET` | `/ontology-mappings` | Lists mappings. `?data_source=` keeps one datasource. |
| `GET` | `/ontology-mappings/{data_source}/{name}` | Returns a mapping's stored text. |
| `POST` | `/ontology-mappings` | Creates a mapping: `{"data_source", "content"}`. |
| `PUT` | `/ontology-mappings/{data_source}/{name}` | Replaces a mapping: `{"content"}`. |
| `DELETE` | `/ontology-mappings/{data_source}/{name}` | Deletes a mapping. |
| **Server** | | |
| `GET` | `/health` | Returns `{"status": "ok"}`. |
| `POST` | `/mcp` | MCP for agents, over Streamable HTTP. See [MCP](mcp.md). |
| `GET` | `/mcp/sse` | MCP over SSE. Deprecated. |
| **Old names** | | |
| | `/models`, `/models/{name}` | Old names of the `/datasets` routes. Deprecated. |
| | `/validate-models` | Old name of `/validate-datasets`. Deprecated. |
| | `/recommend-root-model` | Old name of `/recommend-population`. Deprecated. |

Semantic model, ontology and mapping documents are Ossie YAML or JSON. Send them in `content`, as text or as an object.

### `POST /query` request

The body is a [query](../concepts/queries.md#query-fields), with these extra keys.

| Key | What it does |
|-----|--------------|
| `dry_run` | `true` returns the SQL in `sql` and does not run it. |
| `explain` | `true` returns the database's query plan as rows. |
| `name` | Runs a saved query by name. The body then takes only `variables`, `dry_run`, `explain` and `refine`. |
| `refine` | Clauses added to a saved query run by `name`. See [Refining a saved query](../concepts/saved-and-multistage-queries.md#refining-a-saved-query). |
| `queries` | A list of stages to run as one multistage query, in place of a single query. |

| URL parameter | What it does |
|---------------|--------------|
| `conformance` | `ossie` runs the query in strict [Ossie Layer 3](../interfaces/ossie-layer-3.md) mode. |
| `result_binding` | `sql` returns rows by position in `rows`. Only with `conformance=ossie`. |

### `POST /sql`

The body takes these keys, and no others. The response and status codes are those of `POST /query`.

| Key | What it does |
|-----|--------------|
| `sql` | Required. The [SLayer SQL](../interfaces/slayer-sql.md) statement. |
| `parameters` | Values for its `$1`, `$2` or `?` placeholders. See [Values for placeholders](../interfaces/slayer-sql.md#values-for-placeholders). |
| `variables` | Values for its `{name}` placeholders. |
| `data_source` | The datasource to read names in, when a name is in several. |
| `dry_run` | `true` returns the SQL in `sql` and does not run it. |
| `explain` | `true` returns the database's query plan as rows. |

| URL parameter | What it does |
|---------------|--------------|
| `conformance` | `ossie` accepts only Ossie Layer 2 statements. See [Conformances](../interfaces/slayer-sql.md#conformances). |

### `POST /query` response

| Field | What it holds |
|-------|---------------|
| `data` | The rows. Each row maps column names to values. |
| `columns` | The column names, in order. |
| `row_count` | The number of rows. |
| `sql` | The SQL, with `dry_run`. Otherwise `null`. |
| `attributes` | Each column's label and format, under `dimensions` and `metrics`. |
| `population` | The population used. |
| `population_inferred` | `true` when SLayer chose the population. |
| `row_sources` | The datasets the rows came from. |
| `time_zone` | The query's time zone, or `null`. |
| `warnings` | Notes about how SLayer read the query. See [Response](../concepts/queries.md#response). |
| `rows` | Rows by position, with `result_binding=sql`. Otherwise empty. |
| `result_columns` | The columns of a strict Ossie result. Otherwise empty. |

### Status codes

| Status | When |
|--------|------|
| 200 | The request worked. |
| 400 | SLayer refused the request, such as a query naming an unknown field. See [Errors](#errors). |
| 403 | The server is read-only, and the request would write. |
| 404 | The name is not stored. |
| 409 | `/datasets/{name}` found the name in several datasources. Pass `?data_source=`. |
| 422 | The body is malformed, such as an unknown key or a bad parameter value. Or a stored dataset no longer matches the database. |
| 502 | The database failed. `detail.kind` says how, such as `timeout` or `authentication`. |

### Errors

A refused query or statement answers 400 with the message, the error's name and its details:

```json
{"detail": "MeasureTypeError: status: AGG takes a measure, not a field ...",
 "error": "MeasureTypeError",
 "attributes": {"construct": "status", "clause": "SELECT", "hint": "Aggregate the field instead, e.g. SUM(status)"}}
```

The [Python client](python-client.md) raises the same error again, by its name. A refusal in strict Ossie mode has a
`detail` object with a `code` instead.

### `POST /search`

<a id="memories-semantic-search"></a>Every key is optional. See [Search](../concepts/search.md).

| Key | What it does |
|-----|--------------|
| `question` | A question in plain words. |
| `entities` | Entities to match, such as `jaffle_shop.orders.status` or `memory:42`. |
| `query` | A query. Its fields are matched as `entities`. |
| `datasource` | Keeps results from one datasource. |
| `kinds` | Keeps only these kinds of hit: `datasource`, `dataset`, `field`, `metric`, `aggregation`, `semantic_model`, `memory`, `help`. Default: all but `help`. |
| `cypher_filter` | Deprecated. Use `kinds`. See [Upgrading](../upgrading/help-and-search.md). |
| `max_results` | The most results to return. Default `10`. |
| `compact` | `true` (default) returns descriptions only. `false` returns full text. |

The response has `results`, `resolved_input_entities` and `warnings`. Each result has a `kind`, an `id` and a `score`.
A memory saved from a SLayer SQL statement also has it, as written, in `query_statement`.

### `POST /inspect`

| Key | What it does |
|-----|--------------|
| `entity_type` | Required: `datasource`, `dataset`, `field`, `metric`, `aggregation`, `memory`, `semantic_model`, `ontology`, `ontology_mapping` or `help`. |
| `reference` | The entity, such as `jaffle_shop.orders` or `help:intro`. A list returns several. Leave it out to list every dataset, datasource or help topic. |
| `compact` | `true` (default) returns a short summary, with one line per memory about the entity. `false` returns everything, those memories in full. A help topic is always whole. |
| `format` | `markdown` (default) or `json`. |
| `num_rows` | Sample rows for a dataset. Default `3`. |
| `show_sql` | `true` adds a dataset's SQL. |
| `sections` | Parts of a dataset to return, such as `fields` or `samples`. |
| `descriptions_max_chars` | Cuts every description to this length. |

The response is `{"result": "..."}`, the text your agent would read.

### `POST /memories`

| Key | What it does |
|-----|--------------|
| `learning` | Required. The note. |
| `linked_entities` | A list of entities, or a query whose entities SLayer reads. Leave it out when `learning` links an entity, as in `[status](jaffle_shop.orders.status)`. |
| `id` | The memory's id. Left out, SLayer picks the next number. The same id replaces a memory. |
| `description` | A short preview that search shows. |

The response has `memory_id`, `resolved_entities`, `rewritten_links` and `warnings`. `rewritten_links` lists each
link in `learning` that SLayer saved under its full name.

### `POST /ingest`

| Key | What it does |
|-----|--------------|
| `datasource` | Required. The datasource to read. |
| `schema_name`, `schemas`, `all_schemas` | The schemas to read. Use one of them. |
| `include_tables`, `exclude_tables` | The tables to read or skip. |
| `surface_internals` | `true` keeps migration and ELT tables visible. |

### Other bodies

| Route | Body |
|-------|------|
| `POST /recommend-population` | `{"items": [...], "data_source": null, "root_hint": null}` |
| `POST /validate-datasets` | `{"data_source": null}`, or a datasource name. |
| `POST /semantic-models` | `{"data_source", "name", "content"}`, or `"datasets"` in place of `"content"`. |
| `PATCH /semantic-models/...` | Any of `description`, `ai_context`, `metrics`, `remove_metrics`, `relationships`, `remove_relationships`, `add_datasets`. |
| `POST`, `PUT` `/ontologies` | `{"content"}` |

Every semantic model body also takes `layout`: `flat` or `split`.

## Worth knowing

- **`POST /query` and `POST /sql` have no row cap.** Set a limit yourself. MCP and GraphQL cap rows by default.
- **A dataset name in two datasources** needs `?data_source=`, or a datasource priority.
- **Values are plain JSON.** Dates are ISO strings, decimals keep their exact digits, and NaN is `null`.
- **Pre-2.0 routes still work.** They add a `Deprecation` header. See [Upgrading to 2.0](../upgrading/2.0.md).

## See also

- [REST API quickstart](../getting-started/rest-api.md): start the server and run your first query.
- [Queries](../concepts/queries.md): what goes in the body of `POST /query`.
- [MCP](mcp.md), [GraphQL API](graphql.md) and [Python client](python-client.md): the other ways in.
