# Search

Search finds the datasets, fields, metrics and memories that match a question or a list of names. It tells an agent
what to query before it writes the query.

Your agent typically calls the MCP `search` tool with a question, such as "revenue per order". It gets back a ranked
list of hits, each with its kind, its name and a one-line description. The agent reads the hits it needs with
`inspect`, then writes its [query](queries.md).

Apps call `POST /search` or the Python client, and you can run `slayer search` from the CLI. They all take the same
arguments and return the same hits.

!!! example "What it looks like"

    ```json
    {"question": "revenue per order", "max_results": 3}
    ```

    | kind | id | description |
    |------|----|-------------|
    | metric | `jaffle_shop.orders.avg_order_value` | Revenue per order, in dollars. |
    | metric | `jaffle_shop.orders.total_revenue` | Gross sales including tax, in dollars, … |
    | dataset | `jaffle_shop.orders` | Customer orders — one row per order. … |

## What search finds

- **Datasources** and **datasets**, by name and description.
- **Fields**, by name, description and [sample values](#sample-value-cache).
- **Metrics** and **custom aggregations** saved on a dataset.
- **[Semantic models](semantic-models.md)**, by name and description.
- **Memories**: notes and example queries an agent saved, found by their text and by the names they are linked to.
- **Help topics**: SLayer's own guides for agents. Search returns them only when asked, with
  [`kinds`](#search-the-help-topics).

Search also reads the [`ai_context`](datasets.md#agent-context) you write on a dataset, field or metric. A match on
one of its synonyms ranks above a plain mention of the word. Hidden datasets and hidden fields never appear.

## What to search with

Your agent gives search one or more of these. With more than one, search merges the results into one list.

- A **question** in plain words: "store revenue". Search matches it against names, descriptions and memory text.
- **Entities**, the names the agent plans to use: `orders.order_total`. Search returns those entities and the memories
  linked to them.
- A draft **query**. Search takes the names out of it and searches with them as entities.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`). The arguments are the same for MCP,
REST and the Python client.

### Check notes before a query

Your agent passes the names its query will use, and gets the notes saved on them. Here, an agent saved a note on
`orders.order_total` earlier with `save_memory`.

```json
{"entities": ["jaffle_shop.orders.order_total"]}
```

| kind | id | description |
|------|----|-------------|
| field | `jaffle_shop.orders.order_total` | Final order amount including tax, in dollars. |
| memory | `1` | order_total includes tax. Subtract tax_paid for net revenue. |

A memory hit's `matched_entities` lists the names it was found by.

### Search with a draft query

Search takes the datasets and fields out of the query.

```json
{"query": {"dimensions": ["stores.name"], "metrics": ["sum(orders.order_total)"]}}
```

| kind | id |
|------|----|
| dataset | `jaffle_shop.stores` |
| field | `jaffle_shop.stores.name` |
| field | `jaffle_shop.orders.order_total` |

### Find the field that holds a value

Sample values are searchable. Once `stores.name` has its samples, "Brooklyn" finds it.

```json
{"question": "Brooklyn"}
```

| kind | id | description |
|------|----|-------------|
| field | `jaffle_shop.stores.name` | Store name. |

### Stay in one datasource

`datasource` keeps only hits from that datasource. Memories stay when at least one of their names is in it.

```json
{"question": "store revenue", "datasource": "jaffle_shop", "max_results": 3}
```

| kind | id |
|------|----|
| metric | `jaffle_shop.orders.total_revenue` |
| dataset | `jaffle_shop.orders` |
| metric | `jaffle_shop.stores.store_count` |

### Get only fields

`kinds` keeps only the kinds of hit you list, so `max_results` is spent on those kinds only. See [Kinds](#kinds).

```json
{"question": "customer", "kinds": ["field"], "max_results": 3}
```

| kind | id |
|------|----|
| field | `jaffle_shop.customers.name` |
| field | `jaffle_shop.orders.customer_id` |
| field | `jaffle_shop.loyalty_accounts.customer_id` |

### Search the help topics

SLayer ships help topics for agents, such as `help:time`. Search leaves them out unless `kinds` includes `help`.

```json
{"question": "running total from the start", "kinds": ["help"], "max_results": 2}
```

| kind | id | description |
|------|----|-------------|
| help | `help:time` | Read when a query filters or buckets by time: time-point forms, date_range and look-back, … |
| help | `help:intro` | Start here: what SLayer is, the judgment calls queries require, and the deep-dive topics. |

To list every topic, your agent calls `inspect` with the entity type `help`. See
[Help topics](../reference/mcp.md#help-topics).

### Read a hit in full

By default each hit has a one-line `description` and an empty `text`. Set `compact` to `false` to fill `text` with the
full entry. For one entity, `inspect` gives more.

```json
{"entities": ["jaffle_shop.stores.name"], "compact": false}
```

```text
Field: jaffle_shop.stores.name
Type: String
Description: Store name.
Label: Store
Sample values: ["Brooklyn", "Chicago", "Los Angeles", "New Orleans", "Philadelphia", "San Francisco"]
```

### From the CLI

The question is the first argument. Each argument has a flag.

```bash
slayer search "revenue per order" --max-results 3
slayer search "customer" --kind field --kind metric
slayer search --entity jaffle_shop.orders.order_total --entity jaffle_shop.orders.status
slayer search --query '{"dimensions": ["stores.name"], "metrics": ["sum(orders.order_total)"]}' --format json
```

## Sample values

<a id="sample-value-cache"></a>Each field can keep a sample of its values. For text fields, that is up to 50 of the
most common values. For numbers and dates, it is the lowest and highest value.

A question that names a value finds its field, because search reads the samples too. A full hit shows them. A field
with no samples yet cannot be found by a value.

SLayer does not read samples at ingestion. They appear the first time a field is inspected in full, or when you run
`slayer datasources refresh-samples`. Editing a dataset refreshes them too.

## How ranking works

Search ranks hits in up to three ways, then merges the lists into one. A hit found in more than one way gets a
higher score.

- **By name.** Memories linked to the entities you pass, ranked by the names they share.
- **By words.** The words of the question, matched against each entry's text. Common word endings do not matter, so
  "shipped" finds "shipping". Common words such as "the" or "in" match nothing.
- **By meaning.** Entries that say the same as the question in other words. This one is [optional](#embeddings).

Memories and entities are ranked in one list, by score. A memory gets no extra place for being a memory. You can
change that with a [setting](../configuration/search.md#fusion-method).

A memory or help topic with headings is ranked by its best section. The hit names that section in `section`.

A hit's `score` only puts the hits of one response in order, so do not compare scores between responses.

<a id="advanced-search"></a>

## Optional extras

Both extras below come with `pip install motley-slayer[advanced_search]`.

### Embeddings

Embeddings let a question match by meaning, not just by words. They need the extra and an API key for the model.

- `SLAYER_EMBEDDING_MODEL` picks the model, as `provider/model`. The default is `openai/text-embedding-3-small`.
- The provider's own key variable holds the key, such as `OPENAI_API_KEY`.
- SLayer keeps embeddings up to date when you ingest a datasource, edit a dataset or save a memory. It sends only
  changed entries to the model, so a run with no changes makes no API calls.
- After you change the model, run `slayer ingest` again to embed everything with the new one.

Without the extra or the key, search ranks by name and words only. It logs a note on the server.
[Search configuration](../configuration/search.md) lists the settings.

### Graph filter

!!! warning "Deprecated"
    `cypher_filter` works until SLayer 3.0, with a warning. To keep some kinds of hit, use [`kinds`](#kinds). See
    [Upgrading help topics and search](../upgrading/help-and-search.md).

`cypher_filter` is an openCypher query over a graph of your datasets, fields, metrics and memories. It returns ids, and
search ranks only those. This query finds the memories linked to `orders`:

```cypher
MATCH (m:Memory)-[:MENTIONS]->(d:Dataset {id: 'jaffle_shop.orders'})
RETURN m.id AS id
```

Without the extra, only a kind filter works: `MATCH (n:Label) RETURN n.id AS id`. Several labels, as in
`MATCH (n:DatasetField:Metric)`, keep any of those kinds. Anything else is an error that names the extra.

The query must be read-only, a single statement, and return one column named `id`.

| Node | Properties |
|------|------------|
| `Memory` | `id` (`memory:<id>`), `learning`, `description` |
| `Datasource` | `id`, `name`, `description` |
| `Dataset` | `id` (`<datasource>.<dataset>`), `name`, `description` |
| `DatasetField` | `id` (`<datasource>.<dataset>.<field>`), `name`, `data_type`, `description` |
| `Metric` | `id` (`<datasource>.<dataset>.<metric>`), `name`, `description` |
| `Aggregation` | `id` (`<datasource>.<dataset>.<aggregation>`), `name`, `description` |

| Edge | From → to |
|------|-----------|
| `MENTIONS` | A memory → the entities and memories it is linked to. |
| `CONTAINS` | A datasource → its datasets. A dataset → its fields, metrics and aggregations. |
| `RELATIONSHIPS` | A dataset → a dataset it joins to. Has a `cardinality`. |

The kind filter also accepts `Field` for `DatasetField`. The graph has no help topics, so `cypher_filter` never
returns a help hit.

## Reference

### Where to call it

| Interface | How |
|-----------|-----|
| MCP | The `search` tool. |
| REST | `POST /search`, with the arguments as the JSON body. See the [REST API](../reference/rest-api.md). |
| Python | The client's `search` method. See the [Python client](../reference/python-client.md). |
| CLI | `slayer search`. See the [CLI reference](../reference/cli.md). |

### Arguments

Every argument is optional.

| Argument | CLI flag | What it does |
|----------|----------|--------------|
| `question` | first argument, or `--question` | Plain words to match. |
| `entities` | `--entity`, repeatable | Names to search with. See [Entity names](#entity-names). |
| `query` | `--query`, JSON or `@file.json` | A draft query. Its names are searched as entities. |
| `datasource` | `--datasource` | Keeps only hits from this datasource. An unknown name is an error. |
| `max_results` | `--max-results` | The most hits to return. Default 10. |
| `kinds` | `--kind`, repeatable | Keeps only hits of these [kinds](#kinds). Default: every kind but `help`. |
| `cypher_filter` | `--cypher-filter` | Deprecated: use `kinds`. Ranks only the ids this query returns. See [Graph filter](#graph-filter). |
| `compact` | `--verbose` sets it to `false` | `true` (default) returns one-line hits. `false` fills `text`. |

The CLI also takes `--storage`, `--format json` or `text`, and `--debug`.

### Entity names

| Form | Example | Finds |
|------|---------|-------|
| `<datasource>.<dataset>.<name>` | `jaffle_shop.orders.order_total` | A field, metric or aggregation, and memories linked to it. |
| `<datasource>.<dataset>` | `jaffle_shop.orders` | A dataset, and memories linked to it. |
| `<datasource>` | `jaffle_shop` | A datasource, and memories linked to it. |
| Query-style name | `orders.order_total`, `sum(orders.order_total)` | The same as the full name. |
| `memory:<id>` | `memory:1` | That memory. |
| `help:<topic>` | `help:time` | That help topic, when `kinds` includes `help`. Otherwise only the memories linked to it. |
| `concept:<Concept>` | `concept:Revenue` | Every field and dataset mapped to that [ontology](ontologies.md) concept. |

A name that SLayer cannot find is dropped with a warning. The search runs on the rest.

### Kinds

| Kind | A hit for |
|------|-----------|
| `datasource` | A datasource. |
| `dataset` | A dataset. |
| `field` | A field of a dataset. |
| `metric` | A metric saved on a dataset. |
| `aggregation` | A custom aggregation saved on a dataset. |
| `semantic_model` | A [semantic model](semantic-models.md). |
| `memory` | A memory. |
| `help` | A help topic. Returned only when `kinds` includes it. |

### Response

| Field | What it holds |
|-------|---------------|
| `results` | The hits, best first. |
| `resolved_input_entities` | The full names search used, from `entities` and `query`. |
| `warnings` | Notes, such as a name that was dropped. |

### Hit

| Field | What it holds |
|-------|---------------|
| `kind` | One of the [kinds](#kinds). |
| `id` | The memory's id, the entity's full name, or `help:<topic>`. |
| `score` | The hit's rank score. Higher is better. Compare it only within one response. |
| `description` | A one-line preview. |
| `instructions` | For an entity, the `instructions` of its `ai_context`. |
| `text` | The full entry when `compact` is `false`. For a memory or help topic, the best section. Otherwise empty. |
| `matched_entities` | For a memory, the names it was found by. |
| `query` | For a memory that holds an example query, that query. |
| `query_statement` | For a memory saved from a [SLayer SQL](../interfaces/slayer-sql.md#where-a-query-is-saved) statement, that statement as written. Not on an MCP hit: a `sql` server shows it as `query`. |
| `section` | For a memory or help topic, its best section, such as `memory:kb.orders#refunds`. |
| `heading_trail` | The headings above and including that section. |

## Worth knowing

- **With no arguments, you get the newest memories**, with a warning.
- **The CLI does not refresh samples.** MCP and REST refresh stale samples on the fields they return.
- **`slayer datasources refresh-samples` skips** datasets built from SQL or from a saved query.
- **Help topics never appear with `datasource`.** They belong to no datasource.
- **Changing `max_results` does not reorder hits.** A larger limit only adds hits at the end.

## See also

- [Memories](memories.md): saving the notes that search finds.
- [Datasets](datasets.md): the descriptions that search matches.
- [MCP reference](../reference/mcp.md): the `search` and `inspect` tools.
