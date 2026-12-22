# Ontologies and mappings

An ontology describes your business in its own words. It lists the concepts, such as `Customer`, `Order` and `Money`,
and how they relate: an order is placed by a customer and totals some money. A mapping says which dataset fields hold
each concept.

Ontologies are optional. SLayer works fully without one: your agent queries [datasets](datasets.md) directly. Add an
ontology when you want the agent to see and query your data in business terms, and to check it against business rules.

You write them once. Your agent then gets three things:

- **Meaning.** The MCP tools `inspect` and `search` show the concept behind each field. The agent learns that
  `orders.order_total` is the `Money` an `Order` totals.
- **Queries in your words.** The agent sends a query that names concepts instead of datasets, through the MCP `query`
  tool, and gets rows back.
- **Checks.** `validate_datasets` reports where your datasets or your data break the ontology's rules.

Ontologies and mappings are [Ossie](https://github.com/apache/ossie) Layer 4 documents, written in YAML or JSON.

!!! example "What it looks like"
    To test it on demo data, see [Store an ontology and a mapping](#store-an-ontology-and-a-mapping).

    This query counts orders and sums their totals by store:

    ```json
    {
      "ontology": "Shop",
      "dimensions": ["Order.sold_at.name"],
      "metrics": ["count(Order.*)", "sum(Order.total)"]
    }
    ```

    | Order.sold_at.name | Order._count | Order.total_sum |
    |--------------------|--------------|-----------------|
    | Brooklyn | 132830 | 1454657.90 |
    | Chicago | 13348 | 149107.18 |
    | Philadelphia | 118138 | 1303962.44 |
    | San Francisco | 10849 | 121970.28 |

## The parts

- **Concepts** are the things your business talks about. An entity type, such as `Order`, is a thing with an
  identity. A value type, such as `Money`, is a kind of value.
- **Relationships** are facts about a concept: `Order.placed_by` is a `Customer`, `Order.total` is `Money`.
- **Identifiers** tell one thing from another. `identify_by: [id]` says an order is known by its `id`.
- **Rules** say what must hold, such as `Money >= 0`. They can also compute a relationship from others.
- **A mapping** links each concept and relationship to the dataset fields that hold it.

The ontology belongs to the whole store. A mapping belongs to one datasource, and links one ontology to one
[semantic model](semantic-models.md) there.

## Examples

### Queries by concept

Set `ontology`, then name concepts where a query names datasets. Everything else works as in any
[query](queries.md).

```json
{
  "ontology": "Shop",
  "dimensions": ["Order.placed_by.name"],
  "metrics": [{"metric": "sum(Order.total)", "alias": "revenue"}],
  "filters": ["Order.sold_at.name = 'Brooklyn'"],
  "order": [{"field": "revenue", "direction": "desc"}],
  "limit": 3
}
```

| Order.placed_by.name | revenue |
|----------------------|---------|
| Gary Ellis | 7031.44 |
| Timothy Evans | 6922.24 |
| Janet Jefferson | 6695.52 |

### Group by a date

A relationship to a `Date` works as a time dimension.

```json
{
  "ontology": "Shop",
  "metrics": ["sum(Order.total)"],
  "time_dimensions": [{"field": "Order.placed_on", "granularity": "month", "date_range": "last 3 months"}]
}
```

### See a field's concept

Your agent calls the MCP `inspect` tool and sees the concept on each mapped field and dataset. The CLI prints the same
text. The rule `Money >= 0` shows as the field's domain.

```bash
slayer inspect jaffle_shop.orders.order_total --type field
```

```text
Final order amount including tax, in dollars.
Label: Order Total
Concepts:
- `Money` (Money → Decimal): value in `Order.total`; ontology `Shop`, mapping `shop_mapping`
  An amount in dollars.
  Order `orders.id` totals Money `orders.order_total`
  Domain: >= 0
```

### Find fields by concept

In the MCP `search` tool, `concept:Money` finds every field and dataset mapped to `Money` or to a concept that extends it.

```json
{"datasource": "jaffle_shop", "entities": ["concept:Money"]}
```

This returns `jaffle_shop.orders.order_total`. See [Search](search.md).

### Check the data

`validate_datasets` runs each rule it can read as a query. It reports the number of rows that break it, with up to
five samples.

```bash
slayer validate-datasets --datasource jaffle_shop
```

```text
ONTOLOGY CONSTRAINT: Mapping 'shop_mapping' (ontology 'Shop'): 0 row(s) at orders.order_total violate 'Money >= 0' of 'Money'.
```

## Store an ontology and a mapping

Write the ontology and save it once for the whole store:

```yaml
version: "0.3.0.dev0"
name: Shop
description: Customers, the orders they place and the stores that sell them.
concepts:
  - name: Money
    type: ValueType
    description: An amount in dollars.
    extends: [Decimal]
    requires: ["Money >= 0"]

  - name: Customer
    type: EntityType
    description: A person who buys from the shop.
    identify_by: [id]
    relationships:
      - {name: id, roles: [{concept: String}], multiplicity: OneToOne, verbalizes: ["{Customer} has id {String}"]}
      - {name: name, roles: [{concept: String}], multiplicity: ManyToOne, verbalizes: ["{Customer} is named {String}"]}

  - name: Store
    type: EntityType
    identify_by: [id]
    relationships:
      - {name: id, roles: [{concept: String}], multiplicity: OneToOne, verbalizes: ["{Store} has id {String}"]}
      - {name: name, roles: [{concept: String}], multiplicity: ManyToOne, verbalizes: ["{Store} is named {String}"]}

  - name: Order
    type: EntityType
    description: One purchase by one customer.
    identify_by: [id]
    relationships:
      - {name: id, roles: [{concept: String}], multiplicity: OneToOne, verbalizes: ["{Order} has id {String}"]}
      - {name: total, roles: [{concept: Money}], multiplicity: ManyToOne, verbalizes: ["{Order} totals {Money}"]}
      - {name: placed_on, roles: [{concept: Date}], multiplicity: ManyToOne, verbalizes: ["{Order} is placed on {Date}"]}
      - {name: placed_by, roles: [{concept: Customer}], multiplicity: ManyToOne, verbalizes: ["{Order} is placed by {Customer}"]}
      - {name: sold_at, roles: [{concept: Store}], multiplicity: ManyToOne, verbalizes: ["{Order} is sold at {Store}"]}
```

```bash
slayer ontologies create shop.ontology.yaml
```

Then write the mapping and save it in the datasource. An object mapping says where each thing's identifier is. A link
mapping says where its relationships are.

```yaml
version: "0.3.0.dev0"
name: shop_mapping
ontology_ref: {name: Shop}
semantic_model_ref: {name: jaffle_shop}
concept_mappings:
  - concept: Customer
    object_mappings:
      - referent_mappings: [{relationship: id, expression: customers.id}]
    link_mappings:
      - object_mapping:
          referent_mappings: [{relationship: id, expression: customers.id}]
        children:
          - {relationship: name, object_mapping: {concept: String, expression: customers.name}}

  - concept: Store
    object_mappings:
      - referent_mappings: [{relationship: id, expression: stores.id}]
    link_mappings:
      - object_mapping:
          referent_mappings: [{relationship: id, expression: stores.id}]
        children:
          - {relationship: name, object_mapping: {concept: String, expression: stores.name}}

  - concept: Order
    object_mappings:
      - referent_mappings: [{relationship: id, expression: orders.id}]
    link_mappings:
      - object_mapping:
          referent_mappings: [{relationship: id, expression: orders.id}]
        children:
          - {relationship: total, object_mapping: {concept: Money, expression: orders.order_total}}
          - {relationship: placed_on, object_mapping: {concept: Date, expression: orders.ordered_at}}
          - relationship: placed_by
            object_mapping:
              concept: Customer
              referent_mappings: [{relationship: id, expression: orders.customer_id}]
          - relationship: sold_at
            object_mapping:
              concept: Store
              referent_mappings: [{relationship: id, expression: orders.store_id}]
```

```bash
slayer ontology-mappings create shop.mapping.yaml --datasource jaffle_shop
```

Your agent can do the same with the MCP tools `create_ontology` and `create_ontology_mapping`. To load Ossie files
from disk, use [`slayer import-osi`](../osi/osi_import.md).

## Reference

### Where to use them

| Interface | What it offers |
|-----------|----------------|
| MCP | `create_ontology`, `edit_ontology`, `delete_ontology`, `create_ontology_mapping`, `edit_ontology_mapping` and `delete_ontology_mapping`. See [MCP](../reference/mcp.md). |
| MCP `inspect` | `entity_type` `ontology` shows the concepts and their fields. `ontology_mapping` shows whether a mapping still matches its ontology and datasets. With `compact` off, both add the stored text. |
| MCP `search` | `concept:<Concept>` or `concept:<Ontology>.<Concept>` in `entities` finds mapped fields and datasets. |
| MCP `validate_datasets` | Reports `ontology` findings. See [Checks](#checks). |
| Any query | `"ontology": "<name>"` makes it a concept query. |
| REST | `/ontologies` and `/ontology-mappings`. See [REST API](../reference/rest-api.md). |
| CLI | `slayer ontologies` and `slayer ontology-mappings`, each with `list`, `show`, `create`, `replace` and `delete`. |
| CLI import and export | [`slayer import-osi`](../osi/osi_import.md), and `slayer export-osi --ontology` or `--mapping`. See [Exporting](../osi/osi_export.md). |
| Python | See the [Python client](../reference/python-client.md). |
| SLayer SQL | `WITH (ontology = 'Shop', native_names = TRUE)`. See [SLayer SQL](../interfaces/slayer-sql.md). |

### Ontology keys

| Key | What it does |
|-----|--------------|
| `version` | Required. `"0.3.0.dev0"`. |
| `name` | Required. The name queries and mappings use. Unique in the store. |
| `concepts` | Required. The list of concepts. |
| `description` | What the ontology covers. |
| `ai_context` | Extra notes for agents. |
| `requires` | Rules over the whole ontology, such as `COUNT[Order] > 0`. |
| `prefixes` | Short names for IRIs, used in `iri` values. |
| `annotations` | Any extra data. Kept as written. |

### Concept keys

| Key | What it does |
|-----|--------------|
| `name` | Required. Unique in the ontology. |
| `type` | Required. `EntityType` for a thing, `ValueType` for a kind of value. |
| `extends` | The concepts it is a kind of. A value type ends at a built-in. |
| `identify_by` | An entity's identifying relationships. |
| `relationships` | The facts about it. See [Relationship keys](#relationship-keys). |
| `requires` | Rules that must hold, such as `Money >= 0`. |
| `derived_by` | Rules that compute this concept from a broader one. |
| `description` | What it is. Agents see it in `inspect` and `search`. |
| `iri`, `annotations` | Links to other vocabularies, and any extra data. |

The built-in value types are `Any`, `Boolean`, `Date`, `DateTime`, `Decimal`, `Float`, `Integer` and `String`.

### Relationship keys

| Key | What it does |
|-----|--------------|
| `name` | Required. Unique within its concept. Queries read it as `Order.total`. |
| `verbalizes` | Required. Sentences such as `"{Order} is placed by {Customer}"`. Each names every role once. |
| `roles` | The other concepts taking part. With no roles, the relationship is a yes or no flag. |
| `multiplicity` | `ManyToOne` or `OneToOne`. Without one, a concept query reads it as to-many. |
| `requires` | Rules over the roles, such as `Employee <> manager`. |
| `derived_by` | Rules that compute the relationship from others. |
| `description`, `iri`, `annotations` | A description, a link to another vocabulary, and any extra data. |

The first role is the concept itself. A further role is named by its `name`, else by its concept.

### Mapping keys

| Key | What it does |
|-----|--------------|
| `version` | Required. `"0.3.0.dev0"`. |
| `name` | Required. Unique in the datasource. |
| `ontology_ref` | Required. `{name}` of a stored ontology. |
| `semantic_model_ref` | Required. `{name}` of a semantic model in the datasource, or the datasource's own name for all its datasets. |
| `concept_mappings` | Required. One entry per concept: `concept`, `object_mappings` and `link_mappings`. |
| `description` | What the mapping covers. |

An `expression` in a mapping is SQL for one row, over `dataset.field` names. It cannot aggregate. It can end in
`WHERE (condition)` to keep only the rows where the condition holds.

The expression's type must fit the concept: any number for `Decimal`, a date or timestamp for `DateTime`.

### Names in a concept query

| You write | It reads |
|-----------|----------|
| `Order.*` | Each order once. `count(Order.*)` counts distinct orders. |
| `Order.total` | A relationship to a value, read like a field. |
| `Order.placed_by.name` | A hop to the customer, then that customer's name. |
| `Customer.Order.id` | A relationship followed backwards: the orders of each customer. |
| A flag relationship | `true` for the things it holds for. |

A query only sees concepts, never datasets. Unaliased columns are named as in any query: `Order._count`,
`Order.total_sum`.

### Checks

A save is refused when the ontology or mapping breaks the Ossie schema, or does not match what it names. The error
lists every problem. Other checks only report:

| Check | When | What it reports |
|-------|------|-----------------|
| `identifier` | On save, and in `validate_datasets` | A dataset's keys do not make the concept's identifier unique. It suggests the key to add. |
| `multiplicity` | On save, and in `validate_datasets` | A dataset relationship's cardinality contradicts the ontology, or is missing. |
| `constraint` | `validate_datasets` | Rows whose value breaks a value type's rule. |
| `required_link` | `validate_datasets` | Things missing a relationship that a rule requires, such as `Airport.latitude`. |
| `rule` | `validate_datasets` | Things or links that break any other rule SLayer can read. |
| `not_checked` | `validate_datasets` | A rule SLayer cannot check, with the reason. |
| `not_evaluated` | On save, and in `validate_datasets` | A `derived_by` rule SLayer cannot evaluate, with the reason. |

## Worth knowing

- **Your changes never break a stored mapping.** Deleting an ontology, a dataset or a field that a mapping uses is
  refused. Changes from the database, such as [schema drift](schema-drift.md), still apply, with a warning. `inspect`
  then shows the mapping as unresolved and lists each problem, until you fix it.
- **Duplicate rows are one thing.** A concept counts distinct identifiers, so two rows with the same order id are one
  order. A row whose identifier is NULL is no order.
- **A missing link reads NULL.** An order with no store has a NULL `Order.sold_at.name`.
- **A query fails if it reads a relationship SLayer cannot compute.** The error names the `derived_by` rule and the
  reason, before any database is read.
- **[Row-level security](row-level-security.md) applies.** A concept query runs under your agent's policies. A mapping
  entry that reads a hidden dataset is hidden too.

## See also

- [Datasets](datasets.md) and [Semantic models](semantic-models.md): what a mapping reads.
- [Queries](queries.md): everything a concept query can use.
- [Search](search.md): how agents find fields by concept.
- [Ossie compliance](../interfaces/ossie-compliance.md#layer-4-ontologies-and-mappings): what SLayer claims about Layer 4.
