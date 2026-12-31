# Composite datasets

A composite dataset is a dataset built from other datasets, its **members**, instead of from a table or a query. It
holds one business object spread over several tables, several facts that share dimensions, or a fixed set of joins.

You write a composite once, and your agent queries it like any other dataset. A query through a composite reaches only
the members, fields and metrics the composite lists.

!!! example "What it looks like"

    ```yaml
    name: customer
    data_source: shop
    composite:
      key: [id]
      members:
        - {dataset: profiles, on: {id: id}}
        - {dataset: acquisition, on: {id: customer_id}}
        - {dataset: delivery, on: {id: customer_id}}
    fields:
      - {name: plan, expression: profiles.plan}
      - {name: channel, expression: acquisition.channel}
      - {name: zone, expression: delivery.zone}
    ```

    ```json
    {"population": "customer", "dimensions": ["customer.id", "customer.plan", "customer.channel", "customer.zone"]}
    ```

    | customer.id | customer.plan | customer.channel | customer.zone |
    |-------------|---------------|------------------|---------------|
    | 1 | pro | | north |
    | 2 | free | ads | |
    | 3 | pro | seo | |
    | 4 | | ads | |
    | 5 | | | south |

    `customer` has one row for each customer id that any of its three tables holds.

!!! note "Illustrative schema"
    The examples on this page use a small shop, not the bundled demo. Its datasets are `profiles(id, plan)`,
    `acquisition(customer_id, channel)`, `delivery(customer_id, zone)`, `customers(id, name, tier, region_id)`,
    `regions(id, name)`, `orders(id, customer_id, payer_id, amount, order_date)` with the metric `revenue`,
    `returns(id, customer_id, amount, return_date, processed_at)` with the metric `return_amount`, and
    `events(id, amount, event_date)`.

## The parts of a composite

- **Members**: the datasets it reads. Each has an `alias`, which is its name inside the composite.
- **A row definition**: what one row of the composite is. Pick exactly one of `key`, `shared`, `base` and `relation`.
- **Exposure**: the fields and metrics each member shows through the composite.
- **Its own fields, metrics and filters**: written over its members, like any dataset's.

| Row definition | One row is | Use it for |
|----------------|------------|------------|
| `key` | One key value that any member holds. | One business object spread over several tables, such as a customer. MetricFlow calls this an entity. |
| `shared` | One row of any member. The members' rows are stacked. | Several facts on shared dimensions, such as orders and returns by date. Also called a constellation. |
| `base` | One row of the base member. The other members join to it. | A fixed set of joins, such as a Looker explore or a Cube view. |
| `relation` | One row of a joined relation. | Joins that `base` cannot hold: `full`, `cross` and non-equality joins. |

## Names in a query

Every name starts with the composite's name.

| Name | What it reads |
|------|---------------|
| `customer.plan` | A field or metric of the composite: its own, a key part, a shared relationship or a flattened name. |
| `customer.profiles.plan` | A field or metric that member `profiles` exposes. |
| `sales.customer.tier` | A field of the dataset that the shared relationship `customer` leads to. |
| `count(sales.*)` | The composite's rows. |
| `count(sales.orders.*)` | The rows of member `orders`, read through the composite. |

The member datasets stay queryable on their own. A composite also works as a `population`, as the target of a
relationship, as a member of another composite, and as a table in [SLayer SQL](../interfaces/slayer-sql.md). In SLayer
SQL, a member's field is read from the composite: `SELECT customers.name FROM order_desk`.

## Examples

### By key

`key` lists the key parts. Each member's `on` says which of its fields holds each part. The rows are the key values
that any member holds, never a NULL key.

<!-- doc-check: needs-setup -->
```json
{"metrics": ["count(customer.*)"]}
```

| customer._count |
|-----------------|
| 5 |

A member that holds one row per key reads to-one. Any other member, such as `orders` on `customer_id`, reads
to-many, and its aggregates count each of its rows once.

### By shared relationships

`shared` lists the relationships every member can fill from its own columns. A shared relationship with `to` leads to
a dataset. One without `to` is a plain value, such as a date.

```yaml
name: sales
data_source: shop
composite:
  shared:
    - {name: date, time: true}
    - {name: customer, to: customers}
  members:
    - {dataset: orders, on: {date: order_date, customer: customer_id}}
    - {dataset: returns, on: {date: processed_at, customer: customer_id}}
    - {dataset: events, on: {date: event_date}}
```

```json
{
  "population": "sales",
  "time_dimensions": [{"field": "sales.date", "granularity": "month"}],
  "metrics": ["sum(sales.orders.amount)", "sum(sales.returns.amount)", "count(sales.events.*)"]
}
```

| sales.date | sales.orders.amount_sum | sales.returns.amount_sum | sales.events._count |
|------------|-------------------------|--------------------------|---------------------|
| 2025-01-01 | 100 | | 1 |
| 2025-02-01 | 120 | 30 | 0 |
| 2025-03-01 | 5 | | 0 |
| 2025-04-01 | | 10 | 0 |
| 2025-05-01 | | | 1 |

A member can leave a shared relationship unbound. `events` binds no `customer`, so grouped by `sales.customer.tier`,
all its rows fall in the NULL row. A binding can also name one of the member's own relationships:
`customer: {relationship: customers}`.

### By base

`base` names the member whose rows the composite has. Each other member joins from the base, or from another member
with `from`. The joins belong to the composite: no stored relationship is used, and no stored dataset changes.

```yaml
name: order_desk
data_source: shop
composite:
  base: orders
  members:
    - {dataset: customers, on: {customer_id: id}, type: inner}
    - {dataset: regions, from: customers, on: {region_id: id}}
```

```json
{"population": "order_desk", "dimensions": ["order_desk.regions.name"], "metrics": ["sum(order_desk.orders.amount)"]}
```

| order_desk.regions.name | order_desk.orders.amount_sum |
|-------------------------|------------------------------|
| North | 150 |
| South | 70 |

An `inner` member keeps only the base rows it matches, so `count(order_desk.*)` returns 3 of the 4 orders. A `left`
member, the default, keeps every base row. Neither ever repeats a base row.

The base can be any dataset: a table, a dataset that groups, where each group is one row and the NULL group counts too,
a dataset whose query does not group but keeps a key, or another composite. The base needs a key no two of its rows share.

### By joined relation

`relation` takes the same joined relation as a query's [population](queries.md#population). Each `members` entry
names one of its aliases and sets what that alias exposes.

```yaml
name: reach
data_source: shop
composite:
  relation:
    dataset: profiles
    alias: p
    joins:
      - {type: full, dataset: delivery, alias: d, on: "p.id = d.customer_id"}
  members:
    - {alias: p}
    - {alias: d}
```

<!-- doc-check: needs-setup -->
```json
{"metrics": ["count(reach.*)", "count(reach.p.*)", "count(reach.d.*)"]}
```

| reach._count | reach.p._count | reach.d._count |
|--------------|----------------|----------------|
| 4 | 3 | 2 |

### Choose what a member exposes

A member's `fields` and `metrics` lists choose what the composite shows. `'*'` means all, and `'!name'` leaves one
out. `flatten` also names each exposed item on the composite itself, with an optional `prefix`.

```yaml
members:
  - dataset: orders
    on: {date: order_date}
    fields: ['*', '!payer_id']
    metrics: [revenue]
    flatten: {prefix: orders_}
```

The composite reads `orders.revenue` as `sales.orders.revenue`, and also as `sales.orders_revenue`. An exposed field
or metric is the member's own, so an edit to it shows through the composite at once.

### Stay inside the boundary

A query through a composite reaches only what the composite lists. A path stops at a member: `orders` has a
relationship to `customers`, but `order_desk.orders.customers.name` fails, because `order_desk` reaches customers only
as its own member, `order_desk.customers`. The error lists what can be reached there.

The boundary limits what a query writes, not what a member's own definitions read. A metric that `orders` defines
over a field it does not expose still works through the composite.

### Add fields, metrics and filters

A composite's own `fields` and `metrics` are written over its members, by alias. A metric across members uses
[`AGG`](semantic-models.md#model-scoped-metrics), so each aggregate counts its own member's rows.

```yaml
metrics:
  - {name: net, expression: "AGG(orders.revenue) - AGG(returns.return_amount)"}
```

`filters` always apply. They decide which rows the composite has, so every member read through it holds only the
rows those rows reach.

A field, a metric or a filter can read another field of the composite by its name:

```yaml
fields:
  - {name: doubled, expression: "orders.amount * 2"}
metrics:
  - {name: doubled_total, expression: "sum(doubled)"}
filters:
  - "doubled > 160"
```

A `{name}` in a field, a metric or a filter takes the query's `variables` first, then the composite's own
`query_variables`:

```yaml
filters:
  - "customers.tier = '{tier}'"
query_variables: {tier: gold}
```

A filter reads only what every row of the composite has: key parts and to-one members for `key`, shared
relationships for `shared`, and any member for `base` and `relation`.

### Place each member on the time spine

Mark one shared relationship `time: true`, and it becomes the composite's `default_time_dimension`. Each member read
through the composite then joins the [time spine](time.md#time-spine) on the field it binds to it.

<!-- doc-check: needs-setup -->
```json
{
  "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month",
                       "date_range": ["2025-01-01", "2025-05-31"]}],
  "metrics": ["sum(sales.returns.amount)", "sum(returns.amount)"]
}
```

| time_spine.timestamp | sales.returns.amount_sum | returns.amount_sum |
|----------------------|--------------------------|--------------------|
| 2025-01-01 | | 30 |
| 2025-02-01 | 30 | |
| 2025-03-01 | | |
| 2025-04-01 | 10 | 10 |
| 2025-05-01 | | |

Through `sales`, a return counts on `processed_at`. Read directly, it counts on its own `default_time_dimension`,
`return_date`.

## Create and change composites

Your agent passes the `composite` key to the MCP tools `create_dataset` and `edit_dataset`. From files, save the YAML
with `slayer datasets create customer.yaml`. The [REST API](../reference/rest-api.md) and the
[Python client](../reference/python-client.md) take the same dataset with its `composite` key.

A save is refused, with every problem listed, when a composite could never be read. For example:

- a member names no dataset of the datasource, or two members share an alias;
- a `key` member leaves a key part unbound, or more than one member is `complete`;
- a `time` binding is not a date field, or two shared relationships are `time`;
- a `base` member's `from` names no member, or a join's `on` names a missing field;
- an exposure entry names no field or metric of its member;
- two names of the composite collide, for example after flattening two members without a prefix;
- a composite field reads a member that is to-many from the composite;
- a composite field has `datatype: String` but its expression gives another type, such as a number;
- a relationship on the composite keys on something that is no column of its rows, such as a field that reads a
  joined member;
- composites contain each other, directly or through others.

A stored composite stays valid. Deleting a member, or removing a field the composite binds or exposes, is refused
and names the composite. A change that follows your database, such as [schema drift](schema-drift.md), applies with a
warning instead. Until you save the composite again, `inspect` shows it as unresolved and every query through it
fails.

`inspect` shows a composite's row definition, each member with its binding or join, and what each member exposes.

## Reference

### Composite keys

A composite dataset has `name`, `data_source` and `composite`, and no `source` or `source_queries`.

| Key | Type | What it does |
|-----|------|--------------|
| `members` | list | Required. The member datasets. See [Members](#members). |
| `key` | list of strings | Row definition: the key parts. They become the composite's fields and its primary key. |
| `shared` | list | Row definition: the shared relationships. See [Shared relationships](#shared-relationships). |
| `base` | string or object | Row definition: the base member. An object takes `dataset`, `alias`, `fields`, `metrics` and `flatten`. |
| `relation` | object | Row definition: a joined relation, as a query's `population` takes it. |

These dataset keys work on a composite as on any dataset: `fields`, `metrics`, `filters`, `query_variables`,
`relationships`, `description`, `ai_context`, `hidden` and `access_tags`.

A relationship to or from a composite keys on a column of its rows:

- a key part or a shared relationship
- a `base` composite's field of its base
- a field of the composite that reads only those, such as `payer_key: orders.payer_id + 0`

A field that reads another member is not a column of its rows.

A composite that is not `key` may set `primary_key` and `unique_keys`, which a save checks against its rows. Its
expressions must work on every database, so a [database's own SQL](datasets.md#field-expressions) is refused.

### Members

| Key | Type | What it does |
|-----|------|--------------|
| `dataset` | string | The member dataset. It can be another composite. A `relation` member leaves it out. |
| `alias` | string | The member's name in the composite. Default: the dataset's name. One dataset can be two members under two aliases. |
| `on` | object | `key`: each key part to the member's field. `shared`: each shared relationship to the member's expression, or `{relationship: <name>}`. `base`: each field on the `from` side to the member's field. |
| `complete` | bool | `key` only: this member holds every key, so the composite's rows are its keys alone. Default `false`. |
| `from` | string | `base` only: the member this one joins from. Default: the base. |
| `type` | string | `base` only: `left` (default) or `inner`. |
| `cardinality`, `trusted` | | `base` only: as on a [relationship](datasets.md#relationships). |
| `fields`, `metrics` | list of strings | What it exposes: names, `'*'` for all, `'!name'` to leave one out. Default `['*']`. |
| `flatten` | bool or object | `true` also names each exposed item on the composite. `{prefix: <text>}` prefixes those names. Default `false`. |

### Shared relationships

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | Required. A name of the composite, such as `sales.date`. |
| `to` | string | The dataset it leads to. A member binds its primary key. Without `to`, it is a plain value. |
| `time` | bool | Makes it the composite's time axis. A member that binds it binds a date or timestamp field. At most one. Default `false`. |
| `description` | string | What it means. |

### How a composite is stored

A composite is stored as you saved it. Its exposure is read from the members each time, so nothing is copied.

In a [semantic model](semantic-models.md) document, the composite's definition is in the dataset's `SLAYER` entry. The
Ossie part lists its own fields, with the composite's name as `source`. If another tool edits that Ossie part, SLayer
loads the dataset from it as a plain SQL dataset and warns.

## Worth knowing

- **A composite's rows never depend on what a query reads.** Reading more or fewer of its members changes no row.
- **A member reads only the rows the composite reaches.** `count(order_desk.customers.*)` returns 2 where
  `count(customers.*)` returns 3.
- **Who cannot see a member cannot see the composite.** Through an
  [access-filtered store](../configuration/storage-in-python.md#access-filtered-storage), a composite with a hidden
  member reads as unknown.
- **A `complete` member makes `key` reads cheaper**, because the other members' keys are not read.
  `slayer validate-datasets` reports how many keys another member holds that the complete member lacks, or the error
  when that check fails.

## See also

- [Datasets](datasets.md): the keys every dataset has.
- [Import from Cube](../cube/cube_import.md): Cube views import as composite datasets.
- [Import from Looker](../lookml/lookml_import.md): Looker explores import as composite datasets.
- [Time](time.md#time-spine): how each dataset joins the time spine.
