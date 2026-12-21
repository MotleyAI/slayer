# Row-level security

!!! info "Build with Python"
    This page is for Python apps that embed SLayer. A server you start with the `slayer` command cannot apply a policy.

Row-level security limits every query to one tenant's rows. You write a policy, such as "only rows of store 42", and
give it to the engine. SLayer then adds that filter to every table each query reads.

You need it when one SLayer serves many customers, such as an app with an agent built in. You build an engine for each
tenant's session, in Python. Your agent's queries through that engine return only that tenant's rows, whatever the
agent writes. The agent cannot see, change or turn off the policy.

!!! example "What it looks like"

    The demo has no tenant column, so on this page `orders.store_id` stands in for one. This session sees only the
    Brooklyn store:

    ```python
    from slayer.client.slayer_client import SlayerClient
    from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
    from slayer.storage.yaml_storage import YAMLStorage

    storage = YAMLStorage(base_dir="./slayer_data")
    BROOKLYN = "808d5c45-b1d0-44a1-8a96-a75a3bce983f"

    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="store_id", value=BROOKLYN))
    client = SlayerClient(storage=storage, policy=policy)

    client.query_sync({"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}).data
    ```

    | orders.status | orders._count |
    |---------------|---------------|
    | cancelled | 3997 |
    | completed | 119582 |
    | refunded | 9251 |

    Without the policy, the same query counts every store: 8300 cancelled orders, not 3997.

!!! warning "`slayer serve` and `slayer mcp` have no policy"
    The REST, GraphQL and MCP servers that the CLI starts run without a policy. Use them only for callers you trust
    with all the data.

## The parts of a policy

- **Policy**: `SessionPolicy`. It holds one rule and is fixed once the engine is built.
- **Column rule**: every table that has the tenant column is filtered on it.
- **Join rule**: the tenant column is on one table. Other tables are filtered by a join to it.
- **Whitelist**: shared tables that a join rule leaves unfiltered, such as a product catalog.

The filter applies everywhere: across joins, sub-queries, multistage queries, SQL datasets and sample values.

## Examples

Unless marked, examples run on the bundled demo. `storage` and `BROOKLYN` come from the first example.

### Let shared tables through

By default, a column rule fails a query that reads a table without the column. `on_unapplicable="pass"` reads such
tables unfiltered instead.

```python
policy = SessionPolicy(
    ruleset=ColumnFilterRuleset(column="store_id", value=BROOKLYN, on_unapplicable="pass"),
)
client = SlayerClient(storage=storage, policy=policy)
client.query_sync({"dimensions": ["stores.name"], "metrics": ["count(orders.*)"]}).data
```

| stores.name | orders._count |
|-------------|---------------|
| Brooklyn | 132830 |

`stores` has no `store_id` column, so it is read whole. The orders are still Brooklyn's only.

### Several tenants in one session

A list of values keeps the rows of any of them. `CHICAGO` is another store's id.

```python
ColumnFilterRuleset(column="store_id", value=[BROOKLYN, CHICAGO], on_unapplicable="pass")
```

| stores.name | orders._count |
|-------------|---------------|
| Brooklyn | 132830 |
| Chicago | 13348 |

### A join rule

Here only `orders` has the tenant column. Each `items` row is kept if its order is Brooklyn's. `products` is shared.

```python
from slayer.core.policy import JoinFilterRule, JoinFilterRuleset

policy = SessionPolicy(ruleset=JoinFilterRuleset(
    table="orders",
    column="store_id",
    value=BROOKLYN,
    joins=[JoinFilterRule(target_table="items", join_path=["items.order_id = orders.id"])],
    whitelist=["products"],
))
client = SlayerClient(storage=storage, policy=policy)
client.query_sync({"dimensions": ["products.type"], "metrics": ["count(items.*)"]}).data
```

| products.type | items._count |
|---------------|--------------|
| beverage | 150788 |
| jaffle | 46184 |

A query that reads any other table, such as `customers`, fails.

### A longer join path

When the target table is more than one join away, list each join in order. Each one starts where the last one ended.

!!! note "Illustrative schema"

```python
JoinFilterRule(
    target_table="line_items",
    join_path=["line_items.order_id = orders.id", "orders.customer_id = customers.id"],
)
```

### See the SQL that runs

`sql_sync` returns the SQL without running it. In the SQL, each table is read through its filter and keeps its
name.

```python
client.sql_sync({"metrics": ["count(orders.*)"]})
```

```sql
SELECT
  COUNT(*) AS "orders._count"
FROM (
  SELECT
    *
  FROM orders
  WHERE
    store_id = '808d5c45-b1d0-44a1-8a96-a75a3bce983f'
) AS orders
```

## Set up a policy

Pass `policy=` when you build the engine, once per tenant session. The [Python client](../reference/python-client.md)
covers the rest of the client. The
[row-level security notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/10_row_level_security/row_level_security_nb.ipynb) walks through both rules
on the demo.

```python
from slayer.engine.query_engine import SlayerQueryEngine

engine = SlayerQueryEngine(storage=storage, policy=policy)
```

To serve an agent, call this engine or client from your own tool code. The policy works only inside your own Python
process. It cannot be sent to a SLayer server.

## Reference

### Where you pass it

| Where | What happens |
|-------|--------------|
| `SlayerQueryEngine(storage=..., policy=...)` | Every query the engine runs is filtered. `engine.policy` is read-only. |
| `SlayerClient(storage=..., policy=...)` | The same, through the local client. |
| `SlayerClient(url=..., policy=...)` | Fails. A policy cannot be sent to a server. |
| `policy=None` | The default. No filter. |

### `SessionPolicy`

| Key | What it does |
|-----|--------------|
| `ruleset` | Required. One `ColumnFilterRuleset` or one `JoinFilterRuleset`. |
| `version` | The format version. Always `1`. |

### `ColumnFilterRuleset`

| Key | What it does |
|-----|--------------|
| `column` | Required. The tenant column. |
| `value` | Required. One value filters with `=`. A non-empty list filters with `IN`. |
| `on_unapplicable` | For a table without the column: `block` (default) fails the query, `pass` reads it unfiltered. |

### `JoinFilterRuleset`

| Key | What it does |
|-----|--------------|
| `table` | Required. The anchor: the one table with the tenant column. |
| `column` | Required. The tenant column on `table`. |
| `value` | Required. One value or a non-empty list, as for a column rule. |
| `joins` | `JoinFilterRule`s. One per table that reaches the anchor by a join. |
| `whitelist` | Tables read unfiltered. Cannot list the anchor or a join target. |

### `JoinFilterRule`

| Key | What it does |
|-----|--------------|
| `target_table` | Required. The table to filter. One rule per table. |
| `join_path` | Required. A list of joins, each `"table.column = table.column"`. |

A join path runs from the target to the anchor, or from the anchor to the target. Each join links one column pair. The
anchor appears only at one end, never in the middle. Names are database table and column names, not dataset names.

## Worth knowing

- **It fails closed.** A table the policy does not cover, or whose columns SLayer cannot check, fails the query.
- **One policy covers every datasource** the engine reads.
- **A bare table name matches that table in any schema.** If tenant data spans schemas, write `public.orders` in every
  name of the policy.
- **SLayer does not check a join rule's names against the database.** A wrong path can return the wrong rows, so test
  it.
- **A SQL dataset must not prefix columns with a schema**, as in `public.orders.id`. Under a policy that query fails.
  Write `orders.id`.

## See also

- [Python client](../reference/python-client.md): building a client and running queries.
- [Access-filtered storage](../configuration/storage-in-python.md#access-filtered-storage): hides whole datasets from a caller.
- [Row-level security notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/10_row_level_security/row_level_security_nb.ipynb).
