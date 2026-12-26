# Query cache

!!! info "Build with Python"
    This page is for Python apps that embed SLayer. MCP, REST, the CLI, the SQL interfaces and `SlayerClient`
    do not use the cache.

The query cache keeps the result of a query in memory. When the same query runs again, SLayer returns the kept result
and does not touch the database.

You turn it on in Python, on a query engine you build yourself. It helps when your code sends the same query again and
again, such as a dashboard that reloads or an agent tool that repeats a question. You get the same response, faster.

!!! example "How it works"

    ```python
    from slayer.engine.cache import CacheConfig
    from slayer.engine.query_engine import SlayerQueryEngine
    from slayer.storage.yaml_storage import YAMLStorage

    engine = SlayerQueryEngine(
        storage=YAMLStorage(base_dir="./slayer_data"),
        cache_config=CacheConfig(ttl_seconds=300),
    )
    query = {"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}

    first = await engine.execute(query, cache=True)   # runs on the database
    second = await engine.execute(query, cache=True)  # comes from the cache
    engine.cache_size                                 # 1
    ```

> **See it run:** the [Query Cache notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/12_query_cache/query_cache_nb.ipynb) shows hits, expiry,
> refresh and eviction on a small live database.

## The parts of the cache

- **`cache=True`** asks for the cache on one call. Without it, the query runs as usual.
- **The key** is the query's SQL and the database connection. The same SQL on the same connection is the same entry.
- **The TTL** ends an entry after a number of seconds.
- **Refresh keys** are small checks on a table, such as `COUNT(*)`. `engine.refresh()` runs the queries again whose
  checks changed.
- **Eviction** drops one entry, or all of them.

Variable values are part of the SQL, so different values are different entries.

## Examples

These examples run on the bundled demo, inside an `async` function. `storage` is the `YAMLStorage` from the first
example.

### Expire entries after five minutes

An entry older than `ttl_seconds` counts as missing. The next call runs the query again and stores the new result.

```python
engine = SlayerQueryEngine(storage=storage, cache_config=CacheConfig(ttl_seconds=300))
```

### Run queries again when a table changes

SLayer reads each refresh key when it stores an entry. `refresh()` reads it again and runs the query again if the
value moved.

```python
engine = SlayerQueryEngine(
    storage=storage,
    cache_config=CacheConfig(refresh_keys=[("stores", "COUNT(*)")]),
)
await engine.execute({"metrics": ["count(stores.*)"]}, cache=True)   # 6 stores

# A new row lands in the stores table.

result = await engine.refresh()
result.refreshed                                                     # the key of the entry that ran again
await engine.execute({"metrics": ["count(stores.*)"]}, cache=True)   # 7 stores
```

### Drop entries

`evict` takes the same query you ran and drops its entry. `clear_cache` drops every entry.

```python
await engine.evict({"metrics": ["count(stores.*)"]})   # True if the entry was there
engine.clear_cache()
```

### Use it from synchronous code

Scripts and notebooks can use the `_sync` versions.

```python
engine.execute_sync(query, cache=True)
engine.refresh_sync()
engine.evict_sync(query)
```

## Reference

### `CacheConfig`

Pass it to `SlayerQueryEngine(cache_config=...)`. Both fields are optional.

| Field | Type | What it does |
|-------|------|--------------|
| `ttl_seconds` | float | How long an entry lives. Default `None`: entries do not expire. |
| `refresh_keys` | list of `(table, expression)` | Checks for `refresh()`. Each one runs as `SELECT <expression> FROM <table>`. |

A table can have several refresh keys. A refresh key applies to an entry only if the entry's SQL reads its table.

### Engine methods

| Method | What it does |
|--------|--------------|
| `execute(query, cache=True)` | Returns the cached result, or runs the query and stores it. Any query input works, including a query list or a saved query's name. |
| `execute_sync(query, cache=True)` | The same, for synchronous code. |
| `refresh()` | Runs again every entry whose TTL ended or whose refresh key changed. Returns a `RefreshResult`. |
| `refresh_sync()` | The same, for synchronous code. |
| `evict(query, variables=None, data_source=None, refine=None)` | Drops one entry. Returns `True` if it was there. It does not touch the database. |
| `evict_sync(...)` | The same, for synchronous code. |
| `clear_cache()` | Drops every entry. |
| `cache_size` | The number of entries. |
| `cache_config` | The current `CacheConfig`. Setting a new one clears the cache. |

### `RefreshResult`

| Field | What it holds |
|-------|---------------|
| `refreshed` | Keys of entries that ran again because a refresh key changed. |
| `expired_refreshed` | Keys of entries that ran again because their TTL ended. |
| `unchanged` | Keys of entries left as they were. |
| `errors` | Each failure, with its `key`, `phase` and `message`. The entry stays as it was. |

`refresh()` runs each entry from its original query, so dataset edits apply. If the SQL changes, the entry gets a new
key.

### Queries that are never cached

| Query | Why |
|-------|-----|
| A call with `dry_run` or `explain` | It returns SQL or a plan, not rows. |
| A query with `now()` or `current_time()` | Its result changes every time. |
| A query with `current_date()` and no `time_zone` | It reads the database's clock. |
| A query reading a field, filter or relationship whose SQL calls the database's clock, such as `CURRENT_DATE` in a dataset filter | Its result changes with the day. |

`cache=True` on such a call is not an error. The query just runs.

### Choosing a refresh key

| Expression | Catches |
|------------|---------|
| `MAX(updated_at)` | New and updated rows that move the timestamp. |
| `COUNT(*)` | New and deleted rows. |
| `MAX(updated_at) \|\| '\|' \|\| COUNT(*)` | Both. |

Write an expression that returns one value, such as `MAX(updated_at)`. SLayer runs it as you wrote it. It does not
wrap it in `MAX`.

## Worth knowing

- **The cache lives in one engine's memory.** It is lost on restart and not shared between processes. It has no size
  limit, so drop entries you no longer need.
- **Without a TTL or refresh keys, an entry never goes stale.** It stays until you evict it or clear the cache.
- **Refresh keys act only when you call `refresh()`.** The TTL is checked on every read.
- **A relative date range becomes fixed dates in the SQL.** When `"last 6 months"` moves to a new month, the query
  gets a new entry.
- **After you change a datasource's connection or priority, call `clear_cache()`.** Otherwise `refresh()` keeps running
  older entries on the old connection.

## See also

- [The query engine](../reference/python-client.md#the-query-engine): building a query engine in Python.
- [Queries](queries.md): what you can cache.
- [Query Cache notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/12_query_cache/query_cache_nb.ipynb).
