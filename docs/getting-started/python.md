# Python

SLayer runs inside your Python process, with no server. Your code sends the same query as your agent and gets the rows
as Python objects.

## 1. Set it up

Install SLayer in your project, then create the demo database:

```bash
pip install motley-slayer
slayer datasources create demo --ingest
```

Skip the second command if you ran the [Quickstart](index.md): the demo exists already.
SLayer ships its type hints, so mypy and pyright check your calls to it.

## 2. Send the query

```python
from slayer.client.slayer_client import SlayerClient
from slayer.storage.base import default_storage_path, resolve_storage

client = SlayerClient(storage=resolve_storage(default_storage_path()))

result = client.query_sync({"metrics": ["orders.total_revenue"], "dimensions": ["stores.name"]})
for row in result.data:
    print(row)
```

`default_storage_path()` is the folder the `slayer` command reads, so your code sees the same datasets.

## 3. See the rows

```text
{'stores.name': 'Brooklyn', 'orders.total_revenue': 1454657.9}
{'stores.name': 'Chicago', 'orders.total_revenue': 149107.18}
{'stores.name': 'Philadelphia', 'orders.total_revenue': 1303962.44}
{'stores.name': 'San Francisco', 'orders.total_revenue': 121970.28}
```

## More

| You want to | Read |
|-------------|------|
| Get a pandas DataFrame | [`query_df`](../reference/python-client.md#methods) |
| Call a running server instead | [Two modes](../reference/python-client.md#two-modes) |
| See every client method | [Python client](../reference/python-client.md) |
| Ingest, run SLayer SQL or serve from your process | [The query engine](../reference/python-client.md#the-query-engine) |
| Limit each tenant to its own rows | [Row-level security](../concepts/row-level-security.md) |
| Reuse the result of a repeated query | [Query cache](../concepts/query-cache.md) |
| Send database calls through your own code | [SQL clients](../configuration/sql-clients.md) |
| Keep the store in your own system | [Storage in Python](../configuration/storage-in-python.md) |
