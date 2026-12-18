# Search Configuration

[Search](../concepts/search.md) reads its settings from the environment of the process that builds the search service:
the MCP server, the REST server, the CLI or your own Python code.

| Variable | Default | Effect |
|---|---|---|
| `SLAYER_SEARCH_FUSION` | `unified` | How the retrievers' rankings are fused; see [Fusion method](#fusion-method). |
| `SLAYER_EMBEDDING_MODEL` | `openai/text-embedding-3-small` | The embedding model of the dense channel, in litellm `<provider>/<model-name>` form; see [Channel 3](../concepts/search.md#channel-3-dense-embedding-similarity). |
| `XDG_CACHE_HOME` | `~/.cache` | Parent of the [help embeddings cache](#help-embeddings-cache). |

## Fusion method

`SLAYER_SEARCH_FUSION` takes one of two values:

- `unified` (the default; also an unset or empty variable): each retriever ranks memories and entities in one list, so
  a memory and an entity take their places by score.
- `per_kind`: each retriever ranks memories and entities in two lists that fusion interleaves, so the best memory
  always sits near the top.

Any other value is refused when the search service is built, with an error naming the variable and the value. The
method is not a search parameter, so agents never see it. Python code can choose it per service:

```python
from slayer.search.service import SearchService

service = SearchService(storage=storage, fusion="per_kind")
```

## Help embeddings cache

When an embedding model is configured, a search with `kinds=["help"]` embeds the [help topics](../reference/mcp.md#help-topics)
once per machine and caches the vectors in `$XDG_CACHE_HOME/slayer/` (`~/.cache/slayer/` when the variable is unset),
keyed by the embedding model and a hash of each topic's text. A changed topic is embedded again; the vectors are never
written to the store. When the directory cannot be written, the vectors are kept in memory for the process. A
[read-only server](../reference/cli.md#read-only-storage) reads the cache but never writes to it.
