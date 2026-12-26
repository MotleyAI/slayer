# Search configuration

[Search](../concepts/search.md) works with no settings. A few environment variables change which model embeds your
entries and how search orders its hits.

Set them where SLayer runs: the MCP server, the REST server, the CLI or your own Python code. Your agent never sees
them, and its `search` calls stay the same.

## Settings

| Variable | Default | What it does |
|----------|---------|--------------|
| `SLAYER_EMBEDDING_MODEL` | `openai/text-embedding-3-small` | The model that matches a question by meaning, as `provider/model`. See [Embeddings](../concepts/search.md#embeddings). |
| `SLAYER_SEARCH_FUSION` | `unified` | How memories and other hits share the list. See [Fusion method](#fusion-method). |
| `XDG_CACHE_HOME` | `~/.cache` | The folder that holds the [help embeddings cache](#help-embeddings-cache), in `slayer/`. |

The embedding model's provider reads its own key, such as `OPENAI_API_KEY`.

## Fusion method

`SLAYER_SEARCH_FUSION` takes one of two values.

| Value | What you get |
|-------|--------------|
| `unified` | The default. Memories and other hits are ranked in one list, by score. An empty value means the same. |
| `per_kind` | Memories and other hits are ranked apart, then taken in turn. The best memory always sits near the top. |

Any other value is an error that names the variable. In Python, `SearchService` takes the same values as its `fusion`
argument.

## Help embeddings cache

With an embedding model set, a search with `kinds: ["help"]` embeds SLayer's
[help topics](../reference/mcp.md#help-topics). SLayer does this once per machine.

| Behaviour | What it means for you |
|-----------|-----------------------|
| The vectors go to `$XDG_CACHE_HOME/slayer/`, or `~/.cache/slayer/` | Your store never holds help vectors. |
| A topic is embedded again only when its text or the model changes | Later searches make no embedding calls for help. |
| A folder that cannot be written is skipped | SLayer keeps the vectors in memory until it stops. |
| A [read-only server](storage.md#read-only-storage) reads the cache | It never writes to it. |
