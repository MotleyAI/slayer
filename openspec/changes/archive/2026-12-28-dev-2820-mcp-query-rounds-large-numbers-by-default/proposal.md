## Why

The MCP `query` tool's default markdown renders every number through its column's display format, so an agent
asking "how many orders?" gets `275K` for `275165` and cannot tell the value is rounded; every total, difference or
ratio it then works out inherits the error. The K/M suffix is one instance: a `float` format without precision keeps
3 significant figures and a `currency` format at most 2 decimals after scaling. `results/value-encoding` already
requires the codec's text form on MCP markdown and the CLI table; the code violates it, and `cli/commands`
contradicts it.

## What Changes

- MCP `query` markdown writes every cell in its text form, identical to the csv cell (`275165`, `193647.33`,
  `0.13912`). The attributes footer, which names each column's format, is unchanged. MCP has no opt-in.
- `inspect`'s Data Profile shows exact values the same way.
- **BREAKING** `SlayerResponse.to_markdown()` is exact by default; `to_markdown(formatted=True)` renders numeric
  cells through their column's display format (today's output).
- **BREAKING** `slayer query` table output is exact by default. A new `--formatted` flag renders the table through
  the display formats; with `--format json` it writes each formatted numeric cell as a JSON string of its display
  text. Without `--formatted`, JSON output is unchanged.
- Docs: MCP reference examples and every regenerated result table show exact values; the "markdown rounds big
  numbers" caveat goes.

## Capabilities

### New Capabilities

### Modified Capabilities
- `results/value-encoding`: the one-encoding rule holds by default, and a display format is applied only on an
  explicit opt-in (CLI `--formatted`, Python `to_markdown(formatted=True)`), never by MCP or `inspect`.
- `cli/commands`: `slayer query` output applies number formats only with `--formatted`, in table and JSON output.

## Impact

- Code: `slayer/engine/query_engine.py` (`SlayerResponse.to_markdown`), `slayer/cli.py` (`slayer query` parser and
  result printing); MCP `query` and `inspect` change through `to_markdown`'s default.
- Docs: `docs/reference/mcp.md`, `docs/index.md`, `docs/getting-started/{index,mcp,cli}.md`,
  `docs/examples/04_time/time.md`, `docs/examples/09_lightning_talk/` (page and notebook), the generated CLI
  reference.
- Tests: `tests/test_cli_table_number_format.py` is aligned; `tests/test_dev2172_value_codec.py` gains formatted
  columns.
