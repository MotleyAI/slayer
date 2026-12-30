## Why

An agent on the MCP door often writes a SLayer SQL statement that is refused although it can mean only one thing:
`SELECT UNNEST(tags)`, `e.value` off an `UNNEST` alias, `AS limit`, a path headed by a relationship name in a joined
`FROM`. Each costs one round trip (slayer-evals runs `20261229-152233` and `20261229-161619`). MCP is the forgiving
door (`mcp/query-tool`), but that covers tool arguments only: a statement is lowered the same way for every door.

## What Changes

- A refusal of a statement may carry one **reading**: the fragment as written and the one spelling it can mean. Its
  fix names that spelling on every door.
- The engine's statement entry point takes `forgiving`, off by default. With it, under the `slayer` conformance, a
  statement whose refusals all carry a reading runs as read, and the response carries one `read_as` warning per
  reading.
- The MCP `query` tool runs its `sql` argument with `forgiving` on, in both flavours. Nothing that stores a
  statement does, and no other door does.
- Four refusals carry a reading: a path headed by a relationship name in a joined `FROM` or an `UNNEST` path;
  `UNNEST(<list>)` written as a call; `.value` read off a list `UNNEST` operand's alias; a reserved word after an
  explicit `AS`.
- A new warning kind, `read_as`, with `written` and `read_as`.

Not in this change: a select alias read in a window's `PARTITION BY` (DEV-2938).

## Capabilities

### New Capabilities
- `lang/readings`: the readings a refused statement carries, when a run applies them, the four cases, and the
  `read_as` warning.

### Modified Capabilities
- `lang/entry-point`: `execute_slayer_sql` takes `forgiving`.
- `mcp/query-tool`: the tool runs a statement forgivingly; a save never does.

## Impact

- `slayer/core/syntax.py` (the parser records a reserved word read as an alias), `slayer/core/errors.py` (a refusal
  carries its reading), `slayer/core/warnings.py` (`read_as`, in the warning union, with its Python warning).
- `slayer/lang/` (the three lowering refusals build their reading; one fork between refusing and reading).
- `slayer/engine/slayer_sql.py`, `slayer/engine/query_engine.py` (`forgiving`; the first refusal on a failure).
- `slayer/api/query_runner.py`, `slayer/mcp/server.py` (the tool sets `forgiving`).
- `docs/concepts/queries.md` (the warning kind).
- Builds on DEV-2914 (the relationship-name refusal and its fix) and DEV-2916 (`<list>.value` in a statement, the
  hints of the other three refusals): both must be on `main` before cases 1 and 2 are implemented.
