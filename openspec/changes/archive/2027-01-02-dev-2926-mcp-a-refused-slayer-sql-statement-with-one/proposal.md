## Why

An agent on the MCP door, and a BI tool on the Postgres wire, often send a SLayer SQL statement that is refused although
it can mean only one thing: `SUM(orders.amount)` read from `customers`, `SELECT UNNEST(tags)`, `e.value` off an
`UNNEST` alias, a path headed by a relationship name in a joined `FROM`. Each costs an agent one round trip
(slayer-evals runs `20261229-152233` and `20261229-161619`), and a BI tool cannot correct its statement at all. MCP is
the forgiving door (`mcp/query-tool`), but that covers tool arguments only: a statement is lowered the same way for
every door.

## What Changes

- A refusal of a statement may carry one **reading**: the fragment as written and what it is read as. Its fix states
  that rewrite on every door.
- The engine's statement entry point takes `forgiving`, off by default. With it, under the `slayer` conformance, a
  statement whose refusals all carry a reading runs as read, and the response carries one `read_as` warning per
  reading.
- Two doors run a statement with `forgiving` on: the MCP `query` tool, in both flavours, and the Postgres wire, which
  sends each reading as a NOTICE. REST, the CLI, the Python client and Flight SQL refuse, and so does everything that
  stores a statement.
- Four refusals carry a reading:
  - a plain aggregate over a relationship path, read as `AGG(<aggregate>)`;
  - `UNNEST(<list>)` written as a call, read as an alias with `CROSS JOIN UNNEST(<list>) AS <alias>` added to `FROM`;
  - `.value` read off a list `UNNEST` operand's alias, read as the element;
  - a path headed by a relationship name in a joined `FROM` or an `UNNEST` path, read from its relation.
- The `UNNEST` call's refusal names its argument as written beside a join and over a path: today it names
  `UNNEST(_rows._r1)` beside a join, and over a path the call is refused as an aggregate with the fix
  `AGG(UNNEST(buyer.tags))`.
- A new warning kind, `read_as`, with `written` and `read_as`.

Not in this change: a reserved word after `AS` (every keyword but `with` is read as the alias on every door); the
broader strict-`AGG` language (a bare measure, `SUM(<measure column>)` as BI tools send it), which is undecided.

## Capabilities

### New Capabilities
- `lang/readings`: the readings a refused statement carries, when a run applies them, the four cases, and the
  `read_as` warning.

### Modified Capabilities
- `lang/entry-point`: `execute_slayer_sql` takes `forgiving`.
- `lang/statements`: the `UNNEST` call's refusal names its argument as written.
- `mcp/query-tool`: the tool runs a statement forgivingly; a save never does.
- `facade/statements`: the Postgres wire runs and describes a statement forgivingly and sends each reading as a
  NOTICE; Flight SQL refuses.

## Impact

- `slayer/core/errors.py` (a refusal carries its reading), `slayer/core/warnings.py` (`read_as`, in the warning union,
  with its Python warning).
- `slayer/lang/` (the four refusals build their reading; one fork between refusing and reading; a query's `UNNEST`
  calls add their `FROM` item). `slayer/lang/lower.py`, `bind.py` and `staged_joins.py`: the `UNNEST` call is told from
  an aggregate before the query is restated over a join's raw rows and before the plain-aggregate refusal.
- `slayer/engine/slayer_sql.py`, `slayer/engine/query_engine.py` (`forgiving` on the run and on the two describe
  functions; the first refusal on a failure).
- `slayer/api/query_runner.py`, `slayer/mcp/server.py` (the tool sets `forgiving`).
- `slayer/pg_facade/connection.py` (`forgiving` on run and describe; a NOTICE per reading).
- `docs/concepts/queries.md` (the warning kind), `docs/interfaces/pg-facade.md` and `docs/interfaces/slayer-sql.md`
  (which doors read a refused statement).
- Builds on DEV-2914 (the relationship-name refusal), DEV-2916 (the `UNNEST` call's and the `UNNEST` alias's fixes) and
  DEV-2841 (the plain-aggregate refusal), all on `main`.
